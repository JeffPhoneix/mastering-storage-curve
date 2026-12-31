/*
 *  Copyright (c) 2020 NetEase Inc.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

/*
 * Project: curve
 * File Created: Monday, 17th September 2018 3:26:18 pm
 * Author: tongguangxun
 */

#include <glog/logging.h>

#include <algorithm>
#include <memory>
#include <sstream>

#include "src/client/splitor.h"
#include "src/client/iomanager.h"
#include "src/client/io_tracker.h"
#include "src/client/request_scheduler.h"
#include "src/client/request_closure.h"
#include "src/common/timeutility.h"
#include "src/client/source_reader.h"
#include "src/client/metacache_struct.h"
#include "src/client/discard_task.h"

namespace curve {
namespace client {

using curve::chunkserver::CHUNK_OP_STATUS;

// 所有跟踪器共用从一开始的编号序列，便于关联同一笔请求。
std::atomic<uint64_t> IOTracker::tracekerID_(1);
// 各文件管理器初始化时写入这份共享的丢弃配置。
DiscardOption IOTracker::discardOption_;

// 为一笔用户操作绑定拆分、调度和完成通知所需的对象。
IOTracker::IOTracker(IOManager* iomanager,
                     MetaCache* mc,
                     RequestScheduler* scheduler,
                     FileMetric* clientMetric,
                     bool disableStripe)
    // 借用管理器的元数据缓存，拆分时从中查找块和文件段。
    : mc_(mc),
      // 保留接收整批子请求的调度器。
      scheduler_(scheduler),
      // 异步回调结束后由创建跟踪器的管理器回收它。
      iomanager_(iomanager),
      // 文件读写传入统计对象，块管理器可以省略。
      fileMetric_(clientMetric),
      // 保存本次拆分是否绕过文件的条带布局。
      disableStripe_(disableStripe) {
    // 原子领取旧值作为本次编号，编号分配不承担请求状态同步。
    id_         = tracekerID_.fetch_add(1, std::memory_order_relaxed);
    // 尚未绑定快照或克隆操作的完成闭包。
    scc_        = nullptr;
    // 未传入异步上下文时，文件操作通过等待接口取结果。
    aioctx_     = nullptr;
    // 读写入口随后才会指定用户缓冲区。
    data_       = nullptr;
    // 由具体入口确定要交给调度器的操作类型。
    type_       = OpType::UNKNOWN;
    // 整笔操作从成功状态开始，子请求失败时再改写。
    errcode_    = LIBCURVE_ERROR::OK;
    // 没有数据区间的块操作沿用零偏移。
    offset_     = 0;
    // 未设置整笔长度的块操作成功时返回零。
    length_     = 0;
    // 新操作从空的子请求列表开始。
    reqlist_.clear();
    // 拆分完成前尚无需要等待的子请求。
    reqcount_.store(0, std::memory_order_release);
    // 以构造时的微秒时间为起点，异步任务排队时间也计入耗时。
    opStartTimePoint_ = curve::common::TimeUtility::GetTimeofDayUs();
}

// 归还拆分期间为本次文件读写保留的全部段读锁。
void IOTracker::ReleaseAllSegmentLocks() {
    // 逐项对应拆分器的加锁记录，同一段可能出现多次。
    for (auto& readlock : segmentLocks_) {
        // 每条记录释放一次读锁，等待该段的丢弃任务才有机会取写锁。
        readlock->ReleaseLock();
    }
}

// 登记同步读的目标和文件区间，结果由文件管理器随后等待。
void IOTracker::StartRead(void* buf, off_t offset, size_t length,
                          MDSClient* mdsclient, const FInfo_t* fileInfo,
                          Throttle* throttle) {
    // 保留最终接收聚合数据的缓冲区地址。
    data_ = buf;
    // 记录从文件起点计算的字节偏移。
    offset_ = offset;
    // 保留期望读取的总字节数，完成时据此核对结果。
    length_ = length;
    // 让拆分器按读语义查找块，缺段时无需为读取分配空间。
    type_ = OpType::READ;

    DVLOG(9) << "read op, offset = " << offset << ", length = " << length;

    // 进入同步读和异步读共用的拆分与分发路径。
    DoRead(mdsclient, fileInfo, throttle);
}

// 从异步上下文提取读区间，并保留完成时要通知的调用方。
void IOTracker::StartAioRead(CurveAioContext* ctx, MDSClient* mdsclient,
                             const FInfo_t* fileInfo, Throttle* throttle) {
    // 完成时把结果写回同一个上下文并调用其中的回调。
    aioctx_ = ctx;
    // 异步读的数据最终写入调用方提供的目标。
    data_ = ctx->buf;
    // 按上下文中的文件字节偏移定位首个读取位置。
    offset_ = ctx->offset;
    // 把本次请求的总字节数用于限流和完整性检查。
    length_ = ctx->length;
    // 异步入口也按普通文件读拆分。
    type_ = OpType::READ;

    DVLOG(9) << "aioread op, offset = " << ctx->offset
             << ", length = " << ctx->length;

    // 启动读取，最终结果经已保存的异步上下文交付。
    DoRead(mdsclient, fileInfo, throttle);
}

// 将文件读取拆成普通块读取、空洞补零和克隆回源三类工作。
void IOTracker::DoRead(MDSClient* mdsclient, const FInfo_t* fileInfo,
                       Throttle* throttle) {
    // 只有文件启用了限流器才申请读取额度。
    if (throttle) {
        // 按整笔字节数计入读方向，避免每个分片重复计量。
        throttle->Add(true, length_);
    }

    // 按文件布局拆分读取，不提供写数据和写入版本信息。
    int ret = Splitor::IO2ChunkRequests(this, mc_, &reqlist_, nullptr, offset_,
                                        length_, mdsclient, fileInfo, nullptr);
    // 拆分成功后才能确定结果槽位和待完成请求总数。
    if (ret == 0) {
        // 在任何回调可能到达前为每个子请求留出读结果位置。
        PrepareReadIOBuffers(reqlist_.size());
        // 从零开始按拆分顺序分配结果下标。
        uint32_t subIoIndex = 0;
        // 单独收集目标块不存在但能从克隆源读取的请求。
        std::vector<RequestContext*> originReadVec;

        // 逐个确定读取来源，并补齐回调所需的管理信息。
        std::for_each(reqlist_.begin(), reqlist_.end(), [&](RequestContext* r) {
            // fake subrequest
            // 目标块不存在时，调度器不会向该块发送读取请求。
            if (!r->idinfo_.chunkExist) {
                // the clone source is empty
                // 没有克隆源的缺块区间按空洞读取。
                if (r->sourceInfo_.cloneFileSource.empty()) {
                    // add zero data
                    // 按该分片的字节数补零，保持后续分片的逻辑位置。
                    r->readData_.resize(r->rawlength_, 0);
                    // 将补零结果标为成功，交由调度器直接触发完成闭包。
                    r->done_->SetFailed(LIBCURVE_ERROR::OK);
                // 存在克隆源时保留真实数据读取任务。
                } else {
                    // read from original volume
                    // 把同一请求交给回源读取器，仍参与整笔读的完成计数。
                    originReadVec.emplace_back(r);
                }
            }

            // 让子请求闭包把在途统计归到当前文件。
            r->done_->SetFileMetric(fileMetric_);
            // 绑定负责获取和归还在途请求令牌的管理器。
            r->done_->SetIOManager(iomanager_);
            // 固定每个分片的结果位置，避免回调先后改变数据顺序。
            r->subIoIndex_ = subIoIndex++;
        });

        // 调度前公布全部请求数，补零和回源项也各算一次。
        reqcount_.store(reqlist_.size(), std::memory_order_release);
        // 先交调度器处理已有块和补零项，调度失败就跳过回源。
        if (scheduler_->ScheduleRequest(reqlist_) == 0 &&
            // 用文件用户信息发起剩余分片的源卷读取。
            ReadFromSource(originReadVec, fileInfo->userinfo, mdsclient) == 0) {
            // 两条分发路径均已接受任务，数据完成仍由各自闭包报告。
            ret = 0;
        // 任一分发步骤失败都转入整笔读的失败路径。
        } else {
            // 将分发失败统一记成与拆分失败相同的返回值。
            ret = -1;
        }
    } else {
        LOG(ERROR) << "splitor read io failed, "
                   << "offset = " << offset_ << ", length = " << length_;
    }

    // 拆分、调度或回源启动返回失败时立即收尾。
    if (ret == -1) {
        LOG(ERROR) << "split or schedule failed, return and recycle resource!";
        // 直接回收请求列表，此处没有等待先前已提交的读取。
        ReturnOnFail();
    }
}

// 仅为需要源卷数据的分片启动异步回源。
int IOTracker::ReadFromSource(const std::vector<RequestContext*>& reqCtxVec,
                              const UserInfo_t& userInfo,
                              MDSClient* mdsClient) {
    // 没有回源项时无需打开源文件。
    if (reqCtxVec.empty()) {
        // 空列表视作回源步骤已成功。
        return 0;
    }

    // 由共享读取器按源文件偏移发起读取，并沿原请求闭包报告结果。
    return SourceReader::GetInstance().Read(reqCtxVec, userInfo, mdsClient);
}

// 登记同步写入的输入数据和区间，交给共用写路径。
void IOTracker::StartWrite(const void* buf, off_t offset, size_t length,
                           MDSClient* mdsclient, const FInfo_t* fileInfo,
                           const FileEpoch* fEpoch,
                           Throttle* throttle) {
    // 用统一指针保存只读输入，实际解释方式由缓冲区类型决定。
    data_ = const_cast<void*>(buf);
    // 保存写入起点相对文件开头的字节数。
    offset_ = offset;
    // 保存整笔写入字节数，拆分后仍用它返回成功长度。
    length_ = length;
    // 标明写操作，使拆分器在需要时申请文件段并切分数据。
    type_ = OpType::WRITE;

    DVLOG(9) << "write op, offset = " << offset << ", length = " << length;

    // 连同文件版本和可选限流器一起启动写入。
    DoWrite(mdsclient, fileInfo, fEpoch, throttle);
}

// 在异步任务中登记写入参数和结果回调。
void IOTracker::StartAioWrite(CurveAioContext* ctx, MDSClient* mdsclient,
                              const FInfo_t* fileInfo, const FileEpoch* fEpoch,
                              Throttle* throttle) {
    // 保留异步上下文，供整笔写入结束后填写返回值。
    aioctx_ = ctx;
    // 引用调用方的写入数据，分片发送期间仍需保持其有效。
    data_ = ctx->buf;
    // 从异步上下文取得文件内的起始字节位置。
    offset_ = ctx->offset;
    // 按上下文给出的总字节数分配写入额度和数据。
    length_ = ctx->length;
    // 异步写与同步写使用相同的块请求类型。
    type_ = OpType::WRITE;

    DVLOG(9) << "aiowrite op, offset = " << ctx->offset
             << ", length = " << ctx->length;

    // 携带当前文件版本进入公共写入流程。
    DoWrite(mdsclient, fileInfo, fEpoch, throttle);
}

// 统一写缓冲区表示，拆分整笔数据并发布子请求。
void IOTracker::DoWrite(MDSClient* mdsclient, const FInfo_t* fileInfo,
                        const FileEpoch* fEpoch,
                        Throttle* throttle) {
    // 缺少写入数据时无法构造有效的分片。
    if (nullptr == data_) {
        // 按整笔失败通知等待者或异步回调。
        ReturnOnFail();
        // 终止写路径，异步失败收尾可能已经删除跟踪器。
        return;
    }

    // 根据上层声明的类型解释同一个用户指针。
    switch (userDataType_) {
        // 原始内存需要先包装成拆分器可切取的数据缓冲区。
        case UserDataType::RawBuffer:
            // 引用指定长度的用户内存，空释放函数把内存管理留给调用方。
            writeData_.append_user_data(data_, length_,
                                        TrivialDeleter);
            break;
        // 调用方已提供分段缓冲区时直接沿用其数据块。
        case UserDataType::IOBuffer:
            // 复制缓冲区引用，后续从本地副本切出各分片。
            writeData_ = *reinterpret_cast<const butil::IOBuf*>(data_);
            break;
    }

    // 未配置限流器时直接进入拆分。
    if (throttle) {
        // 按整笔写入长度申请写方向额度。
        throttle->Add(false, length_);
    }

    // 传入文件字节区间、待切分数据和文件版本，生成各块的写请求。
    int ret = Splitor::IO2ChunkRequests(this, mc_, &reqlist_, &writeData_,
                                        offset_, length_,
                                        mdsclient, fileInfo, fEpoch);
    // 仅在完整拆分成功后向调度器提交请求。
    if (ret == 0) {
        // 按拆分顺序从零给写分片编号。
        uint32_t subIoIndex = 0;

        // 先记录全部待完成分片数，避免快速回调过早结束整笔写入。
        reqcount_.store(reqlist_.size(), std::memory_order_release);
        // 在入队前逐个补齐写请求的闭包和序号。
        std::for_each(reqlist_.begin(), reqlist_.end(), [&](RequestContext* r) {
            // 子请求的在途统计使用本次写入所属文件的指标。
            r->done_->SetFileMetric(fileMetric_);
            // 让发送和完成路径通过同一管理器借还请求令牌。
            r->done_->SetIOManager(iomanager_);
            // 为当前分片保存本次写入内的顺序编号。
            r->subIoIndex_ = subIoIndex++;
        });
        // 把整批写请求交给调度队列，成功入队后仍需等待回调。
        ret = scheduler_->ScheduleRequest(reqlist_);
    } else {
        LOG(ERROR) << "splitor write io failed, "
                   << "offset = " << offset_ << ", length = " << length_;
    }

    // 拆分失败或调度器未运行时无法靠正常回调完成整笔写入。
    if (ret == -1) {
        LOG(ERROR) << "split or schedule failed, return and recycle resource!";
        // 释放已持有的段锁和已登记的子请求，向上报告失败。
        ReturnOnFail();
    }
}

// 登记同步丢弃的文件范围，调用方随后等待本次标记结果。
void IOTracker::StartDiscard(off_t offset, size_t length, MDSClient* mdsclient,
                             const FInfo* fileInfo,
                             DiscardTaskManager* taskManager) {
    // 记录待丢弃区间的文件字节偏移。
    offset_ = offset;
    // 记录需要映射到各段位图的字节数。
    length_ = length;
    // 让拆分器走位图标记路径，跳过普通块读写。
    type_ = OpType::DISCARD;

    // 把整段可回收的候选项交给延迟任务管理器。
    DoDiscard(mdsclient, fileInfo, taskManager);
}

// 从异步上下文取得待丢弃的区间和通知目标。
void IOTracker::StartAioDiscard(CurveAioContext* ctx, MDSClient* mdsclient,
                                const FInfo_t* fileInfo,
                                DiscardTaskManager* taskManager) {
    // 保存接收丢弃结果的上下文。
    aioctx_ = ctx;
    // 取出待标记范围的起始字节位置。
    offset_ = ctx->offset;
    // 取出本次丢弃覆盖的文件字节数。
    length_ = ctx->length;
    // 按丢弃语义更新各段的位图。
    type_ = OpType::DISCARD;

    // 完成标记和任务安排后即可回调，无需等待后台释放。
    DoDiscard(mdsclient, fileInfo, taskManager);
}

// 按段标记丢弃范围，并尝试为位图已满的段安排回收。
void IOTracker::DoDiscard(MDSClient* mdsClient, const FInfo* fileInfo,
                          DiscardTaskManager* taskManager) {
    // 让拆分器映射文件区间，在段写锁内更新位图并收集整段索引。
    int ret = Splitor::IO2ChunkRequests(this, mc_, &reqlist_, nullptr, offset_,
                                        length_, mdsClient, fileInfo, nullptr);

    // 仅在拆分成功且存在整段候选项时创建定时任务。
    if (ret == 0 && !discardSegments_.empty()) {
        // 按去重后的段索引逐个安排回收。
        for (auto index : discardSegments_) {
            // 将配置的毫秒延迟换算为本次定时任务的绝对触发时间。
            timespec abstime =
                butil::milliseconds_from_now(discardOption_.taskDelayMs);
            // 保存当前段的调度结果，不改变外层的拆分结果。
            bool ret =
                // 向任务管理器交付段索引和元数据依赖，执行时还会复查位图。
                taskManager->ScheduleTask(index, mc_, mdsClient, abstime);
            std::ostringstream taskinfo;
            taskinfo << "filename = " << fileInfo->fullPathName
                     << ", segment index = " << index
                     << ", segment offset = " << index * GiB;
            // 单段任务安排失败只记录错误，仍会处理后续候选段。
            if (!ret) {
                LOG(ERROR) << "Schedule discard task failed, "
                           << taskinfo.str();
            } else {
                LOG(INFO) << "Schedule discard task, " << taskinfo.str();
            }
        }
    }

    // 即便拆分或任务安排失败，本次丢弃仍按成功返回。
    errcode_ = LIBCURVE_ERROR::OK;
    // 立即通知调用方，后台释放文件段另有完成时点。
    Done();
}

// 在指定块的快照版本内拆分读取，并通过快照闭包交付结果。
void IOTracker::ReadSnapChunk(const ChunkIDInfo &cinfo,
    uint64_t seq, uint64_t offset, uint64_t len,
    char *buf, SnapCloneClosure* scc) {
    // 记住接收快照读取结果的闭包。
    scc_    = scc;
    // 保留合并后要写入的原始内存地址。
    data_   = buf;
    // 这里的字节偏移相对目标块起点。
    offset_ = offset;
    // 整笔快照读取的字节数用于最终长度检查。
    length_ = len;
    // 指示调度器按指定快照版本读取。
    type_   = OpType::READ_SNAP;

    // 在拆分和提交成功前先按失败处理。
    int ret = -1;
    // 本段只执行一次，拆分与调度共用末尾的失败出口。
    do {
        // 在已有块标识范围内按大小上限切分，并给各片传递快照版本。
        ret = Splitor::SingleChunkIO2ChunkRequests(
            this, mc_, &reqlist_, cinfo, nullptr, offset_, length_, seq);
        // 拆分成功后才能为快照数据建立有序结果槽。
        if (ret == 0) {
            // 按快照分片总数预先分配结果空间。
            PrepareReadIOBuffers(reqlist_.size());
            // 为块内连续分片准备从零开始的下标。
            uint32_t subIoIndex = 0;
            // 在调度之前登记需要收齐的快照读请求数。
            reqcount_.store(reqlist_.size(), std::memory_order_release);

            // 按块内读取顺序遍历已生成的快照分片。
            for (auto& req : reqlist_) {
                // 固定结果下标，使乱序返回的数据仍按块内位置合并。
                req->subIoIndex_ = subIoIndex++;
            }

            // 将各片交给调度器发送快照读取请求。
            ret = scheduler_->ScheduleRequest(reqlist_);
        }
    } while (false);

    // 切分或调度失败时不再等待分片正常返回。
    if (ret == -1) {
        LOG(ERROR) << "split or schedule failed, return and recycle resource!";
        // 将启动失败通过快照完成路径交回调用方。
        ReturnOnFail();
    }
}

// 针对指定块发出一次删除快照或修正版本的请求。
void IOTracker::DeleteSnapChunkOrCorrectSn(const ChunkIDInfo &cinfo,
    uint64_t correctedSeq) {
    // 选择调度器的快照删除分支。
    type_ = OpType::DELETE_SNAP;

    // 预设失败，使分配请求失败也能到达统一出口。
    int ret = -1;
    // 用单次执行块汇合请求创建和调度的失败路径。
    do {
        // 同时创建请求上下文及其完成闭包。
        RequestContext* newreqNode = RequestContext::NewInitedRequestContext();
        // 上下文或闭包分配失败时没有可提交的请求。
        if (newreqNode == nullptr) {
            // 保留失败状态，跳到末尾通知同步等待者。
            break;
        }

        // 把目标修正版本随删除请求传给下层。
        newreqNode->correctedSeq_ = correctedSeq;
        // 绑定块标识、操作类型和接收完成通知的跟踪器。
        FillCommonFields(cinfo, newreqNode);

        // 将该请求纳入本次操作的统一回收范围。
        reqlist_.push_back(newreqNode);
        // 登记唯一待完成的删除或修正请求。
        reqcount_.store(reqlist_.size(), std::memory_order_release);

        // 把请求交给调度器，实际结果由完成闭包报告。
        ret = scheduler_->ScheduleRequest(reqlist_);
    } while (false);

    // 创建或提交失败时同步调用仍需要收到完成通知。
    if (ret == -1) {
        LOG(ERROR) << "DeleteSnapChunkOrCorrectSn request schedule failed,"
                   << "return and recycle resource!";
        // 按通用失败码结束等待并回收已建请求。
        ReturnOnFail();
    }
}

// 发起单块版本查询，由下层成功回调填写调用方的输出对象。
void IOTracker::GetChunkInfo(const ChunkIDInfo &cinfo,
    ChunkInfoDetail *chunkInfo) {
    // 让调度器选择查询块信息的请求。
    type_ = OpType::GET_CHUNK_INFO;

    // 没有成功提交查询时沿用失败状态。
    int ret = -1;
    // 把分配失败和调度失败汇合到同一处收尾。
    do {
        // 为版本查询创建带完成闭包的请求。
        RequestContext* newreqNode = RequestContext::NewInitedRequestContext();
        // 没有取得完整的上下文时不能绑定输出参数。
        if (newreqNode == nullptr) {
            // 跳过查询提交，保留失败结果。
            break;
        }

        // 把输出对象交给查询回调，成功时向其中追加块版本号。
        newreqNode->chunkinfodetail_ = chunkInfo;
        // 为查询补齐目标块和完成通知的归属。
        FillCommonFields(cinfo, newreqNode);

        // 由跟踪器保管查询请求直至结果交付前。
        reqlist_.push_back(newreqNode);
        // 只需等待本次块信息查询的一个完成信号。
        reqcount_.store(reqlist_.size(), std::memory_order_release);

        // 交给调度器向目标块查询版本信息。
        ret = scheduler_->ScheduleRequest(reqlist_);
    } while (false);

    // 未能创建或提交查询时不能等待服务端回调。
    if (ret == -1) {
        LOG(ERROR) << "GetChunkInfo request schedule failed,"
                   << " return and recycle resource!";
        // 向等待者报告失败，输出对象没有本次查询的成功保证。
        ReturnOnFail();
    }
}

// 提交携带源位置和版本信息的延迟克隆块创建请求。
void IOTracker::CreateCloneChunk(const std::string& location,
                                 const ChunkIDInfo& cinfo, uint64_t sn,
                                 uint64_t correntSn, uint64_t chunkSize,
                                 SnapCloneClosure* scc) {
    // 选择创建克隆块的调度路径。
    type_ = OpType::CREATE_CLONE;
    // 保留接收克隆创建结果的异步闭包。
    scc_ = scc;

    // 请求尚未成功入队时默认按失败收尾。
    int ret = -1;
    // 单次尝试构造并提交请求，失败统一在块外通知。
    do {
        // 为克隆创建分配请求上下文和完成闭包。
        RequestContext* newreqNode = RequestContext::NewInitedRequestContext();
        // 分配失败时无法继续填充克隆参数。
        if (newreqNode == nullptr) {
            // 退出构造过程，交给末尾的失败分支。
            break;
        }

        // 设置目标克隆块的序列号。
        newreqNode->seq_         = sn;
        // 向创建请求传入目标块的完整字节大小。
        newreqNode->chunksize_   = chunkSize;
        // 保存后续读取或恢复数据所需的源位置。
        newreqNode->location_    = location;
        // 单独携带需要设置的修正版本号。
        newreqNode->correctedSeq_  = correntSn;
        // 把克隆操作与目标块、当前跟踪器关联。
        FillCommonFields(cinfo, newreqNode);

        // 将创建请求交由跟踪器统一管理生命周期。
        reqlist_.push_back(newreqNode);
        // 登记唯一需要等待的克隆创建结果。
        reqcount_.store(reqlist_.size(), std::memory_order_release);

        // 交给调度器发出克隆创建请求。
        ret = scheduler_->ScheduleRequest(reqlist_);
    } while (false);

    // 分配或提交失败时直接走异步失败通知。
    if (ret == -1) {
        LOG(ERROR) << "CreateCloneChunk request schedule failed,"
                   << "return and recycle resource!";
        // 回收已登记请求并通过克隆闭包报告失败。
        ReturnOnFail();
    }
}

// 请求恢复指定块内的字节区间，结果通过克隆闭包交付。
void IOTracker::RecoverChunk(const ChunkIDInfo& cinfo, uint64_t offset,
                             uint64_t len, SnapCloneClosure* scc) {
    // 选择实际恢复块数据的调度路径。
    type_ = OpType::RECOVER_CHUNK;
    // 保存接收恢复结果的上层闭包。
    scc_ = scc;

    // 分配或提交未完成时保留默认失败值。
    int ret = -1;
    // 在一次构造尝试后统一判断是否需要失败收尾。
    do {
        // 创建包含完成闭包的恢复请求。
        RequestContext* newreqNode = RequestContext::NewInitedRequestContext();
        // 上下文创建失败时无法提交恢复区间。
        if (newreqNode == nullptr) {
            // 退出请求构造，让末尾分支通知调用方。
            break;
        }

        // 恢复字节数只写入子请求，跟踪器的成功返回长度仍为零。
        newreqNode->rawlength_   = len;
        // 向下层传递相对目标块起点的字节偏移。
        newreqNode->offset_      = offset;
        // 补齐恢复目标、操作类型和完成回调归属。
        FillCommonFields(cinfo, newreqNode);

        // 登记恢复请求，供收尾阶段释放。
        reqlist_.push_back(newreqNode);
        // 等待这一个恢复请求报告最终状态。
        reqcount_.store(reqlist_.size(), std::memory_order_release);

        // 提交指定块内区间的恢复操作。
        ret = scheduler_->ScheduleRequest(reqlist_);
    } while (false);

    // 创建或调度失败时没有正常的恢复结果可等。
    if (ret == -1) {
        LOG(ERROR) << "RecoverChunk request schedule failed,"
                   << " return and recycle resource!";
        // 通过已保存的闭包向上报告恢复启动失败。
        ReturnOnFail();
    }
}

// 为直接创建的单块请求补齐拆分器通常负责的公共信息。
void IOTracker::FillCommonFields(ChunkIDInfo idinfo, RequestContext* req) {
    // 调度器据此选择具体的块操作。
    req->optype_      = type_;
    // 携带目标块及其所属逻辑池和复制组标识。
    req->idinfo_      = idinfo;
    // 让请求闭包在最终完成时回到当前跟踪器。
    req->done_->SetIOTracker(this);
}

// 接收一个子请求的最终结果，并由最后返回的请求结束整笔操作。
void IOTracker::HandleResponse(RequestContext* reqctx) {
    // 从完成闭包读取该分片最终报告的状态。
    int errorcode = reqctx->done_->GetErrorCode();
    // 只有非零状态才改写整笔错误，成功分片不会清除已有失败。
    if (errorcode != 0) {
        // 将下层状态转为客户端错误，多个失败共用同一输出字段。
        ChunkServerErr2LibcurveErr(static_cast<CHUNK_OP_STATUS>(errorcode),
                                   &errcode_);
    }

    // copy read data
    // 普通读和快照读都要在减少计数前交出本片数据。
    if (OpType::READ == type_ || OpType::READ_SNAP == type_) {
        // 按拆分下标存放结果，整笔失败时不会进入成功拼接路径。
        SetReadData(reqctx->subIoIndex_, reqctx->readData_);
    }

    // 原子递减并检查旧值，只有从一减到零的回调负责汇总。
    if (1 == reqcount_.fetch_sub(1, std::memory_order_acq_rel)) {
        // 此时其余分片已完成计数递减前的结果登记。
        Done();
    }
}

// 文件管理器初始化时设置所有跟踪器共享的丢弃参数。
void IOTracker::InitDiscardOption(const DiscardOption& opt) {
    // 复制配置，后续按其中的毫秒延迟创建定时任务。
    discardOption_ = opt;
}

// 供同步管理器取得本次操作的最终返回码。
int IOTracker::Wait() {
    // 等待完成标志，若结果已经发布则直接取回。
    return iocv_.Wait();
}

// 统一完成正常回调、启动失败和本地丢弃操作。
void IOTracker::Done() {
    // 只有普通文件读写会在拆分时保留段读锁。
    if (type_ == OpType::READ || type_ == OpType::WRITE) {
        // 先归还各段读锁，让后台回收能够重新检查这些段。
        ReleaseAllSegmentLocks();
    }

    // 当前没有子请求错误时，先计入成功统计再校验读结果。
    if (errcode_ == LIBCURVE_ERROR::OK) {
        // 用当前微秒时间减去跟踪器构造时间得到整笔耗时。
        uint64_t duration = TimeUtility::GetTimeofDayUs() - opStartTimePoint_;
        // 按操作类型记录整笔请求的延迟。
        MetricHelper::UserLatencyRecord(fileMetric_, duration, type_);
        // 按整笔长度统计用户请求，避免把分片当作独立用户操作。
        MetricHelper::IncremUserQPSCount(fileMetric_, length_, type_);

        // copy read data to user buffer
        // 只有普通读和快照读需要汇集并交付分片数据。
        if (OpType::READ == type_ || OpType::READ_SNAP == type_) {
            // 先构造临时缓冲区承接完整的读取结果。
            butil::IOBuf readData;
            // 按预先分配的下标遍历，忽略实际回调顺序。
            for (const auto& buf : readDatas_) {
                // 把当前分片追加到先前分片之后。
                readData.append(buf);
            }

            // 按调用方提供的目标类型选择复制或缓冲区赋值。
            switch (userDataType_) {
                // 原始内存目标需要实际复制聚合数据。
                case UserDataType::RawBuffer: {
                    // 按聚合后的实际大小复制，记录真正写入目标的字节数。
                    size_t nc = readData.copy_to(data_, readData.size());
                    // 把实际复制量与最初请求的总长度比较。
                    if (nc != length_) {
                        // 长度不符时将本次读取改报失败，已复制的数据仍在目标中。
                        errcode_ = LIBCURVE_ERROR::FAILED;
                    }
                    break;
                }
                // 分段缓冲区目标可以直接接收合并后的数据引用。
                case UserDataType::IOBuffer: {
                    // 按入口声明的缓冲区类型还原用户对象指针。
                    butil::IOBuf* userData =
                        reinterpret_cast<butil::IOBuf*>(data_);
                    // 用本次读到的数据替换目标缓冲区原有内容。
                    *userData = readData;
                    // 赋值后核对用户缓冲区的总字节数。
                    if (userData->size() != length_) {
                        // 即使各分片都报告成功，聚合长度不符仍返回失败。
                        errcode_ = LIBCURVE_ERROR::FAILED;
                    }
                    break;
                }
            }

            if (errcode_ != LIBCURVE_ERROR::OK) {
                LOG(ERROR) << "IO Error, copy data to read buffer failed, "
                           << ", filename: " << fileMetric_->filename
                           << ", offset: " << offset_
                           << ", length: " << length_;
            }
        }
    // 进入收尾前已经失败的操作跳过读数据交付。
    } else {
        // 按用户操作记录一次失败，而非逐个统计失败分片。
        MetricHelper::IncremUserEPSCount(fileMetric_, type_);
        if (type_ == OpType::READ || type_ == OpType::WRITE) {
            if (LIBCURVE_ERROR::EPOCH_TOO_OLD == errcode_) {
                LOG(WARNING) << "file [" << fileMetric_->filename << "]"
                        << ", epoch too old, OpType = " << OpTypeToString(type_)
                        << ", offset = " << offset_
                        << ", length = " << length_;
            } else {
                LOG(ERROR) << "file [" << fileMetric_->filename << "]"
                        << ", IO Error, OpType = " << OpTypeToString(type_)
                        << ", offset = " << offset_
                        << ", length = " << length_;
            }
        } else {
            // 克隆块已存在时只省略错误日志，仍保留原错误码交给上层。
            if (OpType::CREATE_CLONE == type_ &&
                LIBCURVE_ERROR::EXISTS == errcode_) {
                // if CreateCloneChunk return Exists
                // no error should be reported
            } else {
                LOG(ERROR) << "IO Error, OpType = " << OpTypeToString(type_);
            }
        }
    }

    // 先释放子请求和各自的完成闭包，再向调用方发布结果。
    DestoryRequestList();

    // scc_和aioctx都为空的时候肯定是个同步调用
    // 没有快照闭包也没有异步上下文时由同步等待者消费结果。
    if (scc_ == nullptr && aioctx_ == nullptr) {
        // 在条件变量内保存返回码和完成标志并唤醒等待者。
        iocv_.Complete(ToReturnCode());
        // 同步跟踪器由调用方管理，不能再走异步删除路径。
        return;
    }

    // 异步函数调用，在此处发起回调
    // 文件异步操作使用原上下文交付结果。
    if (aioctx_ != nullptr) {
        // 先写入最终字节数或负错误码，供用户回调直接读取。
        aioctx_->ret = ToReturnCode();
        // 调用用户回调时该笔操作的子请求已释放。
        aioctx_->cb(aioctx_);
    // 没有文件异步上下文时使用先前登记的快照克隆闭包。
    } else {
        // 将相同的返回码规则应用到快照和克隆操作。
        scc_->SetRetCode(ToReturnCode());
        // 执行上层闭包，交付本次块操作的最终结果。
        scc_->Run();
    }

    // 回收当前io tracker
    // 回调返回后交还管理器删除当前对象，文件管理器还会减少在途计数。
    iomanager_->HandleAsyncIOResponse(this);
}

// 销毁本次操作已登记的请求对象及其配套闭包。
void IOTracker::DestoryRequestList() {
    // 逐个释放列表中的请求，包括拆分失败前已加入的部分。
    for (auto iter : reqlist_) {
        // 先删除请求持有的完成闭包并清空其指针。
        iter->UnInit();
        // 再销毁上下文，释放该分片持有的缓冲区引用。
        delete iter;
    }
}

// 在请求无法正常发起时直接触发整笔操作的收尾。
void IOTracker::ReturnOnFail() {
    // 将启动阶段的失败统一归为客户端通用错误。
    errcode_ = LIBCURVE_ERROR::FAILED;
    // 复用正常完成路径释放资源并通知调用方，不等待计数归零。
    Done();
}

// 把块服务状态映射成上层能够识别的客户端错误。
void IOTracker::ChunkServerErr2LibcurveErr(CHUNK_OP_STATUS errcode,
    LIBCURVE_ERROR* errout) {
    // 按服务端状态分类，未列出的状态统一落入通用失败。
    switch (errcode) {
        // 成功状态对应客户端成功，正常汇总时零状态会跳过转换。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_SUCCESS:
            *errout = LIBCURVE_ERROR::OK;
            break;
        // chunk或者copyset对于用户来说是透明的，所以直接返回错误
        // 目标块缺失和复制组缺失向上提供相同的不存在语义。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_CHUNK_NOTEXIST:
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_COPYSET_NOTEXIST:
            // 调用方收到资源不存在错误，无需区分缺失层级。
            *errout = LIBCURVE_ERROR::NOTEXIST;
            break;
        // 保留数据校验失败的语义，供上层识别完整性错误。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_CRC_FAIL:
            // 将块校验失败映射为客户端校验错误。
            *errout = LIBCURVE_ERROR::CRC_ERROR;
            break;
        // 服务端拒绝请求参数时保留无效请求这一分类。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_INVALID_REQUEST:
            // 向调用方返回请求无效，区别于设备故障。
            *errout = LIBCURVE_ERROR::INVALID_REQUEST;
            break;
        // 底层磁盘故障有独立的客户端错误类型。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_DISK_FAIL:
            // 保留磁盘失败状态供整笔操作返回。
            *errout = LIBCURVE_ERROR::DISK_FAIL;
            break;
        // 服务端报告空间不足时单独分类。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_NOSPACE:
            // 把容量耗尽传递为客户端空间不足错误。
            *errout = LIBCURVE_ERROR::NO_SPACE;
            break;
        // 创建目标块时可能发现该块已经存在。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_CHUNK_EXIST:
            // 保留已存在状态，克隆创建的收尾逻辑只会抑制相应日志。
            *errout = LIBCURVE_ERROR::EXISTS;
            break;
        // 服务端判定请求携带的文件版本过旧。
        case CHUNK_OP_STATUS::CHUNK_OP_STATUS_EPOCH_TOO_OLD:
            // 保留版本过旧的错误类型，此处不刷新版本或重发请求。
            *errout = LIBCURVE_ERROR::EPOCH_TOO_OLD;
            break;
        // 没有专门映射的状态无法进一步区分失败原因。
        default:
            // 以通用失败结束转换，避免未知状态被当作成功。
            *errout = LIBCURVE_ERROR::FAILED;
            break;
    }
}

}   // namespace client
}   // namespace curve
