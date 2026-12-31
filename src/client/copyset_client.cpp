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
 * Created Date: 18-9-25
 * Author: wudemiao
 */

#include "src/client/copyset_client.h"

#include <glog/logging.h>
#include <unistd.h>
#include <memory>
#include <utility>

#include "src/client/request_sender.h"
#include "src/client/metacache.h"
#include "src/client/client_config.h"
#include "src/client/request_scheduler.h"
#include "src/client/request_closure.h"

namespace curve {
namespace client {

// 调度器初始化时为本文件建立副本路由和发送器复用所需的状态。
int CopysetClient::Init(MetaCache *metaCache,
    const IOSenderOption& ioSenderOpt, RequestScheduler* scheduler,
    FileMetric* fileMetric) {
    // 查主依赖元数据缓存，会话失效后重新排队还必须有调度器。
    if (nullptr == metaCache || scheduler == nullptr) {
        LOG(ERROR) << "metacache or scheduler is null!";
        // 缺少任一依赖就让上层调度器初始化失败。
        return -1;
    }

    // 借用文件的元数据缓存，后续查主和响应纠偏使用同一份路由。
    metaCache_ = metaCache;
    // 保存所属调度器，便于重试时交回原请求上下文。
    scheduler_ = scheduler;
    // 透传可为空的文件指标，供查主过程记录统计。
    fileMetric_ = fileMetric;
    // 为当前客户端单独创建按节点复用发送器的管理器。
    senderManager_ = new(std::nothrow) RequestSenderManager();
    // 采用不抛异常的分配方式，需检查是否拿到管理器。
    if (nullptr == senderManager_) {
        // 没有发送器池就无法下发请求，向调度器报告失败。
        return -1;
    }
    // 复制发送配置，后续查主重试和新建发送器都使用这份参数。
    iosenderopt_ = ioSenderOpt;

    LOG(INFO) << "CopysetClient init success, conf info: "
                 "chunkserverOPRetryIntervalUS = "
              << iosenderopt_.failRequestOpt.chunkserverOPRetryIntervalUS
              << ", chunkserverOPMaxRetry = "
              << iosenderopt_.failRequestOpt.chunkserverOPMaxRetry
              << ", chunkserverMaxRPCTimeoutMS = "
              << iosenderopt_.failRequestOpt.chunkserverMaxRPCTimeoutMS;
    // 依赖已就绪，具体节点的连接留到首次发送时创建。
    return 0;
}
// 为一次发送尝试取得目标主副本的节点编号和网络地址。
bool CopysetClient::FetchLeader(LogicPoolID lpid, CopysetID cpid,
    ChunkServerID* leaderid, butil::EndPoint* leaderaddr) {
    // 1. 先去当前metacache中拉取leader信息
    // 先允许复用缓存，若缓存标记主副本可能变化，内部仍会刷新。
    if (0 == metaCache_->GetLeader(lpid, cpid, leaderid,
        leaderaddr, false, fileMetric_)) {
        // 两个输出参数已有可用路由，无需再强制查询。
        return true;
    }

    // 2. 如果metacache中leader信息拉取失败，就发送RPC请求获取新leader信息
    // 首次取主失败后要求缓存主动刷新，仍需已有复制组成员信息。
    if (-1 == metaCache_->GetLeader(lpid, cpid, leaderid,
        leaderaddr, true, fileMetric_)) {
        LOG(WARNING) << "Get leader address form cache failed, but "
            << "also refresh leader address failed from mds."
            << "(<" << lpid << ", " << cpid << ">)";
        // 本轮没有可用目标，交给发送循环等待后重试。
        return false;
    }

    // 刷新查询已给出目标，允许按节点编号取得发送器。
    return true;
}

// 因为这里的CopysetClient::ReadChunk(会在两个逻辑里调用
// 1. 从request scheduler下发的新的请求
// 2. clientclosure再重试逻辑里调用copyset client重试
// 这两种状况都会调用该接口，因为对于重试的RPC有可能需要重新push到队列中
// 非重试的RPC如果重新push到队列中会导致死锁。
// 调度首发和读回调重发共用此入口，先检查当前会话能否继续读。
int CopysetClient::ReadChunk(const ChunkIDInfo& idinfo, uint64_t sn,
                             off_t offset, size_t length,
                             const RequestSourceInfo& sourceInfo,
                             google::protobuf::Closure* done) {
    // 调用者传入的是子请求回调，可由它找回读上下文和在途配额。
    RequestClosure* reqclosure = static_cast<RequestClosure*>(done);
    // 暂由守卫负责完成读请求，转交队列或发送流程时再解除。
    brpc::ClosureGuard doneGuard(done);

    // session过期情况下重试有两种场景：
    // 1. 正常重试过程，非文件关闭状态，这时候RPC直接重新push到scheduler队列头部
    //     重试调用是在brpc的线程里，所以这里不会卡住重试的RPC，这样
    //     不会阻塞brpc线程，因为brpc线程是所有文件公用的。避免影响其他文件
    //     因为session续约失败可能只是网络问题，等待续约成功之后IO其实还可以
    //     正常下发，所以不能直接向上返回失败，在底层hang住，等续约成功之后继续发送
    // 2. 在关闭文件过程中exitFlag_=true，重试rpc会直接向上通过closure返回给用户
    //     return调用之后doneguard会调用closure的run，会释放inflight rpc计数，
    //     然后closure向上返回给用户。
    // 会话失效时先停止本次读下发，不消耗查主尝试次数。
    if (sessionNotValid_ == true) {
        // 文件正在退出时无需再等续约，直接结束这笔读。
        if (exitFlag_) {
            LOG(WARNING) << " return directly for session not valid at exit!"
                        << ", copyset id = " << idinfo.cpid_
                        << ", logical pool id = " << idinfo.lpid_
                        << ", chunk id = " << idinfo.cid_
                        << ", offset = " << offset
                        << ", len = " << length;
            // 保留守卫并沿用已有错误码，返回时由回调归还配额并通知聚合层。
            return 0;
        } else {
            // session过期之后需要重新push到队列
            LOG(WARNING) << "session not valid, read rpc ReSchedule!";
            // 读请求还要继续使用，解除守卫以免本次返回提前触发完成。
            doneGuard.release();
            // 归还当前读占用的在途配额，重新调度时再申请。
            reqclosure->ReleaseInflightRPCToken();
            // 将原读上下文交回调度器队首，调度器停止时可能返回失败，此处未检查。
            scheduler_->ReSchedule(reqclosure->GetReqCtx());
            // 结束本次读入口调用，重新排队本身不会交付读数据。
            return 0;
        }
    }

    // 把读取参数留给本次路由选出的发送器，任务在发送循环内直接调用。
    auto task = [&](Closure* done, std::shared_ptr<RequestSender> senderPtr) {
        // 为这一轮读建立响应回调，成功时把响应附件放回原请求。
        ReadChunkClosure *readDone = new ReadChunkClosure(this, done);
        // 按块内字节偏移和长度读取，并把版本参数及克隆源交给发送器。
        senderPtr->ReadChunk(idinfo, sn, offset,
                             length, sourceInfo, readDone);
    };

    // 把最终完成责任移交公共发送流程，避免外层守卫重复执行读回调。
    return DoRPCTask(idinfo, task, doneGuard.release());
}

// 从调度器或写重试回调接收一个块内写区间及其文件版本信息。
int CopysetClient::WriteChunk(const ChunkIDInfo& idinfo,
                              uint64_t fileId,
                              uint64_t epoch,
                              uint64_t sn,
                              const butil::IOBuf& data,
                              off_t offset, size_t length,
                              const RequestSourceInfo& sourceInfo,
                              google::protobuf::Closure* done) {
    // 这个局部指针未参与选路，实际发送器由下方任务的同名参数传入。
    std::shared_ptr<RequestSender> senderPtr = nullptr;
    // 本地地址变量未被使用，主副本地址在公共发送循环中解析。
    butil::EndPoint leaderAddr;

    // 从上层回调取回持有写数据及重试状态的子请求。
    RequestClosure* reqclosure = static_cast<RequestClosure*>(done);

    // 先托管写完成通知，确保失效会话下的退出分支也能收尾。
    brpc::ClosureGuard doneGuard(done);

    // session过期情况下重试有两种场景：
    // 1. 正常重试过程，非文件关闭状态，这时候RPC直接重新push到scheduler队列头部
    //     重试调用是在brpc的线程里，所以这里不会卡住重试的RPC，这样
    //     不会阻塞brpc线程，因为brpc线程是所有文件公用的。避免影响其他文件
    //     因为session续约失败可能只是网络问题，等待续约成功之后IO其实还可以
    //     正常下发，所以不能直接向上返回失败，在底层hang住，等续约成功之后继续发送
    // 2. 在关闭文件过程中exitFlag_=true，重试rpc会直接向上通过closure返回给用户
    //     return调用之后doneguard会调用closure的run，会释放inflight rpc计数，
    //     然后closure向上返回给用户。
    // 会话无效时暂不向主副本写入，先区分退出和等待续约。
    if (sessionNotValid_ == true) {
        // 关闭期间无法继续等待会话恢复时，结束当前写请求。
        if (exitFlag_) {
            LOG(WARNING) << " return directly for session not valid at exit!"
                        << ", copyset id = " << idinfo.cpid_
                        << ", logical pool id = " << idinfo.lpid_
                        << ", chunk id = " << idinfo.cid_
                        << ", offset = " << offset
                        << ", len = " << length;
            // 未解除的守卫会执行原回调，返回零不能据此判定写入成功。
            return 0;
        } else {
            LOG(WARNING) << "session not valid, write rpc ReSchedule!";
            // 保留原写回调供下一次调度使用，当前调用不通知聚合层。
            doneGuard.release();
            // 写请求暂停期间归还在途配额，避免重调度时再次占用同一份额度。
            reqclosure->ReleaseInflightRPCToken();
            // 将带有原写缓冲的上下文交回队首，此处未处理调度器停止时的失败返回。
            scheduler_->ReSchedule(reqclosure->GetReqCtx());
            // 本次没有发送写数据，后续进度依赖调度器重新取出请求。
            return 0;
        }
    }

    // 取得目标发送器后才用当前写参数构造这一次 RPC。
    auto task = [&](Closure* done, std::shared_ptr<RequestSender> senderPtr) {
        // 每次发送使用新的写响应回调，重试时仍沿用同一个子请求回调。
        WriteChunkClosure* writeDone = new WriteChunkClosure(this, done);
        // 传递文件标识、代次、序列号和块内字节范围，发送器把写数据附到请求上。
        senderPtr->WriteChunk(idinfo, fileId, epoch, sn,
                              data, offset, length, sourceInfo,
                              writeDone);
    };

    // 交出写回调，由公共流程负责发送前失败，发出后由写响应回调接管。
    return DoRPCTask(idinfo, task, doneGuard.release());
}

// 按指定快照序列号读取块内数据，直接进入公共路由流程。
int CopysetClient::ReadChunkSnapshot(const ChunkIDInfo& idinfo,
    uint64_t sn, off_t offset, size_t length, Closure *done) {

    // 选出主副本后再组合本次快照读取的参数。
    auto task = [&](Closure* done, std::shared_ptr<RequestSender> senderPtr) {
        // 快照读成功时由专用回调把响应附件保存到原请求。
        ReadChunkSnapClosure *readDone = new ReadChunkSnapClosure(this, done);
        // 将快照版本及块内字节偏移、长度交给目标节点读取。
        senderPtr->ReadChunkSnapshot(idinfo, sn, offset, length, readDone);
    };

    // 复用子请求的尝试次数和完成回调，查主失败也受同一上限约束。
    return DoRPCTask(idinfo, task, done);
}

// 向目标复制组提交删除快照或修正块版本的合并操作。
int CopysetClient::DeleteChunkSnapshotOrCorrectSn(const ChunkIDInfo& idinfo,
    uint64_t correctedSn, Closure *done) {

    // 待路由确定后再向选中的主副本提交版本修正参数。
    auto task = [&](Closure* done, std::shared_ptr<RequestSender> senderPtr) {
        // 绑定原子请求回调，重发时可重新取出待修正的序列号。
        DeleteChunkSnapClosure *deleteDone = new DeleteChunkSnapClosure(
                                             this, done);
        // 将修正序列号传给发送器，由服务端根据快照状态执行对应操作。
        senderPtr->DeleteChunkSnapshotOrCorrectSn(idinfo,
                                              correctedSn, deleteDone);
    };

    // 由公共发送流程接管删除或修正操作的完成通知。
    return DoRPCTask(idinfo, task, done);
}

// 查询指定块的版本信息，结果通过子请求上下文返回。
int CopysetClient::GetChunkInfo(const ChunkIDInfo& idinfo, Closure *done) {
    // 先定位块所属复制组的主副本，再发起版本查询。
    auto task = [&](Closure* done, std::shared_ptr<RequestSender> senderPtr) {
        // 查询成功后专用回调会把响应中的序列号逐项追加到结果列表。
        GetChunkInfoClosure *chunkInfoDone = new GetChunkInfoClosure(this, done);   // NOLINT
        // 发送器用逻辑池、复制组和块编号构造查询请求。
        senderPtr->GetChunkInfo(idinfo, chunkInfoDone);
    };

    // 查询沿用公共路由重试逻辑，返回值不携带版本列表。
    return DoRPCTask(idinfo, task, done);
}

// 向目标主副本提交延迟克隆所需的源位置、版本和块大小。
int CopysetClient::CreateCloneChunk(const ChunkIDInfo& idinfo,
                                      const std::string& location, uint64_t sn,
                                      uint64_t correntSn, uint64_t chunkSize,
                                      Closure* done) {
    // 路由成功后再把克隆参数绑定到具体发送器。
    auto task = [&](Closure* done, std::shared_ptr<RequestSender> senderPtr) {
        // 为本次创建绑定响应回调，失败重发可从原上下文恢复克隆参数。
        CreateCloneChunkClosure* createCloneDone =
            new CreateCloneChunkClosure(this, done);
        // 发送器要求先传修正序列号再传块序列号，末项为块大小的字节数。
        senderPtr->CreateCloneChunk(idinfo, createCloneDone, location,
                                    correntSn, sn, chunkSize);
    };

    // 克隆创建的最终结果由回调报告，公共流程只负责找到发送目标并调用任务。
    return DoRPCTask(idinfo, task, done);
}

// 请求主副本恢复克隆块内指定的字节区间。
int CopysetClient::RecoverChunk(const ChunkIDInfo& idinfo,
                                 uint64_t offset,
                                uint64_t len, Closure* done) {
    // 保留恢复范围，等发送循环选出目标节点后再下发。
    auto task = [&](Closure* done, std::shared_ptr<RequestSender> senderPtr) {
        // 恢复回调持有原完成通知，重发时从上下文重新取得恢复范围。
        RecoverChunkClosure* recoverChunkDone =
            new RecoverChunkClosure(this, done);
        // 把块内起始偏移和恢复字节数传给目标节点。
        senderPtr->RecoverChunk(idinfo, recoverChunkDone, offset,
                                len);
    };

    // 将恢复操作交给统一的查主、取发送器和失败收尾流程。
    return DoRPCTask(idinfo, task, done);
}

// 所有块操作在此共用一次尝试计数，选到发送器后只调用一次任务。
int CopysetClient::DoRPCTask(const ChunkIDInfo& idinfo,
    std::function<void(Closure* done,
    std::shared_ptr<RequestSender> senderptr)> task, Closure *done) {
    // 从原子请求回调读取跨多轮发送保留的尝试次数。
    RequestClosure* reqclosure = static_cast<RequestClosure*>(done);

    // 主副本节点编号用作发送器池的查找键。
    ChunkServerID leaderId;
    // 主副本网络地址供首次创建该节点的发送器使用。
    butil::EndPoint leaderAddr;
    // 发送前由守卫托管原回调，预算耗尽且未交出任务时自动完成。
    brpc::ClosureGuard doneGuard(done);

    // 仅在累计次数低于配置上限时继续，首发和回调重发共享这一额度。
    while (reqclosure->GetRetriedTimes() <
        iosenderopt_.failRequestOpt.chunkserverOPMaxRetry) {
        // 先记一次尝试，因此即使没查到主副本也会消耗额度。
        reqclosure->IncremRetriedTimes();
        // 每轮按逻辑池和复制组重新选主，避免一直沿用旧节点。
        if (false == FetchLeader(idinfo.lpid_, idinfo.cpid_,
            &leaderId, &leaderAddr)) {
            // 查主失败后按配置的微秒间隔让出执行时间。
            bthread_usleep(
            iosenderopt_.failRequestOpt.chunkserverOPRetryIntervalUS);
            // 回到循环入口复查剩余次数，本轮不会创建发送器。
            continue;
        }

        // 按主副本编号复用发送器，未命中时使用地址和发送配置初始化连接。
        auto senderPtr = senderManager_->GetOrCreateSender(leaderId,
                                        leaderAddr, iosenderopt_);
        // 只有取得可用发送器，才能把原回调交给具体块操作。
        if (nullptr != senderPtr) {
            // 解除守卫并立即调用任务，后续响应和重发由操作专用回调负责。
            task(doneGuard.release(), senderPtr);
            // 本轮已交给发送器，退出本地循环以免并行重复下发。
            break;
        // 发送器初始化失败时仍由当前守卫持有完成通知。
        } else {
            LOG(WARNING) << "create or reset sender failed, "
                << ", leaderId = " << leaderId;
            // 暂时无法建立发送通道，按微秒间隔等待后再尝试。
            bthread_usleep(
            iosenderopt_.failRequestOpt.chunkserverOPRetryIntervalUS);
            // 下一轮重新查主，目标节点可能已发生变化。
            continue;
        }
    }

    // 无论已下发还是耗尽额度都返回零，未交出的回调由守卫按已有错误码完成。
    return 0;
}
}   // namespace client
}   // namespace curve
