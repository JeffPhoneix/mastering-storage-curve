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
 * File Created: Monday, 17th September 2018 4:20:58 pm
 * Author: tongguangxun
 */

#include "src/client/splitor.h"

#include <glog/logging.h>

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "src/client/file_instance.h"
#include "src/client/mds_client.h"
#include "src/client/metacache_struct.h"
#include "src/client/request_closure.h"
#include "src/common/location_operator.h"

namespace curve {
namespace client {

// 文件和单块客户端共用这一份拆分配置，后续初始化会覆盖先前的值。
IOSplitOption Splitor::iosplitopt_;

// 由两类 IO 管理器在初始化时设置单个子请求的大小上限。
void Splitor::Init(const IOSplitOption& ioSplitOpt) {
    // 复制配置供后续拆分使用，无需保留调用者传入的配置对象。
    iosplitopt_ = ioSplitOpt;
    LOG(INFO) << "io splitor init success!";
}

// 把一次文件读写或丢弃按布局分解，返回值只表示拆分阶段的结果。
int Splitor::IO2ChunkRequests(IOTracker* iotracker, MetaCache* metaCache,
                              std::vector<RequestContext*>* targetlist,
                              butil::IOBuf* data, off_t offset, size_t length,
                              MDSClient* mdsclient, const FInfo_t* fileInfo,
                              const FileEpoch_t* fEpoch) {
    // 先检查请求容器、元数据服务、缓存、跟踪器和文件布局是否齐备。
    if (targetlist == nullptr || mdsclient == nullptr || metaCache == nullptr ||
        iotracker == nullptr || fileInfo == nullptr) {
        // 缺少拆分依赖时直接报错，尚未向目标列表追加请求。
        return -1;
    }

    // 只有写入需要从输入缓冲区切取数据，读和丢弃允许传空指针。
    if (iotracker->Optype() == OpType::WRITE && data == nullptr) {
        // 写入没有数据来源时停止，避免后续切片访问空缓冲区。
        return -1;
    }

    // 把配置的 KiB 换算成字节预估请求数，跨块或跨条带还可能产生更多分片。
    targetlist->reserve(length / (iosplitopt_.fileIOSplitMaxSizeKB * 1024) + 1);

    // 未配置条带、仅有一列或跟踪器禁用条带时，都按连续块布局寻址。
    if (((fileInfo->stripeUnit == 0) && (fileInfo->stripeCount == 0)) ||
        fileInfo->stripeCount == 1 || iotracker->IsStripeDisabled()) {
        // 以文件字节范围进入普通拆分，保留可选的文件写入代次。
        return SplitForNormal(iotracker, metaCache, targetlist, data, offset,
                              length, mdsclient, fileInfo, fEpoch);
    } else {
        // 多列条带布局需要先把逻辑文件位置换算为目标块及块内位置。
        return SplitForStripe(iotracker, metaCache, targetlist, data, offset,
                              length, mdsclient, fileInfo, fEpoch);
    }
}

// this offset is begin by chunk
// 对已定位到同一 Chunk 的字节范围继续限长，快照读也直接复用此入口。
int Splitor::SingleChunkIO2ChunkRequests(
    IOTracker* iotracker, MetaCache* metaCache,
    std::vector<RequestContext*>* targetlist, const ChunkIDInfo& idinfo,
    butil::IOBuf* data, off_t offset, uint64_t length, uint64_t seq) {
    // 单块拆分仍要求提供结果列表、缓存和本次 IO 的跟踪器。
    if (targetlist == nullptr || metaCache == nullptr || iotracker == nullptr) {
        // 缺少必要上下文时返回失败，不创建子请求。
        return -1;
    }

    // 直接调用单块入口时也要检查写入缓冲区，快照读无需提供数据。
    if (iotracker->Optype() == OpType::WRITE && data == nullptr) {
        // 没有可切取的写数据时拒绝生成写请求。
        return -1;
    }

    // 将单次请求上限从 KiB 换成字节，配置必须为正才能推进拆分。
    const auto maxSplitSizeBytes = 1024 * iosplitopt_.fileIOSplitMaxSizeKB;

    // 从本次块内范围的第一个数据字节开始累计已拆分长度。
    uint64_t dataOffset = 0;
    // 首个子请求沿用调用者给出的块内字节偏移。
    uint64_t currentOffset = offset;
    // 剩余长度只覆盖当前块内范围，不包含后续块的数据。
    uint64_t leftLength = length;
    // 每轮生成一个限长请求，剩余字节归零后结束。
    while (leftLength > 0) {
        // 取剩余长度和配置上限中的较小值，末片只覆盖实际余量。
        uint64_t requestLength = std::min(leftLength, maxSplitSizeBytes);

        // 为本片创建独立请求上下文并初始化完成回调。
        RequestContext* newreqNode = RequestContext::NewInitedRequestContext();
        // 分配对象或初始化回调失败时无法继续生成本片。
        if (newreqNode == nullptr) {
            // 保留先前已入表的请求，交由上层失败路径统一清理。
            return -1;
        }

        // 只有写请求需要在拆分阶段携带本片负载。
        if (iotracker->Optype() == OpType::WRITE) {
            // 从输入缓冲区头部移走本片数据，下一片自然从剩余前缀开始。
            auto nc = data->cutn(&(newreqNode->writeData_), requestLength);
            // 实际切出的字节不足时，当前负载无法覆盖计划写入的范围。
            if (nc != requestLength) {
                LOG(ERROR) << "IOBuf::cutn failed, expected: " << requestLength
                           << ", return: " << nc;
                // 短取后立即失败，当前节点尚未入表，此处也未恢复已切走的数据。
                return -1;
            }
        }

        // 让同一批分片使用调用者指定的文件序列号或快照版本。
        newreqNode->seq_         = seq;
        // 记录本片在目标 Chunk 内的起始字节位置。
        newreqNode->offset_      = currentOffset;
        // 保存本片实际请求的字节数，供发送及读结果处理使用。
        newreqNode->rawlength_   = requestLength;
        // 继承整笔 IO 的操作类型，调度器据此选择读、写或快照读。
        newreqNode->optype_      = iotracker->Optype();
        // 同一块的各片共用块标识、逻辑池、副本组和存在标记。
        newreqNode->idinfo_      = idinfo;
        // 把完成回调关联到原始跟踪器，使各片应答归入同一笔 IO。
        newreqNode->done_->SetIOTracker(iotracker);
        // 按拆分顺序登记请求，跟踪器稍后按此顺序编号并统计总数。
        targetlist->push_back(newreqNode);

        DVLOG(9) << "request split"
                 << ", off = " << currentOffset
                 << ", len = " << requestLength
                 << ", seqnum = " << seq
                 << ", chunkid = " << idinfo.cid_
                 << ", copysetid = " << idinfo.cpid_
                 << ", logicpoolid = " << idinfo.lpid_;

        // 扣除已登记的字节数，决定是否还要再生成一片。
        leftLength -= requestLength;
        // 累计本轮已分出的数据量，实际写缓冲区由前面的切取操作推进。
        dataOffset += requestLength;
        // 下一片从当前片末尾继续，保持块内范围连续。
        currentOffset += requestLength;
    }

    // 整个块内范围已转成请求列表，此时尚未交给调度器。
    return 0;
}

// 为一个块内范围协调段回收、元数据定位和子请求构造。
bool Splitor::AssignInternal(IOTracker* iotracker, MetaCache* metaCache,
                             std::vector<RequestContext*>* targetlist,
                             butil::IOBuf* data, off_t off, size_t len,
                             MDSClient* mdsclient, const FInfo_t* fileInfo,
                             const FileEpoch_t* fEpoch,
                             ChunkIndex chunkidx) {
    // 用块起点的字节位置除以段大小，同时求出所属段和块在段内的位置。
    lldiv_t res = std::div(
        static_cast<long long>(chunkidx) * fileInfo->chunksize,  // NOLINT
        static_cast<long long>(fileInfo->segmentsize));          // NOLINT

    // 商作为段索引，用于寻找共享的段锁和丢弃位图。
    SegmentIndex segmentIndex = res.quot;
    // 把块起点在段内的余数加上块内偏移，得到位图使用的段内字节位置。
    uint64_t startOffset = res.rem + off;

    // 从文件缓存取得该段对象，首次访问时由缓存创建。
    FileSegment* fileSegment = metaCache->GetFileSegment(segmentIndex);

    // 丢弃只更新段内回收标记，无需查找块副本或构造数据请求。
    if (iotracker->Optype() == OpType::DISCARD) {
        // 将段索引和段内字节范围交给位图逻辑，直接返回标记结果。
        return MarkDiscardBitmap(iotracker, fileSegment, segmentIndex,
                                 startOffset, len);
    }

    // 临时持有段读锁，阻止丢弃任务在定位和拆分期间独占该段并回收。
    FileSegmentReadLockGuard lk(fileSegment);

    // clear discard bitmap
    // 清除读写范围覆盖的丢弃标记，使延迟回收任务复查时能发现重新访问。
    fileSegment->ClearBitmap(startOffset, len);

    // 准备接收目标块的路由信息或表示未分配的空洞记录。
    ChunkIDInfo chunkIdInfo;
    // 按文件内块索引查询缓存，区分真实块、已知空洞和缺失记录。
    MetaCacheErrorType errCode =
        metaCache->GetChunkInfoByIndex(chunkidx, &chunkIdInfo);

    // 结合操作类型与打开方式判断当前缓存结果是否需要向 MDS 再确认。
    if (NeedGetOrAllocateSegment(errCode, iotracker->Optype(), chunkIdInfo,
                                 metaCache)) {
        // 普通读只查询已有段，走到这里的写入允许 MDS 分配缺失段。
        bool isAllocateSegment =
            iotracker->Optype() == OpType::READ ? false : true;
        // 以目标块起点的字节位置查询所属段，由 MDS 客户端对齐到段首。
        if (false == GetOrAllocateSegment(
                         isAllocateSegment,
                         static_cast<uint64_t>(chunkidx) * fileInfo->chunksize,
                         mdsclient, metaCache, fileInfo, fEpoch, chunkidx)) {
            // 段信息或副本组成员获取失败时终止本片，临时读锁随作用域释放。
            return false;
        }

        // 段查询会更新缓存，重新按原块索引取得真实映射或空洞标记。
        errCode = metaCache->GetChunkInfoByIndex(chunkidx, &chunkIdInfo);
    }

    // 缓存查询成功才构造请求，成功结果也可能表示该块尚未分配。
    if (errCode == MetaCacheErrorType::OK) {
        // 保存单块细分的返回状态，后续据此决定是否继续持有段锁。
        int ret = 0;

        // 先单独收集当前块生成的请求，便于逐个补齐文件级信息。
        std::vector<RequestContext*> templist;
        // 按最大请求长度细分当前块内范围，并传入文件当前序列号。
        ret = SingleChunkIO2ChunkRequests(iotracker, metaCache, &templist,
                                          chunkIdInfo, data, off, len,
                                          fileInfo->seqnum);

        // 遍历已成功生成的所有分片，即使后续某片创建失败也保留这些节点。
        for (auto& ctx : templist) {
            // 把所属文件标识写入每个子请求，供后续发送使用。
            ctx->fileId_ = fileInfo->id;
            // 调用方提供文件代次时，将其传给当前分片。
            if (fEpoch != nullptr) {
                // 沿用本次 IO 携带的代次，使同批分片使用一致的写入凭据。
                ctx->epoch_ = fEpoch->epoch;
            } else {
                // 未传文件代次时以零表示没有提供有效代次。
                ctx->epoch_ = 0;
            }
            // 为每片计算克隆源位置，以便目标块缺失时仍可定位源数据。
            ctx->sourceInfo_ =
                CalcRequestSourceInfo(iotracker, metaCache, chunkidx);
        }

        // 将已生成的节点依次并入总列表，失败时跟踪器也能清理这些节点。
        targetlist->insert(targetlist->end(), templist.begin(),
                            templist.end());

        // 只有当前范围完整拆分成功，才把段保护延续到整笔 IO 收尾。
        if (ret == 0) {
            // acquire filesegment read lock
            // 在临时读锁释放前再取得一份读锁，避免异步请求在途期间段被回收。
            fileSegment->AcquireReadLock();
            // 按实际加锁次数登记段对象，由跟踪器完成时逐项解锁。
            iotracker->segmentLocks_.emplace_back(fileSegment);
        }

        // 把单块拆分结果转为布尔值，通知外层是否继续下一个范围。
        return ret == 0;
    }

    LOG(ERROR) << "can not find the chunk index info!"
                << ", chunk index = " << chunkidx;

    // 仍未取得可用块记录时返回失败，不凭空构造块路由。
    return false;
}

// 向 MDS 查询或分配目标段，并将块索引及副本组成员写入本地缓存。
bool Splitor::GetOrAllocateSegment(bool allocateIfNotExist,
                                   uint64_t offset,
                                   MDSClient* mdsClient,
                                   MetaCache* metaCache,
                                   const FInfo* fileInfo,
                                   const FileEpoch_t *fEpoch,
                                   ChunkIndex chunkidx) {
    // 接收段起点、块列表和所属逻辑池的副本组编号。
    SegmentInfo segmentInfo;
    // 把是否允许分配、字节位置和可选文件代次交给 MDS 客户端。
    LIBCURVE_ERROR errCode = mdsClient->GetOrAllocateSegment(
        allocateIfNotExist, offset, fileInfo, fEpoch, &segmentInfo);

    // 先区分可表示为空洞的未分配结果和必须终止拆分的错误。
    if (errCode != LIBCURVE_ERROR::OK) {
        // MDS 明确返回段未分配时，可为当前块登记空洞。
        if (errCode == LIBCURVE_ERROR::NOT_ALLOCATE) {
            // this chunkIdInfo(0, 0, 0) identify
            // the unallocated chunk when read
            // 用零值块标识构造占位记录，避免把空洞当作真实路由。
            ChunkIDInfo chunkIdInfo(0, 0, 0);
            // 明确标记块不存在，供读路径选择补零或读取克隆源。
            chunkIdInfo.chunkExist = false;
            // 仅缓存本次查询的块索引，未为整个空段逐块创建记录。
            metaCache->UpdateChunkInfoByIndex(chunkidx, chunkIdInfo);
            // 空洞已经可以交给上层处理，无需再查询副本组成员。
            return true;
        }
        // 文件代次过旧意味着本次请求携带的代次未获 MDS 接受。
        if (errCode == LIBCURVE_ERROR::EPOCH_TOO_OLD) {
            LOG(WARNING) << "GetOrAllocateSegmen epoch too old, filename: "
                         << fileInfo->filename << ", offset: " << offset;
            // 此处不刷新代次或重新分配，直接向外层报告失败。
            return false;
        } else {
            LOG(ERROR) << "GetOrAllocateSegmen failed, filename: "
                       << fileInfo->filename << ", offset: " << offset;
            // 其他段查询错误也终止拆分，不使用未成功填充的段信息。
            return false;
        }
    }

    // 使用文件的块字节大小把段内排列位置换算为文件块索引。
    const auto chunksize = fileInfo->chunksize;
    // 从段内第一个块开始计数，后续每条记录前进一个块。
    uint32_t count = 0;
    // 依次缓存 MDS 返回的整段块映射，后续访问同段其他块可直接查表。
    for (const auto& chunkIdInfo : segmentInfo.chunkvec) {
        // 将段起点加上段内块序号对应的字节距离，再除以块大小得到全局块索引。
        uint64_t chunkIdx =
            (segmentInfo.startoffset + count * chunksize) / chunksize;
        // 用文件块索引关联实际块标识及其逻辑池和副本组。
        metaCache->UpdateChunkInfoByIndex(chunkIdx, chunkIdInfo);
        // 推进段内序号，为下一条块记录计算相邻索引。
        ++count;
    }

    // 准备接收本段涉及的各副本组及其成员信息。
    std::vector<CopysetInfo<ChunkServerID>> copysetInfos;
    // 按逻辑池和副本组编号批量查询成员，补齐后续访问所需的服务器信息。
    errCode = mdsClient->GetServerList(segmentInfo.lpcpIDInfo.lpid,
                                       segmentInfo.lpcpIDInfo.cpidVec,
                                       &copysetInfos);

    // 成员查询明确返回失败时停止，前面写入的块映射不会在此回滚。
    if (errCode == LIBCURVE_ERROR::FAILED) {
        std::string failedCopysets;
        for (const auto& id : segmentInfo.lpcpIDInfo.cpidVec) {
            failedCopysets.append(std::to_string(id)).append(",");
        }

        LOG(ERROR) << "GetServerList failed, logicpool id: "
                   << segmentInfo.lpcpIDInfo.lpid
                   << ", copysets: " << failedCopysets;

        // 缺少副本组成员信息时向调用者报告本次定位失败。
        return false;
    }

    // 逐个处理返回的副本组，建立服务器到副本组的反向关联。
    for (const auto& copysetInfo : copysetInfos) {
        // 遍历当前副本组的每个成员，使成员节点都能反查所属副本组。
        for (const auto& peerInfo : copysetInfo.csinfos_) {
            // 以服务器编号登记逻辑池和副本组编号，供节点状态变化时查找受影响的组。
            metaCache->AddCopysetIDInfo(
                peerInfo.peerID,
                CopysetIDInfo(segmentInfo.lpcpIDInfo.lpid, copysetInfo.cpid_));
        }
    }

    // 将整批副本组信息移交缓存，供后续路由查询使用。
    metaCache->AddCopysetsInfo(segmentInfo.lpcpIDInfo.lpid,
                               std::move(copysetInfos));

    // 段内块映射及副本组信息已处理完毕，调用者可重新查询目标块。
    return true;
}

// 按连续文件布局逐块取出请求与当前 Chunk 的交集。
int Splitor::SplitForNormal(IOTracker* iotracker, MetaCache* metaCache,
                            std::vector<RequestContext*>* targetlist,
                            butil::IOBuf* data, off_t offset, size_t length,
                            MDSClient* mdsclient, const FInfo_t* fileInfo,
                            const FileEpoch_t* fEpoch) {
    // 以文件配置的块字节大小确定普通布局的切分边界。
    const uint64_t chunksize = fileInfo->chunksize;

    // 文件起始偏移整除块大小，得到首个涉及的块索引。
    uint64_t currentChunkIndex = offset / chunksize;
    // 以最后一个有效字节定位末块，非空请求恰好结束在块边界时不会多算一块。
    const uint64_t endChunkIndex = (offset + length - 1) / chunksize;
    // 用文件绝对字节位置跟踪下一段尚未拆分的数据。
    uint64_t currentRequestOffset = offset;
    // 保存请求右侧开区间边界，末片不得跨过这个位置。
    const uint64_t endRequestOffest = offset + length;
    // 起始偏移对块大小取余，首片可能从块中间开始。
    uint64_t currentChunkOffset = offset % chunksize;
    // 从零累计本次文件范围已经分配给各块的字节数。
    uint64_t dataOffset = 0;

    // 从首块逐个走到包含最后一个有效字节的块。
    while (currentChunkIndex <= endChunkIndex) {
        // 下一个块的起点就是当前块不可越过的右边界。
        const uint64_t currentChunkEndOffset =
            chunksize * (currentChunkIndex + 1);
        // 取块尾和请求尾中较早的位置，减去当前文件位置得到本片长度。
        uint64_t requestLength =
            std::min(currentChunkEndOffset, endRequestOffest) -
            currentRequestOffset;

        DVLOG(9) << "request split"
                 << ", off = " << currentChunkOffset
                 << ", len = " << requestLength
                 << ", seqnum = " << fileInfo->seqnum
                 << ", endoff = " << endRequestOffest
                 << ", chunkendpos = " << currentChunkEndOffset
                 << ", chunksize = " << chunksize
                 << ", chunkindex = " << currentChunkIndex
                 << ", endchunkindex = " << endChunkIndex;

        // 把当前块索引、块内偏移和交集长度交给统一的段定位及细分逻辑。
        if (!AssignInternal(iotracker, metaCache, targetlist, data,
                            currentChunkOffset, requestLength, mdsclient,
                            fileInfo, fEpoch, currentChunkIndex)) {
            LOG(ERROR) << "request split failed"
                       << ", off = " << currentChunkOffset
                       << ", len = " << requestLength
                       << ", seqnum = " << fileInfo->seqnum
                       << ", endoff = " << endRequestOffest
                       << ", chunkendpos = " << currentChunkEndOffset
                       << ", chunksize = " << chunksize
                       << ", chunkindex = " << currentChunkIndex
                       << ", endchunkindex = " << endChunkIndex;
            // 任一块处理失败就停止拆分，已登记的请求留给跟踪器收尾。
            return -1;
        }

        // 越过首块后，后续相邻块都从块内零偏移开始。
        currentChunkOffset = 0;
        // 进入文件布局中紧邻的下一块。
        currentChunkIndex++;

        // 按本片长度累计已拆分的数据量。
        dataOffset += requestLength;
        // 同步推进文件绝对位置，使下一轮从已覆盖范围的末尾开始。
        currentRequestOffset += requestLength;
    }

    // 全部涉及的块均已处理，交由跟踪器决定调度或丢弃收尾。
    return 0;
}

// 沿文件逻辑顺序逐个条带单元计算目标块和块内字节范围。
int Splitor::SplitForStripe(IOTracker* iotracker, MetaCache* metaCache,
                            std::vector<RequestContext*>* targetlist,
                            butil::IOBuf* data, off_t offset, size_t length,
                            MDSClient* mdsclient, const FInfo_t* fileInfo,
                            const FileEpoch_t* fEpoch) {
    // 块容量决定每个条带列能在同一块中容纳多少行。
    const uint64_t chunksize = fileInfo->chunksize;
    // 条带单元的字节数决定逻辑数据切换到下一列的边界。
    const uint64_t stripeUnit = fileInfo->stripeUnit;
    // 条带列数决定一行数据分布到多少个块。
    const uint64_t stripeCount = fileInfo->stripeCount;
    // 计算每块可容纳的完整条带行数，后续按此值划分块组。
    const uint64_t stripesPerChunk = chunksize / stripeUnit;

    // 从用户指定的文件字节位置开始追踪当前条带单元。
    uint64_t cur = offset;
    // 记录尚未映射到目标块的逻辑字节总量。
    uint64_t left = length;

    // 每轮至多处理当前条带单元的剩余部分，直到逻辑范围耗尽。
    while (left > 0) {
        // 文件位置整除单元大小，得到从文件开头累计的单元编号。
        uint64_t blockIndex = cur / stripeUnit;
        // 按每行的列数分组，求当前单元所在的全局条带行号。
        uint64_t stripeIndex = blockIndex / stripeCount;
        // 单元编号对列数取余，确定本行应落到哪一列。
        uint64_t stripepos = blockIndex % stripeCount;
        // 条带行号除以单块可容纳的行数，得到当前块组编号。
        uint64_t curChunkSetIndex = stripeIndex / stripesPerChunk;
        // 跳过此前各组的全部块，再加当前列号定位实际 Chunk。
        uint64_t curChunkIndex = curChunkSetIndex * stripeCount + stripepos;

        // 用组内行号乘单元大小，得到该行在目标块中的起始字节位置。
        uint64_t blockInChunkStartOff =
            (stripeIndex % stripesPerChunk) * stripeUnit;
        // 求当前文件位置在条带单元内的偏移，首片可能从单元中间开始。
        uint64_t blockOff = cur % stripeUnit;
        // 把单元内偏移叠加到组内行起点，得到真实块内偏移。
        uint64_t curChunkOffset = blockInChunkStartOff + blockOff;
        // 限制本片不跨条带单元，同时避免末片超过请求剩余长度。
        uint64_t requestLength = std::min((stripeUnit - blockOff), left);

        // 按映射后的块索引和块内范围构造请求，仍依照逻辑顺序切取写数据。
        if (!AssignInternal(iotracker, metaCache, targetlist, data,
                            curChunkOffset, requestLength, mdsclient,
                            fileInfo, fEpoch, curChunkIndex)) {
            LOG(ERROR) << "request split failed"
                       << ", off = " << curChunkOffset
                       << ", len = " << requestLength
                       << ", seqnum = " << fileInfo->seqnum
                       << ", chunksize = " << chunksize
                       << ", chunkindex = " << curChunkIndex;

            // 当前单元处理失败就停止，避免继续消耗后续逻辑范围的数据。
            return -1;
        }

        // 扣除已映射的单元内字节数，保留下一轮待拆分长度。
        left -= requestLength;
        // 沿逻辑文件位置前进，下一轮重新计算列号和目标块。
        cur += requestLength;
    }

    // 所有条带范围已依逻辑顺序处理完毕。
    return 0;
}

// 在段位图中记录本次丢弃范围，并收集可能整段回收的候选项。
bool Splitor::MarkDiscardBitmap(IOTracker* iotracker, FileSegment* fileSegment,
                                SegmentIndex segmentIndex, uint64_t offset,
                                uint64_t len) {
    // 独占当前段，使设置位图和检查全满之间不会插入读写清除操作。
    FileSegmentWriteLockGuard lk(fileSegment);
    // 按段内字节范围设置完整覆盖的丢弃粒度，不足一个粒度时不置位。
    fileSegment->SetBitmap(offset, len);

    // 只有段内所有粒度都已标记丢弃，才有资格安排整段回收。
    if (fileSegment->IsAllBitSet()) {
        // 把段索引加入跟踪器的候选集合，后续由丢弃路径安排延迟任务。
        iotracker->discardSegments_.emplace(segmentIndex);
    }

    // 标记阶段已经结束，即使位图未满也成功返回，无需等待物理回收。
    return true;
}

// 为普通读写查找可用的克隆源块位置，供回源读取或请求发送使用。
RequestSourceInfo Splitor::CalcRequestSourceInfo(IOTracker* ioTracker,
                                                 MetaCache* metaCache,
                                                 ChunkIndex chunkIdx) {
    // 读取原始 IO 类型，决定当前请求是否允许携带克隆源信息。
    OpType type = ioTracker->Optype();
    // 排除普通读写以外的操作，避免为快照等请求附加克隆源。
    if (type != OpType::READ && type != OpType::WRITE) {
        // 不适用克隆源的操作返回空位置。
        return {};
    }

    // 从元数据缓存取得当前文件的克隆状态和源文件描述。
    const FInfo* fileInfo = metaCache->GetFileInfo();
    // 仅在克隆元数据已安装的阶段尝试定位尚需访问的源数据。
    if (fileInfo->filestatus == FileStatus::CloneMetaInstalled) {
        // 借用源文件描述中的名称、段大小和已分配段集合。
        const CloneSourceInfo& sourceInfo = fileInfo->sourceInfo;
        // 以目标块索引换算源块起始字节位置，块内偏移仍由各子请求保存。
        uint64_t offset = static_cast<uint64_t>(chunkIdx) * fileInfo->chunksize;
        // 检查源块所属段是否在源文件的已分配段集合中。
        if (sourceInfo.IsSegmentAllocated(offset)) {
            // 返回源文件名和块起点，回源读取时再加上分片的块内偏移。
            return {sourceInfo.name, offset};
        }
    }

    // 文件状态不适用或源段未分配时不附带源位置。
    return {};
}

// 结合块缓存结果、操作类型和文件独占标志判断是否必须访问 MDS。
bool Splitor::NeedGetOrAllocateSegment(MetaCacheErrorType error, OpType opType,
                                       const ChunkIDInfo& chunkInfo,
                                       const MetaCache* metaCache) {
    // 缓存没有该块的记录时，尚不能判断它是已分配块还是空洞。
    if (error == MetaCacheErrorType::CHUNKINFO_NOT_FOUND) {
        // 要求查询所属段，是否允许分配由调用者按读写类型决定。
        return true;
    // 缓存命中但块不存在时，需判断此前记下的空洞是否仍可直接使用。
    } else if (error == MetaCacheErrorType::OK && !chunkInfo.chunkExist) {
        // 写入必须申请真实块，非独占读也要复查其他写入者可能已分配的段。
        return (opType == OpType::WRITE) ||
               (opType == OpType::READ &&
                !metaCache->GetFileInfo()->openflags.exclusive);
    }

    // 真实块命中或其他缓存错误均不触发段查询，错误由调用者继续判断。
    return false;
}

}   // namespace client
}   // namespace curve
