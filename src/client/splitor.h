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
 * File Created: Monday, 17th September 2018 4:20:52 pm
 * Author: tongguangxun
 */
#ifndef SRC_CLIENT_SPLITOR_H_
#define SRC_CLIENT_SPLITOR_H_

#include <butil/iobuf.h>

#include <string>
#include <vector>

#include "src/client/client_common.h"
#include "src/client/client_config.h"
#include "src/client/config_info.h"
#include "src/client/io_tracker.h"
#include "src/client/metacache.h"
#include "src/client/request_context.h"

namespace curve {
namespace client {

// 段查询、按需分配和副本组成员查询均通过此元数据客户端完成。
class MDSClient;
// 整笔 IO 的跟踪器持有子请求列表、段锁记录和完成计数。
class IOTracker;
// 每个文件段维护共享读写锁及按丢弃粒度划分的位图。
class FileSegment;

// 把文件逻辑范围定位到具体块并细分为可调度请求，丢弃操作则登记段回收候选。
class Splitor {
 public:
    // 由 IO 管理器设置共享拆分上限，配置以 KiB 为单位且应为正值。
    static void Init(const IOSplitOption& ioSplitOpt);

    /**
     * 用户IO拆分成Chunk级别的IO
     * @param: iotracker大IO上下文信息
     * @param: metaCache是io拆分过程中需要使用的缓存信息
     * @param: targetlist大IO被拆分之后的小IO存储列表
     * @param: data 是待写的数据
     * @param: offset用户下发IO的其实偏移
     * @param: length数据长度
     * @param: mdsclient在查找metacahe失败时，通过mdsclient查找信息
     * @param: fi存储当前IO的一些基本信息，比如chunksize等
     * @param: FileEpoch_t  file epoch info
     */
    // 按文件字节范围追加子请求，零表示拆分成功，失败时列表可能已有部分结果。
    static int IO2ChunkRequests(IOTracker* iotracker,
                           MetaCache* metaCache,
                           std::vector<RequestContext*>* targetlist,
                           butil::IOBuf* data,
                           off_t offset,
                           size_t length,
                           MDSClient* mdsclient,
                           const FInfo_t* fi,
                           const FileEpoch_t* fEpoch);

    /**
     * 对单ChunkIO进行细粒度拆分
     * @param: iotracker大IO上下文信息
     * @param: metaCache是io拆分过程中需要使用的缓存信息
     * @param: targetlist大IO被拆分之后的小IO存储列表
     * @param: cid是当前chunk的ID信息
     * @param: data是待写的数据
     * @param: offset是当前chunk内的偏移
     * @param: length数据长度
     * @param: seq是当前chunk的版本号
     */
    // 对已定位的块内字节范围按上限细分，写入会依次消耗输入缓冲区的前缀。
    static int SingleChunkIO2ChunkRequests(IOTracker* iotracker,
                           MetaCache* metaCache,
                           std::vector<RequestContext*>* targetlist,
                           const ChunkIDInfo& cid,
                           butil::IOBuf* data,
                           off_t offset,
                           size_t length,
                           uint64_t seq);

    /**
     * @brief 计算请求的location信息
     * @param ioTracker io上下文信息
     * @param metaCache 文件缓存信息
     * @param chunkIdx 当前chunk信息
     * @return source信息
     */
    // 返回可用的克隆源文件名和源块起始字节位置，无可用源时返回空信息。
    static RequestSourceInfo CalcRequestSourceInfo(IOTracker* ioTracker,
                                                   MetaCache* metaCache,
                                                   ChunkIndex chunkIdx);

    // 缓存缺项、空洞写或非独占空洞读需要向 MDS 查询所属段。
    static bool NeedGetOrAllocateSegment(MetaCacheErrorType error,
                                         OpType opType,
                                         const ChunkIDInfo& chunkInfo,
                                         const MetaCache* metaCache);

 private:
    /**
     * IO2ChunkRequests内部会调用这个函数，进行真正的拆分操作
     * @param: iotracker大IO上下文信息
     * @param: mc是io拆分过程中需要使用的缓存信息
     * @param: targetlist大IO被拆分之后的小IO存储列表
     * @param: data 是待写的数据
     * @param: offset用户下发IO的其实偏移
     * @param: length数据长度
     * @param: mdsclient在查找metacahe失败时，通过mdsclient查找信息
     * @param: fi存储当前IO的一些基本信息，比如chunksize等
     * @param: chunkidx是当前chunk在vdisk中的索引值
     */
    // 接收块内偏移和长度，完成段状态维护及请求构造，成功读写所持段锁由跟踪器释放。
    static bool AssignInternal(IOTracker* iotracker,
                           MetaCache* metaCache,
                           std::vector<RequestContext*>* targetlist,
                           butil::IOBuf* data,
                           off_t offset,
                           uint64_t length,
                           MDSClient* mdsclient,
                           const FInfo_t* fi,
                           const FileEpoch_t* fEpoch,
                           ChunkIndex chunkidx);

    // 按块起点查询所属段，可选择允许分配，未分配结果也可作为空洞缓存。
    static bool GetOrAllocateSegment(bool allocateIfNotExist,
                                     uint64_t offset,
                                     MDSClient* mdsClient,
                                     MetaCache* metaCache,
                                     const FInfo* fileInfo,
                                     const FileEpoch_t *fEpoch,
                                     ChunkIndex chunkidx);

    // 连续布局按块边界切分文件字节范围，首尾两块允许只覆盖部分数据。
    static int SplitForNormal(IOTracker* iotracker, MetaCache* metaCache,
                              std::vector<RequestContext*>* targetlist,
                              butil::IOBuf* data, off_t offset, size_t length,
                              MDSClient* mdsclient, const FInfo_t* fileInfo,
                              const FileEpoch_t* fEpoch);

    // 条带布局按单元边界推进逻辑位置，并将各片映射到目标块及块内偏移。
    static int SplitForStripe(IOTracker* iotracker, MetaCache* metaCache,
                              std::vector<RequestContext*>* targetlist,
                              butil::IOBuf* data, off_t offset, size_t length,
                              MDSClient* mdsclient, const FInfo_t* fileInfo,
                              const FileEpoch_t* fEpoch);

    // 按段内字节范围标记丢弃，位图全满时只登记候选段，实际回收由延迟任务执行。
    static bool MarkDiscardBitmap(IOTracker* iotracker,
                                  FileSegment* fileSegment,
                                  SegmentIndex segmentIndex,
                                  uint64_t offset,
                                  uint64_t len);

 private:
    // IO拆分模块所使用的配置信息
    // 所有拆分入口共享该静态选项，单请求上限在使用时从 KiB 换算为字节。
    static IOSplitOption iosplitopt_;
};
}   // namespace client
}   // namespace curve
#endif  // SRC_CLIENT_SPLITOR_H_
