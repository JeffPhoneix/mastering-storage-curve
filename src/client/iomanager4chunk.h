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
 * File Created: Wednesday, 26th December 2018 3:47:53 pm
 * Author: tongguangxun
 */

#ifndef SRC_CLIENT_IOMANAGER4CHUNK_H_
#define SRC_CLIENT_IOMANAGER4CHUNK_H_

#include <atomic>
#include <mutex>    // NOLINT
#include <string>
#include <condition_variable>   // NOLINT

#include "src/client/metacache.h"
#include "src/client/iomanager.h"
#include "src/client/client_common.h"
#include "src/client/request_scheduler.h"
#include "include/curve_compiler_specific.h"

namespace curve {
namespace client {
// 单块请求借助元数据缓存定位目标块所属的复制组。
class MetaCache;
// 快照客户端通过该管理器向指定块发起快照查询、读取和克隆恢复。
class IOManager4Chunk : public IOManager {
 public:
    // 构造后仍需初始化缓存和调度器，才能提交块请求。
    IOManager4Chunk();
    // 默认析构不会释放调度器，成功初始化后由快照客户端显式关闭。
    ~IOManager4Chunk() = default;
    // 借用已初始化的元数据客户端，调度器分配或初始化失败时返回假。
    bool Initialize(IOOption  ioOpt, MDSClient* mdsclient);

   /**
    * 读取seq版本号的快照数据
    * @param:chunkidinfo 目标chunk
    * @param: seq是快照版本号
    * @param: offset是快照内的offset
    * @param: len是要读取的长度
    * @param: buf是读取缓冲区
    * @param: scc是异步回调
    * @return：成功返回真实读取长度，失败为-1
    */
    // 入口固定返回零，调用方须保持缓冲区有效至非空闭包接收读取字节数或负错误码。
    int ReadSnapChunk(const ChunkIDInfo &chunkidinfo,
                     uint64_t seq,
                     uint64_t offset,
                     uint64_t len,
                     char *buf,
                     SnapCloneClosure* scc);
   /**
    * 删除此次转储时产生的或者历史遗留的快照
    * 如果转储过程中没有产生快照，则修改chunk的correctedSn
    * @param:chunkidinfo 目标chunk
    * @param: correctedSeq是需要修正的版本号
    */
    // 同步等待删除或版本修正完成，成功返回零，失败返回负错误码。
    int DeleteSnapChunkOrCorrectSn(const ChunkIDInfo &chunkidinfo,
                                   uint64_t correctedSeq);
   /**
    * 获取chunk的版本信息，chunkInfo是出参
    * @param:chunkidinfo 目标chunk
    * @param: chunkInfo是快照的详细信息
    */
    // 同步查询成功后可读取追加到输出对象中的块版本号列表。
    int GetChunkInfo(const ChunkIDInfo &chunkidinfo,
                     ChunkInfoDetail *chunkInfo);

   /**
    * @brief lazy 创建clone chunk
    * @detail
    *  - location的格式定义为 A@B的形式。
    *  - 如果源数据在s3上，则location格式为uri@s3，uri为实际chunk对象的地址；
    *  - 如果源数据在curvefs上，则location格式为/filename/chunkindex@cs
    *
    * @param:location 数据源的url
    * @param:chunkidinfo 目标chunk
    * @param:sn chunk的序列号
    * @param:chunkSize chunk的大小
    * @param:correntSn CreateCloneChunk时候用于修改chunk的correctedSn
    * @param: scc是异步回调
    * @return 成功返回0， 否则-1
    */
    // 块大小以字节计，入口返回零，非空闭包另行接收延迟克隆的创建结果。
    int CreateCloneChunk(const std::string &location,
                                const ChunkIDInfo &chunkidinfo,
                                uint64_t sn,
                                uint64_t correntSn,
                                uint64_t chunkSize,
                                SnapCloneClosure* scc);

    /**
     * @brief 实际恢复chunk数据
     * @param chunkidinfo chunkidinfo
     * @param offset 偏移
     * @param len 长度
     * @param scc 异步回调
     * @return 成功返回0， 否则-1
     */
    // 偏移相对块起点且长度以字节计，入口返回零，恢复状态由非空闭包交付。
    int RecoverChunk(const ChunkIDInfo& chunkIdInfo, uint64_t offset,
                     uint64_t len, SnapCloneClosure* scc);

    /**
     * 因为curve client底层都是异步IO，每个IO会分配一个IOtracker跟踪IO
     * 当这个IO做完之后，底层需要告知当前io manager来释放这个IOTracker，
     * HandleAsyncIOResponse负责释放IOTracker
     * @param: 是异步返回的io
     */
    // 仅接收已执行完用户回调的异步跟踪器，同步跟踪器由调用栈回收。
    void HandleAsyncIOResponse(IOTracker* iotracker) override;
   /**
    * 析构，回收资源
    */
    // 成功初始化后调用一次以停止并释放调度器，此入口直接使用调度器指针。
    void UnInitialize();

   /**
    * 获取metacache，测试代码使用
    */
    // 快照客户端也借用此缓存写入从元数据服务取得的块映射和复制组信息。
    MetaCache* GetMetaCache() {return &mc_;}
   /**
    * 设置scahuler，测试代码使用
    */
    void SetRequestScheduler(RequestScheduler* scheduler) {
      scheduler_ = scheduler;
    }

 private:
    // 每个IOManager都有其IO配置，保存在iooption里
    // 保存本实例的配置副本，其中的拆分参数初始化时还会复制到共享拆分器。
    IOOption ioopt_;

    // metacache存储当前snapshot client元数据信息
    // 快照客户端填充块与复制组映射，调度器和各笔跟踪器共享这份缓存。
    MetaCache  mc_;

    // IO最后由schedule模块向chunkserver端分发，scheduler由IOManager创建和释放
    // 管理器持有调度器，各笔跟踪器只借用它提交请求，关闭时由管理器释放。
    RequestScheduler* scheduler_;
};

}   // namespace client
}   // namespace curve
#endif  // SRC_CLIENT_IOMANAGER4CHUNK_H_
