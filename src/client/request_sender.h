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

#ifndef SRC_CLIENT_REQUEST_SENDER_H_
#define SRC_CLIENT_REQUEST_SENDER_H_

#include <brpc/channel.h>
#include <butil/endpoint.h>
#include <butil/iobuf.h>

#include <string>

#include "src/client/client_config.h"
#include "src/client/client_common.h"
#include "src/client/chunk_closure.h"
#include "include/curve_compiler_specific.h"
#include "src/client/request_context.h"

namespace curve {
namespace client {

/**
 * 一个RequestSender负责管理一个ChunkServer的所有
 * connection，目前一个ChunkServer仅有一个connection
 */
// 为一个块服务器复用 RPC 通道，副本组领导节点由上层选定。
class RequestSender {
 public:
    // 构造时只记录目标身份和地址，发送前还需成功初始化通道。
    RequestSender(ChunkServerID chunkServerId,
                  butil::EndPoint serverEndPoint)
        // 保存管理器用于索引发送器的块服务器 ID。
        : chunkServerId_(chunkServerId),
          // 保存查找领导节点时得到的网络地址。
          serverEndPoint_(serverEndPoint),
          // 先构造空通道，待初始化时绑定目标地址。
          channel_() {}
    // 发送器析构时由通道成员自行清理，单次请求资源由回调管理。
    virtual ~RequestSender() {}

    // 初始化成功返回零，失败返回负一，管理器只缓存成功的实例。
    int Init(const IOSenderOption& ioSenderOpt);

    /**
     * 读Chunk
     * @param idinfo为chunk相关的id信息
     * @param sn:文件版本号
     * @param offset:读的偏移
     * @param length:读的长度
     * @param sourceInfo 数据源信息
     * @param done:上一层异步回调的closure
     */
    // 异步读取块内字节区间，普通读不发送版本号，完成后从响应附件取数。
    int ReadChunk(const ChunkIDInfo& idinfo,
                  uint64_t sn,
                  off_t offset,
                  size_t length,
                  const RequestSourceInfo& sourceInfo,
                  ClientClosure *done);

    /**
   * 写Chunk
   * @param idinfo为chunk相关的id信息
   * @param fileId: file id
   * @param epoch: file epoch
   * @param sn:文件版本号
   * @param data 要写入的数据
    *@param offset:写的偏移
   * @param length:写的长度
   * @param sourceInfo 数据源信息
   * @param done:上一层异步回调的closure
   */
    // 按块内字节范围发送整个数据附件，调用方需保证缓冲区长度与声明长度一致。
    int WriteChunk(const ChunkIDInfo& idinfo,
                   uint64_t fileId,
                   uint64_t epoch,
                   uint64_t sn,
                   const butil::IOBuf& data,
                   off_t offset,
                   size_t length,
                   const RequestSourceInfo& sourceInfo,
                   ClientClosure *done);

    /**
     * 读Chunk快照文件
     * @param idinfo为chunk相关的id信息
     * @param sn:文件版本号
     * @param offset:读的偏移
     * @param length:读的长度
     * @param done:上一层异步回调的closure
     */
    // 读取指定版本的块快照，数据和错误通过快照读回调返回。
    int ReadChunkSnapshot(const ChunkIDInfo& idinfo,
                          uint64_t sn,
                          off_t offset,
                          size_t length,
                          ClientClosure *done);

    /**
     * 删除此次转储时产生的或者历史遗留的快照
     * 如果转储过程中没有产生快照，则修改chunk的correctedSn
     * @param idinfo为chunk相关的id信息
     * @param correctedSn:chunk需要修正的版本号
     * @param done:上一层异步回调的closure
     */
    // 同一接口携带修正版本，具体删除或修正动作由服务端决定。
    int DeleteChunkSnapshotOrCorrectSn(const ChunkIDInfo& idinfo,
                            uint64_t correctedSn,
                            ClientClosure *done);

    /**
     * 获取chunk文件的信息
     * @param idinfo为chunk相关的id信息
     * @param done:上一层异步回调的closure
     * @param retriedTimes:已经重试了几次
     */
    // 按块标识异步查询版本列表，重试次数由原请求回调维护。
    int GetChunkInfo(const ChunkIDInfo& idinfo,
                     ClientClosure *done);

    /**
    * @brief lazy 创建clone chunk
    * @detail
    *  - location的格式定义为 A@B的形式。
    *  - 如果源数据在s3上，则location格式为uri@s3，uri为实际chunk对象的地址；
    *  - 如果源数据在curvefs上，则location格式为/filename/chunkindex@cs
    *
    * @param idinfo为chunk相关的id信息
    * @param done:上一层异步回调的closure
    * @param:location 数据源的url
    * @param:sn chunk的序列号
    * @param:correntSn CreateCloneChunk时候用于修改chunk的correctedSn
    * @param:chunkSize chunk的大小
    * @param retriedTimes:已经重试了几次
    *
    * @return 错误码
    */
    // 注意此处版本形参名与实现顺序相反，实际调用在源位置后依次传修正版本和块版本。
    int CreateCloneChunk(const ChunkIDInfo& idinfo,
                  ClientClosure *done,
                  const std::string &location,
                  uint64_t sn,
                  uint64_t correntSn,
                  uint64_t chunkSize);

   /**
    * @brief 实际恢复chunk数据
    * @param idinfo为chunk相关的id信息
    * @param done:上一层异步回调的closure
    * @param:offset 偏移
    * @param:len 长度
    * @param retriedTimes:已经重试了几次
    *
    * @return 错误码
    */
    // 按块内字节偏移及长度请求恢复，最终结果经恢复回调送回。
    int RecoverChunk(const ChunkIDInfo& idinfo,
                     ClientClosure* done, uint64_t offset, uint64_t len);
    /**
     * 重置和Chunk Server的链接
     * @param chunkServerId:Chunk Server唯一标识
     * @param serverEndPoint:Chunk Server
     * @return 0成功，-1失败
     */
    // 替换目标后复用已有配置重新初始化，失败时节点字段仍保留新值。
    int ResetSender(ChunkServerID chunkServerId,
                    butil::EndPoint serverEndPoint);

    // 供发送器管理器在传输失败后判断是否需要淘汰缓存实例。
    bool IsSocketHealth() {
       // 通道健康检查返回零才保留该发送器，不能据此判断节点仍是领导者。
       return channel_.CheckHealth() == 0;
    }

 private:
    // 通过原请求的文件指标按操作类型统计本次 RPC 发送尝试。
    void UpdateRpcRPS(ClientClosure* done, OpType type) const;

    // 设置毫秒级超时，并让具体回调接管本次控制器、响应和目标信息。
    void SetRpcStuff(ClientClosure* done, brpc::Controller* cntl,
                     google::protobuf::Message* rpcResponse) const;

 private:
    // Rpc stub配置
    // 保留初始化时的配置副本，提供基础超时及重置通道所需的失败策略。
    IOSenderOption iosenderopt_;
    // ChunkServer 的唯一标识 id
    // 完成回调用该节点 ID 关联超时状态和发送器缓存项。
    ChunkServerID chunkServerId_;
    // ChunkServer 的地址
    // 通道初始化和回调记录目标地址时共用这一端点。
    butil::EndPoint serverEndPoint_;
    // 同一节点的各次调用复用此通道，每次调用另建自己的控制器。
    brpc::Channel channel_; /* TODO(wudemiao): 后期会维护多个 channel */
};

}   // namespace client
}   // namespace curve

#endif  // SRC_CLIENT_REQUEST_SENDER_H_
