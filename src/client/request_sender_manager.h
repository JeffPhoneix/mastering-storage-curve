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
 * Created Date: 18-10-9
 * Author: wudemiao
 */

#ifndef SRC_CLIENT_REQUEST_SENDER_MANAGER_H_
#define SRC_CLIENT_REQUEST_SENDER_MANAGER_H_

#include <memory>
#include <unordered_map>

#include "src/client/client_common.h"
#include "src/client/config_info.h"
#include "src/common/concurrent/rw_lock.h"
#include "src/common/uncopyable.h"

namespace curve {
namespace client {

// 引入禁止复制的基类，避免按值复制管理器及其锁和缓存。
using curve::common::Uncopyable;

// 这里只需声明发送器类型，具体通道的创建和检查留给实现文件。
class RequestSender;
/**
 * 所有Chunk Server的request sender管理者，
 * 可以理解为Chunk Server的链接管理者
 */
// 每个复制组客户端持有一份管理器，按目标节点复用发送器。
class RequestSenderManager : public Uncopyable {
 public:
    // 缓存和发送请求共同持有发送器，移除缓存只释放其中一份引用。
    using SenderPtr = std::shared_ptr<RequestSender>;
    // 初始缓存为空，首次向某个节点发送请求时才为它建通道。
    RequestSenderManager() : rwlock_(), senderPool_() {}

    /**
     * 获取指定leader id的sender，如果没有则根据leader
     * 地址，创建新的 sender并返回
     * @param leaderId:leader的id
     * @param leaderAddr:leader的地址
     * @return nullptr:get或者create失败，否则成功
     */
    // 命中时仅按节点编号复用，未命中才使用地址和发送选项，初始化失败返回空指针。
    SenderPtr GetOrCreateSender(const ChunkServerID& leaderId,
                                const butil::EndPoint& leaderAddr,
                                const IOSenderOption& senderopt);

    /**
     * @brief 如果csId对应的RequestSender不健康，就进行重置
     * @param csId chunkserver id
     */
    // 只移除指定节点当前不健康的发送器，重新创建留到下次查找。
    void ResetSenderIfNotHealth(const ChunkServerID& csId);

 private:
    // 读写锁，保护senderPool_
    // 查表可并发持读锁，创建、复查和淘汰共用整张表的写锁。
    curve::common::BthreadRWLock rwlock_;
    // 请求发送链接的map，以ChunkServer ID为key
    // 同一节点编号只保留一个共享发送器，复制组编号和节点地址都不参与索引。
    std::unordered_map<ChunkServerID, SenderPtr> senderPool_;
};

}   // namespace client
}   // namespace curve

#endif  // SRC_CLIENT_REQUEST_SENDER_MANAGER_H_
