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

#include "src/client/request_sender_manager.h"

#include <utility>

#include "src/client/request_sender.h"

namespace curve {
namespace client {

// 为本次选出的主节点取得共享发送器，只有缓存缺失时才初始化通道。
RequestSenderManager::SenderPtr RequestSenderManager::GetOrCreateSender(
    const ChunkServerID& leaderId,
    const butil::EndPoint& leaderAddr,
    const IOSenderOption& senderopt) {
    {
        // 用读锁保护查表和复制共享指针，允许其他请求同时查找发送器。
        curve::common::ReadLockGuard guard(rwlock_);
        // 按主节点编号查找，同一节点承载的不同复制组可共用发送器。
        auto iter = senderPool_.find(leaderId);
        // 命中后直接复用已有通道，不再比较本次传入的地址和选项。
        if (senderPool_.end() != iter) {
            // 在读锁释放前复制共享指针，后续移除缓存也不会使这份引用失效。
            return iter->second;
        }
    }

    // 离开读锁作用域后独占整张表，直到创建完成或失败返回。
    curve::common::WriteLockGuard guard(rwlock_);
    // 换锁期间其他请求可能已经建好通道，取得写锁后必须重新查表。
    auto iter = senderPool_.find(leaderId);
    // 若已有请求补入同一节点的发送器，就跳过本次创建。
    if (senderPool_.end() != iter) {
        // 将先完成初始化的发送器交给当前请求使用。
        return iter->second;
    }

    // 用主节点编号和网络地址构造发送器，供后续建通道和标记回调来源。
    SenderPtr sender = std::make_shared<RequestSender>(leaderId, leaderAddr);
    // 初始化到该地址的通道，成功后保存发送选项并设置失败重试参数。
    int rc = sender->Init(senderopt);
    // 非零返回值表示通道初始化失败，不能让其他请求复用这个发送器。
    if (rc != 0) {
        // 返回空指针并释放写锁，由调用者等待后在剩余次数内重新选主和查找。
        return nullptr;
    }

    // 仅将初始化成功的发送器放入缓存，释放写锁后其他请求即可查到。
    senderPool_.emplace(leaderId, sender);

    // 调用者取得与缓存共享的发送器，随后在锁外发起具体的块请求。
    return sender;
}

// RPC 失败后检查该节点当前缓存的通道，按健康结果决定是否淘汰。
void RequestSenderManager::ResetSenderIfNotHealth(const ChunkServerID& csId) {
    // 用写锁覆盖查找、健康检查和删除，防止检查期间缓存项被替换。
    curve::common::WriteLockGuard guard(rwlock_);
    // 按失败回调携带的节点编号查找当前条目，它可能已由其他请求重建。
    auto iter = senderPool_.find(csId);

    // 其他失败回调可能已移除该节点的发送器。
    if (iter == senderPool_.end()) {
        // 没有缓存项就结束检查，等后续发送请求按需创建。
        return;
    }

    // 检查是否健康
    // 通道健康检查返回零时仍可复用，单次 RPC 失败不足以淘汰它。
    if (iter->second->IsSocketHealth()) {
        // 保留当前发送器，后续请求仍可按节点编号命中。
        return;
    }

    // 移除不健康通道的缓存引用，已取得共享指针的调用者仍持有原对象。
    senderPool_.erase(iter);
}

}   // namespace client
}   // namespace curve
