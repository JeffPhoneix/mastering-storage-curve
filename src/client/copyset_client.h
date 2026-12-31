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

#ifndef SRC_CLIENT_COPYSET_CLIENT_H_
#define SRC_CLIENT_COPYSET_CLIENT_H_

#include <google/protobuf/stubs/callback.h>
#include <butil/iobuf.h>

#include <string>
#include <memory>

#include "include/curve_compiler_specific.h"
#include "src/client/client_common.h"
#include "src/client/client_metric.h"
#include "src/client/config_info.h"
#include "src/client/request_context.h"
#include "src/client/request_sender_manager.h"
#include "src/common/concurrent/concurrent.h"

namespace curve {
namespace client {

using curve::common::Uncopyable;
// 块操作统一接收通用回调指针，实际调用链传入的是子请求回调。
using ::google::protobuf::Closure;

// TODO(tongguangxun) :后续除了read、write的接口也需要调整重试逻辑
// 元数据缓存提供复制组成员和主副本路由。
class MetaCache;
// 调度器负责首次下发，也接收会话失效后交回的读写请求。
class RequestScheduler;
/**
 * 负责管理 ChunkServer 的链接，向上层提供访问
 * 指定 copyset 的 chunk 的 read/write 等接口
 */
// 每个调度器持有一个副本客户端，将块请求路由到主副本并衔接重发。
class CopysetClient {
 public:
    // 构造时尚未绑定发送依赖，普通读写默认不受会话失效或退出限制。
    CopysetClient()
        // 元数据缓存由初始化调用者提供。
        : metaCache_(nullptr),
          // 发送器管理器在初始化成功后才可使用。
          senderManager_(nullptr),
          // 初始允许普通读写进入查主流程。
          sessionNotValid_(false),
          // 尚未关联可接收重排请求的调度器。
          scheduler_(nullptr),
          // 未提供文件指标时保留空指针。
          fileMetric_(nullptr),
          // 只有会话失效期间收到退出通知才会设置退出标志。
          exitFlag_(false) {}

    // 禁止复制客户端，避免两个实例共同析构同一发送器管理器。
    CopysetClient(const CopysetClient&) = delete;
    // 禁止赋值覆盖当前拥有的发送器池及所属调度器。
    CopysetClient& operator=(const CopysetClient&) = delete;

    // 销毁客户端时只回收自身创建的管理器，外部依赖仍由调用者管理。
    virtual ~CopysetClient() {
        // 释放发送器池持有的共享引用，其他持有者可继续持有发送器。
        delete senderManager_;
        // 清除管理器地址，结束本实例对发送器池的持有。
        senderManager_ = nullptr;
    }

    // 缓存和调度器必须非空，文件指标可省略，初始化失败返回负一。
    int Init(MetaCache *metaCache,
             const IOSenderOption& ioSenderOpt,
             RequestScheduler* scheduler = nullptr,
             FileMetric* fileMetic = nullptr);
    /**
     * 返回依赖的Meta Cache
     */
    // 响应回调通过此接口取得与发送路径相同的路由缓存。
    MetaCache* GetMetaCache() {
        // 返回借用的缓存指针，供重定向更新或失败后重新查主。
        return metaCache_;
    }

    /**
     * 读Chunk
     * @param idinfo为chunk相关的id信息
     * @param sn:文件版本号
     * @param offset:读的偏移
     * @param length:读的长度
     * @param souceInfo chunk克隆源信息
     * @param done:上一层异步回调的closure
     */
    // 按块内字节范围发起普通读，失效会话下可能重新排队或直接完成。
    int ReadChunk(const ChunkIDInfo& idinfo,
                  uint64_t sn,
                  off_t offset,
                  size_t length,
                  const RequestSourceInfo& sourceInfo,
                  google::protobuf::Closure *done);

    /**
    * 写Chunk
    * @param idinfo为chunk相关的id信息
    * @param fileId: file id
    * @param epoch: file epoch
    * @param sn:文件版本号
    * @param writeData:要写入的数据
     *@param offset:写的偏移
    * @param length:写的长度
    * @param sourceInfo chunk克隆源信息
    * @param done:上一层异步回调的closure
    */
    // 提交一段块内写数据，首发和重发共用原子请求回调，写结果由该回调报告。
    int WriteChunk(const ChunkIDInfo& idinfo,
                   uint64_t fileId,
                   uint64_t epoch,
                   uint64_t sn,
                   const butil::IOBuf& writeData,
                   off_t offset,
                   size_t length,
                   const RequestSourceInfo& sourceInfo,
                   Closure *done);

    /**
     * 读Chunk快照文件
     * @param idinfo为chunk相关的id信息
     * @param sn:文件版本号
     * @param offset:读的偏移
     * @param length:读的长度
     * @param done:上一层异步回调的closure
     */
    // 读取指定版本的快照字节区间，成功数据通过请求上下文交回。
    int ReadChunkSnapshot(const ChunkIDInfo& idinfo,
                  uint64_t sn,
                  off_t offset,
                  size_t length,
                  Closure *done);

    /**
     * 删除此次转储时产生的或者历史遗留的快照
     * 如果转储过程中没有产生快照，则修改chunk的correctedSn
     * @param idinfo为chunk相关的id信息
     * @param correctedSn:需要修正的版本号
     * @param done:上一层异步回调的closure
     */
    // 提交删除快照或修正版本的单次请求，修正值随重发保留。
    int DeleteChunkSnapshotOrCorrectSn(const ChunkIDInfo& idinfo,
                  uint64_t correctedSn,
                  Closure *done);

    /**
     * 获取chunk文件的信息
     * @param idinfo为chunk相关的id信息
     * @param done:上一层异步回调的closure
     */
    // 异步查询块的序列号列表，调用者从请求所指的结果对象取值。
    int GetChunkInfo(const ChunkIDInfo& idinfo,
                  Closure *done);

    /**
    * @brief lazy 创建clone chunk
    * @param idinfo为chunk相关的id信息
    * @param:location 数据源的url
    * @param:sn chunk的序列号
    * @param:correntSn CreateCloneChunk时候用于修改chunk的correctedSn
    * @param:chunkSize chunk的大小
    * @param done:上一层异步回调的closure
    * @return 错误码
    */
    // 按源位置、块序列号、修正序列号和字节大小创建克隆块，完成状态看回调。
    int CreateCloneChunk(const ChunkIDInfo& idinfo,
                  const std::string &location,
                  uint64_t sn,
                  uint64_t correntSn,
                  uint64_t chunkSize,
                  Closure *done);

   /**
    * @brief 实际恢复chunk数据
    * @param idinfo为chunk相关的id信息
    * @param:offset 偏移
    * @param:len 长度
    * @param done:上一层异步回调的closure
    * @return 错误码
    */
    // 按块内字节偏移和长度请求恢复数据，返回零时仍可能等待节点应答。
    int RecoverChunk(const ChunkIDInfo& idinfo,
                  uint64_t offset,
                  uint64_t len,
                  Closure *done);

    /**
     * @brief 如果csId对应的RequestSender不健康，就进行重置
     * @param csId chunkserver id
     */
    // 传输失败后由响应回调指定出错节点，检查其缓存连接是否还可复用。
    void ResetSenderIfNotHealth(const ChunkServerID& csId) {
        // 管理器在写锁内移除不健康的发送器，节点缺失或连接健康时保持原状。
        senderManager_->ResetSenderIfNotHealth(csId);
    }

    /**
     * session过期，需要将重试RPC停住
     */
    // 调度器发现租约续约失败时通知普通读写入口暂停下发。
    void StartRecycleRetryRPC() {
        // 让随后进入的读写先检查退出状态，再决定完成还是重排。
        sessionNotValid_ = true;
    }

    /**
     * session恢复通知不再回收重试的RPC
     */
    // 调度器恢复会话后重新允许普通读写进入选主流程。
    void ResumeRPCRetry() {
        // 仅清除会话失效标志，已排队请求由调度器唤醒后取出。
        sessionNotValid_ = false;
    }

    /**
     * 在文件关闭的时候接收上层关闭通知, 根据session有效状态
     * 置位exitFlag, 如果sessio无效状态下再有rpc超时返回，这
     * 些RPC会直接错误返回，如果session正常，则将继续正常下发
     * RPC，直到重试次数结束或者成功返回
     */
    // 调度器关闭前通知客户端，决定失效会话下的读写是否还应排队。
    void ResetExitFlag() {
        // 会话仍有效时保留正常发送和重试路径。
        if (sessionNotValid_) {
            // 会话已失效时标记退出，让后续读写通过原回调收尾。
            exitFlag_ = true;
        }
    }

 private:
    // 允许写响应回调访问副本客户端的私有成员。
    friend class WriteChunkClosure;
    // 允许读响应回调访问副本客户端的私有成员。
    friend class ReadChunkClosure;

    // 拉取新的leader信息
    // 按逻辑池和复制组取得主副本编号与地址，返回假时调用者应放弃本轮发送。
    bool FetchLeader(LogicPoolID lpid,
                     CopysetID cpid,
                     ChunkServerID* leaderid,
                     butil::EndPoint* leaderaddr);

    /**
     * 执行发送rpc task，并进行错误重试
     * @param[in]: idinfo为当前rpc task的id信息
     * @param[in]: task为本次要执行的rpc task
     * @param[in]: done是本次rpc 任务的异步回调
     * @return: 成功返回0， 否则-1
     */
    // 在子请求的尝试上限内查主并调用任务，当前实现耗尽上限也返回零并触发回调。
    int DoRPCTask(const ChunkIDInfo& idinfo,
        std::function<void(Closure*, std::shared_ptr<RequestSender>)> task,
        Closure *done);

 private:
    // 元数据缓存
    // 借用所属文件的缓存，发送前查主和响应后的路由修正共享它。
    MetaCache            *metaCache_;
    // 所有ChunkServer的链接管理者
    // 由客户端创建和销毁，按节点编号缓存可供多个复制组使用的发送器。
    RequestSenderManager *senderManager_;
    // 配置
    // 保留发送配置副本，包括尝试次数上限、微秒重试间隔和毫秒超时参数。
    IOSenderOption iosenderopt_;

    // session是否有效，如果session无效那么需要将重试的RPC停住
    // RPC停住通过将这个rpc重新push到request scheduler队列，这样不会
    // 阻塞brpc内部的线程，防止一个文件的操作影响到其他文件
    // 为真时普通读写暂停下发，快照、查询和克隆入口不检查此标志。
    bool sessionNotValid_;

    // request 调度器，在session过期的时候重新将RPC push到调度队列
    // 借用持有本客户端的调度器，重排时传回原请求上下文。
    RequestScheduler* scheduler_;

    // 当前copyset client对应的文件metric
    // 可为空的文件级统计对象，随主副本查询传入缓存。
    FileMetric* fileMetric_;

    // 是否在停止状态中，如果是在关闭过程中且session失效，需要将rpc直接返回不下发
    // 只在会话失效分支检查，为真时由守卫完成请求并跳过重新排队。
    bool exitFlag_;
};

}   // namespace client
}   // namespace curve

#endif  // SRC_CLIENT_COPYSET_CLIENT_H_
