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
 * Created Date: 18-9-26
 * Author: wudemiao
 */

#ifndef SRC_CLIENT_REQUEST_SCHEDULER_H_
#define SRC_CLIENT_REQUEST_SCHEDULER_H_

#include <vector>

#include "src/common/uncopyable.h"
#include "src/client/config_info.h"
#include "src/common/concurrent/bounded_blocking_queue.h"
#include "src/common/concurrent/thread_pool.h"
#include "src/client/client_common.h"
#include "src/client/copyset_client.h"
#include "include/curve_compiler_specific.h"

namespace curve {
namespace client {

using curve::common::ThreadPool;
using curve::common::BoundedBlockingDeque;
using curve::common::BBQItem;
using curve::common::Uncopyable;

// 每个拆分出的请求上下文携带块定位、数据区间和回到跟踪器的完成回调。
struct RequestContext;
/**
 * 请求调度器，上层拆分的I/O会交给Scheduler的线程池
 * 分发到具体的ChunkServer，后期QoS也会放在这里处理
 */
// 调度器把跟踪器提交的子请求交给多个工作线程，并协调租约暂停、重新排队和关闭。
class RequestScheduler : public Uncopyable {
 public:
    // 构造时暂不接收请求，等初始化和启动完成后再开放调度。
    RequestScheduler()
        // 初始运行状态为关闭，启动前提交请求会返回失败。
        : running_(false),
          // 初始停止标志阻止消费循环运行，首次启动时清除。
          stop_(true),
          // 每个调度器持有自己的复制组客户端，初始化时再关联路由缓存。
          client_(),
          // 默认允许租约失效阻塞消费，文件退出时才关闭这项等待。
          blockingQueue_(true) {}
    // 通过基类接口销毁前，调用者应先完成调度线程的关闭流程。
    virtual ~RequestScheduler();

    /**
     * 初始化
     * @param: reqSchdulerOpt为scheduler的配置选项
     * @param: metacache为meta信息
     * @param: filematric为文件的metric信息
     */
    // 用调度配置和元数据缓存准备发送链路，文件指标可省略，失败返回负值。
    virtual int Init(const RequestScheduleOption& reqSchdulerOpt,
                     MetaCache *metaCache,
                     FileMetric* fileMetric = nullptr);
    /**
     * 启动Scheduler的线程池开始处理request
     * 启动之后才能push request，除此之外，只有当
     * queue里面的任务都被处理完了，才会Scheduler
     * 的 thread pool里面的所有线程都退出
     * @return 0成功，-1失败
     */
    // 首次启动开放提交入口并创建消费线程，运行中重复调用不会再创建一组线程。
    virtual int Run();

    /**
     * Stop Scheduler，一旦调用了Fini，那么
     * 此Scheduler不再接收新的request
     * @return 0成功，-1失败
     */
    // 撤销运行状态并等待工作线程退出，租约等待需由关闭流程另行解除。
    virtual int Fini();

    /**
     * 将request push到Scheduler处理
     * @param requests:请求列表
     * @return 0成功，-1失败
     */
    // 批量提交可就地完成无源缺块读，返回成功只表示这批请求已分派。
    virtual int ScheduleRequest(const std::vector<RequestContext*>& requests);

    /**
     * 将request push到Scheduler处理
     * @param request:一个request
     * @return 0成功，-1失败
     */
    // 单项入口直接把上下文放到队尾，调用者需保证它可交给发送路径。
    virtual int ScheduleRequest(RequestContext *request);

    /**
     * 对于需要重新入队的RPC将其放在头部
     */
    // 会话失效的读写可复用原上下文优先回队，调度器未运行时返回失败。
    virtual int ReSchedule(RequestContext *request);

    /**
     * 关闭scheduler之前如果队列在sessionnotvalid睡眠就将其唤醒
     */
    // 在等待文件在途操作结束之前解除租约阻塞，避免关闭流程一直等待续约。
    virtual void WakeupBlockQueueAtExit();

    /**
     * 当LeaseExecutor续约失败的时候，调用LeaseTimeoutDisableIO
     * 后续的IO调度会被阻塞
     */
    // 租约失效时暂停后续取队，并让进入复制组客户端的普通读写转为回队。
    void LeaseTimeoutBlockIO() {
        // 与续约恢复和等待谓词共用这把锁，串行修改正常租约切换期间的状态。
        std::unique_lock<std::mutex> lk(leaseRefreshmtx_);
        // 让下一次检查租约的工作线程进入等待，已经领取的请求仍可能继续下发。
        blockIO_.store(true);
        // 标记复制组客户端的会话失效，让后续读写释放在途额度后重新排队。
        client_.StartRecycleRetryRPC();
    }

    /**
     * 当lease又续约成功的时候，LeaseExecutor调用该接口恢复IO,
     * IO调度被恢复
     */
    // 续约成功后同时恢复调度线程取队和复制组客户端的正常读写发送。
    void ResumeIO() {
        // 持租约锁完成恢复步骤，等待线程需重新取得同一把锁才能离开等待。
        std::unique_lock<std::mutex> lk(leaseRefreshmtx_);
        // 先清除阻塞条件，使被唤醒的线程能够通过谓词检查。
        blockIO_.store(false);
        // 一次通知所有因当前文件租约失效而暂停的消费线程。
        leaseRefreshcv_.notify_all();
        // 释放租约锁前清除客户端的会话失效标志，使恢复后的读写可以继续发送。
        client_.ResumeRPCRetry();
    }

    /**
     * 测试使用，获取队列
     */
    BoundedBlockingDeque<BBQItem<RequestContext*>>* GetQueue() {
        return &queue_;
    }

 private:
    /**
     * Thread pool的运行函数，会从queue中取request进行处理
     */
    // 线程池为每个工作线程运行此循环，直到关闭且队列为空或观察到停止标志。
    void Process();

    // 领取一个业务上下文后按操作类型转交回调，未知操作在本地报告失败。
    void ProcessOne(RequestContext* ctx);

    // 每次取队首前检查是否需要等待续约，关闭时允许跳过这道检查。
    void WaitValidSession() {
        // lease续约失败的时候需要阻塞IO直到续约成功
        // 只有租约要求暂停且尚未关闭等待机制时才进入加锁路径。
        if (blockIO_.load(std::memory_order_acquire) && blockingQueue_) {
            // 取得续约状态锁后再检查条件，覆盖首次检查与准备睡眠之间发生的恢复。
            std::unique_lock<std::mutex> lk(leaseRefreshmtx_);
            // 等待期间释放租约锁，醒来后重新持锁检查条件以过滤虚假唤醒。
            leaseRefreshcv_.wait(lk, [&]() -> bool {
                // 续约恢复或退出流程取消阻塞，任一条件成立都允许继续取队。
                return !blockIO_.load() || !blockingQueue_;
            });
        }
    }

 private:
    // 线程池和queue容量的配置参数
    // 保存初始化时的配置副本，包括队列项数上限、消费线程数及发送选项。
    RequestScheduleOption reqschopt_;
    // 存放 request 的队列
    // 有界双端队列保存请求指针或停止项，普通提交走队尾，重新调度走队首。
    BoundedBlockingDeque<BBQItem<RequestContext *>> queue_;
    // 处理 request 的线程池
    // 工作线程共享同一队列，各自执行取队和分发循环。
    ThreadPool threadPool_;
    // Scheduler 运行标记，只有运行了，才接收 request
    // 提交入口据此接收或拒绝请求，关闭后消费循环还会检查队列是否有余项。
    std::atomic<bool> running_;
    // stop thread pool 标记，当调用 Scheduler Fini
    // 之后且 queue 里面的 request 都处理完了，就可以
    // 让所有处理线程退出了
    // 由取到停止项的线程置位，供所有工作线程判断是否结束下一轮消费。
    std::atomic<bool> stop_;
    // 访问复制组Chunk的客户端
    // 使用元数据缓存定位复制组并发起请求，失效读写可通过调度器指针回队。
    CopysetClient client_;
    // 续约失败，卡住IO
    // 记录当前租约是否要求暂停取队，初始化和续约恢复时清零。
    std::atomic<bool> blockIO_;
    // 此锁与LeaseRefreshcv_条件变量配合使用
    // 在leasee续约失败的时候，所有新下发的IO被阻塞直到续约成功
    // 协调租约失效、恢复和等待谓词检查，队列自身的互斥由双端队列负责。
    std::mutex    leaseRefreshmtx_;
    // 条件变量，用于唤醒和hang IO
    // 续约恢复或文件退出时唤醒等待租约的线程，与队列非空通知分开使用。
    std::condition_variable leaseRefreshcv_;
    // 阻塞队列
    // 控制租约失效时是否还要等待，退出路径将其置假且未使用租约锁。
    bool blockingQueue_;
};

}   // namespace client
}   // namespace curve

#endif  // SRC_CLIENT_REQUEST_SCHEDULER_H_
