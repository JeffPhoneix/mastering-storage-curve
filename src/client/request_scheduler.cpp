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

#include "src/client/request_scheduler.h"

#include <brpc/closure_guard.h>
#include <glog/logging.h>

#include "src/client/request_context.h"
#include "src/client/request_closure.h"
#include "src/client/chunk_closure.h"

namespace curve {
namespace client {

// 析构函数本身不投递停止项，关闭流程需先调用 Fini 收回调度线程。
RequestScheduler::~RequestScheduler() {}

// 依次准备有界队列、消费线程入口和复制组客户端，全部就绪后才可启动。
int RequestScheduler::Init(const RequestScheduleOption& reqSchdulerOpt,
                           MetaCache* metaCache,
                           FileMetric* fm) {
    // 初始化时允许工作线程通过租约检查，续约失败后再暂停取请求。
    blockIO_.store(false);
    // 保存本调度器使用的队列容量、线程数和发送配置。
    reqschopt_ = reqSchdulerOpt;

    // 用同一返回值逐阶段检查初始化结果，前一步失败就停止后续准备。
    int rc = 0;
    // 按可容纳的队列项数设置上限，普通请求和停止项共用这些位置。
    rc = queue_.Init(reqschopt_.scheduleQueueCapacity);
    // 容量非正时队列无法接收请求，不再初始化消费线程。
    if (0 != rc) {
        // 向文件管理器报告调度器初始化失败。
        return -1;
    }

    // 按配置的线程数登记消费任务，每个工作线程都执行本对象的 Process。
    rc = threadPool_.Init(reqschopt_.scheduleThreadpoolSize,
                          std::bind(&RequestScheduler::Process, this));
    // 线程数非正时没有消费者，不能继续准备请求发送。
    if (0 != rc) {
        // 把线程池配置错误统一返回给初始化调用者。
        return -1;
    }

    // 交给复制组客户端路由缓存、发送配置和可选指标，并传入自身供失效请求回队。
    rc = client_.Init(metaCache, reqschopt_.ioSenderOpt, this, fm);
    // 元数据缓存缺失或发送器管理对象分配失败时，复制组客户端无法发送请求。
    if (0 != rc) {
        // 保留此前已完成的初始化步骤并向上返回失败，此处尚未启动线程。
        return -1;
    }

    LOG(INFO) << "RequestScheduler conf info: "
              << "scheduleQueueCapacity = "
              << reqschopt_.scheduleQueueCapacity
              << ", scheduleThreadpoolSize = "
              << reqschopt_.scheduleThreadpoolSize;
    // 返回成功只表示调度资源已准备好，工作线程由 Run 启动。
    return 0;
}

// 开放请求入口并启动消费队列的工作线程。
int RequestScheduler::Run() {
    // 原子交换取得原运行状态，只有从未运行切换为运行的调用才启动线程池。
    if (!running_.exchange(true, std::memory_order_acq_rel)) {
        // 先清除共享停止标志，避免新线程进入消费循环时立即退出。
        stop_.store(false, std::memory_order_release);
        // 让配置数量的工作线程开始执行绑定的 Process。
        threadPool_.Start();
    }
    // 重复调用时沿用现有运行状态，也向调用者返回成功。
    return 0;
}

// 关闭新请求入口，给可能阻塞在取队首的线程投递退出信号并等待线程结束。
int RequestScheduler::Fini() {
    // 先撤销运行标志，只有此前正在运行的调用才负责投递停止项。
    if (running_.exchange(false, std::memory_order_acq_rel)) {
        // 按线程池配置的线程数逐个构造停止项，供阻塞取队首的线程醒来。
        for (int i = 0; i < threadPool_.NumOfThreads(); ++i) {
            // notify the wait thread
            // 用空请求指针和独立的停止标志区分退出信号与业务请求。
            BBQItem<RequestContext *> stopReq(nullptr, true);
            // 把停止项排在已有队列项之后，队列满时也要等待空位。
            queue_.PutBack(stopReq);
        }
        // 逐个等待消费线程退出，已发出请求的完成仍由回调链负责。
        threadPool_.Stop();
    }

    // 未启动或已经关闭时跳过停机步骤并返回成功。
    return 0;
}

// 接收跟踪器已计入总数的一批子请求，区分本地完成、源卷读取和正常排队。
int RequestScheduler::ScheduleRequest(
    const std::vector<RequestContext*>& requests) {
    // 整批只在入口检查一次运行状态，未运行时不触碰任何子请求。
    if (running_.load(std::memory_order_acquire)) {
        /* TODO(wudemiao): 后期考虑 qos */
        // 按拆分列表逐项处理，各项可在本批提交结束前分别完成。
        for (auto it : requests) {
            // skip the fake request
            // 目标块不存在时没有可直接下发给该块的读请求。
            if (!it->idinfo_.chunkExist) {
                // 无克隆源时，读跟踪器已为缺失区间准备好对应长度的零数据。
                if (it->sourceInfo_.cloneFileSource.empty()) {
                    // 直接执行子请求回调，让这段本地补零的数据也参与整次读取的完成计数。
                    it->done_->Run();
                }
                // 两类缺块请求都不入队，有克隆源的部分留给跟踪器另行读取。
                continue;
            }

            // 队列项只保存原请求指针，数据和回调仍随跟踪器管理的上下文存活。
            BBQItem<RequestContext *> req(it);
            // 追加到队尾并通知消费者，容量耗尽时本次批量提交会在这里等待。
            queue_.PutBack(req);
        }
        // 整批已按各自路径分派，返回零不代表所有子请求已经完成。
        return 0;
    }
    // 调度器未运行时拒绝整批，交由跟踪器按调度失败收尾。
    return -1;
}

// 单请求入口直接排队，不执行批量入口的缺块和克隆源判断。
int RequestScheduler::ScheduleRequest(RequestContext *request) {
    // 只有调度器处于运行状态时才接收这个请求。
    if (running_.load(std::memory_order_acquire)) {
        // 将调用者提供的上下文包装成普通队列项，保留原完成回调。
        BBQItem<RequestContext *> req(request);
        // 等待队列有空位后从尾部提交，供工作线程从头部领取。
        queue_.PutBack(req);
        // 调用者得到的是入队结果，实际操作结果要等回调。
        return 0;
    }
    // 未运行时不入队也不执行回调，由调用者处理拒绝结果。
    return -1;
}

// 把会话失效时暂缓发送的原请求放回队首，沿用原有完成计数。
int RequestScheduler::ReSchedule(RequestContext *request) {
    // 关闭请求入口后也拒绝重新排队，避免继续向停止中的调度器提交。
    if (running_.load(std::memory_order_acquire)) {
        // 保留原上下文及重试状态，回队时不创建新的子请求。
        BBQItem<RequestContext *> req(request);
        // 插到已有等待项之前以便优先重发，队列满时仍需等待空位。
        queue_.PutFront(req);
        // 回队成功后由工作线程再次领取，此时无需向跟踪器报告完成。
        return 0;
    }
    // 拒绝回队时只返回失败，此处不会代替调用者触发完成回调。
    return -1;
}

// 文件关闭时解除租约等待，让剩余请求进入复制组客户端的退出处理路径。
void RequestScheduler::WakeupBlockQueueAtExit() {
    // 在scheduler退出的时候要把队列的内容清空, 通知copyset client
    // 当前操作是退出状态，copyset client会针对inflight RPC做响应处理
    // 正常情况下队列内容一定会在Fini调用结束之后全部清空
    // 但是在session刷新失败的时候，scheduler无法继续下发
    // RPC请求，所以需要设置blockingQueue_标志，告知scheduler
    // 把队列里内容统统扔到copyset client，因为在session
    // 续约失败后copyset client会将IO全部失败返回，scheduler
    // 模块不需要处理具体RPC请求，由copyset client负责。
    // 仅在会话已失效时设置客户端退出标志，使读写直接走回调而不再回队。
    client_.ResetExitFlag();
    // 关闭取请求前的租约等待，即使续约尚未恢复也允许继续消费。
    blockingQueue_ = false;
    // 这里使用获取栅栏，但没有持租约锁写入前面的普通布尔字段。
    std::atomic_thread_fence(std::memory_order_acquire);
    // 通知所有等待租约的工作线程重新检查放行条件。
    leaseRefreshcv_.notify_all();
}

// 每个工作线程反复检查退出条件、等待租约并领取一个队首项。
void RequestScheduler::Process() {
    // 运行期间持续消费，关闭入口后只要队列仍有内容也可继续处理。
    while ((running_.load(std::memory_order_acquire) ||
            !queue_.Empty())  // flush all request in the queue
           // 任一线程已取到停止项时，其他线程在下次循环检查时也可退出。
           && !stop_.load(std::memory_order_acquire)) {
        // 先检查会话是否允许下发，暂停期间把尚未领取的请求留在队列里。
        WaitValidSession();
        // 空队列上等待生产者唤醒，取走队首后腾出一个位置给阻塞的提交者。
        BBQItem<RequestContext*> item = queue_.TakeFront();
        // 检查独立的停止标志，避免把退出项的空指针当作请求处理。
        if (!item.IsStop()) {
            // 取回跟踪器持有的原子请求上下文，沿用其中的数据和完成回调。
            RequestContext* req = item.Item();
            // 按操作类型发起本次处理，工作线程无需等待远端应答再取下一项。
            ProcessOne(req);
        // 遇到停止项时只通知消费循环退出，不执行任何业务回调。
        } else {
            /**
             * 一旦遇到stop item，所有线程都可以退出，因为此时
             * queue里面所有的request都被处理完了
             */
            // 发布共享停止状态，其他线程已领取的请求仍按各自路径完成。
            stop_.store(true, std::memory_order_release);
        }
    }
}

// 根据子请求操作选择复制组接口，并明确本次完成回调由哪一层执行。
void RequestScheduler::ProcessOne(RequestContext* ctx) {
    // 先托管完成回调，若没有移交给下层，离开作用域时会自动执行。
    brpc::ClosureGuard guard(ctx->done_);

    // 依据拆分时记录的操作类型选择参数及对应的发送接口。
    switch (ctx->optype_) {
        // 普通读取需要在发送前纳入文件的在途请求限制。
        case OpType::READ:
            // 有关联的文件管理器时先取得读请求额度，完成或回队时再归还。
            ctx->done_->GetInflightRPCToken();
            // 按块标识、版本及块内字节偏移和长度读取，携带克隆源信息并移交回调。
            client_.ReadChunk(ctx->idinfo_, ctx->seq_, ctx->offset_,
                              ctx->rawlength_, ctx->sourceInfo_,
                              guard.release());
            break;
        // 普通写入除目标块外还要携带文件身份和写入版本。
        case OpType::WRITE:
            // 写请求也先取得在途额度，避免排队中的所有子请求同时进入发送阶段。
            ctx->done_->GetInflightRPCToken();
            // 把文件标识、纪元、版本、写缓冲和块内字节区间交给复制组客户端，并转交完成责任。
            client_.WriteChunk(ctx->idinfo_, ctx->fileId_, ctx->epoch_,
                               ctx->seq_, ctx->writeData_,
                               ctx->offset_, ctx->rawlength_, ctx->sourceInfo_,
                               guard.release());
            break;
        // 快照读取使用指定的历史版本定位数据。
        case OpType::READ_SNAP:
            // 传入快照序号及块内字节范围，由快照读取路径执行原回调。
            client_.ReadChunkSnapshot(ctx->idinfo_, ctx->seq_, ctx->offset_,
                                      ctx->rawlength_, guard.release());
            break;
        // 快照删除与序号修正共用同一复制组操作。
        case OpType::DELETE_SNAP:
            // 携带目标块及修正序号下发请求，把结果交回原子请求的回调。
            client_.DeleteChunkSnapshotOrCorrectSn(
                ctx->idinfo_, ctx->correctedSeq_, guard.release());
            break;
        // 查询块信息只需目标标识，结果通过上下文关联的输出对象返回。
        case OpType::GET_CHUNK_INFO:
            // 移交回调，由下层查询该块的版本信息并报告完成。
            client_.GetChunkInfo(ctx->idinfo_, guard.release());
            break;
        // 创建克隆块需要同时说明数据来源和目标块的版本属性。
        case OpType::CREATE_CLONE:
            // 传递源位置、版本、修正序号和块大小，由下层完成创建并回调。
            client_.CreateCloneChunk(ctx->idinfo_, ctx->location_, ctx->seq_,
                                     ctx->correctedSeq_, ctx->chunksize_,
                                     guard.release());
            break;
        // 恢复操作按块内区间指定需要从源端恢复的数据。
        case OpType::RECOVER_CHUNK:
            // 把目标块、字节偏移和恢复长度交给复制组客户端并移交回调。
            client_.RecoverChunk(ctx->idinfo_, ctx->offset_, ctx->rawlength_,
                                 guard.release());
            break;
        // 无法识别的操作没有下层接口接管回调，保留作用域内的托管责任。
        default:
            /* TODO(wudemiao) 后期整个链路错误发统一了在处理 */
            // 先记下失败码，函数退出时托管回调会把该子请求的失败报告给跟踪器。
            ctx->done_->SetFailed(-1);
            LOG(ERROR) << "unknown op type: OpType::UNKNOWN";
    }
}

}   // namespace client
}   // namespace curve
