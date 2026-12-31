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
 * File Created: Monday, 17th September 2018 4:15:38 pm
 * Author: tongguangxun
 */

#include <glog/logging.h>

#include <chrono>   // NOLINT

#include "src/client/metacache.h"
#include "src/client/iomanager4file.h"
#include "src/client/file_instance.h"
#include "src/client/io_tracker.h"
#include "src/client/splitor.h"

namespace curve {
namespace client {
// 所有 IO 管理器从一开始共用原子编号，基类构造时领取各自的标识。
Atomic<uint64_t> IOManager::idRecorder_(1);
// 构造时尚未创建调度器，也未进入关闭后的状态。
IOManager4File::IOManager4File() : scheduler_(nullptr), exit_(false) {}

// 为一个文件实例准备元数据缓存、请求调度和异步任务执行环境。
bool IOManager4File::Initialize(const std::string& filename,
                                const IOOption& ioOpt,
                                MDSClient* mdsclient) {
    // 保留本文件的配置副本，后续丢弃判断仍要读取其中的开关和粒度。
    ioopt_ = ioOpt;
    // 默认按照文件自身的条带布局拆分读写，特殊读取场景再显式禁用。
    disableStripe_ = false;

    // 把元数据查询配置和文件实例持有的 MDS 客户端交给缓存。
    mc_.Init(ioopt_.metaCacheOpt, mdsclient);

    // 设置所有跟踪器共享的丢弃参数，整段回收任务据此计算延迟时间。
    IOTracker::InitDiscardOption(ioopt_.discardOption);
    // 设置拆分器共享的单片大小上限，拆分时将配置的 KiB 换算成字节。
    Splitor::Init(ioopt_.ioSplitOpt);

    // 按文件配置读写子请求的在途数量阈值，发送前据此等待额度。
    inflightRpcCntl_.SetMaxInflightNum(
        ioopt_.ioSenderOpt.inflightOpt.fileMaxInFlightRPCNum);

    // 以文件名创建统计对象，供用户请求、分片发送和丢弃任务共同使用。
    fileMetric_ = new (std::nothrow) FileMetric(filename);
    // 统计对象分配失败时尚未创建请求调度器。
    if (fileMetric_ == nullptr) {
        LOG(ERROR) << "allocate client metric failed!";
        // 让文件实例终止初始化，不再启动后台线程。
        return false;
    }

    // IO Manager中不控制inflight IO数量，所以传入UINT64_MAX
    // 但是IO Manager需要控制所有inflight IO在关闭的时候都被回收掉
    // 整笔 IO 只登记和归还计数，关闭时通过同一控制器等待归零。
    inflightCntl_.SetMaxInflightNum(UINT64_MAX);

    // 为该文件单独创建接收分片请求的调度器。
    scheduler_ = new (std::nothrow) RequestScheduler();
    // 调度器分配失败时前面创建的文件统计对象仍保留在成员中。
    if (scheduler_ == nullptr) {
        // 直接向文件实例报告初始化失败。
        return false;
    }

    // 把调度队列配置、路由缓存和文件统计对象交给调度器及复制组客户端。
    int ret = scheduler_->Init(ioopt_.reqSchdulerOpt, &mc_, fileMetric_);
    // 队列、工作线程配置或复制组客户端初始化失败都会返回负一。
    if (-1 == ret) {
        LOG(ERROR) << "Init scheduler_ failed!";
        // 释放尚未启动的调度器，避免继续使用初始化不完整的对象。
        delete scheduler_;
        // 清除已释放的调度器地址，后续检查可识别其缺失。
        scheduler_ = nullptr;
        // 终止初始化，此分支没有释放此前分配的文件统计对象。
        return false;
    }
    // 启动调度线程，使后续提交的分片能够被取出并发送。
    scheduler_->Run();

    // 只有启用文件限流时才为读写路径创建限流器。
    if (ioopt_.throttleOption.enable) {
        // 由管理器独占限流器，打开文件和续租时再更新具体额度。
        throttle_.reset(new common::Throttle());
    }

    // 按工作线程数和队列容量启动隔离池，异步请求在这里开始拆分。
    ret = taskPool_.Start(ioopt_.taskThreadOpt.isolationTaskThreadPoolSize,
                          ioopt_.taskThreadOpt.isolationTaskQueueCapacity);
    // 线程数或队列容量非正会使隔离池启动失败。
    if (ret != 0) {
        LOG(ERROR) << "task thread pool start failed!";
        // 向上层报告失败，此时已经启动的请求调度器尚未在本分支停掉。
        return false;
    }

    // 创建延迟丢弃任务管理器，并让它使用本文件的丢弃统计项。
    discardTaskManager_.reset(
        new DiscardTaskManager(&(fileMetric_->discardMetric)));

    LOG(INFO) << "iomanager init success, conf info: "
              << "isolationTaskThreadPoolSize = "
              << ioopt_.taskThreadOpt.isolationTaskThreadPoolSize
              << ", isolationTaskQueueCapacity = "
              << ioopt_.taskThreadOpt.isolationTaskQueueCapacity;
    // 文件实例现在可以继续写入文件信息并建立租约执行器。
    return true;
}

// 关闭文件时分阶段收回异步任务、在途请求及其依赖的文件资源。
void IOManager4File::UnInitialize() {
    // stop throttle first
    // 未启用限流时没有需要停止的限流器。
    if (throttle_) {
        // 先清空限流器持有的桶，再进入异步任务收尾阶段。
        throttle_->Stop();
    }

    // 用局部标志记录排入隔离池的退出任务是否已经执行到通知点。
    bool exitFlag = false;
    // 这把局部锁只协调退出任务和关闭线程对完成标志的访问。
    std::mutex exitMtx;
    // 关闭线程通过条件变量等待隔离池执行退出任务。
    std::condition_variable exitCv;
    // 按引用捕获本次关闭的局部同步对象，关闭线程要等通知后才能离开。
    auto task = [&]() {
        // 持有与等待方相同的锁，避免检查标志和进入等待之间漏掉通知。
        std::unique_lock<std::mutex> lk(exitMtx);
        // 先记录退出任务已运行，使晚到的等待方也能直接通过检查。
        exitFlag = true;
        // 唤醒等待该任务的关闭线程，由它重新检查完成标志。
        exitCv.notify_one();
    };

    // 将退出任务放在队尾，先前入队的任务会先被取走，但可能仍在执行。
    taskPool_.Enqueue(task);

    {
        // 取得局部锁后检查退出任务是否已抢先完成通知。
        std::unique_lock<std::mutex> lk(exitMtx);
        // 等待时释放锁，醒来重新持锁检查标志，避免虚假唤醒提前结束等待。
        exitCv.wait(lk, [&](){ return exitFlag; });
    }

    // 停止隔离池并等待工作线程退出，已下发的异步分片仍可能在途。
    taskPool_.Stop();

    // 只有调度器存在时才执行解除阻塞、等待归零和停止调度的步骤。
    if (scheduler_ != nullptr) {
        // 让等待续租的调度线程继续取队，使失效会话下的请求有机会失败收尾。
        scheduler_->WakeupBlockQueueAtExit();
        // 保留调度能力直到同步守卫和异步完成路径都归还整笔 IO 计数。
        inflightCntl_.WaitInflightAllComeBack();
        // 整笔 IO 归零后停止调度线程，避免提前切断分片的完成路径。
        scheduler_->Fini();
    }

    // 取消尚未运行的延迟丢弃任务，并等待已经运行的任务退出。
    discardTaskManager_->Stop();

    {
        // 这个锁保证设置exit_和delete scheduler_是原子的
        // 这样保证在scheduler_被析构的时候lease线程不会使用scheduler_
        // 与租约阻塞和恢复入口共用成员锁，等正在访问调度器的通知返回。
        std::unique_lock<std::mutex> lk(exitMtx_);
        // 在锁内标记退出，后续租约通知取得锁后会跳过调度器访问。
        exit_ = true;

        // 调度线程已停止且租约通知被隔离，可以释放调度器。
        delete scheduler_;
        // 调度器和丢弃任务都已收尾，释放它们曾经引用的文件统计对象。
        delete fileMetric_;
        // 清除已失效的调度器地址。
        scheduler_ = nullptr;
        // 清除文件统计对象地址，结束本次资源回收。
        fileMetric_ = nullptr;
    }
}

// 把同步读交给异步分片链路，等整笔完成后再复制到用户内存。
int IOManager4File::Read(char* buf, off_t offset,
    size_t length, MDSClient* mdsclient) {
    // 按一次用户读请求计数，后续拆出的多个分片不重复计入此项。
    MetricHelper::IncremUserRPSCount(fileMetric_, OpType::READ);
    // 登记一笔同步读，成功返回和错误早退都由守卫归还计数。
    FlightIOGuard guard(this);

    // 用分段缓冲区接收跟踪器按分片顺序拼出的读结果。
    butil::IOBuf data;

    // 栈上跟踪器借用本文件的缓存、调度器和统计对象，并记住条带开关。
    IOTracker temp(this, &mc_, scheduler_, fileMetric_, disableStripe_);
    // 指定跟踪器把结果交给分段缓冲区，用户裸指针由本函数负责填充。
    temp.SetUserDataType(UserDataType::IOBuffer);
    // 按文件字节偏移和长度发起读，拆分时使用当前文件布局及可选限流器。
    temp.StartRead(&data, offset, length, mdsclient, this->GetFileInfo(),
                   throttle_.get());

    // 等跟踪器汇总所有读分片或报告启动失败，再检查整笔返回码。
    int rc = temp.Wait();

    // 负值表示整笔读取失败，不能把已有的部分数据当作成功结果。
    if (rc < 0) {
        // 原样向文件实例传递跟踪器给出的负错误码。
        return rc;
    } else {
        // 整笔读取成功后，最多复制请求长度的字节到用户缓冲区。
        size_t nc = data.copy_to(buf, length);
        // 只有实际复制长度与请求一致才返回读结果，短拷贝统一报告失败。
        return nc == length ? rc : -LIBCURVE_ERROR::FAILED;
    }
}

// 同步写借用调用方的数据，直到跟踪器汇总本次写入的所有分片。
int IOManager4File::Write(const char* buf,
                          off_t offset,
                          size_t length,
                          MDSClient* mdsclient) {
    // 在拆分前登记一次用户写请求，统计粒度是整笔写入。
    MetricHelper::IncremUserRPSCount(fileMetric_, OpType::WRITE);
    // 让文件关闭流程能够等到本次同步写离开函数作用域。
    FlightIOGuard guard(this);

    // 准备可按分片切取数据的缓冲区，供跟踪器保存数据块引用。
    butil::IOBuf data;
    // 引用用户提供的指定字节区间，空释放函数把内存释放责任留给调用方。
    data.append_user_data(const_cast<char*>(buf), length, TrivialDeleter);

    // 一笔写只创建一个栈上跟踪器，所有分片共用它汇总最终状态。
    IOTracker temp(this, &mc_, scheduler_, fileMetric_, disableStripe_);
    // 让跟踪器按分段缓冲区读取输入，沿用刚才包装的用户内存。
    temp.SetUserDataType(UserDataType::IOBuffer);
    // 传入文件字节范围、布局和写入代次，跟踪器按需限流后拆分并调度。
    temp.StartWrite(&data, offset, length, mdsclient, this->GetFileInfo(),
                    this->GetFileEpoch(),
                    throttle_.get());

    // 等待最后一个分片完成汇总，拆分或调度失败也会通知此等待点。
    int rc = temp.Wait();
    // 成功返回整笔写入字节数，失败返回负错误码，随后守卫自动销账。
    return rc;
}

// 把异步读的启动工作交给隔离池，最终数据和状态通过用户上下文交付。
int IOManager4File::AioRead(CurveAioContext* ctx, MDSClient* mdsclient,
                            UserDataType dataType) {
    // 收到异步读就登记用户请求次数，包含随后分配跟踪器失败的情况。
    MetricHelper::IncremUserRPSCount(fileMetric_, OpType::READ);

    // 在堆上创建读跟踪器，使提交函数返回后各分片仍能交回结果。
    IOTracker* temp = new (std::nothrow)
        IOTracker(this, &mc_, scheduler_, fileMetric_, disableStripe_);
    // 分配失败时尚未登记在途请求，也没有后台任务能够负责通知用户。
    if (temp == nullptr) {
        // 先把读失败写进原上下文，供紧接着执行的回调读取。
        ctx->ret = -LIBCURVE_ERROR::FAILED;
        // 在当前调用线程直接通知失败，回调可能早于提交函数返回。
        ctx->cb(ctx);
        LOG(ERROR) << "allocate tracker failed!";
        // 失败已由回调交付，入口仍返回零，调用方应从上下文读取结果。
        return LIBCURVE_ERROR::OK;
    }

    // 保存用户缓冲区类型，决定完成时复制到裸内存还是交付分段缓冲区。
    temp->SetUserDataType(dataType);
    // 入队前登记整笔异步读，使关闭过程也会等待尚未开始拆分的请求。
    inflightCntl_.IncremInflightNum();
    // 按值捕获各对象的指针，排队期间仍需保留上下文和读缓冲区。
    auto task = [this, ctx, mdsclient, temp]() {
        // 工作线程执行时取得缓存中的文件信息，按上下文给出的范围启动读。
        temp->StartAioRead(ctx, mdsclient, this->GetFileInfo(),
                           throttle_.get());
    };

    // 把读启动任务放入隔离队列，队列满时提交线程会等待空位。
    taskPool_.Enqueue(task);
    // 返回提交结果，读到的字节数或错误由用户回调取得。
    return LIBCURVE_ERROR::OK;
}

// 异步写先建立跨线程跟踪器，再由隔离池发起限流、拆分和调度。
int IOManager4File::AioWrite(CurveAioContext* ctx, MDSClient* mdsclient,
                             UserDataType dataType) {
    // 以用户提交次数统计写请求，分片重试不会再次经过此入口。
    MetricHelper::IncremUserRPSCount(fileMetric_, OpType::WRITE);

    // 用堆上跟踪器保留这次写的文件依赖和条带选择，直至异步收尾。
    IOTracker* temp = new (std::nothrow)
        IOTracker(this, &mc_, scheduler_, fileMetric_, disableStripe_);
    // 没有跟踪器就无法接收分片结果，此时还未增加文件在途计数。
    if (temp == nullptr) {
        // 在用户上下文中记录分配失败对应的负错误码。
        ctx->ret = -LIBCURVE_ERROR::FAILED;
        // 直接调用用户回调交付失败，不再排队或等待下层响应。
        ctx->cb(ctx);
        LOG(ERROR) << "allocate tracker failed!";
        // 回调已经报告失败，提交接口仍按约定返回零。
        return LIBCURVE_ERROR::OK;
    }

    // 记录输入是裸内存还是分段缓冲区，工作线程据此解释上下文中的指针。
    temp->SetUserDataType(dataType);
    // 在任务可能被工作线程取走前登记整笔写，完成回调返回后再扣减。
    inflightCntl_.IncremInflightNum();
    // 任务只复制上下文等指针，调用方须保持写入数据有效直至回调。
    auto task = [this, ctx, mdsclient, temp]() {
        // 执行任务时取得文件布局和写入代次，跟踪器按上下文字节范围发起写。
        temp->StartAioWrite(ctx, mdsclient, this->GetFileInfo(),
                            this->GetFileEpoch(),
                            throttle_.get());
    };

    // 把启动任务交给隔离池，队列满时会等待，入队后由工作线程继续处理。
    taskPool_.Enqueue(task);
    // 零表示入口已处理提交，最终写入长度或负错误码由回调交付。
    return LIBCURVE_ERROR::OK;
}

// 同步丢弃按字节范围更新回收标记，整段实际释放另由延迟任务执行。
int IOManager4File::Discard(off_t offset, size_t length, MDSClient* mdsclient) {
    // 在检查丢弃开关和长度前统计调用次数，跳过的请求也计入其中。
    MetricHelper::IncremUserRPSCount(fileMetric_, OpType::DISCARD);

    // 未启用丢弃或请求长度不足一个配置粒度时不更新位图。
    if (!IsNeedDiscard(length)) {
        // 将无需执行的丢弃作为成功返回，不创建跟踪器。
        return 0;
    }

    // 只有实际进入丢弃处理的同步请求才登记在途计数。
    FlightIOGuard guard(this);

    // 用栈上跟踪器收集本次标记后满足整段回收条件的段索引。
    IOTracker tracker(this, &mc_, scheduler_, fileMetric_);
    // 按文件布局标记目标字节范围，把整段候选项交给延迟任务管理器。
    tracker.StartDiscard(offset, length, mdsclient, GetFileInfo(),
                         discardTaskManager_.get());
    // 等待本次标记和任务安排结束，返回零不能证明后台已释放文件段。
    return tracker.Wait();
}

// 异步丢弃通过原上下文通知结果，跳过和分配失败都可在调用线程完成。
int IOManager4File::AioDiscard(CurveAioContext* aioctx, MDSClient* mdsclient) {
    // 先登记一次用户丢弃请求，再判断是否需要创建后台任务。
    MetricHelper::IncremUserRPSCount(fileMetric_, OpType::DISCARD);

    // 以异步上下文中的字节长度检查丢弃开关和最小粒度。
    if (!IsNeedDiscard(aioctx->length)) {
        // 无需处理的范围直接记为成功，丢弃成功结果固定为零。
        aioctx->ret = 0;
        // 当场通知调用方此次丢弃已结束，不经过隔离池。
        aioctx->cb(aioctx);
        // 已完成回调，直接返回提交成功。
        return LIBCURVE_ERROR::OK;
    }

    // 为需要更新位图的异步丢弃分配跨线程跟踪器。
    IOTracker* ioTracker =
        new (std::nothrow) IOTracker(this, &mc_, scheduler_, fileMetric_);

    // 跟踪器分配失败时还没有入队，也没有需要归还的在途计数。
    if (ioTracker == nullptr) {
        // 把分配失败写入丢弃上下文，区别于前面跳过操作的成功结果。
        aioctx->ret = -LIBCURVE_ERROR::FAILED;
        // 立即回调报告失败，避免调用方继续等待后台通知。
        aioctx->cb(aioctx);
        LOG(ERROR) << "allocate tracker failed!";
        // 入口返回零，实际失败由刚才的回调读取。
        return LIBCURVE_ERROR::OK;
    }

    // 登记整笔异步丢弃，直到标记处理完成且用户回调返回。
    inflightCntl_.IncremInflightNum();
    // 将上下文、元数据客户端及跟踪器指针保留到任务执行时。
    auto task = [this, aioctx, mdsclient, ioTracker]() {
        // 工作线程读取当前文件布局，交给跟踪器标记位图并安排延迟回收。
        ioTracker->StartAioDiscard(aioctx, mdsclient, this->GetFileInfo(),
                                   discardTaskManager_.get());
    };

    // 在隔离池排队执行丢弃，实际回收任务由独立的管理器跟踪。
    taskPool_.Enqueue(task);
    // 只返回提交状态，后台文件段是否已经释放不能由此判断。
    return LIBCURVE_ERROR::OK;
}

// 接收文件实例初始化或租约启动时提供的文件信息。
void IOManager4File::UpdateFileInfo(const FInfo_t& fi) {
    // 把文件信息复制进缓存，后续拆分从这里读取块大小、条带布局和序列号。
    mc_.UpdateFileInfo(fi);
}

// 接收打开文件或续租时取得的读写限流参数。
void IOManager4File::UpdateFileThrottleParams(
    const common::ReadWriteThrottleParams& params) {
    // 本文件未创建限流器时忽略动态额度更新。
    if (throttle_) {
        // 刷新读写及总量的操作次数和字节速率限制，供后续请求申请额度。
        throttle_->UpdateThrottleParams(params);
    }
}

// 为已经换算过条带位置的源文件读取关闭再次映射。
void IOManager4File::SetDisableStripe() {
    // 后续构造的读写跟踪器会复制此标志，已经创建的跟踪器保持原值。
    disableStripe_ = true;
}

// 异步跟踪器在用户回调返回后把自身交回所属文件管理器。
void IOManager4File::HandleAsyncIOResponse(IOTracker* iotracker) {
    // 先销掉整笔异步 IO 的计数，最后一笔归还会唤醒等待关闭的线程。
    inflightCntl_.DecremInflightNum();
    // 释放此次异步操作分配的跟踪器，调用方的上下文仍由调用方管理。
    delete iotracker;
}

// 同步和异步丢弃共用按字节长度判断的入口条件。
bool IOManager4File::IsNeedDiscard(size_t len) const {
    // 必须启用丢弃且长度至少达到一个位图粒度，等于阈值也会放行。
    if (ioopt_.discardOption.enable &&
        len >= ioopt_.metaCacheOpt.discardGranularity) {
        // 允许继续按偏移映射实际范围，能否回收整段还要检查位图。
        return true;
    }

    // 关闭丢弃或长度过小时由上层直接返回成功。
    return false;
}

// 租约执行器发现会话失效时，请求调度器暂停后续读写调度。
void IOManager4File::LeaseTimeoutBlockIO() {
    // 与关闭时删除调度器共用一把锁，覆盖退出检查及随后的调用。
    std::unique_lock<std::mutex> lk(exitMtx_);
    // 仅在尚未标记退出时访问调度器，退出后的迟到通知直接跳过。
    if (exit_ == false) {
        // 阻止调度线程继续正常取队，并让复制组客户端回收失效会话的重试请求。
        scheduler_->LeaseTimeoutBlockIO();
    } else {
        LOG(WARNING) << "io manager already exit, no need block io!";
    }
}

// 租约刷新成功且文件身份匹配后，重新放行该文件的调度。
void IOManager4File::ResumeIO() {
    // 持锁完成退出判断和恢复调用，防止两步之间调度器被释放。
    std::unique_lock<std::mutex> lk(exitMtx_);
    // 关闭流程已经标记退出时，续租成功也不再使用调度器。
    if (exit_ == false) {
        // 清除租约阻塞并唤醒等待线程，同时恢复复制组客户端的正常发送。
        scheduler_->ResumeIO();
    } else {
        LOG(WARNING) << "io manager already exit, no need resume io!";
    }
}

// 读写子请求完成或因会话失效重新排队时，经请求闭包归还发送额度。
void IOManager4File::ReleaseInflightRpcToken() {
    // 减少本文件的在途 RPC 数并通知等待额度的发送线程。
    inflightRpcCntl_.ReleaseInflightToken();
}

// 调度线程发送读写子请求前，通过请求闭包向所属文件申请额度。
void IOManager4File::GetInflightRpcToken() {
    // 先等在途数低于阈值再递增，两步分开使并发申请可能短暂超限。
    inflightRpcCntl_.GetInflightToken();
}

}   // namespace client
}   // namespace curve
