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
 * File Created: Monday, 8th October 2018 4:47:17 pm
 * Author: tongguangxun
 */

#ifndef SRC_CLIENT_REQUEST_CLOSURE_H_
#define SRC_CLIENT_REQUEST_CLOSURE_H_

// for Closure
#include <google/protobuf/stubs/callback.h>

#include "include/curve_compiler_specific.h"
#include "src/client/client_common.h"
#include "src/client/client_metric.h"
#include "src/client/inflight_controller.h"
#include "src/common/concurrent/concurrent.h"
#include "src/common/timeutility.h"

namespace curve {
namespace client {

// 跟踪器接收各子请求的最终结果，决定整笔操作何时完成。
class IOTracker;
// 文件管理器为普通读写提供在途请求额度的申请和归还入口。
class IOManager;
// 调度器负责子请求出队发送及会话恢复后的重新调度。
class RequestScheduler;
// 文件级指标汇总同一文件的在途请求和慢请求数量。
struct FileMetric;
// 完成对象通过上下文找回本次子请求的参数与数据。
struct RequestContext;

// 一个子请求共用一个完成对象，在多轮发送之间保留结果和重试状态。
class CURVE_CACHELINE_ALIGNMENT RequestClosure
    : public ::google::protobuf::Closure {
 public:
    // 由上下文初始化时传入自身，完成对象借用该指针直至请求回收。
    explicit RequestClosure(RequestContext* reqctx) : reqCtx_(reqctx) {}
    // 上下文负责删除完成对象，析构时无需释放借用的跟踪器或管理器。
    virtual ~RequestClosure() = default;

    // 最终完成时归还在途额度并上报一次结果，仍需重试时暂缓调用。
    void Run() override;

    /**
     * @brief Get the inflight token before sending rpc
     */
    // 普通读写出队后申请发送额度，达到控制器上限时可能等待。
    void GetInflightRPCToken();

    /**
     * @brief Release the inflight token when rpc returned
     */
    // 最终完成和会话失效重新排队都可归还额度，每次申请应只归还一次。
    void ReleaseInflightRPCToken();

    /**
     * @brief Get error code
     */
    // 跟踪器处理响应时读取子请求状态，非零值进入错误转换路径。
    virtual int GetErrorCode() {
        // 返回最近写入的状态，尚未设置结果时保留初始失败值。
        return errcode_;
    }

    /**
     * @brief Set error code, 0 means success
     */
    // 响应处理方在通知完成前写入结果，成功路径也通过此接口写零。
    virtual void SetFailed(int errorCode) {
        // 保存当前子请求的结果，整笔操作的错误转换由跟踪器完成。
        errcode_ = errorCode;
    }

    /**
     * @brief 获取当前closure属于哪个request
     */
    // 重试和重新排队时取回原上下文，避免重新拆分用户数据。
    virtual RequestContext* GetReqCtx() {
        // 返回初始化时绑定的上下文，调用方仅在其回收前使用。
        return reqCtx_;
    }

    /**
     * @brief 获取当前request属于哪个iotracker
     */
    // 块请求回调可通过所属跟踪器关联整笔用户操作。
    virtual IOTracker* GetIOTracker() {
        // 返回拆分器或单块操作入口绑定的跟踪器。
        return tracker_;
    }

    /**
     * @brief 设置当前属于哪一个iotracker
     */
    // 提交前指定负责汇总此子请求的跟踪器。
    void SetIOTracker(IOTracker* ioTracker) {
        // 保留完成通知的接收者，同一笔读写拆出的各段指向同一跟踪器。
        tracker_ = ioTracker;
    }

    /**
     * @brief 设置所属的iomanager
     */
    // 普通读写在排队前绑定文件管理器，以便发送和完成时操作同一额度控制器。
    void SetIOManager(IOManager* ioManager) {
        // 保存管理器指针，未绑定时申请和归还额度均跳过。
        ioManager_ = ioManager;
    }

    /**
     * @brief 设置当前closure重试次数
     */
    // 复制组客户端在每轮查找主节点之前登记一次尝试。
    void IncremRetriedTimes() {
        // 首次尝试也计数，查找主节点或创建发送器失败同样消耗预算。
        retryTimes_++;
    }

    // 发送循环和响应重试逻辑据此判断是否已达到尝试上限。
    uint64_t GetRetriedTimes() const {
        // 返回此子请求跨多轮发送累计的尝试次数。
        return retryTimes_;
    }

    /**
     * 设置metric
     */
    // 跟踪器在调度前传入本文件共用的统计对象。
    void SetFileMetric(FileMetric* fm) {
        // 借用文件指标对象，空指针表示相关计数无需更新。
        metric_ = fm;
    }

    /**
     * 获取metric指针
     */
    // 块请求回调通过此接口取得与调度阶段相同的文件指标。
    FileMetric* GetMetric() const {
        // 返回可为空的指标指针，供统计辅助方法判断是否记账。
        return metric_;
    }

    /**
     * 获取下一次rpc超时时间, rpc超时时间实现了指数退避的策略
     */
    // 发送端读取下次超时毫秒数，并与配置的基础超时取较大值。
    uint64_t GetNextTimeoutMS() const {
        // 返回重试阶段保存的超时值，初次发送时为零。
        return nextTimeoutMS_;
    }

    /**
     * 设置下次重试超时时间
     */
    // 重试准备阶段按超时策略设置下一次调用的时间上限。
    void SetNextTimeOutMS(uint64_t timeout) {
        // 保存毫秒数供下一轮创建控制器时使用，不改变当前调用的超时。
        nextTimeoutMS_ = timeout;
    }

    // 重试前检查是否已登记慢请求，避免同一子请求多次增加计数。
    bool IsSlowRequest() const { return slowRequest_; }

    // 首次超过慢请求阈值时留下标记，最终完成时据此撤销统计。
    void MarkAsSlowRequest() { slowRequest_ = true; }

    // 返回完成对象的创建时间，供重试逻辑计算累计耗时。
    uint64_t CreatedMS() const { return createdMS_; }

 private:
    // 初始未登记为慢请求，重试阶段首次超出时间阈值后置位。
    bool slowRequest_ = false;

    // whether own inflight count
    // 初始尚未领取额度，归还时不会清除此标记，不能据此防止重复释放。
    bool ownInflight_ = false;

    // 当前request的错误码
    // 默认按失败处理，只有明确写入零才会被跟踪器视为成功。
    int errcode_ = -1;

    // 当前request的tracker信息
    // 完成时直接调用此跟踪器，提交前必须完成绑定。
    IOTracker* tracker_ = nullptr;

    // closure的request信息
    // 指回拥有本完成对象的上下文，供重发和最终结果汇总共同使用。
    RequestContext* reqCtx_ = nullptr;

    // metric信息
    // 记录所属文件的统计入口，未绑定时指标辅助方法跳过更新。
    FileMetric* metric_ = nullptr;

    // 重试次数
    // 从零累计发送尝试次数，包括尚未成功找到主节点的轮次。
    uint64_t retryTimes_ = 0;

    // 当前closure属于的iomanager
    // 普通读写绑定的管理器负责在途限流，其他操作可以保持为空。
    IOManager* ioManager_ = nullptr;

    // 下一次rpc超时时间
    // 保存下一轮调用的超时毫秒数，零值使首次发送采用配置的基础超时。
    uint64_t nextTimeoutMS_ = 0;

    // create time of this closure(in millisecond)
    // 在构造时记录毫秒时间戳，重试和重新排队都不重置计时起点。
    uint64_t createdMS_ = common::TimeUtility::GetTimeofDayMs();
};

}  // namespace client
}  // namespace curve

#endif  // SRC_CLIENT_REQUEST_CLOSURE_H_
