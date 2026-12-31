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
 * File Created: Tuesday, 9th October 2018 7:03:23 pm
 * Author: tongguangxun
 */

#include "src/client/request_closure.h"

#include "include/curve_compiler_specific.h"
#include "src/client/io_tracker.h"
#include "src/client/iomanager.h"
#include "src/client/request_context.h"

namespace curve {
namespace client {

// 子请求取得最终结果后经此入口完成记账，并通知所属跟踪器。
void RequestClosure::Run() {
    // 先归还本轮调度占用的在途额度，让等待发送的请求有机会继续。
    ReleaseInflightRPCToken();
    // 仅对重试期间已登记为慢请求的子请求撤销计数。
    if (CURVE_UNLIKELY(slowRequest_)) {
        // 在跟踪器可能回收当前对象之前扣减文件的慢请求数。
        MetricHelper::DecremSlowRequestNum(metric_);
    }
    // 把原上下文交给跟踪器汇总，最后一个响应可能在调用中销毁当前对象。
    tracker_->HandleResponse(reqCtx_);
}

// 调度器在普通读写发送前调用此方法，重新出队时也要重新申请额度。
void RequestClosure::GetInflightRPCToken() {
    // 未绑定管理器时跳过额度申请，也不增加文件在途计数。
    if (ioManager_ != nullptr) {
        // 文件管理器在达到在途上限时等待额度回落，再增加控制器计数。
        ioManager_->GetInflightRpcToken();
        // 取得额度后再记录文件的在途请求数，未提供指标对象时跳过统计。
        MetricHelper::IncremInflightRPC(metric_);
        // 记录本请求已申请过额度，使未经过发送路径的完成通知可跳过归还。
        ownInflight_ = true;
    }
}

// 最终完成或会话失效需要重新排队时，归还本轮发送占用的额度。
void RequestClosure::ReleaseInflightRPCToken() {
    // 仅为绑定管理器且领过额度的请求归还，释放后标记未清零，调用方须避免重复归还。
    if (ioManager_ != nullptr && ownInflight_) {
        // 减少控制器中的在途数，并通知等待额度或等待全部请求返回的线程。
        ioManager_->ReleaseInflightRpcToken();
        // 同步扣减文件在途指标，与申请成功后的计数配对。
        MetricHelper::DecremInflightRPC(metric_);
    }
}

}  // namespace client
}  // namespace curve
