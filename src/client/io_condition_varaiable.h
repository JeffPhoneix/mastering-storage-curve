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
 * File Created: Friday, 21st September 2018 11:21:15 am
 * Author: tongguangxun
 */

#ifndef SRC_CLIENT_IO_CONDITION_VARAIABLE_H_
#define SRC_CLIENT_IO_CONDITION_VARAIABLE_H_

#include <condition_variable>   //NOLINT
#include <mutex>    //NOLINT

namespace curve {
namespace client {
// IOConditionVariable是用户同步IO场景下IO等待条件变量
// 每个跟踪器用一个完成标志和一个返回值，把异步子请求的汇总结果交给同步调用者。
class IOConditionVariable {
 public:
    // 初始返回值暂置为负一，完成标志为假，等待者不会把初值当作有效结果。
    IOConditionVariable() : retCode_(-1), done_(false), mtx_(), cv_() {}

    // 该对象随跟踪器销毁，等待线程应在销毁前取走本次结果。
    ~IOConditionVariable() = default;

    /**
     * 条件变量唤醒函数，因为底层的RPC request是异步的，所以用户下发同步IO的时候需要
     * 在发送读写请求的时候暂停等待IO返回。
     * @param: retcode是当前IO的返回值
     */
    // 跟踪器完成整次同步操作后发布汇总返回值，并通知一个等待者。
    void Complete(int retcode) {
        // 与等待者共用互斥锁，使结果写入和完成标志更新作为一次状态变化被观察。
        std::unique_lock<std::mutex> lk(mtx_);
        // 先保存最终返回值，普通读写成功时为字节数，失败时为负错误码。
        retCode_ = retcode;
        // 记录已有结果可取，即使通知先于 Wait 到达也能保留完成状态。
        done_ = true;
        // 唤醒一个同步调用者，等待者重新取得锁后才能读取本次结果。
        cv_.notify_one();
    }

    /**
     * 是用户IO需要等待时候调用的函数，这个函数会在Complete被调用的时候返回
     */
    // 同步调用者等待整次操作完成，取走结果后清除本次完成状态。
    int Wait() {
        // 持同一把锁检查完成标志，避免检查与睡眠之间漏掉完成通知。
        std::unique_lock<std::mutex> lk(mtx_);
        // 已有结果时直接通过，否则释放锁等待，醒来后重新持锁复查完成标志。
        cv_.wait(lk, [&]() { return done_; });
        // 消费本次完成信号，防止下一次等待直接沿用旧结果。
        done_ = false;
        // 在锁仍保护结果时复制返回值，再由函数退出释放互斥锁。
        return retCode_;
    }

 private:
    // 当前IO的返回值
    // 保存最近一次发布的整次操作返回值，只有完成标志置位后才可消费。
    int     retCode_;

    // 当前IO是否完成
    // 表示是否存在尚未取走的结果，重复发布不会累积多个完成次数。
    bool    done_;

    // 条件变量使用的锁
    // 同时保护返回值和完成标志，协调完成回调与同步等待线程。
    std::mutex  mtx_;

    // 条件变量用于等待
    // 负责唤醒一个等待线程，通知早到时由完成标志保留可读取状态。
    std::condition_variable cv_;
};

}   // namespace client
}   // namespace curve

#endif  // SRC_CLIENT_IO_CONDITION_VARAIABLE_H_
