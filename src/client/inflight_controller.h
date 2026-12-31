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
 * File Created: Wednesday, 17th July 2019 12:53:17 pm
 * Author: tongguangxun
 */

#ifndef SRC_CLIENT_INFLIGHT_CONTROLLER_H_
#define SRC_CLIENT_INFLIGHT_CONTROLLER_H_

#include "src/common/concurrent/concurrent.h"

namespace curve {
namespace client {

// 两组等待各用一把标准互斥锁，分别配合额度检查和归零检查。
using curve::common::Mutex;
// 用条件变量让等待者休眠，计数减少后再唤醒复查。
using curve::common::ConditionVariable;

// 文件管理器分别用两个实例跟踪整笔 IO 的收尾和读写子请求的发送额度。
class InflightControl {
 public:
    // 初始在途数和上限均为零，领取令牌前需先配置正数上限。
    InflightControl() = default;

    // 初始化时按请求个数设置阈值，文件 IO 和 RPC 各自配置。
    void SetMaxInflightNum(uint64_t maxInflightNum) {
        // 直接保存阈值，不会唤醒等待者，调用方应在并发使用前完成设置。
        maxInflightNum_ = maxInflightNum;
    }

    /**
     * @brief 调用该接口等待inflight全部回来，这段期间是hang的,
     *        在close文件时调用
     */
    // 关闭文件时等待已登记的整笔 IO 全部销账，此处不会阻止新请求登记。
    void WaitInflightAllComeBack() {
        LOG(INFO) << "wait inflight to complete, count = " << curInflightIONum_;
        // 与最后一次扣减共用归零锁，避免检查计数后、进入等待前漏掉通知。
        std::unique_lock<std::mutex> lk(inflightAllComeBackmtx_);
        // 计数尚未归零就释放锁并休眠，醒来重新持锁检查。
        inflightAllComeBackcv_.wait(lk, [this]() {
            // 只有观察到在途数为零，关闭流程才能继续停止调度器。
            return curInflightIONum_.load(std::memory_order_acquire) == 0;
        });
        LOG(INFO) << "inflight ALL come back.";
    }

    /**
     * @brief 调用该接口等待inflight回来，这段期间是hang的
     */
    // 发送前等待在途数低于阈值，返回时尚未占用额度。
    void WaitInflightComeBack() {
        // 未达到阈值时直接通过，达到或超过阈值才进入加锁等待路径。
        if (curInflightIONum_.load(std::memory_order_acquire) >=
            maxInflightNum_) {
            // 与归还令牌的一方共用额度锁，衔接条件复查和进入等待。
            std::unique_lock<Mutex> lk(inflightComeBackmtx_);
            // 拿锁后先复查，若已有请求归还并腾出额度就无需休眠。
            inflightComeBackcv_.wait(lk, [this]() {
                // 必须严格低于上限才能通过，超额时一次归还可能仍不足以放行。
                return curInflightIONum_.load(std::memory_order_acquire) <
                       maxInflightNum_;
            });
        }
    }

    /**
     * @brief 递增inflight num
     */
    // 登记一笔在途工作，直接调用此方法不会检查上限。
    void IncremInflightNum() {
        // 原子加一计入当前实例，文件 IO 在提交异步任务前就开始计数。
        curInflightIONum_.fetch_add(1, std::memory_order_release);
    }

    /**
     * @brief 递减inflight num
     */
    // 一笔工作收尾时扣减计数，分别通知等待全部完成和等待发送额度的调用者。
    void DecremInflightNum() {
        // 先锁住额度等待路径，让扣减和通知与等待方的条件检查相互配合。
        std::lock_guard<Mutex> lk(inflightComeBackmtx_);
        {
            // 再取得归零锁，防止最后一笔完成通知落在关闭方检查和休眠之间。
            std::lock_guard<Mutex> lk(inflightAllComeBackmtx_);
            // 保留扣减前的数量，用它判断本次完成是否使计数归零。
            const auto cnt =
                // 原子扣除一笔已登记的工作，重复扣减可能使无符号计数下溢。
                curInflightIONum_.fetch_sub(1, std::memory_order_acq_rel);
            // 旧值为一表示本次扣减恰好将最后一笔在途工作销账。
            if (cnt == 1) {
                // 唤醒所有等待清空的调用者，让它们重新确认计数为零。
                inflightAllComeBackcv_.notify_all();
            }
        }
        // 释放归零锁后通知一个额度等待者，能否继续发送仍由阈值判断。
        inflightComeBackcv_.notify_one();
    }

    /**
     * WaitInflightComeBack会检查当前未返回的io数量是否超过我们限制的最大未返回inflight数量
     * 但是真正的inflight数量与上层并发调用的线程数有关。
     * 假设我们设置的maxinflight=100，上层有三个线程在同时调用GetInflightToken，
     * 如果这个时候inflight数量为99，那么并发状况下这3个线程在WaitInflightComeBack
     * 都会通过然后向下并发执行IncremInflightNum，这个时候真正的inflight为102，
     * 下一个下发的时候需要等到inflight数量小于100才能继续，也就是等至少3个IO回来才能继续
     * 下发。这个误差是可以接受的，他与scheduler一侧并发度有关，误差有上限。
     * 如果想要精确控制inflight数量，就需要在接口处加锁，让原本可以并发的逻辑变成了
     * 串行，这样得不偿失。因此我们这里选择容忍一定误差范围。
     */
    // 调度器下发读写子请求前领取令牌，并发领取时允许短暂超过阈值。
    void GetInflightToken() {
        // 先等到观察到可用额度，这一步不会为当前请求预留名额。
        WaitInflightComeBack();
        // 通过检查后再独立加一，其他调度线程可能也已通过同一次额度检查。
        IncremInflightNum();
    }

    // 子请求最终完成或因会话失效重新排队前，归还已领取的发送额度。
    void ReleaseInflightToken() {
        // 通过统一扣减路径通知等待者，调用方负责让归还与领取配对。
        DecremInflightNum();
    }

    /**
     * @brief Get current inflight io num, only use in test code
     */
    uint64_t GetCurrentInflightNum() const {
        return curInflightIONum_.load(std::memory_order_acquire);
    }

 private:
    // 以请求个数表示放行阈值，默认零会使等待额度的条件始终不成立。
    uint64_t              maxInflightNum_ = 0;
    // 记录本实例已登记且尚未归还的数量，初始没有在途工作。
    std::atomic<uint64_t> curInflightIONum_{0};

    // 协调发送方等待额度与完成方扣减计数，快速检查和递增不持此锁。
    Mutex                 inflightComeBackmtx_;
    // 每次归还通知一个等待发送的调用者，由它复查是否已低于阈值。
    ConditionVariable     inflightComeBackcv_;
    // 协调关闭方等待归零与完成方最后一次扣减，扣减时在额度锁之后取得。
    Mutex                 inflightAllComeBackmtx_;
    // 计数从一降到零时广播，供等待全部工作结束的调用者使用。
    ConditionVariable     inflightAllComeBackcv_;
};

}   //  namespace client
}   //  namespace curve

#endif  // SRC_CLIENT_INFLIGHT_CONTROLLER_H_
