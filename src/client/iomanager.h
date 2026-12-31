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
 * File Created: Monday, 25th February 2019 9:52:28 am
 * Author: tongguangxun
 */

#ifndef SRC_CLIENT_IOMANAGER_H_
#define SRC_CLIENT_IOMANAGER_H_

#include "src/client/io_tracker.h"
#include "src/client/client_common.h"
#include "src/common/concurrent/concurrent.h"

namespace curve {
namespace client {

// 管理器编号通过共享原子计数器分配。
using curve::common::Atomic;

// 文件和单块管理器共用这套请求归属、发送额度与异步回收接口。
class IOManager {
 public:
    // 构造管理器时分配实例编号，供其负责的多笔 IO 共用。
    IOManager() {
        // 原子递增并取旧值作为编号，宽松内存序只用于分号，不同步其他状态。
        id_ = idRecorder_.fetch_add(1, std::memory_order_relaxed);
    }
    // 允许通过基类指针析构派生管理器，具体资源由派生类负责。
    virtual ~IOManager() = default;

    /**
     * @brief 获取当前iomanager的ID信息
     */
    // 向调用方提供当前管理器的实例标识。
    virtual IOManagerID ID() const {
        // 返回构造时取得的编号，同一管理器发出的不同 IO 可共享它。
        return id_;
    }

    /**
     * @brief 获取rpc发送令牌
     */
    // 普通读写的请求闭包在发送前通过此接口申请在途额度。
    virtual void GetInflightRpcToken() {
        // 基类不限制发送数量，文件管理器另行实现等待和计数。
        return;
    }

    /**
     * @brief 释放rpc发送令牌
     */
    // 请求闭包在结束本轮发送时通过此接口归还已申请的额度。
    virtual void ReleaseInflightRpcToken() {
        // 默认实现没有在途计数需要扣减，单块管理器沿用此行为。
        return;
    }

    /**
     * @brief 处理异步返回的response
     * @param: iotracker是当前reponse的归属
     */
    // 异步结果交给用户后，由所属管理器接收并回收本次跟踪器。
    virtual void HandleAsyncIOResponse(IOTracker* iotracker) = 0;

 protected:
    // iomanager id目的是为了让底层RPC知道自己归属于哪个iomanager
    // 保存管理器实例编号，与每笔 IO 独立分配的跟踪器编号分开。
    IOManagerID id_;

 private:
    // global id recorder
    // 所有派生管理器共用从 1 开始的编号计数器，定义在文件管理器实现中。
    static Atomic<uint64_t>   idRecorder_;
};

}   // namespace client
}   // namespace curve

#endif  // SRC_CLIENT_IOMANAGER_H_
