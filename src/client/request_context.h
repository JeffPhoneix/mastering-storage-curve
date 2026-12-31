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
 * File Created: Monday, 17th September 2018 4:19:43 pm
 * Author: tongguangxun
 */

#ifndef SRC_CLIENT_REQUEST_CONTEXT_H_
#define SRC_CLIENT_REQUEST_CONTEXT_H_

#include <butil/iobuf.h>

#include <atomic>
#include <string>

#include "src/client/client_common.h"
#include "src/client/request_closure.h"
#include "include/curve_compiler_specific.h"

namespace curve {
namespace client {

// 把克隆源文件和源块起点一起交给读写发送端或源卷读取路径。
struct RequestSourceInfo {
    // 保存源卷名称，缺块读据此选择回源读取或直接补零。
    std::string cloneFileSource;
    // 记录源块在源文件中的起始字节位置，回源时还要加块内偏移。
    uint64_t cloneFileOffset = 0;
    // 默认不向读写请求附带克隆源信息，源块起点为零也可以有效。
    bool valid = false;

    // 无需回源或源段未分配时，拆分器返回默认的无效来源。
    RequestSourceInfo() = default;
    // 拆分器确认克隆源段已分配后，传入源卷名称和源块起点。
    RequestSourceInfo(const std::string& source, uint64_t offset)
        // 同时保存两个定位参数并标记有效，供发送端决定是否填入协议字段。
        : cloneFileSource(source), cloneFileOffset(offset), valid(true) {}

    // 发送端只检查显式有效标记，不根据偏移是否为零判断来源。
    bool IsValid() const { return valid; }
};

inline std::ostream& operator<<(std::ostream& os,
                                const RequestSourceInfo& location) {
    if (location.IsValid()) {
        os << location.cloneFileSource << ":" << location.cloneFileOffset;
    } else {
        os << "empty";
    }

    return os;
}

// 一份上下文承载一个子请求的路由、数据和完成对象，重试时继续使用。
struct CURVE_CACHELINE_ALIGNMENT RequestContext {
    // 创建时领取子请求编号，同一笔用户读写拆出的各段分别取号。
    RequestContext() : id_(GetNextRequestContextId()) {}

    // 默认析构不会删除完成对象，回收请求列表时须先调用清理方法。
    ~RequestContext() = default;

    // 在子请求进入调度队列前建立与完成对象的双向关联。
    bool Init() {
        // 把当前上下文传给完成对象，使异步响应能找回原请求。
        done_ = new (std::nothrow) RequestClosure(this);
        // 完成对象分配失败时通知工厂撤销本次创建。
        return done_ != nullptr;
    }

    // 跟踪器回收请求列表时先解除上下文持有的完成对象。
    void UnInit() {
        // 释放初始化时单独分配的回调，调用前须确认没有后续重试。
        delete done_;
        // 清空已释放的指针，避免再次清理时重复删除。
        done_ = nullptr;
    }

    // chunk的ID信息，sender在发送rpc的时候需要附带其ID信息
    // 逻辑池和复制组用于查找主节点，块编号指定本次访问的目标块。
    ChunkIDInfo         idinfo_;

    // 用户IO被拆分之后，其小IO有自己的offset和length
    // 记录子请求在目标块内的起始字节偏移，每拆出一段便向后推进。
    off_t               offset_ = 0;
    // 调度器据此选择读写、快照或克隆操作，未指定的操作按失败完成。
    OpType              optype_ = OpType::UNKNOWN;
    // 记录本段请求的字节数，发送端用它限定访问范围，缺块读也按此长度补零。
    size_t              rawlength_ = 0;

    // user's single io request will split into several requests
    // subIoIndex_ is an index of serveral requests
    // 跟踪器从零顺序编号，读响应按此下标归位后再按原顺序拼接。
    uint32_t subIoIndex_ = 0;

    // read data of current request
    // 暂存本段响应附件、回源数据或补零结果，完成时交给跟踪器。
    butil::IOBuf readData_;

    // write data of current request
    // 保存从整笔写缓冲区切出的本段数据，重发时仍用这一段作为附件。
    butil::IOBuf writeData_;

    // 因为RPC都是异步发送，因此在一个Request结束时，RPC回调调用当前的done
    // 来告知当前的request结束了
    // 每个子请求持有自己的完成对象，跨多次发送保留状态，统一回收时删除。
    RequestClosure*     done_ = nullptr;

    // file id
    // 拆分器从文件元数据填入文件编号，写请求据此标识所属文件。
    uint64_t fileId_;
    // file epoch
    // 拆分器未收到文件代次时填零，发送端仅在非零时附带该代次。
    uint64_t epoch_;
    // request的版本信息
    // 普通写携带文件序列号，快照读和创建克隆块则使用各自指定的版本。
    uint64_t            seq_ = 0;

    // 这个对应的GetChunkInfo的出参
    // 借用查询方提供的结果容器，查询成功后回调向其中追加块版本号。
    ChunkInfoDetail*    chunkinfodetail_ = nullptr;

    // clone chunk请求需要携带源chunk的location及所需要创建的chunk的大小
    // 创建克隆块时传给服务端的目标块大小，单位为字节。
    uint32_t            chunksize_ = 0;
    // 保存创建克隆块所需的源块位置描述，重新发送时沿用原值。
    std::string         location_;
    // 普通读写按块计算克隆来源，未提供有效来源时省略对应协议字段。
    RequestSourceInfo   sourceInfo_;
    // create clone chunk时候用于修改chunk的correctedSn
    // 删除快照或创建克隆块时携带待修正的版本号，与请求版本分开保存。
    uint64_t            correctedSeq_ = 0;

    // 当前request context id
    // 标识当前子请求，跨重试保持不变，区别于整笔用户请求的编号。
    uint64_t            id_ = 0;

    // 统一创建上下文和配套完成对象，调用者取得空指针时须停止提交该请求。
    static RequestContext* NewInitedRequestContext() {
        // 先分配上下文，内存不足时允许工厂通过空指针报告失败。
        RequestContext* ctx = new (std::nothrow) RequestContext();
        // 只有上下文分配成功才创建完成对象，两步都成功才能交给调用方。
        if (ctx && ctx->Init()) {
            // 返回已绑定回调的上下文，调用方还需填写操作参数并关联跟踪器。
            return ctx;
        // 上下文分配失败和完成对象初始化失败共用同一条退出路径。
        } else {
            LOG(ERROR) << "Allocate or Init RequestContext Failed";
            // 回收已分配但未初始化成功的上下文，空指针也可安全删除。
            delete ctx;
            // 让拆分器或单块操作入口识别创建失败，避免调度残缺请求。
            return nullptr;
        }
    }

 private:
    // 各跟踪器创建的上下文共享此计数器，取号无需按文件分别维护。
    static std::atomic<uint64_t> requestId;

    // 并发创建子请求时，为每个上下文分配一个独立编号。
    static uint64_t GetNextRequestContextId() {
        // 原子递增并返回旧值，仅用于取号，不承担其他请求字段的发布同步。
        return requestId.fetch_add(1, std::memory_order_relaxed);
    }
};

inline std::ostream& operator<<(std::ostream& os,
                                const RequestContext& reqCtx) {
    os << "logicpool id = " << reqCtx.idinfo_.lpid_
       << ", copyset id = " << reqCtx.idinfo_.cpid_
       << ", chunk id = " << reqCtx.idinfo_.cid_
       << ", offset = " << reqCtx.offset_
       << ", length = " << reqCtx.rawlength_
       << ", sub-io index = " << reqCtx.subIoIndex_
       << ", sn = " << reqCtx.seq_
       << ", source info = " << reqCtx.sourceInfo_;

    return os;
}

}  // namespace client
}  // namespace curve

#endif  // SRC_CLIENT_REQUEST_CONTEXT_H_
