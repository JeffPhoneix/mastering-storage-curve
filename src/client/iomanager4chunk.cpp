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
 * File Created: Wednesday, 26th December 2018 3:48:08 pm
 * Author: tongguangxun
 */
#include "include/curve_compiler_specific.h"
#include "src/client/client_config.h"
#include "src/client/iomanager4chunk.h"
#include "src/client/io_tracker.h"
#include "src/client/splitor.h"

namespace curve {
namespace client {
// 构造时由基类分配编号，调度器留到取得客户端配置后再创建。
IOManager4Chunk::IOManager4Chunk() {
}

// 快照客户端备好元数据服务连接后，在这里建立单块请求的调度路径。
bool IOManager4Chunk::Initialize(IOOption ioOpt, MDSClient* mdsclient) {
    // 留存本次 IO 配置，供缓存、拆分器和调度器分别取用。
    ioopt_ = ioOpt;
    // 让本地路由缓存借用快照客户端持有的元数据客户端。
    mc_.Init(ioopt_.metaCacheOpt, mdsclient);
    // 更新共享拆分上限，单块快照读会按配置的 KiB 数换算成字节切片。
    Splitor::Init(ioopt_.ioSplitOpt);
    // 为当前管理器单独分配调度器，分配失败时取得空指针。
    scheduler_ = new (std::nothrow) RequestScheduler();
    // 分配失败时短路跳过初始化，与调度器初始化失败共用清理出口。
    if (scheduler_ == nullptr ||
        // 用本地缓存准备队列、工作线程和复制组客户端，不绑定文件指标。
        -1 == scheduler_->Init(ioopt_.reqSchdulerOpt, &mc_, nullptr)) {
        LOG(ERROR) << "Init scheduler_ failed!";
        // 释放已分配但未能初始化的调度器，空指针也可安全删除。
        delete scheduler_;
        // 清除失效地址，避免把失败的调度器留作后续请求入口。
        scheduler_ = nullptr;
        // 通知快照客户端初始化失败，此前写入的共享拆分配置仍保留。
        return false;
    }

    // 调度资源就绪后启动工作线程，让队列中的请求能够被取出发送。
    scheduler_->Run();
    // 向快照客户端报告单块调度路径已启动。
    return true;
}

// 快照客户端关闭元数据连接前，先拆除使用该连接的调度器。
void IOManager4Chunk::UnInitialize() {
    // 关闭调度入口并等待消费线程退出，已发出的 RPC 仍由回调链收尾。
    scheduler_->Fini();
    // 工作线程停止后再释放其使用的调度器。
    delete scheduler_;
    // 清空调度器地址，后续使用前需要重新初始化。
    scheduler_ = nullptr;
}

// 按指定快照版本异步读取目标块内的一段数据。
int IOManager4Chunk::ReadSnapChunk(const ChunkIDInfo& chunkidinfo,
                                   uint64_t seq,
                                   uint64_t offset,
                                   uint64_t len,
                                   char* buf,
                                   SnapCloneClosure* scc) {
    // 跟踪器需要跨越入口返回继续接收分片结果，因此由堆分配并绑定当前管理器。
    IOTracker* temp = new IOTracker(this, &mc_, scheduler_);
    // 指定调用方提供的是原始内存，收齐分片后要把拼接结果复制到该地址。
    temp->SetUserDataType(UserDataType::RawBuffer);
    // 传入块内字节偏移、读取字节数和闭包，由跟踪器拆分并登记各片顺序。
    temp->ReadSnapChunk(chunkidinfo, seq, offset, len, buf, scc);
    // 此处固定返回零，实际读取长度或负错误码由闭包接收。
    return 0;
}

// 同步请求删除目标块的快照，或在没有快照时修正版本号。
int IOManager4Chunk::DeleteSnapChunkOrCorrectSn(const ChunkIDInfo &chunkidinfo,
    uint64_t correctedSeq) {

    // 调用方会等待最终结果，因此可在当前栈帧内保存跟踪器。
    IOTracker temp(this, &mc_, scheduler_);
    // 把修正版本号随目标块标识交给下层，由块服务判断执行哪种操作。
    temp.DeleteSnapChunkOrCorrectSn(chunkidinfo, correctedSeq);
    // 等待唯一请求完成，创建或调度失败也会通过完成信号返回负错误码。
    return temp.Wait();
}

// 同步查询目标块的版本列表，供快照任务选择要转储的版本。
int IOManager4Chunk::GetChunkInfo(const ChunkIDInfo &chunkidinfo,
                                  ChunkInfoDetail *chunkInfo) {
    // 用栈上跟踪器维持查询上下文，直到结果已经发布。
    IOTracker temp(this, &mc_, scheduler_);
    // 把调用方的输出对象交给查询回调，成功时向版本列表追加序列号。
    temp.GetChunkInfo(chunkidinfo, chunkInfo);
    // 等待回调填写结果后返回状态，调用方据此决定能否使用版本列表。
    return temp.Wait();
}

// 为目标块发起延迟克隆创建，源数据的位置随请求传递。
int IOManager4Chunk::CreateCloneChunk(const std::string &location,
    const ChunkIDInfo &chunkidinfo, uint64_t sn, uint64_t correntSn,
    uint64_t chunkSize, SnapCloneClosure* scc) {

    // 为异步创建保留独立跟踪器，闭包执行结束后由管理器回收。
    IOTracker* temp = new IOTracker(this, &mc_, scheduler_);
    // 分别传递源位置、目标块序列号、修正版本号和完整块的字节大小。
    temp->CreateCloneChunk(location, chunkidinfo, sn,
                           correntSn, chunkSize, scc);
    // 创建入口固定返回零，块已存在等实际结果由闭包报告。
    return 0;
}

// 发起指定块内字节区间的数据恢复，不在当前线程等待恢复结束。
int IOManager4Chunk::RecoverChunk(const ChunkIDInfo& chunkIdInfo,
                                  uint64_t offset, uint64_t len,
                                  SnapCloneClosure* scc) {
    // 让堆上的跟踪器持续关联恢复请求与当前管理器的缓存和调度器。
    IOTracker* ioTracker = new IOTracker(this, &mc_, scheduler_);
    // 将块内起点和字节数交给单个恢复请求，由闭包接收最终状态。
    ioTracker->RecoverChunk(chunkIdInfo, offset, len, scc);
    // 返回零仅表示已调用恢复入口，恢复失败仍可由闭包报告。
    return 0;
}

// 跟踪器交付异步结果后回到所属管理器完成资源回收。
void IOManager4Chunk::HandleAsyncIOResponse(IOTracker* iotracker) {
    // 此时子请求已清理且用户闭包已返回，只需删除本次堆上跟踪器。
    delete iotracker;
}

}   // namespace client
}   // namespace curve
