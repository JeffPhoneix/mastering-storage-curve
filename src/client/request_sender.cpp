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
 * Created Date: 18-9-25
 * Author: wudemiao
 */

#include "src/client/request_sender.h"
#include <glog/logging.h>

#include <algorithm>

#include "proto/chunk.pb.h"
#include "src/common/timeutility.h"
#include "src/client/request_closure.h"
#include "src/common/location_operator.h"

namespace curve {
namespace client {

using curve::chunkserver::ChunkRequest;
using curve::chunkserver::ChunkResponse;
using curve::chunkserver::ChunkService_Stub;
using curve::chunkserver::GetChunkInfoRequest;
using curve::chunkserver::GetChunkInfoResponse;
using curve::common::TimeUtility;
using ::google::protobuf::Closure;

// 按本次投递的操作类型更新文件级 RPC 请求计数。
inline void RequestSender::UpdateRpcRPS(ClientClosure* done,
                                        OpType type) const {
    // 从本次网络回调取回跨重试复用的子请求回调。
    RequestClosure* request = static_cast<RequestClosure*>(done->GetClosure());
    // 指标对象存在时仅普通读写累加请求数，重发也会再次计数。
    MetricHelper::IncremRPCRPSCount(request->GetMetric(), type);
}

// 给本次 RPC 设置超时，并让完成回调持有应答处理所需的对象和节点信息。
inline void RequestSender::SetRpcStuff(
    ClientClosure* done, brpc::Controller* cntl,
    google::protobuf::Message* rpcResponse) const {
    // 从原子请求回调读取此前重试计算出的超时时间。
    RequestClosure* request = static_cast<RequestClosure*>(done->GetClosure());
    // 以毫秒设置本次控制器的等待上限。
    cntl->set_timeout_ms(
        // 退避后的超时与配置基础值取较大者，首次请求的零值不会缩短等待时间。
        std::max(request->GetNextTimeoutMS(),
                 iosenderopt_.failRequestOpt.chunkserverRPCTimeoutMS));

    // 把控制器交给回调，完成时由它检查传输错误并回收控制器。
    done->SetCntl(cntl);
    // 由具体回调接管响应对象，查询块信息时使用专用响应类型。
    done->SetResponse(rpcResponse);
    // 记录实际投递的节点 ID，传输失败时据此检查缓存中的发送器。
    done->SetChunkServerID(chunkServerId_);
    // 保留本次目标地址，供回调按节点和地址维护超时记录。
    done->SetChunkServerEndPoint(serverEndPoint_);
}

// 为指定块服务器建立可复用的 RPC 通道并配置失败重试策略。
int RequestSender::Init(const IOSenderOption& ioSenderOpt) {
    // 使用构造时保存的目标地址和默认通道选项，非零表示初始化失败。
    if (0 != channel_.Init(serverEndPoint_, NULL)) {
        LOG(ERROR) << "failed to init channel to server, id: " << chunkServerId_
                   << ", "<< serverEndPoint_.ip << ":" << serverEndPoint_.port;
        // 通知管理器放弃缓存这个尚不可用的发送器。
        return -1;
    }
    // 通道初始化成功后保存发送选项，后续请求从中读取基础超时。
    iosenderopt_ = ioSenderOpt;
    // 更新各类客户端回调共享的失败处理选项并重新计算退避参数。
    ClientClosure::SetFailureRequestOption(iosenderopt_.failRequestOpt);

    // 此时发送器可以入池供同一节点的请求复用。
    return 0;
}

// 向选定的块服务器异步读取当前块内的一段数据。
int RequestSender::ReadChunk(const ChunkIDInfo& idinfo,
                             uint64_t sn,
                             off_t offset,
                             size_t length,
                             const RequestSourceInfo& sourceInfo,
                             ClientClosure *done) {
    // 普通读忽略传入的文件版本，只有快照读需要指定读取版本。
    (void)sn;
    // 投递前由守卫负责回调，交给 RPC 框架后解除守卫责任。
    brpc::ClosureGuard doneGuard(done);
    // 为这次读单独分配控制器，响应附件会随它交给读回调。
    brpc::Controller *cntl = new brpc::Controller();
    // 为服务端返回的读状态和重定向信息预留响应对象。
    ChunkResponse *response = new ChunkResponse();

    // 按普通读统计本次发送尝试。
    UpdateRpcRPS(done, OpType::READ);
    // 设置读超时并把控制器、响应和目标节点绑定到读回调。
    SetRpcStuff(done, cntl, response);

    // 构造只描述读取目标和范围的请求头。
    ChunkRequest request;
    // 指定普通读操作，读取当前块数据。
    request.set_optype(curve::chunkserver::CHUNK_OP_TYPE::CHUNK_OP_READ);
    // 用逻辑池 ID 限定副本组所在的池。
    request.set_logicpoolid(idinfo.lpid_);
    // 在该池内指定负责此次读取的副本组。
    request.set_copysetid(idinfo.cpid_);
    // 指定副本组内需要读取的块。
    request.set_chunkid(idinfo.cid_);
    // 填入相对于块起点的字节偏移。
    request.set_offset(offset);
    // 声明本次需要取回的字节数。
    request.set_size(length);

    // 仅当拆分阶段标记克隆源有效时，才附带源文件定位信息。
    if (sourceInfo.IsValid()) {
        // 告知服务端缺失数据对应的克隆源文件。
        request.set_clonefilesource(sourceInfo.cloneFileSource);
        // 传入该块在源文件中的字节起点，块内读偏移已单独填写。
        request.set_clonefileoffset(sourceInfo.cloneFileOffset);
    }

    // 让块服务代理复用当前目标节点的通道。
    ChunkService_Stub stub(&channel_);
    // 交出回调并异步发起读取，成功后读回调从响应附件取数据。
    stub.ReadChunk(cntl, &request, response, doneGuard.release());

    // 这里只表示已调用读接口，读取结果随后由回调报告。
    return 0;
}

// 把一个写子请求的范围、版本和数据交给选定的块服务器。
int RequestSender::WriteChunk(const ChunkIDInfo& idinfo,
                              uint64_t fileId,
                              uint64_t epoch,
                              uint64_t sn,
                              const butil::IOBuf& data,
                              off_t offset,
                              size_t length,
                              const RequestSourceInfo& sourceInfo,
                              ClientClosure *done) {
    // 先托管写回调，防止投递前退出时遗漏完成通知。
    brpc::ClosureGuard doneGuard(done);
    // 本次写独占控制器，用它承载写数据附件和传输状态。
    brpc::Controller *cntl = new brpc::Controller();
    // 为写结果及可能返回的新领导节点地址分配响应对象。
    ChunkResponse *response = new ChunkResponse();

    DVLOG(9) << "Sending request, buf header: "
             << " buf: " << *(unsigned int *)(data.fetch1());

    // 每次尝试发送写 RPC 都计入文件的写请求数。
    UpdateRpcRPS(done, OpType::WRITE);
    // 采用当前重试超时，并把本次目标和响应交给写回调。
    SetRpcStuff(done, cntl, response);

    // 请求头描述写入位置和版本，实际数据另附在控制器上。
    ChunkRequest request;
    // 指定写操作，使服务端按写请求处理附件。
    request.set_optype(curve::chunkserver::CHUNK_OP_TYPE::CHUNK_OP_WRITE);
    // 填写目标块所属的逻辑池。
    request.set_logicpoolid(idinfo.lpid_);
    // 指定承担此次写入的副本组。
    request.set_copysetid(idinfo.cpid_);
    // 定位该副本组中要修改的块。
    request.set_chunkid(idinfo.cid_);
    // 携带文件当前版本号，供服务端处理写入时的版本关系。
    request.set_sn(sn);
    // 以块起点为基准填写本次写入的字节偏移。
    request.set_offset(offset);
    // 声明这段写数据的字节数，发送器不会按此值裁剪附件。
    request.set_size(length);
    // 始终携带文件 ID，供服务端按文件检查写入权限代次。
    request.set_fileid(fileId);
    // 代次为零时省略该可选字段，服务端按字段是否存在决定是否校验。
    if (epoch != 0) {
        // 传入非零代次，过旧的写请求会被服务端拒绝。
        request.set_epoch(epoch);
    }

    // 只有有效的克隆源才需要随写请求一起传给服务端。
    if (sourceInfo.IsValid()) {
        // 提供克隆源文件名，便于定位尚未恢复的数据。
        request.set_clonefilesource(sourceInfo.cloneFileSource);
        // 填写目标块对应的源文件字节起点，与本次块内写偏移分开传递。
        request.set_clonefileoffset(sourceInfo.cloneFileOffset);
    }

    // 把整个写缓冲区追加到请求附件，原请求仍保留重试所需的数据。
    cntl->request_attachment().append(data);
    // 在已选节点的通道上创建本次写调用的服务代理。
    ChunkService_Stub stub(&channel_);
    // 把写回调移交给 RPC 框架，由回调判断成功、重定向或重试。
    stub.WriteChunk(cntl, &request, response, doneGuard.release());

    // 返回零仅表示发起了调用，整笔写仍要等待各子请求完成。
    return 0;
}

// 按指定版本异步读取块快照中的一段数据。
int RequestSender::ReadChunkSnapshot(const ChunkIDInfo& idinfo,
                                     uint64_t sn,
                                     off_t offset,
                                     size_t length,
                                     ClientClosure *done) {
    // 投递前由守卫托管这次快照读回调。
    brpc::ClosureGuard doneGuard(done);
    // 为快照读分配独立控制器，供回调读取传输结果和数据附件。
    brpc::Controller *cntl = new brpc::Controller();
    // 保留快照读取状态，供异步回调判断是否需要重试。
    ChunkResponse *response = new ChunkResponse();

    // 传入快照读类型，当前指标实现不会把它记入普通读请求数。
    UpdateRpcRPS(done, OpType::READ_SNAP);
    // 为快照读取设置本次超时和完成回调所需的节点信息。
    SetRpcStuff(done, cntl, response);

    // 构造同时携带块标识、快照版本和读取范围的请求。
    ChunkRequest request;
    // 选择快照读操作，区别于读取当前块。
    request.set_optype(curve::chunkserver::CHUNK_OP_TYPE::CHUNK_OP_READ_SNAP);
    // 确定保存目标块的逻辑池。
    request.set_logicpoolid(idinfo.lpid_);
    // 指定处理快照读取的副本组。
    request.set_copysetid(idinfo.cpid_);
    // 选择需要读取历史版本的块。
    request.set_chunkid(idinfo.cid_);
    // 明确要读取的快照版本，普通读路径会省略此字段。
    request.set_sn(sn);
    // 填写快照块内的起始字节位置。
    request.set_offset(offset);
    // 指定本次快照读取的字节数。
    request.set_size(length);
    // 复用目标节点通道访问块快照服务。
    ChunkService_Stub stub(&channel_);
    // 异步发送并移交快照读回调，成功时从响应附件取回数据。
    stub.ReadChunkSnapshot(cntl, &request, response, doneGuard.release());

    // 调用返回时尚不能据此认定快照数据已到达。
    return 0;
}

// 向服务端提交删除快照或修正块版本的统一请求。
int RequestSender::DeleteChunkSnapshotOrCorrectSn(const ChunkIDInfo& idinfo,
                                                  uint64_t correctedSn,
                                                  ClientClosure* done) {
    // 在服务代理接手前保管删除快照的完成回调。
    brpc::ClosureGuard doneGuard(done);
    // 单独保存本次删除或修正操作的超时和传输状态。
    brpc::Controller *cntl = new brpc::Controller();
    // 用块响应接收服务端执行结果。
    ChunkResponse *response = new ChunkResponse();

    // 按删除快照类型调用指标入口，不计入普通读写次数。
    UpdateRpcRPS(done, OpType::DELETE_SNAP);
    // 把本次超时、响应和目标节点交给删除快照回调。
    SetRpcStuff(done, cntl, response);

    // 构造按块定位的请求，此操作无需传递数据区间。
    ChunkRequest request;
    // 使用删除快照操作码，由服务端结合块状态决定是否修正版本。
    request.set_optype(curve::chunkserver::CHUNK_OP_TYPE::CHUNK_OP_DELETE_SNAP);
    // 指定待处理快照所属的逻辑池。
    request.set_logicpoolid(idinfo.lpid_);
    // 定位持有该快照的副本组。
    request.set_copysetid(idinfo.cpid_);
    // 指定需要清理快照或修正版本的块。
    request.set_chunkid(idinfo.cid_);
    // 携带待修正的版本号，供未产生快照等情形使用。
    request.set_correctedsn(correctedSn);
    // 通过当前块服务器的通道调用快照清理接口。
    ChunkService_Stub stub(&channel_);
    // 移交回调并发起统一操作，客户端无需先查询快照是否存在。
    stub.DeleteChunkSnapshotOrCorrectSn(cntl,
                                        &request,
                                        response,
                                        doneGuard.release());
    // 最终清理或修正结果由异步回调传回。
    return 0;
}

// 按块标识查询服务端保存的版本信息。
int RequestSender::GetChunkInfo(const ChunkIDInfo& idinfo,
                                ClientClosure *done) {
    // 先由守卫负责查询回调，待异步接口接手。
    brpc::ClosureGuard doneGuard(done);
    // 为本次查询独立设置传输状态和超时。
    brpc::Controller *cntl = new brpc::Controller();
    // 专用响应除了操作状态，还能返回多个块版本号。
    GetChunkInfoResponse *response = new GetChunkInfoResponse();

    // 查询类型不参与当前普通读写请求计数。
    UpdateRpcRPS(done, OpType::GET_CHUNK_INFO);
    // 通过查询回调重载的响应接管接口保存专用响应对象。
    SetRpcStuff(done, cntl, response);

    // 使用专用查询消息，仅凭逻辑池、副本组和块标识定位。
    GetChunkInfoRequest request;
    // 限定待查询块所在的逻辑池。
    request.set_logicpoolid(idinfo.lpid_);
    // 指定提供块信息的副本组。
    request.set_copysetid(idinfo.cpid_);
    // 选定需要列出版本号的块。
    request.set_chunkid(idinfo.cid_);
    // 在已有通道上创建块信息查询代理。
    ChunkService_Stub stub(&channel_);
    // 交出查询回调，成功后由它逐项追加返回的版本号。
    stub.GetChunkInfo(cntl, &request, response, doneGuard.release());
    // 版本列表由回调填写，调用返回值不包含查询内容。
    return 0;
}

// 按源位置和两个版本号创建延迟恢复数据的克隆块。
int RequestSender::CreateCloneChunk(const ChunkIDInfo& idinfo,
                                ClientClosure *done,
                                const std::string &location,
                                uint64_t correntSn,
                                uint64_t sn,
                                uint64_t chunkSize) {
    // 在创建请求交给框架前托管克隆完成回调。
    brpc::ClosureGuard doneGuard(done);
    // 为本次创建操作保留独立的控制器和超时状态。
    brpc::Controller *cntl = new brpc::Controller();
    // 接收克隆块创建状态及可能的重定向信息。
    ChunkResponse *response = new ChunkResponse();

    // 以创建克隆块类型进入指标分发，不增加普通写请求数。
    UpdateRpcRPS(done, OpType::CREATE_CLONE);
    // 将创建请求的控制器、响应和节点身份绑定到克隆回调。
    SetRpcStuff(done, cntl, response);

    // 构造描述目标块和克隆来源的请求，无需附带整块数据。
    ChunkRequest request;
    // 选择创建克隆块操作，后续按范围恢复数据另有接口。
    request.set_optype(
        curve::chunkserver::CHUNK_OP_TYPE::CHUNK_OP_CREATE_CLONE);
    // 填写克隆目标所在的逻辑池。
    request.set_logicpoolid(idinfo.lpid_);
    // 指定负责创建目标块的副本组。
    request.set_copysetid(idinfo.cpid_);
    // 标识要建立的克隆块。
    request.set_chunkid(idinfo.cid_);
    // 原样传递带来源类型的定位串，供服务端找到源数据。
    request.set_location(location);
    // 调用方在修正版本之后传入块版本，此处写入块序列号字段。
    request.set_sn(sn);
    // 位置参数中先传入的版本用于修正块版本，不能与块序列号互换。
    request.set_correctedsn(correntSn);
    // 按字节声明整个克隆块的大小，协议中的大小字段为无符号 32 位。
    request.set_size(chunkSize);

    // 复用选定节点的通道投递克隆元数据。
    ChunkService_Stub stub(&channel_);
    // 异步发起克隆块创建并将完成责任交给克隆回调。
    stub.CreateCloneChunk(cntl, &request, response, doneGuard.release());

    // 此次返回不能说明克隆块的数据已经全部恢复。
    return 0;
}

// 要求服务端恢复克隆块内指定字节区间的数据。
int RequestSender::RecoverChunk(const ChunkIDInfo& idinfo,
                                ClientClosure *done,
                                uint64_t offset,
                                uint64_t len) {
    // 在发出恢复请求以前由守卫保管完成回调。
    brpc::ClosureGuard doneGuard(done);
    // 为该恢复区间分配独立的 RPC 控制器。
    brpc::Controller *cntl = new brpc::Controller();
    // 预留块响应以接收服务端恢复状态。
    ChunkResponse *response = new ChunkResponse();

    // 按恢复操作分发指标，当前实现不将其计作普通读写。
    UpdateRpcRPS(done, OpType::RECOVER_CHUNK);
    // 把恢复请求的超时、应答对象和目标节点交给回调。
    SetRpcStuff(done, cntl, response);

    // 恢复请求只需描述目标块和范围，不重复携带创建时的源位置。
    ChunkRequest request;
    // 指定恢复操作，要求服务端补齐目标区间的数据。
    request.set_optype(curve::chunkserver::CHUNK_OP_TYPE::CHUNK_OP_RECOVER);
    // 定位克隆块所在的逻辑池。
    request.set_logicpoolid(idinfo.lpid_);
    // 选择负责恢复数据的副本组。
    request.set_copysetid(idinfo.cpid_);
    // 指定需要补齐数据的克隆块。
    request.set_chunkid(idinfo.cid_);
    // 传入块内起始字节偏移，协议字段只能容纳无符号 32 位值。
    request.set_offset(offset);
    // 填写待恢复的字节数，调用方传入的长度须能由协议字段表示。
    request.set_size(len);

    // 在当前目标节点的通道上创建恢复操作代理。
    ChunkService_Stub stub(&channel_);
    // 发出异步恢复请求，由恢复回调决定结束或重新投递。
    stub.RecoverChunk(cntl, &request, response, doneGuard.release());

    // 返回零不代表该区间已经恢复完成。
    return 0;
}

// 用新的节点身份和地址重新初始化现有发送器。
int RequestSender::ResetSender(ChunkServerID chunkServerId,
                               butil::EndPoint serverEndPoint) {
    // 先替换节点 ID，后续回调将按这个标识记录节点状态。
    chunkServerId_ = chunkServerId;
    // 同步替换初始化通道所用的目标地址。
    serverEndPoint_ = serverEndPoint;
    // 沿用已保存的发送选项并透传初始化结果，失败时不回滚上述字段。
    return Init(iosenderopt_);
}

}   // namespace client
}   // namespace curve
