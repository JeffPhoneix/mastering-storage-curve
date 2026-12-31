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
 * File Created: Monday, 17th September 2018 3:22:06 pm
 * Author: tongguangxun
 */
#ifndef SRC_CLIENT_IO_TRACKER_H_
#define SRC_CLIENT_IO_TRACKER_H_

#include <butil/iobuf.h>

#include <atomic>
#include <string>
#include <unordered_set>
#include <vector>

#include "include/client/libcurve.h"
#include "include/curve_compiler_specific.h"
#include "proto/chunk.pb.h"
#include "src/client/client_common.h"
#include "src/client/io_condition_varaiable.h"
#include "src/client/mds_client.h"
#include "src/client/metacache.h"
#include "src/client/request_context.h"
#include "src/client/request_scheduler.h"
#include "src/common/throttle.h"

namespace curve {
namespace client {

using curve::common::Throttle;

// 管理器提供在途请求控制，并负责回收异步跟踪器。
class IOManager;
// 文件段对象承载读写与后台丢弃之间的锁。
class FileSegment;
// 延迟任务管理器接收满足整段丢弃条件的段索引。
class DiscardTaskManager;

// IOTracker用于跟踪一个用户IO，因为一个用户IO可能会跨chunkserver，
// 因此在真正下发的时候会被拆分成多个小IO并发的向下发送，因此我们需要
// 跟踪发送的request的执行情况。
// 每个实例汇总一笔用户操作的分片结果，并按调用方式交付一次。
class CURVE_CACHELINE_ALIGNMENT IOTracker {
    // 允许拆分器直接登记需要归还的段锁和可丢弃的段索引。
    friend class Splitor;

 public:
    // 借用管理器、缓存和调度器，文件统计可省略，默认允许条带拆分。
    IOTracker(IOManager* iomanager,
              MetaCache* mc,
              RequestScheduler* scheduler,
              FileMetric* clientMetric = nullptr,
              bool disableStripe = false);

    // 子请求由完成路径显式释放，析构时只执行成员自身的清理。
    ~IOTracker() = default;

    /**
     * @brief StartRead同步读
     * @param buf 读缓冲区
     * @param offset 读偏移
     * @param length 读长度
     * @param mdsclient 透传给splitor，与mds通信
     * @param fileInfo 当前io对应文件的基本信息
     */
    // 启动指定文件字节区间的同步读，调用方再通过等待接口取得结果。
    void StartRead(void* buf, off_t offset, size_t length, MDSClient* mdsclient,
                   const FInfo_t* fileInfo, Throttle* throttle = nullptr);

    /**
     * @brief StartWrite同步写
     * @param buf 写缓冲区
     * @param offset 写偏移
     * @param length 写长度
     * @param mdsclient 透传给splitor，与mds通信
     * @param fileInfo 当前io对应文件的基本信息
     */
    // 启动携带文件版本的同步写，输入数据需保持有效直至完成。
    void StartWrite(const void* buf, off_t offset, size_t length,
                    MDSClient* mdsclient, const FInfo_t* fileInfo,
                    const FileEpoch* fEpoch,
                    Throttle* throttle = nullptr);

    /**
     * @brief start an async read operation
     * @param ctx async read context
     * @param mdsclient used to communicate with MDS
     * @param fileInfo current file info
     */
    // 从异步上下文取得读目标和字节区间，结束时回填结果并回调。
    void StartAioRead(CurveAioContext* ctx, MDSClient* mdsclient,
                      const FInfo_t* fileInfo, Throttle* throttle = nullptr);

    /**
     * @brief start an async write operation
     * @param ctx async write context
     * @param mdsclient used to communicate with MDS
     * @param fileInfo current file info
     * @param fEpoch  file epoch info
     */
    // 异步写沿用文件版本和可选限流器，最终结果由上下文回调交付。
    void StartAioWrite(CurveAioContext* ctx, MDSClient* mdsclient,
                       const FInfo_t* fileInfo,
                       const FileEpoch* fEpoch, Throttle* throttle = nullptr);

    // 同步标记待丢弃的文件字节区间，返回时后台释放可能尚未执行。
    void StartDiscard(off_t offset, size_t length, MDSClient* mdsclient,
                      const FInfo_t* fileInfo, DiscardTaskManager* taskManager);

    // 异步通知丢弃标记流程结束，回调不代表文件段已释放。
    void StartAioDiscard(CurveAioContext* ctx, MDSClient* mdsclient,
                         const FInfo_t* fileInfo,
                         DiscardTaskManager* taskManager);

    /**
     * chunk相关接口是提供给snapshot使用的，上层的snapshot和file
     * 接口是分开的，在IOTracker这里会将其统一，这样对下层来说不用
     * 感知上层的接口类别。
     * @param:chunkidinfo 目标chunk
     * @param: seq是快照版本号
     * @param: offset是快照内的offset
     * @param: len是要读取的长度
     * @param: buf是读取缓冲区
     * @param: scc是异步回调
     */
    // 按目标块和快照版本读取块内字节区间，汇总后通过闭包通知。
    void ReadSnapChunk(const ChunkIDInfo &cinfo,
                     uint64_t seq,
                     uint64_t offset,
                     uint64_t len,
                     char *buf,
                     SnapCloneClosure* scc);
    /**
     * 删除此次转储时产生的或者历史遗留的快照
     * 如果转储过程中没有产生快照，则修改chunk的correctedSn
     * @param:chunkidinfo 目标chunk
     * @param: seq是需要修正的版本号
     */
    // 提交单块快照删除或版本修正，调用者等待最终状态。
    void DeleteSnapChunkOrCorrectSn(const ChunkIDInfo &cinfo,
                     uint64_t correctedSeq);
    /**
     * 获取chunk的版本信息，chunkInfo是出参
     * @param:chunkidinfo 目标chunk
     * @param: chunkInfo是快照的详细信息
     */
    // 提交块版本查询，调用方应保持输出对象有效直至等待返回。
    void GetChunkInfo(const ChunkIDInfo &cinfo,
                     ChunkInfoDetail *chunkInfo);

    /**
     * @brief lazy 创建clone chunk
     * @param:location 数据源的url
     * @param:chunkidinfo 目标chunk
     * @param:sn chunk的序列号
     * @param:correntSn CreateCloneChunk时候用于修改chunk的correctedSn
     * @param:chunkSize chunk的大小
     * @param: scc是异步回调
     */
    // 携带数据源、目标版本、修正版本和块字节大小创建克隆块。
    void CreateCloneChunk(const std::string& location,
                          const ChunkIDInfo& chunkidinfo, uint64_t sn,
                          uint64_t correntSn, uint64_t chunkSize,
                          SnapCloneClosure* scc);

    /**
     * @brief 实际恢复chunk数据
     * @param:chunkidinfo chunkidinfo
     * @param:offset 偏移
     * @param:len 长度
     * @param:chunkSize chunk的大小
     * @param: scc是异步回调
     */
    // 恢复目标块内指定范围，闭包接收状态而非恢复字节数。
    void RecoverChunk(const ChunkIDInfo& chunkIdInfo, uint64_t offset,
                      uint64_t len, SnapCloneClosure* scc);

    /**
     * Wait用于同步接口等待，因为用户下来的IO被client内部线程接管之后
     * 调用就可以向上返回了，但是用户的同步IO语意是要等到结果返回才能向上
     * 返回的，因此这里的Wait会让用户线程等待。
     * @return: 返回读写信息，异步IO的时候返回0或-1.0代表成功，-1代表失败
     *          同步IO返回length或-1，length代表真实读写长度，-1代表读写失败
     */
    // 同步取得最终结果，成功读写返回字节数，失败返回负的客户端错误码。
    int Wait();

    /**
     * 每个request都要有自己的OP类型，这里提供接口可以在io拆分的时候获取类型
     */
    // 拆分器据此区分读、写和丢弃，并给子请求选择操作类型。
    OpType Optype() {return type_;}

    // 设置操作类型，测试使用
    void SetOpType(OpType type) { type_ = type; }

    /**
     * 因为client的IO都是异步发送的，且一个IO被拆分成多个Request，因此在异步
     * IO返回后就应该告诉IOTracker当前request已经返回，这样tracker可以处理
     * 返回的request。
     * @param: 待处理的异步request
     */
    // 每个子请求在最终完成时报告一次，最后一个负责触发整笔收尾。
    void HandleResponse(RequestContext* reqctx);

    /**
     * 获取当前tracker id信息
     */
    // 允许下层通过请求闭包找到整笔操作的关联编号。
    uint64_t GetID() const {
        // 同一笔操作的所有分片共享这个跟踪编号。
        return id_;
    }

    // set user data type
    // 在启动读写前声明用户指针指向原始内存还是分段缓冲区。
    void SetUserDataType(const UserDataType dataType) {
        // 写入包装和读取交付都依照这一类型解释指针。
        userDataType_ = dataType;
    }

    /**
     * @brief prepare space to store read data
     * @param subIoCount #space to store read data
     */
    // 根据拆分结果一次性准备所有读分片的存储位置。
    void PrepareReadIOBuffers(const uint32_t subIoCount) {
        // 分发前固定容器大小，使回调可以直接写入各自的槽位。
        readDatas_.resize(subIoCount);
    }

    // 按拆分时分配的下标登记一个返回分片。
    void SetReadData(const uint32_t subIoIndex, const butil::IOBuf& data) {
        // 保存分片的缓冲区引用，后续按下标顺序拼接。
        readDatas_[subIoIndex] = data;
    }

    // 供拆分器判断本次操作是否必须绕过条带映射。
    bool IsStripeDisabled() const {
        // 值为真时即使文件配置了条带也走普通布局。
        return disableStripe_;
    }

    // 由文件管理器初始化共享的丢弃任务延迟配置。
    static void InitDiscardOption(const DiscardOption& opt);

 private:
    // 在文件读写收尾时按加锁记录逐次释放段读锁。
    void ReleaseAllSegmentLocks();

    /**
     * 当IO返回的时候调用done，由done负责向上返回
     */
    // 归还段锁、汇集结果并销毁子请求，最后唤醒等待者或回调。
    void Done();

    /**
     * 在io拆分或者，io分发失败的时候需要调用，设置返回状态，并向上返回
     */
    // 启动失败时设置通用错误并直接收尾，无需等分片计数归零。
    void ReturnOnFail();
    /**
     * 用户下来的大IO会被拆分成多个子IO，这里在返回之前将子IO资源回收
     */
    // 释放请求列表中每个上下文及其独立的完成闭包。
    void DestoryRequestList();

    /**
     * 填充request context common字段
     * @param: idinfo为chunk的id信息
     * @param: req为待填充的request context
     */
    // 给直接构造的块请求设置操作类型、目标标识和跟踪器。
    void FillCommonFields(ChunkIDInfo idinfo, RequestContext* req);

    /**
     * chunkserver errcode转化为libcurve client的errode
     * @param: errcode为chunkserver侧的errode
     * @param[out]: errout为libcurve自己的errode
     */
    // 将块服务状态写成客户端错误码，无法识别时使用通用失败。
    void ChunkServerErr2LibcurveErr(curve::chunkserver::CHUNK_OP_STATUS errcode,
                                    LIBCURVE_ERROR* errout);

    /**
     * 获取一个初始化后的RequestContext
     * return: 如果分配失败或者初始化失败，返回nullptr
     *         反之，返回一个指针
     */
    // 此处仅声明初始化接口，当前块操作直接使用请求上下文的工厂方法。
    RequestContext* GetInitedRequestContext() const;

    // perform read operation
    // 普通读共用的分发入口，按分片区分本地补零、块读取和回源。
    void DoRead(MDSClient* mdsclient, const FInfo_t* fileInfo,
                Throttle* throttle);

    /**
     * @brief read from the source
     * @param reqCtxVec the read request context vector
     * @param userInfo the user info
     * @param mdsclient interact with metadata server
     * @return 0 success; -1 fail
     */
    // 只提交缺块且有克隆源的请求，空列表直接返回成功。
    int ReadFromSource(const std::vector<RequestContext*>& reqCtxVec,
                       const UserInfo_t& userInfo, MDSClient* mdsClient);

    // perform write operation
    // 统一包装写数据，按文件布局拆分并计数后交给调度器。
    void DoWrite(MDSClient* mdsclient, const FInfo_t* fileInfo,
                 const FileEpoch* fEpoch,
                 Throttle* throttle);

    // 标记丢弃位图，为整段已置位的候选项安排延迟任务。
    void DoDiscard(MDSClient* mdsclient, const FInfo_t* fileInfo,
                   DiscardTaskManager* taskManager);

    // 同步等待和两种异步回调共用同一套结果编码。
    int ToReturnCode() const {
        // 先看整笔状态，只有成功时才按操作类型计算返回值。
        return errcode_ == LIBCURVE_ERROR::OK
                   // 丢弃成功固定返回零，其他成功操作返回跟踪器保存的总长度。
                   ? (type_ != OpType::DISCARD ? length_ : 0)
                   // 将客户端错误码取负，和成功时的非负长度区分开。
                   : (-errcode_);
    }

 private:
    // io 类型
    // 由入口设置，决定拆分方式、调度分支和完成时的结果处理。
    OpType  type_;

    // 当前IO的数据内容，data是读写数据的buffer
    // 文件操作保存文件内字节偏移，快照读保存块内字节偏移。
    off_t      offset_;
    // 整笔请求的字节数，未设置该字段的块操作沿用零值。
    uint64_t   length_;

    // user data pointer
    // 借用调用方的写入源或读取目标，具体类型由下一个字段指定。
    void* data_;

    // user data type
    // 构造时未指定默认类型，使用数据缓冲区的入口需提前设置。
    UserDataType userDataType_;

    // save write data
    // 保存待拆分的写数据引用，拆分器从中依次切出子请求内容。
    butil::IOBuf writeData_;

    // save read data
    // 以从零开始的分片序号为下标，保存乱序返回的读数据。
    std::vector<butil::IOBuf> readDatas_;

    // 当用户下发的是同步IO的时候，其需要在上层进行等待，因为client的
    // IO发送流程全部是异步的，因此这里需要用条件变量等待，待异步IO返回
    // 之后才将这个等待的条件变量唤醒，然后向上返回。
    // 同步路径在此保存完成标志和返回码，允许先完成后等待。
    IOConditionVariable  iocv_;

    // 异步IO的context，在异步IO返回时，通过调用aioctx
    // 的异步回调进行返回。
    // 文件异步操作借用的上下文，完成时先更新返回值再调用回调。
    CurveAioContext* aioctx_;

    // 当前IO的errorcode
    // 整笔操作的共享错误状态，初始成功，多个失败回调可能同时写入。
    LIBCURVE_ERROR errcode_;

    // 当前IO被拆分成reqcount_个小IO
    // 原子记录尚未完成的子请求数，递减前为一的回调负责收尾。
    std::atomic<uint32_t> reqcount_;

    // 大IO被拆分成多个request，这些request放在reqlist中国保存
    // 持有本次拆分或直接创建的请求指针，完成时集中销毁。
    std::vector<RequestContext*>   reqlist_;

    // store segment indices that can be discarded
    // 按段索引去重，只收集丢弃位图已经全部置位的段。
    std::unordered_set<SegmentIndex> discardSegments_;

    // metacache为当前fileinstance的元数据信息
    // 借用当前管理器的元数据缓存，供块定位和延迟丢弃使用。
    MetaCache* mc_;

    // scheduler用来将用户线程与client自己的线程切分
    // 大IO被切分之后，将切分的reqlist传给scheduler向下发送
    // 接收成批子请求并交工作线程发送，缺块补零项可在提交时完成。
    RequestScheduler* scheduler_;

    // 对于异步IO，Tracker需要向上层通知当前IO已经处理结束
    // iomanager可以将该tracker释放
    // 供文件请求闭包借还在途令牌，异步结束后还负责删除跟踪器。
    IOManager* iomanager_;

    // 发起时间
    // 构造时记录的微秒时间戳，用于计算整笔操作的耗时。
    uint64_t opStartTimePoint_;

    // client端的metric统计信息
    // 指向所属文件的统计对象，块管理器创建跟踪器时可为空。
    FileMetric* fileMetric_;

    // 当前tracker的id
    // 构造时领取的整笔操作编号，区别于各子请求自己的编号。
    uint64_t id_;

    // 快照克隆系统异步调用回调指针
    // 快照读、克隆创建和恢复操作保存的异步结果接收者。
    SnapCloneClosure* scc_;

    // 为真时强制按普通布局拆分，回源读取使用这一设置。
    bool disableStripe_;

    // read/write operations will hold segment's read lock,
    // so store corresponding segment lock and release after operations finished
    // 每次跨阶段持有段读锁就登记一次，重复段也要逐项解锁。
    std::vector<FileSegment*> segmentLocks_;

    // id生成器
    // 所有实例共享的原子计数器，分配编号时返回递增前的值。
    static std::atomic<uint64_t> tracekerID_;

    // 所有实例共享的丢弃选项，任务调度读取其中的毫秒延迟。
    static DiscardOption discardOption_;
};
}   // namespace client
}   // namespace curve
#endif  // SRC_CLIENT_IO_TRACKER_H_
