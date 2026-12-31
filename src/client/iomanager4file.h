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
 * File Created: Monday, 17th September 2018 4:15:27 pm
 * Author: tongguangxun
 */

#ifndef SRC_CLIENT_IOMANAGER4FILE_H_
#define SRC_CLIENT_IOMANAGER4FILE_H_

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>

#include <atomic>
#include <condition_variable>  // NOLINT
#include <mutex>               // NOLINT
#include <string>
#include <memory>

#include "include/curve_compiler_specific.h"
#include "src/client/client_common.h"
#include "src/client/inflight_controller.h"
#include "src/client/iomanager.h"
#include "src/client/mds_client.h"
#include "src/client/metacache.h"
#include "src/client/request_scheduler.h"
#include "src/common/concurrent/concurrent.h"
#include "src/common/concurrent/task_thread_pool.h"
#include "src/common/throttle.h"
#include "src/client/discard_task.h"

namespace curve {
namespace client {

using curve::common::Atomic;

// 这里前置声明的是命名空间中的同名类型，文件同步路径使用类内定义的守卫。
class FlightIOGuard;

// 每个文件实例持有一个管理器，把用户请求交给跟踪器并协调调度、租约和关闭。
class IOManager4File : public IOManager {
 public:
    // 构造时只设定调度器初值和退出状态，文件资源由初始化入口建立。
    IOManager4File();
    // 默认析构不执行完整的关闭流程，文件实例需显式调用资源回收入口。
    ~IOManager4File() = default;

    /**
     * 初始化函数
     * @param: filename为当前iomanager服务的文件名
     * @param: ioopt为当前iomanager的配置信息
     * @param: mdsclient向下透传给metacache
     * @return: 成功true,失败false
     */
    // 用文件名建立统计对象，按配置启动调度和隔离线程，并借用元数据客户端。
    bool Initialize(const std::string& filename,
                    const IOOption& ioOpt,
                    MDSClient* mdsclient);

    /**
     * @brief Recycle resources
     */
    // 文件实例停止租约后调用此处，等已登记的 IO 收尾再释放调度资源。
    void UnInitialize();

    /**
     * 同步模式读
     * @param: buf为当前待读取的缓冲区
     * @param：offset文件内的便宜
     * @parma：length为待读取的长度
     * @param: mdsclient透传给底层，在必要的时候与mds通信
     * @return: 成功返回读取真实长度，-1为失败
     */
    // 按文件字节偏移同步读，只有整笔成功且完整复制到用户缓冲区才返回长度。
    int Read(char* buf, off_t offset, size_t length, MDSClient* mdsclient);
    /**
     * 同步模式写
     * @param: mdsclient透传给底层，在必要的时候与mds通信
     * @param: buf为当前待写入的缓冲区
     * @param：offset文件内的便宜
     * @param：length为待读取的长度
     * @return： 成功返回写入真实长度，-1为失败
     */
    // 同步写在返回前借用输入内存，按整笔请求返回字节数或负错误码。
    int Write(const char* buf, off_t offset, size_t length,
              MDSClient* mdsclient);
    /**
     * 异步模式读
     * @param: mdsclient透传给底层，在必要的时候与mds通信
     * @param: aioctx为异步读写的io上下文，保存基本的io信息
     * @param dataType type of aioctx->buf
     * @return： 0为成功，小于0为失败
     */
    // 异步读按指定缓冲区类型交付数据，回调从上下文取得最终长度或错误。
    int AioRead(CurveAioContext* aioctx, MDSClient* mdsclient,
                UserDataType dataType);
    /**
     * 异步模式写
     * @param: mdsclient透传给底层，在必要的时候与mds通信
     * @param: aioctx为异步读写的io上下文，保存基本的io信息
     * @param dataType type of aioctx->buf
     * @return： 0为成功，小于0为失败
     */
    // 异步写需保留上下文和输入数据直到回调，提交返回零仍可能收到失败结果。
    int AioWrite(CurveAioContext* aioctx, MDSClient* mdsclient,
                 UserDataType dataType);

    /**
     * @brief Synchronous discard operation
     * @param offset discard offset
     * @param length discard length
     * @return On success, returns 0.
     *         On error, returns a negative value.
     */
    // 同步丢弃等待位图处理及任务安排，成功返回零时延迟回收可能尚未执行。
    int Discard(off_t offset, size_t length, MDSClient* mdsclient);

    /**
     * @brief Asynchronous discard operation
     * @param aioctx async request context
     * @param mdsclient for communicate with MDS
     * @return 0 means success, otherwise it means failure
     */
    // 异步丢弃跳过处理或分配失败时会直接回调，调用方需允许回调先于返回。
    int AioDiscard(CurveAioContext* aioctx, MDSClient* mdsclient);

    /**
     * @brief 获取rpc发送令牌
     */
    // 读写分片下发前申请本文件的 RPC 额度，达到阈值时等待其他分片归还。
    void GetInflightRpcToken() override;

    /**
     * @brief 释放rpc发送令牌
     */
    // 分片最终完成或重新排队前归还已领取的额度，让等待的发送方重新检查。
    void ReleaseInflightRpcToken() override;

    /**
     * 获取metacache，测试代码使用
     */
    // 租约执行器也通过此入口取得缓存，用于比较并更新文件序列号及状态。
    MetaCache* GetMetaCache() {
        // 返回管理器内嵌缓存的地址，调用方只借用该对象。
        return &mc_;
    }
    /**
     * 设置scheduler，测试代码使用
     */
    void SetRequestScheduler(RequestScheduler* scheduler) {
        scheduler_ = scheduler;
    }

    /**
     * 获取metric信息，测试代码使用
     */
    FileMetric* GetMetric() {
        return fileMetric_;
    }

    /**
     * 重新设置io配置信息，测试使用
     */
    void SetIOOpt(const IOOption& opt) {
        ioopt_ = opt;
    }

    /**
     * 测试使用，获取request scheduler
     */
    RequestScheduler* GetScheduler() {
        return scheduler_;
    }

    /**
     * lease excutor在检查到版本更新的时候，需要通知iomanager更新文件版本信息
     * @param: fi为当前需要更新的文件信息
     */
    // 将文件实例或租约启动时提供的文件属性整体复制进元数据缓存。
    void UpdateFileInfo(const FInfo_t& fi);

    // 为读写拆分和丢弃标记提供当前文件的布局与版本信息。
    const FInfo* GetFileInfo() const {
        // 直接借用缓存内部的文件信息，返回值不会形成独立快照。
        return mc_.GetFileInfo();
    }

    // 文件打开或写入代次更新时，由文件实例传入新的代次信息。
    void UpdateFileEpoch(const FileEpoch& fEpoch) {
        // 把代次单独保存到缓存，更新它无需替换整份文件属性。
        mc_.UpdateFileEpoch(fEpoch);
    }

    // 向写跟踪器提供当前文件代次，供申请文件段和构造写分片使用。
    const FileEpoch* GetFileEpoch() const {
        // 返回缓存内部的代次对象地址，调用方无需释放。
        return mc_.GetFileEpoch();
    }

    /**
     * 返回文件最新版本号
     */
    // 读取缓存中文件信息的序列号，供比较文件版本使用。
    uint64_t GetLatestFileSn() const {
        // 直接读取文件序列号，不会向 MDS 发起刷新。
        return mc_.GetLatestFileSn();
    }

    /**
     * 更新文件最新版本号
     */
    // 允许调用方单独更新文件序列号，是否比旧值更新由调用方判断。
    void SetLatestFileSn(uint64_t newSn) {
        // 覆盖缓存中的序列号，文件写入代次由独立接口维护。
        mc_.SetLatestFileSn(newSn);
    }

    /**
     * @brief get current file inodeid
     * @return file inodeid
     */
    // 租约刷新时用当前文件标识核对 MDS 返回的文件是否仍是同一个对象。
    uint64_t InodeId() const {
        // 读取缓存中的 inode 编号，供续租路径识别同名文件被替换的情况。
        return mc_.InodeId();
    }

    // 把打开文件或续租得到的操作次数和字节速率额度应用到已有的限流器。
    void UpdateFileThrottleParams(
        const common::ReadWriteThrottleParams& params);

    // 源文件读取已完成条带地址换算时，通知后续读写按普通布局寻址。
    void SetDisableStripe();

 private:
    // 允许租约执行器在会话失效和恢复时调用私有调度控制入口。
    friend class LeaseExecutor;
    // 授予前置声明的同名守卫访问私有成员的权限，类内另有同步计数守卫。
    friend class FlightIOGuard;
    /**
     * lease相关接口，当LeaseExecutor续约失败的时候，调用LeaseTimeoutDisableIO
     * 将新下发的IO全部失败返回
     */
    // 租约失效时暂停调度并让相关读写重新排队，等待续租恢复或关闭收尾。
    void LeaseTimeoutBlockIO();

    /**
     * 当lease又续约成功的时候，LeaseExecutor调用该接口恢复IO
     */
    // 续租成功并核对文件身份后，唤醒等待租约的调度线程并恢复发送。
    void ResumeIO();

    /**
     * 当lesaeexcutor发现版本变更，调用该接口开始等待inflight回来，这段期间IO是hang的
     */
    // 此处仅声明版本切换时的阻塞入口，当前续租路径通过缓存直接更新序列号。
    void BlockIO();

    /**
     * 因为curve client底层都是异步IO，每个IO会分配一个IOtracker跟踪IO
     * 当这个IO做完之后，底层需要告知当前io manager来释放这个IOTracker，
     * HandleAsyncIOResponse负责释放IOTracker
     * @param: iotracker是返回的异步io
     */
    // 用户异步回调返回后由跟踪器调用，归还整笔 IO 计数并释放跟踪器。
    void HandleAsyncIOResponse(IOTracker* iotracker) override;

    // 同步请求用栈上守卫成对登记和归还在途计数，覆盖所有返回分支。
    class FlightIOGuard {
     public:
        // 在同步读写或实际执行的丢弃开始时绑定所属文件管理器。
        explicit FlightIOGuard(IOManager4File* iomana) {
            // 保存本次登记的管理器地址，析构时必须向同一个文件归还计数。
            iomanager = iomana;
            // 按整笔用户请求增加一次计数，拆出的分片另行申请 RPC 额度。
            iomanager->inflightCntl_.IncremInflightNum();
        }

        // 同步函数结束或错误早退时自动结束本次在途登记。
        ~FlightIOGuard() {
            // 最后一笔请求离开时唤醒等待该文件在途数归零的关闭线程。
            iomanager->inflightCntl_.DecremInflightNum();
        }

     private:
        // 借用包围本次同步调用的文件管理器，守卫不负责释放它。
        IOManager4File* iomanager;
    };

    // 仅在启用丢弃且请求字节数达到配置粒度时进入位图处理。
    bool IsNeedDiscard(size_t len) const;

 private:
    // 每个IOManager都有其IO配置，保存在iooption里
    // 保存文件级配置副本，初始化后仍用于检查丢弃开关和最小字节粒度。
    IOOption ioopt_;

    // metacache存储当前文件的所有元数据信息
    // 跟踪器和调度器共享该缓存，读取文件布局、写入代次及块到复制组的映射。
    MetaCache mc_;

    // IO最后由schedule模块向chunkserver端分发，scheduler由IOManager创建和释放
    // 由管理器创建并在关闭时删除，租约线程访问它时需持有退出互斥锁。
    RequestScheduler* scheduler_;

    // client端metric统计信息
    // 用户请求、分片和延迟丢弃任务共享文件统计对象，相关任务退出后才能释放。
    FileMetric* fileMetric_;

    // task thread pool为了将qemu线程与curve线程隔离
    // 有界队列承接异步读写和丢弃的启动任务，队列满时提交线程等待空位。
    curve::common::TaskThreadPool<bthread::Mutex, bthread::ConditionVariable>
        taskPool_;

    // inflight IO控制
    // 按整笔同步或异步 IO 计数，关闭时等待归零，正常提交不在这里限速。
    InflightControl inflightCntl_;

    // inflight rpc控制
    // 按读写子请求统计发送额度，阈值取自每文件最大在途 RPC 数配置。
    InflightControl inflightRpcCntl_;

    // 管理器独占可选限流器，未启用时以空指针通知跟踪器跳过限流。
    std::unique_ptr<common::Throttle> throttle_;

    // 是否退出
    // 在删除调度器前置为真，供后来取得退出锁的租约通知判断是否跳过访问。
    bool exit_;

    // lease续约线程与qemu一侧线程调用是并发的
    // qemu在调用close的时候会关闭iomanager及其对应
    // 资源。lease续约线程在续约成功或失败的时候会通知iomanager的
    // scheduler线程现在需要block IO或者resume IO，所以
    // 如果在lease续约线程需要通知iomanager的时候，这时候
    // 如果iomanager的资源scheduler已经被释放了，就会
    // 导致crash，所以需要对这个资源加一把锁，在退出的时候
    // 不会有并发的情况，保证在资源被析构的时候lease续约
    // 线程不会再用到这些资源.
    // 覆盖租约线程检查退出状态到调用调度器的全过程，与关闭时的删除操作互斥。
    std::mutex exitMtx_;

    // enable/disable stripe for read/write of stripe file
    // currently only one scenario set this field to true:
    // chunkserver use client to read clone source file,
    // because client's IO requests already transformed by stripe parameters
    // 初始化为假，置真后新建的读写跟踪器会跳过条带映射，避免重复换算地址。
    bool disableStripe_;

    // 独占整段延迟回收任务管理器，文件关闭时取消待执行任务并等待运行中的任务。
    std::unique_ptr<DiscardTaskManager> discardTaskManager_;
};

}  // namespace client
}  // namespace curve
#endif  // SRC_CLIENT_IOMANAGER4FILE_H_
