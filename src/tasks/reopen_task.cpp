#include "tasks/reopen_task.h"

#include <string>

#include "eloq_store.h"
#include "standby_service.h"
#include "storage/page_manager.h"
#include "storage/shard.h"
#include "tasks/prewarm_task.h"

namespace eloqstore
{

KvError ReopenTask::Reopen(const TableIdent &tbl_id)
{
    auto *request = static_cast<ReopenRequest *>(req_);
    CHECK(request != nullptr);
    StoreMode mode = shard->store_->Mode();
    if (mode == StoreMode::Local)
    {
        return KvError::InvalidArgs;
    }
    StandbyService *standby_service = nullptr;
    std::string tag;
    KvError sync_err = KvError::NoError;
    if (mode == StoreMode::StandbyReplica)
    {
        standby_service = shard->store_->GetStandbyService();
        if (standby_service == nullptr)
        {
            LOG(ERROR) << "Reopen " << tbl_id
                       << " failed: standby_service is null, tag "
                       << request->Tag();
            return KvError::InvalidArgs;
        }
        tag = request->Tag();
        if (!request->Clean())
        {
            KvTask *current_task = ThdTask();
            CHECK(current_task != nullptr);
            KvError enqueue_err = standby_service->RsyncPartition(tbl_id, tag);
            if (enqueue_err != KvError::NoError)
            {
                LOG(ERROR) << "Reopen " << tbl_id
                           << " rsync enqueue failed, tag " << tag << ", error "
                           << static_cast<uint32_t>(enqueue_err);
                return enqueue_err;
            }
            current_task->WaitIo();
            sync_err = static_cast<KvError>(current_task->io_res_);
            if (sync_err != KvError::NoError && sync_err != KvError::NotFound &&
                sync_err != KvError::ResourceMissing)
            {
                LOG(ERROR) << "Reopen " << tbl_id << " rsync failed, tag "
                           << tag << ", error "
                           << static_cast<uint32_t>(sync_err);
                return sync_err;
            }
        }
    }

    KvError err = KvError::NoError;
    bool clear_local_state = request->Clean() ||
                             sync_err == KvError::NotFound ||
                             sync_err == KvError::ResourceMissing;
    if (clear_local_state)
    {
        // Remote partition no longer exists: delete local manifest and
        // clear in-memory state instead of writing an empty snapshot.
        // Local cleanup only — reopen adopts remote state and must never
        // delete remote objects.
        err = shard->IoManager()->DropLocalManifest(tbl_id);
        if (err != KvError::NoError)
        {
            LOG(ERROR) << "Reopen " << tbl_id
                       << " DropLocalManifest failed, tag " << request->Tag()
                       << ", error " << static_cast<uint32_t>(err);
            return err;
        }
        RootMetaMgr *root_meta_mgr = shard->IndexManager()->RootMetaManager();
        auto *entry = root_meta_mgr->Find(tbl_id);
        if (entry != nullptr)
        {
            RootMeta &meta = entry->meta_;
            meta.root_id_ = MaxPageId;
            meta.ttl_root_id_ = MaxPageId;
            meta.manifest_size_ = 0;
            meta.next_expire_ts_ = 0;
            meta.mapper_.reset();
            shard->IndexManager()->SetDataStream(meta, nullptr);
            meta.mapping_snapshots_.clear();
            meta.compression_.reset();
            root_meta_mgr->UpdateBytes(entry, 0);
        }
        cow_meta_ = CowRootMeta();
        cow_meta_.root_id_ = MaxPageId;
        cow_meta_.ttl_root_id_ = MaxPageId;
    }
    else
    {
        bool install_cleared_local_state = false;
        err = shard->IndexManager()->InstallExternalSnapshot(
            tbl_id, cow_meta_, request->Tag(), install_cleared_local_state);
        if (err == KvError::NoError && install_cleared_local_state)
        {
            clear_local_state = true;
        }
    }
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "Reopen " << tbl_id
                   << " InstallExternalSnapshot failed, tag " << request->Tag()
                   << ", mode " << static_cast<int>(mode) << ", error "
                   << static_cast<uint32_t>(err);
        return err;
    }
    if (mode == StoreMode::Cloud && Options()->prewarm_cloud_cache)
    {
        CHECK(shard->store_ != nullptr);
        PrewarmService *prewarm_service = shard->store_->GetPrewarmService();
        CHECK(prewarm_service != nullptr);
        prewarm_service->Prewarm(ThdDsShard(), tbl_id);
    }

    // TODO(standby): for a non-cloud standby replica, nothing else removes
    // local data files the master has GC'd. It does not have object-storage
    // LRU/space-limit eviction, and the rsync pull runs without --delete, so
    // gating local GC on clear_local_state lets orphaned data_* files
    // accumulate across reopens. Restore unconditional local GC for
    // StoreMode::StandbyReplica, or add periodic cleanup of files outside the
    // retained set.
    //
    // In StandbyMaster mode the primary pushes the files and nothing deletes
    // those that the new manifest no longer uses, so clean up every time.
    if (clear_local_state || mode == StoreMode::StandbyMaster)
    {
        shard->TryAddLocalGc(tbl_id);
    }
    return err;
}

}  // namespace eloqstore
