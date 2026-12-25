#include "tasks/attach_shard_task.h"

#include <tuple>

#include "async_io_manager.h"
#include "eloq_store.h"
#include "storage/shard.h"

namespace eloqstore
{
KvError AttachShardTask::Attach()
{
    // Only cloud mode has term files, and AttachShard sends this only then.
    CHECK(shard->store_->Mode() == StoreMode::Cloud);
    auto *cloud_mgr = static_cast<CloudStoreMgr *>(shard->IoManager());
    if (shard->store_->ShardReadOnly(ds_shard_id_))
    {
        const auto [owner_term, etag, err] =
            cloud_mgr->ReadTermFile(cloud_mgr->GetActiveBranch(), ds_shard_id_);
        if (err == KvError::NotFound)
        {
            return KvError::NoError;
        }
        CHECK_KV_ERR(err);
        return owner_term > term_ ? KvError::ExpiredTerm : KvError::NoError;
    }
    return cloud_mgr->UpsertTermFile(
        cloud_mgr->GetActiveBranch(), ds_shard_id_, term_);
}

KvError AttachShardTask::FindLargestTerm(uint64_t &term)
{
    CHECK(shard->store_->Mode() == StoreMode::Cloud);
    auto *cloud_mgr = static_cast<CloudStoreMgr *>(shard->IoManager());
    KvError err;
    std::tie(term, err) = cloud_mgr->FindLargestTerm(ds_shard_id_);
    return err;
}
}  // namespace eloqstore
