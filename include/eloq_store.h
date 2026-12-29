#pragma once

#ifdef ELOQ_MODULE_ENABLED
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#endif

#include <array>
#include <atomic>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "error.h"
#include "kv_options.h"
#include "kv_separation_stats.h"
#include "types.h"

#ifdef ELOQSTORE_WITH_TXSERVICE
#include "metrics.h"
namespace metrics
{
class Meter;
}  // namespace metrics
#endif

namespace utils
{
struct CloudObjectInfo;
}  // namespace utils

namespace eloqstore
{
class Shard;
class EloqStore;

enum class RequestType : uint8_t
{
    Read,
    Floor,
    Scan,
    ListObject,
    ListStandbyPartition,
    BatchWrite,
    Reopen,
    Truncate,
    Drop,
    DropTable,
    Archive,
    Compact,
    FileGc,
    LocalGc,
    CleanExpired,
    GlobalArchive,
    GlobalReopen,
    GlobalListArchiveTags,
    CreateBranch,
    DeleteBranch,
    GlobalCreateBranch,
    AttachShard,
    DetachShard
};

inline const char *RequestTypeToString(RequestType type)
{
    switch (type)
    {
    case RequestType::Read:
        return "read";
    case RequestType::Floor:
        return "floor";
    case RequestType::Scan:
        return "scan";
    case RequestType::ListObject:
        return "list_object";
    case RequestType::ListStandbyPartition:
        return "list_standby_partition";
    case RequestType::BatchWrite:
        return "batch_write";
    case RequestType::Reopen:
        return "reopen";
    case RequestType::Truncate:
        return "truncate";
    case RequestType::Drop:
        return "drop";
    case RequestType::DropTable:
        return "drop_table";
    case RequestType::Archive:
        return "archive";
    case RequestType::Compact:
        return "compact";
    case RequestType::FileGc:
        return "file_gc";
    case RequestType::LocalGc:
        return "local_gc";
    case RequestType::CleanExpired:
        return "clean_expired";
    case RequestType::GlobalArchive:
        return "global_archive";
    case RequestType::GlobalReopen:
        return "global_reopen";
    case RequestType::GlobalListArchiveTags:
        return "global_list_archive_tags";
    case RequestType::CreateBranch:
        return "create_branch";
    case RequestType::DeleteBranch:
        return "delete_branch";
    case RequestType::GlobalCreateBranch:
        return "global_create_branch";
    case RequestType::AttachShard:
        return "attach_shard";
    case RequestType::DetachShard:
        return "detach_shard";
    default:
        return "unknown";
    }
}

inline StoreMode DeriveStoreMode(const KvOptions &opts)
{
    if (opts.enable_local_standby)
    {
        return opts.standby_master_addr.empty() ? StoreMode::StandbyMaster
                                                : StoreMode::StandbyReplica;
    }
    if (!opts.cloud_store_path.empty())
    {
        return StoreMode::Cloud;
    }
    return StoreMode::Local;
}

class KvRequest
{
public:
    virtual ~KvRequest() = default;
    virtual RequestType Type() const = 0;
    virtual bool AutoReopenRetry() const
    {
        return false;
    }
    bool ReadOnly() const;
    KvError Error() const;
    bool RetryableErr() const;
    const char *ErrMessage() const;
    void SetTableId(TableIdent tbl_id);
    const TableIdent &TableId() const;
    uint64_t UserData() const;
    /**
     * @brief Names the data store shard this request works for.
     *
     * The store runs the request's partition in that shard's term and admits
     * the request only while the shard is attached (EloqStore::AttachShard).
     * A request left unset works for the shard EloqStore::Start attached.
     * @param ds_shard_id The shard's id.
     */
    void SetDsShard(DsShardId ds_shard_id)
    {
        ds_shard_id_ = ds_shard_id;
    }
    /** @return The data store shard the request works for, or kUnsetDsShard. */
    DsShardId DsShard() const
    {
        return ds_shard_id_;
    }
    // Stage-timing instrumentation only (ELOQ_IO_STATS=1): microsecond
    // timestamp when the current attempt was enqueued to its shard.
    uint64_t dbg_enqueue_us_{0};
    uint64_t dbg_dequeue_us_{0};

    /**
     * @brief Test if this request is done.
     */
    bool IsDone() const;
    void Wait() const;

    void SetReopen(bool v)
    {
        reopen_ = v;
    }
    bool Reopen() const
    {
        return reopen_;
    }

    bool reopen_{false};

protected:
    void SetDone(KvError err);

    TableIdent tbl_id_;
    DsShardId ds_shard_id_{kUnsetDsShard};
    uint64_t user_data_{0};
    std::function<void(KvRequest *)> callback_{nullptr};
    uint8_t reopen_retry_remaining_{0};
    uint8_t oom_retry_remaining_{0};
#ifdef ELOQ_MODULE_ENABLED
    mutable bthread::ConditionVariable cv_;
    mutable bthread::Mutex mutex_;
    bool done_{true};
#else
    std::atomic<bool> done_{true};
#endif
    KvError err_{KvError::NoError};

    friend class Shard;
    friend class EloqStore;
    friend class PrewarmService;
    friend class TaskManager;
};

class ReadRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::Read;
    }
    bool AutoReopenRetry() const override
    {
        return true;
    }
    void SetArgs(TableIdent tbl_id, const char *key);
    void SetArgs(TableIdent tbl_id, std::string_view key);
    void SetArgs(TableIdent tbl_id, std::string key);
    std::string_view Key() const;

    // output
    std::string value_;
    uint64_t ts_;
    uint64_t expire_ts_;

    // Destination for the very-large-value bytes. The active alternative
    // picks the read mode and the single container the value lands in:
    //   std::monostate (default): metadata-only -- no segment reads. For
    //     a non-large entry, `value_` receives the inline bytes; for a
    //     large entry, `value_` receives the metadata blob (empty when
    //     there is no metadata trailer).
    //   IoStringBuffer: legacy zero-copy path. Dispatch allocates fragments
    //     from the IoMgr's GlobalRegisteredMemory and appends them to this
    //     buffer; the caller reads them back out of the variant after the
    //     request completes.
    //   std::pair<char *, size_t>: KV Cache pinned-memory path. The
    //     contiguous range [ptr, ptr + size) is the destination.
    // A value is loaded into at most one container per request -- the
    // variant captures that constraint at the type level.
    std::variant<std::monostate, IoStringBuffer, std::pair<char *, size_t>>
        large_value_dest_;

    // When true and the resolved entry is a large value, skip metadata
    // extraction -- `value_` is left empty even when the entry carries a
    // metadata trailer. Useful for the "I already retrieved the metadata,
    // just give me the value bytes" pattern. Ignored when the destination
    // is `std::monostate`.
    bool large_value_only_{false};

private:
    // input
    std::variant<std::string_view, std::string> key_;
};

/**
 * @brief Read the biggest key not greater than the search key.
 * @return KvError::NotFound if such a key not exists.
 */
class FloorRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::Floor;
    }
    bool AutoReopenRetry() const override
    {
        return true;
    }
    void SetArgs(TableIdent tbl_id, const char *key);
    void SetArgs(TableIdent tid, std::string_view key);
    void SetArgs(TableIdent tid, std::string key);
    std::string_view Key() const;

    // output
    std::string floor_key_;
    std::string value_;
    IoStringBuffer large_value_;
    uint64_t ts_;
    uint64_t expire_ts_;

private:
    // input
    std::variant<std::string_view, std::string> key_;
};

class ScanRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::Scan;
    }
    bool AutoReopenRetry() const override
    {
        return true;
    }
    /**
     * @brief Set the scan range.
     * @param tbl_id Table partition identifier.
     * @param begin The begin key of the scan range.
     * @param end The end key of the scan range.
     * @param begin_inclusive Whether the begin key is inclusive.
     * @param end_inclusive Whether the end key is inclusive.
     */
    void SetArgs(TableIdent tbl_id,
                 std::string_view begin,
                 std::string_view end,
                 bool begin_inclusive = true,
                 bool end_inclusive = false);
    void SetArgs(TableIdent tbl_id,
                 std::string begin,
                 std::string end,
                 bool begin_inclusive = true,
                 bool end_inclusive = false);
    void SetArgs(TableIdent tbl_id,
                 const char *begin,
                 const char *end,
                 bool begin_inclusive = true,
                 bool end_inclusive = false);

    /**
     * @brief Set the pagination of the scan result.
     * @param entries Limit the number of entries in one page.
     * @param size Limit the page size (byte).
     */
    void SetPagination(size_t entries, size_t size);
    /**
     * @brief Set number of pages to prefetch during scan.
     */
    void SetPrefetchPageNum(size_t pages);
    size_t PrefetchPageNum() const;

    std::string_view BeginKey() const;
    std::string_view EndKey() const;

    tcb::span<KvEntry> Entries();

    /**
     * @brief Get the size of the scan result.
     * @return A pair of size_t, where the first element is the number of
     * entries and the second element is the total size in bytes of all entries.
     */
    std::pair<size_t, size_t> ResultSize() const;
    /**
     * @brief Check if there are more entries to scan.
     * @return true if there are more entries to scan, false otherwise.
     * If this returns true, the caller should request again to fetch the
     * next page of entries, and the begin key of the request should be set
     * to the end key of the previously request. If this returns false, the scan
     * is complete and no more entries are available.
     */
    bool HasRemaining() const;

private:
    // input
    bool begin_inclusive_;
    bool end_inclusive_{false};
    // output
    bool has_remaining_;
    // input
    std::variant<std::string_view, std::string> begin_key_;
    std::variant<std::string_view, std::string> end_key_;
    size_t page_entries_{SIZE_MAX};
    size_t page_size_{SIZE_MAX};
    // output
    std::vector<KvEntry> entries_;
    size_t num_entries_{0};
    size_t prefetch_page_num_{kDefaultScanPrefetchPageCount};
    friend class ScanTask;
};

class ListObjectRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::ListObject;
    }

    explicit ListObjectRequest(std::vector<std::string> *objects)
        : objects_(objects)
    {
    }

    void SetRemotePath(std::string remote_path)
    {
        remote_path_ = std::move(remote_path);
    }

    void SetRecursive(bool recursive)
    {
        recursive_ = recursive;
    }

    const std::string &RemotePath() const
    {
        return remote_path_;
    }

    void SetDetails(std::vector<utils::CloudObjectInfo> *details)
    {
        details_ = details;
    }

    std::vector<std::string> *GetObjects()
    {
        return objects_;
    }

    std::vector<utils::CloudObjectInfo> *GetDetails() const
    {
        return details_;
    }
    bool Recursive() const
    {
        return recursive_;
    }

    void SetContinuationToken(std::string token)
    {
        continuation_token_ = std::move(token);
    }

    const std::string &GetContinuationToken() const
    {
        return continuation_token_;
    }

    std::string *GetNextContinuationToken()
    {
        return &next_continuation_token_;
    }

    bool HasMoreResults() const
    {
        return !next_continuation_token_.empty();
    }

private:
    std::vector<std::string> *objects_;
    std::vector<utils::CloudObjectInfo> *details_{nullptr};
    std::string remote_path_;
    bool recursive_{false};
    std::string continuation_token_;       // input token
    std::string next_continuation_token_;  // output token
};

class ListStandbyPartitionRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::ListStandbyPartition;
    }

    explicit ListStandbyPartitionRequest(std::vector<std::string> *partitions)
        : partitions_(partitions)
    {
    }

    std::vector<std::string> *GetPartitions() const
    {
        return partitions_;
    }

private:
    std::vector<std::string> *partitions_;
};

class WriteRequest : public KvRequest
{
public:
    /**
     * @brief Link to the next pending write request that has been received but
     * not yet processed. And user may use this to manage a chain of free
     * WriteRequests.
     */
    WriteRequest *next_{nullptr};
};

class ReopenRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::Reopen;
    }
    void SetArgs(TableIdent tbl_id);
    void SetTag(std::string tag)
    {
        tag_ = std::move(tag);
    }
    const std::string &Tag() const
    {
        return tag_;
    }
    // `clean=true` means reopen should clear local partition state
    // instead of fetching/installing a remote snapshot.
    void SetClean(bool clean)
    {
        clean_ = clean;
    }
    bool Clean() const
    {
        return clean_;
    }

private:
    // Internal to the shard's delayed reopen-waiter path: a non-zero pending
    // time is only honored by Shard::EnqueueDelayedReopenRequest, which
    // externally submitted requests never reach - they go straight to
    // ProcessReq, whose PendingTime()==0 invariant would abort. Keep these
    // unreachable from user code.
    void SetPendingTime(uint64_t us)
    {
        pending_time_us_ = us;
    }
    uint64_t PendingTime() const
    {
        return pending_time_us_;
    }

    // Archive tag to reopen; empty means reopen the latest available snapshot.
    std::string tag_;
    bool clean_{false};
    uint64_t pending_time_us_{0};

    friend class EloqStore;
    friend class ReopenTask;
    friend class Shard;
};

/**
 * @brief Batch write atomically.
 */
class BatchWriteRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::BatchWrite;
    }
    void SetArgs(TableIdent tid, std::vector<WriteDataEntry> &&batch);
    void AddWrite(std::string key, std::string value, uint64_t ts, WriteOp op);
    // used by caller.
    void Clear();

    // input
    std::vector<WriteDataEntry> batch_;
    /**
     * The time by which this write, and the TTL cleanup it may start, decide
     * what has expired: entries whose expire_ts is not later are dropped. In
     * milliseconds; 0 drops none, kMachineClock follows the machine's clock. A
     * caller that recovers from a log of its own sets it, so as to keep the
     * expired entries that the log may still have updates for.
     */
    uint64_t expiry_clock_{kMachineClock};
};

class TruncateRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::Truncate;
    }
    void SetArgs(TableIdent tid, std::string_view position);
    void SetArgs(TableIdent tid, std::string position);

    // input
    std::string_view position_;

private:
    std::string position_storage_;
};

class DropRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::Drop;
    }
    void SetArgs(TableIdent tid);
};

class DropTableRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::DropTable;
    }
    void SetArgs(std::string table_name);
    const std::string &TableName() const;

    /**
     * @brief The request of each partition of the table, once this one is
     * done.
     * @return One request per partition.
     */
    const std::vector<std::unique_ptr<DropRequest>> &Drops() const
    {
        return drop_reqs_;
    }

private:
    std::string table_name_;
    std::vector<std::unique_ptr<DropRequest>> drop_reqs_;
    std::atomic<uint32_t> pending_{0};
    std::atomic<uint8_t> first_error_{static_cast<uint8_t>(KvError::NoError)};

    friend class EloqStore;
};

/**
 * @brief The files that one partition's archive refers to. With the archive's
 * manifest they are all that another node needs to open the partition as it
 * was archived.
 */
struct ArchivedFiles
{
    /** False if the partition has no data. It has no archive then. */
    bool exists_{false};
    std::vector<RetainedFileKey> data_files_;
    std::vector<RetainedFileKey> segment_files_;
    /** Only a partition in the separated layout has value files. */
    std::vector<RetainedFileKey> value_files_;
    /**
     * The parts of the partition's key log (docs/design/key_log.md), with the
     * number of a part as its file id. A part never changes.
     */
    std::vector<RetainedFileKey> key_log_parts_;
    /**
     * The data file that the next page goes to. The files before it are full
     * and never change again.
     */
    FileId data_file_end_{0};
    FileId segment_file_end_{0};  ///< The same for segment files.
    FileId value_file_end_{0};    ///< The same for value files.
};

class ArchiveRequest : public WriteRequest
{
public:
    enum class Action : uint8_t
    {
        Create = 0,
        Delete = 1,
    };

    RequestType Type() const override
    {
        return RequestType::Archive;
    }

    void SetTag(std::string tag)
    {
        tag_ = std::move(tag);
    }
    [[deprecated("Use SetTag(std::string) instead.")]]
    void SetSnapshotTimestamp(uint64_t ts);

    const std::string &Tag() const
    {
        return tag_;
    }
    void SetTerm(uint64_t term)
    {
        term_ = term;
    }
    uint64_t Term() const
    {
        return term_;
    }

    void SetAction(Action action)
    {
        action_ = action;
    }

    Action GetAction() const
    {
        return action_;
    }

    /**
     * @brief Asks for the list of files the archive refers to.
     * @param collect Whether Files() is filled in by Action::Create.
     */
    void SetCollectFiles(bool collect)
    {
        collect_files_ = collect;
    }

    /**
     * @brief The files the archive refers to, once the request succeeded.
     * @return Empty unless SetCollectFiles() asked for them.
     */
    const ArchivedFiles &Files() const
    {
        return files_;
    }

private:
    static constexpr uint64_t kUseProcessTerm =
        std::numeric_limits<uint64_t>::max();
    std::string tag_;
    uint64_t term_{kUseProcessTerm};
    Action action_{Action::Create};
    bool collect_files_{false};  ///< See SetCollectFiles().
    ArchivedFiles files_;        ///< See Files().

    friend class Shard;
};

class GlobalArchiveRequest : public KvRequest
{
public:
    enum class Action : uint8_t
    {
        Create = 0,
        Delete = 1,
    };

    RequestType Type() const override
    {
        return RequestType::GlobalArchive;
    }

    void SetTag(std::string tag)
    {
        tag_ = std::move(tag);
    }
    [[deprecated("Use SetTag(std::string) instead.")]]
    void SetSnapshotTimestamp(uint64_t ts);

    const std::string &Tag() const
    {
        return tag_;
    }
    void SetTerm(uint64_t term)
    {
        term_ = term;
    }
    uint64_t Term() const
    {
        return term_;
    }

    void SetAction(Action action)
    {
        action_ = action;
    }

    Action GetAction() const
    {
        return action_;
    }

    /**
     * @brief Limits the request to some partitions.
     * @param partitions The partitions; empty for all of the data store
     * shard.
     */
    void SetPartitions(std::vector<TableIdent> partitions)
    {
        partitions_ = std::move(partitions);
    }

    /**
     * @brief Asks for the files each archive refers to
     * (ArchiveRequest::SetCollectFiles).
     * @param collect Whether to collect them.
     */
    void SetCollectFiles(bool collect)
    {
        collect_files_ = collect;
    }

    /**
     * @brief The request of each partition, once this one is done.
     * @return One request per partition.
     */
    const std::vector<std::unique_ptr<ArchiveRequest>> &Archives() const
    {
        return archive_reqs_;
    }

    // The archive name produced by HandleGlobalArchiveRequest.
    // Callers should read this after a successful ExecSync.
    const std::string &ResultArchive() const
    {
        return result_archive_;
    }

private:
    static constexpr uint64_t kUseProcessTerm =
        std::numeric_limits<uint64_t>::max();
    std::string tag_;
    uint64_t term_{kUseProcessTerm};
    Action action_{Action::Create};
    std::string result_archive_;
    std::vector<TableIdent> partitions_;  ///< See SetPartitions().
    bool collect_files_{false};           ///< See SetCollectFiles().
    std::vector<std::unique_ptr<ArchiveRequest>> archive_reqs_;
    std::atomic<uint32_t> pending_{0};
    std::atomic<uint8_t> first_error_{static_cast<uint8_t>(KvError::NoError)};

    friend class EloqStore;
};

class GlobalReopenRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::GlobalReopen;
    }

    void SetTag(std::string tag)
    {
        tag_ = std::move(tag);
    }
    const std::string &Tag() const
    {
        return tag_;
    }

    /**
     * @brief Limits the request to some partitions.
     * @param partitions The partitions; empty for all of the data store
     * shard.
     */
    void SetPartitions(std::vector<TableIdent> partitions)
    {
        partitions_ = std::move(partitions);
    }

private:
    // Archive tag to reopen across all tables; empty means latest snapshot.
    std::string tag_;
    std::vector<TableIdent> partitions_;  ///< See SetPartitions().
    std::vector<std::unique_ptr<ReopenRequest>> reopen_reqs_;
    std::atomic<uint32_t> pending_{0};
    std::atomic<uint8_t> first_error_{static_cast<uint8_t>(KvError::NoError)};

    friend class EloqStore;
};

class GlobalListArchiveTagsRequest : public KvRequest
{
public:
    struct ArchiveEntry
    {
        uint64_t term{0};
        std::string tag;
    };

    RequestType Type() const override
    {
        return RequestType::GlobalListArchiveTags;
    }

    void SetPrefix(std::string prefix)
    {
        prefix_ = std::move(prefix);
    }
    const std::string &Prefix() const
    {
        return prefix_;
    }
    const std::vector<ArchiveEntry> &Entries() const
    {
        return entries_;
    }

private:
    std::string prefix_;
    std::vector<ArchiveEntry> entries_;

    friend class EloqStore;
};

class CompactRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::Compact;
    }
};

class FileGcRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::FileGc;
    }
};

class LocalGcRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::LocalGc;
    }
};

class CleanExpiredRequest : public WriteRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::CleanExpired;
    }

    // input
    /** See BatchWriteRequest::expiry_clock_. */
    uint64_t expiry_clock_{kMachineClock};
};

class BranchRequest : public WriteRequest
{
public:
    std::string branch_name;
    std::string result_branch;
};

class CreateBranchRequest : public BranchRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::CreateBranch;
    }

    void SetArgs(std::string branch_name_val)
    {
        branch_name = std::move(branch_name_val);
    }
};

class DeleteBranchRequest : public BranchRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::DeleteBranch;
    }

    void SetArgs(std::string branch_name_val)
    {
        branch_name = std::move(branch_name_val);
    }
};

class GlobalCreateBranchRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::GlobalCreateBranch;
    }

    void SetArgs(std::string branch_name)
    {
        branch_name_ = std::move(branch_name);
    }

    const std::string &GetBranchName() const
    {
        return branch_name_;
    }

    // Optional caller-supplied salt timestamp.  When non-zero,
    // HandleGlobalCreateBranchRequest uses the lower 32 bits of this value
    // (formatted as %08x) as the salt instead of the live clock.  This makes
    // the internal filename deterministic and correlated with a known timestamp
    // (e.g. a backup_ts).
    void SetSaltTimestamp(uint64_t ts)
    {
        salt_ts_ = ts;
    }
    uint64_t GetSaltTimestamp() const
    {
        return salt_ts_;
    }

    // The salted internal branch name chosen by
    // HandleGlobalCreateBranchRequest. Callers should use this after a
    // successful ExecSync to refer to the new branch in subsequent operations
    // (delete, read, etc.).
    const std::string &ResultBranch() const
    {
        return result_branch_;
    }

private:
    std::string branch_name_;
    uint64_t salt_ts_{0};
    std::string result_branch_;
    std::vector<std::unique_ptr<CreateBranchRequest>> branch_reqs_;
    std::atomic<uint32_t> pending_{0};
    std::atomic<uint8_t> first_error_{static_cast<uint8_t>(KvError::NoError)};

    friend class EloqStore;
};

/**
 * @brief Internal: tells one worker shard to raise a data store shard's term
 * file to the shard's attach term (EloqStore::AttachShard sends one, in cloud
 * mode only), or only to find the largest term of the shard's data
 * (EloqStore::FindLargestTerm).
 */
class AttachShardRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::AttachShard;
    }

    /** Whether to only find the largest term, and raise nothing. */
    bool find_term_only_{false};
    /** The largest term of the shard's data; set if find_term_only_. */
    uint64_t largest_term_{0};
};

/**
 * @brief Internal: tells one worker shard to let go of a data store shard's
 * partitions (EloqStore::DetachShard sends one to every worker shard).
 */
class DetachShardRequest : public KvRequest
{
public:
    RequestType Type() const override
    {
        return RequestType::DetachShard;
    }
};

class ArchiveCrond;
class ObjectStore;
class EloqStoreModule;
class PrewarmService;
class CloudStorageService;
class StandbyService;
class WritePace;

class EloqStore
{
public:
    enum class Status : uint8_t
    {
        Starting = 0,
        Running = 1,
        Stopping = 2,
        Stopped = 3,
    };

    /** @brief What a data store shard is to this store. */
    enum class DsShardState : uint8_t
    {
        Detached = 0,  ///< Not hosted; its requests are refused (NotRunning).
        Attaching,     ///< AttachShard is checking its term; requests refused.
        Attached,      ///< Hosted: its requests run in its term.
        Expired,       ///< A newer term exists; requests fail (ExpiredTerm).
        Detaching,     ///< DetachShard is draining it; requests refused.
    };

    /** @brief The highest data store shard id plus one (ids index a table). */
    static constexpr size_t kMaxDsShards = 1024;

    EloqStore(const KvOptions &opts);
    EloqStore(const EloqStore &) = delete;
    EloqStore(EloqStore &&) = delete;
    ~EloqStore();
    /**
     * @brief Starts the store and attaches one data store shard: StartInstance
     * followed by AttachShard. Kept for embedders that host one shard.
     *
     * @param branch The active branch.
     * @param term The shard's term (0 in local mode).
     * @param ds_shard_id The shard's id. Requests that name no shard
     * (KvRequest::SetDsShard) work for this one.
     * @return NoError, or the error of either step; after a failed attach the
     * store is stopped again.
     */
    KvError Start(std::string_view branch = MainBranchName,
                  uint64_t term = 0,
                  DsShardId ds_shard_id = 0);
    /**
     * @brief Starts the store with no data store shard attached: opens the
     * store paths, builds the worker shards and starts the services. Requests
     * are admitted once a shard is attached.
     *
     * @param branch The active branch, which every hosted shard shares.
     * @return NoError, or why the store could not start.
     */
    KvError StartInstance(std::string_view branch = MainBranchName);
    /**
     * @brief Hosts a data store shard: its partitions are served in @p term
     * from now on. In cloud mode the shard's term file,
     * CURRENT_TERM_<branch>_<id>, is first raised to @p term with a
     * compare-and-swap, and the attach fails with ExpiredTerm if the file
     * holds a newer term. Each partition then takes over lazily, on its first
     * open: its manifest is promoted to @p term, and a manifest of a newer
     * term makes that partition's requests fail with ExpiredTerm and marks the
     * shard Expired.
     *
     * Only cloud mode hosts more than one shard at a time: data on a node's
     * own disk has one owner. Hosting more than one also needs
     * KvOptions::partition_filter, which tells a detach which partitions the
     * other shards keep.
     *
     * When scheduled archiving is on (KvOptions::archive_interval_secs), the
     * shard is archived on its own schedule from the attach until its detach,
     * every interval, the first time one interval after the attach.
     *
     * @note In cloud mode this waits for the term file's compare-and-swap,
     * which a task on one worker shard runs (AttachShardRequest); in module
     * builds the wait is a bthread condition variable. Call it from a
     * bthread, such as an RPC handler's, or from a pthread that is not a brpc
     * worker. Never call it from a brpc worker outside a bthread, such as a
     * module hook (Process) or other work the embedder runs on the workers'
     * own loop: the wait would block that worker's pthread, and with it the
     * worker shard the pthread drives, which may be the one running the swap.
     *
     * A read-only attach is for a node that follows the shard's owner and reads
     * what the owner has written, at the owner's term. The node changes nothing
     * in the cloud then: the term file is only checked, a manifest of an older
     * term is promoted in the local cache alone, no archives are scheduled, and
     * requests that write fail with NoPermission. Refreshes (ReopenRequest,
     * GlobalReopenRequest) are allowed. To become the owner, the node detaches
     * the shard and attaches it again at its own term.
     *
     * @param ds_shard_id The shard's id, below kMaxDsShards.
     * @param term The shard's term; ignored (0) in local mode.
     * @param read_only Whether this node only reads the shard's data.
     * @return NoError; InvalidArgs if the id is out of range, the shard is not
     * detached, or a second shard is attached outside cloud mode or without a
     * partition filter; NotRunning if the store is not running; ExpiredTerm
     * as described.
     */
    KvError AttachShard(DsShardId ds_shard_id,
                        uint64_t term,
                        bool read_only = false);
    /**
     * @brief Finds the largest term that a data store shard's existing data
     * was written in, without attaching the shard or changing anything.
     *
     * Terms come from whoever elects the shard's owner. An owner elected by a
     * new consensus group starts counting again, while the data keeps the
     * terms of the old one, and AttachShard refuses a term below them. Whoever
     * sets up such a group asks here where to start counting.
     *
     * In cloud mode the store must be running, and the answer is the shard's
     * term file or, without one, the largest term in the names of the store's
     * files. Otherwise it is the largest term in the names of the files on
     * this node's disks. @see AttachShard for where it may be called from.
     *
     * @param ds_shard_id The shard's id, below kMaxDsShards.
     * @param[out] term The largest term; 0 when there is no data.
     * @return NoError; NotRunning in cloud mode if the store is not running;
     * else the cloud or file system error, and @p term is not to be used.
     */
    KvError FindLargestTerm(DsShardId ds_shard_id, uint64_t &term);
    /**
     * @brief The largest term in the names of the files on this node's disks.
     * Needs no store.
     *
     * @param store_paths The store's paths (KvOptions::store_path).
     * @param[out] term The largest term; 0 when there is no data.
     * @return NoError; else the file system error.
     */
    static KvError FindLargestLocalTerm(
        const std::vector<std::string> &store_paths, uint64_t &term);
    /**
     * @brief Stops hosting a data store shard. New requests for it are refused
     * at once; the call returns after every worker shard has finished the
     * tasks running on its partitions, failed the requests queued for them,
     * and dropped the in-memory state, open files and local manifests of its
     * partitions, those KvOptions::partition_filter gives it. The filter must
     * still give the shard those partitions when this runs: detach a shard
     * before reassigning them. In cloud mode the cached copy of each
     * partition's last data, segment and value file is deleted too, since the
     * shard's next owner may append to them; the cached copies of all files
     * before them stay, since those never change. The shard's archive
     * schedule ends first: no new scheduled archive of it starts.
     *
     * A request still on its way to a worker shard when the detach runs, one
     * whose submission has not returned or that its worker shard has not
     * dequeued yet, is refused if the shard is still detached when the worker
     * shard gets to it, and runs in the new term if the shard has been
     * attached again by then. Either way each task runs entirely in one term.
     *
     * Waits on the worker shards' completions (a bthread-aware wait in module
     * builds), so it may be called from an RPC handler's bthread.
     *
     * @param ds_shard_id The shard's id.
     * @return NoError, also when the shard is not attached; InvalidArgs if the
     * id is out of range or the shard is being attached or detached by another
     * caller.
     */
    KvError DetachShard(DsShardId ds_shard_id);
    /**
     * @param ds_shard_id The shard's id.
     * @return The shard's state; Detached for an id out of range.
     */
    DsShardState ShardState(DsShardId ds_shard_id) const
    {
        return ds_shard_id < kMaxDsShards ? ds_shards_[ds_shard_id].state_.load(
                                                std::memory_order_acquire)
                                          : DsShardState::Detached;
    }
    /**
     * @param ds_shard_id The shard's id.
     * @return The term the shard was attached with; 0 if not attached or out
     * of range.
     */
    uint64_t ShardTerm(DsShardId ds_shard_id) const
    {
        return ds_shard_id < kMaxDsShards ? ds_shards_[ds_shard_id].term_.load(
                                                std::memory_order_acquire)
                                          : 0;
    }
    /**
     * @param ds_shard_id The shard's id.
     * @return Whether the shard was attached read-only (AttachShard); false if
     * not attached or out of range.
     */
    bool ShardReadOnly(DsShardId ds_shard_id) const
    {
        return ds_shard_id < kMaxDsShards &&
               ds_shards_[ds_shard_id].read_only_.load(
                   std::memory_order_acquire);
    }
    /** @return The ids of the shards that are attached or expired. */
    std::vector<DsShardId> HostedShards() const;
    /**
     * @return The shard that requests naming none work for: the one Start
     * attached, or the first one attached; kUnsetDsShard if none.
     */
    DsShardId DefaultDsShard() const
    {
        return default_ds_shard_.load(std::memory_order_acquire);
    }
    void Stop();
    bool IsStopped() const;
    bool Inited() const;
    const KvOptions &Options() const;

    /**
     * @brief Validate KvOptions configuration.
     * @param opts The options to validate
     * This routine may adjust some cloud-mode options to safe defaults instead
     * of failing validation.
     * @return true if options are valid, false otherwise
     */
    static bool ValidateOptions(KvOptions &opts);

    CloudStorageService *CloudService() const
    {
        return cloud_service_.get();
    }

    /**
     * @brief Get the PrewarmService instance
     * @return Pointer to PrewarmService, or nullptr if not available
     */
    PrewarmService *GetPrewarmService() const
    {
        return prewarm_service_.get();
    }

    StandbyService *GetStandbyService() const
    {
        return standby_service_.get();
    }

    StoreMode Mode() const
    {
        return store_mode_.load(std::memory_order_acquire);
    }

    // Sum of data-page cache hits/misses across all shards. Bumped only when
    // KvOptions::enable_data_page_cache is on. Index-page cache traffic is
    // not counted here. ResetDataCacheCounters() zeroes all shards' counters.
    size_t DataCacheHits() const;
    size_t DataCacheMisses() const;
    void ResetDataCacheCounters();

    /**
     * @brief Counters of the separated layout, summed over all shards: the
     * key-page cache, the reads of write tasks, range reads of the data
     * stream, overflow values, both garbage collectors and file GC.
     *
     * Callable from any thread while the store runs. The counters start at
     * zero each time the store starts.
     * @return The snapshot; all zero when the store is not started.
     */
    KvSeparationStats GetKvSeparationStats() const;
    /**
     * @brief Counters of the separated layout of one shard.
     * @param shard_id Index of the shard, below KvOptions::num_threads.
     * @return The snapshot; all zero for an index that is out of range.
     */
    KvSeparationStats GetKvSeparationStats(size_t shard_id) const;

    /**
     * @brief Number of short key pages merged into their left neighbour and
     * removed, summed over all shards (separated layout). Shorthand for the
     * kKeyPagesMerged field of GetKvSeparationStats().
     * @return The count since the store started.
     */
    size_t KeyPagesMerged() const;
    /**
     * @brief Number of short key pages that took entries from a long left
     * neighbour, summed over all shards (separated layout). Shorthand for
     * the kKeyPagesEvened field of GetKvSeparationStats().
     * @return The count since the store started.
     */
    size_t KeyPagesEvened() const;

    /** @return The default data store shard's term (see DefaultDsShard). */
    uint64_t Term() const
    {
        return ShardTerm(DefaultDsShard());
    }
    /** @return The default data store shard's id (see DefaultDsShard). */
    PartitonGroupId PartitionGroupId() const
    {
        return DefaultDsShard();
    }

    KvError UpdateStandbyMasterStorePaths(std::vector<std::string> paths,
                                          std::vector<uint64_t> weights);
    KvError UpdateStandbyMasterAddr(std::string standby_master_addr);

    /**
     * @brief Returns the io_uring buffer index base added to a
     * GlobalRegisteredMemory chunk index when the shard registered its
     * global registered memory. Callers integrating their own
     * GlobalRegisteredMemory need this value to populate
     * IoBufferRef::buf_index_ when building user-supplied IoStringBuffers
     * for very-large-value writes, and to pass it to IoStringBuffer::Recycle
     * after a read.
     * @return 0 if the shard does not own a GlobalRegisteredMemory.
     */
    uint16_t GlobalRegMemIndexBase(size_t shard_id) const;

    /**
     * @brief Test-only: number of times the shard's tail-scratch pool has
     * been acquired since startup. Returns 0 for non-pinned-mode managers
     * or invalid shard IDs. See `IouringMgr::AcquireTailScratch`.
     */
    size_t TailScratchAcquireCount(size_t shard_id) const;

    /**
     * @brief Per-shard IO QoS statistics (in-flight page-IO budgets,
     * fdatasync accounting; see docs/design/io_qos.md). Backing counters use
     * single-writer relaxed atomics; the returned plain value is a race-free
     * but non-coherent live snapshot and is exact once the shard is quiesced.
     * Returns zeros for invalid shard IDs or managers without budgets.
     */
    IoQosStats GetIoQosStats(size_t shard_id) const;

    /**
     * @brief Divides the disk limits (KvOptions::disk_rate_limit_iops,
     * disk_rate_limit_mbps and disk_write_limit_mbps) among the shards in
     * proportion to their partitions, what may be written to each disk in
     * proportion to those on that disk. Before the first call it is as if
     * there were partitions with every id.
     *
     * If partitions are about equally large and busy, a shard with more of
     * them has more to write and to compact. With the same share as the others
     * it falls behind.
     *
     * Can be called again at any time after the store has started, from any
     * thread; a shard uses its new share from its next round on.
     *
     * @param partition_ids The partitions (TableIdent::partition_id_); an id
     * can occur more than once, for several tables. Empty if they are unknown,
     * as before the first call. A shard gets a small share of what it has no
     * partition for, so that it can still do IO.
     * @return Whether the shares were set; false if the store is not running.
     */
    bool SetPartitions(const std::vector<uint32_t> &partition_ids);

    /**
     * @brief The disk that a partition is on.
     * @param partition_id The partition (TableIdent::partition_id_).
     * @return Its index in KvOptions::store_path; 0 without any.
     */
    size_t DiskOf(uint32_t partition_id) const;

    /**
     * @brief Announces that the user of this store starts to write what
     * changed since its last checkpoint, so that the store can spread these
     * writes over the time that is left for them (WritePace). Without such
     * announcements it writes as fast as the disk rate limit allows.
     *
     * Can be called from any thread while the store runs.
     * @param id Number of the checkpoint, larger than that of any before.
     * @param unsaved_keys Number of keys to write, over all partitions.
     * @param saved_keys Number of keys, over all partitions, that were written
     * since the last call. With what the store wrote meanwhile it knows what a
     * key takes.
     * @param time_us How long it may take; 0 for as fast as possible.
     */
    void BeginCheckpoint(uint64_t id,
                         uint64_t unsaved_keys,
                         uint64_t saved_keys,
                         uint64_t time_us);

    /**
     * @brief Gives the last checkpoint less time. Can be called from any
     * thread.
     * @param id Its number.
     * @param time_us How long it may take, counted from its start.
     */
    void SetCheckpointTime(uint64_t id, uint64_t time_us);

    /**
     * @brief Announces that everything of the checkpoints up to @p id is
     * written. Without this a checkpoint counts as late once its time is over.
     * Can be called from any thread.
     * @param id Number of a checkpoint.
     */
    void EndCheckpoint(uint64_t id);

    /**
     * @brief Lifts the pace that BeginCheckpoint() set, until its next call.
     * For when someone waits for writes. Can be called from any thread.
     */
    void HurryCheckpoint();

    bool ExecAsyn(KvRequest *req);
    void ExecSync(KvRequest *req);

    template <typename F>
    bool ExecAsyn(KvRequest *req, uint64_t data, F callback)
    {
        req->user_data_ = data;
        req->callback_ = std::move(callback);
        req->reopen_retry_remaining_ = options_.auto_reopen_retry_times;
        req->oom_retry_remaining_ = options_.auto_oom_retry_times;
        return SendRequest(req);
    }

    std::string_view Branch() const
    {
        return branch_;
    }

#ifdef ELOQSTORE_WITH_TXSERVICE
    void InitializeMetrics(metrics::MetricsRegistry *metrics_registry,
                           const metrics::CommonLabels &common_labels);
    /**
     * @brief Get the metrics meter for a specific shard.
     * @param shard_id The shard ID.
     * @return Pointer to the meter for the shard, or nullptr if metrics are not
     * enabled or shard_id is invalid.
     */
    metrics::Meter *GetMetricsMeter(size_t shard_id) const;
#endif

    bool EnableMetrics() const
    {
        return enable_eloqstore_metrics_;
    }

private:
    /**
     * @brief Calls a function with the write pace of every shard for each
     * disk. Does nothing if the store is not running.
     * @param call The function.
     */
    void ForEachPace(const std::function<void(WritePace &)> &call);

    /**
     * @brief Does what SetPartitions() says, whether the store runs or not.
     * The shards must exist.
     * @param partition_ids As there.
     */
    void DivideDiskLimits(const std::vector<uint32_t> &partition_ids);

    /**
     * @brief Runs an AttachShardRequest on one worker shard and waits for it.
     * @param ds_shard_id The data store shard; it picks the worker shard.
     * @param[in,out] req The request.
     * @return The request's error; NotRunning when the store is stopping.
     */
    KvError ExecAttachRequest(DsShardId ds_shard_id, AttachShardRequest &req);
    /** @brief One data store shard's slot in the table indexed by id. */
    struct DsShardSlot
    {
        std::atomic<DsShardState> state_{DsShardState::Detached};
        std::atomic<uint64_t> term_{0};
        std::atomic<bool> read_only_{false};
    };

    bool SendRequest(KvRequest *req);
    /**
     * @brief Marks a data store shard Expired: a partition of it met a newer
     * term. Called by a worker shard; a no-op unless the shard is Attached.
     * @param ds_shard_id The shard's id.
     */
    void MarkShardExpired(DsShardId ds_shard_id);
    // Submit @p req to an arbitrary shard and block until it completes. Used by
    // the global cloud-listing handlers, which are not tied to a partition, so
    // any shard can serve them. If the store is stopping the shard refuses the
    // request; it is then completed with NotRunning instead of hanging. const
    // so the const CollectTablePartitions helper can share it.
    void ExecSyncOnAnyShard(KvRequest *req) const;
    void HandleDropTableRequest(DropTableRequest *req);
    void HandleGlobalArchiveRequest(GlobalArchiveRequest *req);
    void HandleGlobalReopenRequest(GlobalReopenRequest *req);
    void HandleGlobalListArchiveTagsRequest(GlobalListArchiveTagsRequest *req);
    void HandleGlobalCreateBranchRequest(GlobalCreateBranchRequest *req);
    KvError CollectTablePartitions(const std::string &table_name,
                                   std::vector<TableIdent> &partitions) const;
    KvError InitStoreSpace();
    KvError BuildStorePathLut();
    void CleanupRuntime(size_t started_shards);

    KvOptions options_;
    std::vector<int> root_fds_;
    // Cloud service must outlive shards because shard teardown triggers
    // async HTTP cleanup that uses CloudStorageService callbacks.
    std::unique_ptr<CloudStorageService> cloud_service_;
    std::vector<std::unique_ptr<Shard>> shards_;
#ifdef ELOQSTORE_WITH_TXSERVICE
    std::vector<std::unique_ptr<metrics::Meter>> metrics_meters_;
#endif
    std::atomic<Status> status_{Status::Stopped};
    /**
     * The data store shard table: one slot per shard id, holding the shard's
     * state and term. Read without a lock on every request (SendRequest,
     * Shard::AdmitRequest, Shard::StartTask). Changed by AttachShard,
     * DetachShard and Stop under ds_shard_mux_, and by MarkShardExpired with
     * a compare-and-swap on one slot's state.
     */
    std::array<DsShardSlot, kMaxDsShards> ds_shards_;
    /**
     * Serializes the changes AttachShard, DetachShard and Stop make to the
     * shard table (ds_shards_) and to default_ds_shard_.
     *
     * The embedder may call these concurrently from different threads or
     * bthreads: two RPC handlers attaching or detaching different data store
     * shards, or Stop while an attach is in flight. Each change spans more
     * than one atomic, so the atomics alone do not keep it consistent:
     * - AttachShard checks that no other slot is hosted (outside cloud mode,
     *   or without a partition filter) and then claims its own slot. Two
     *   concurrent attaches could otherwise both pass the check.
     * - AttachShard and DetachShard check that the store is running and then
     *   publish a slot's state together with default_ds_shard_, while Stop
     *   resets every slot. An attach finishing late must not overwrite that
     *   reset.
     *
     * Never held across the long waits: AttachShard's wait for a worker
     * shard to swap the term file, a cloud round trip, and DetachShard's wait
     * for the worker shards to finish the shard's tasks. In module builds a
     * caller is a bthread on one of the host's worker pthreads, and those
     * pthreads also drive the worker shards. The waits park only the waiting
     * bthread, but another caller that blocks on this std::mutex blocks its
     * whole pthread, and so stops the worker shard that pthread drives. If the
     * holder were a DetachShard waiting for that very worker shard, neither
     * could proceed.
     */
    std::mutex ds_shard_mux_;
    std::atomic<DsShardId> default_ds_shard_{kUnsetDsShard};
    std::string branch_{MainBranchName};
    std::unique_ptr<ArchiveCrond> archive_crond_{nullptr};
    std::unique_ptr<PrewarmService> prewarm_service_{nullptr};
    std::unique_ptr<StandbyService> standby_service_{nullptr};
#ifdef ELOQ_MODULE_ENABLED
    std::unique_ptr<EloqStoreModule> module_{nullptr};
#endif

    bool enable_eloqstore_metrics_{false};
    std::atomic<StoreMode> store_mode_{StoreMode::Local};

    friend class Shard;
    friend class KvRequest;
    friend class AsyncIoManager;
    friend class IouringMgr;
    friend class WriteTask;
    friend class PrewarmService;
};
}  // namespace eloqstore
