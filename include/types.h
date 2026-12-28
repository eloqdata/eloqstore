#pragma once

#include <boost/functional/hash.hpp>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>  // NOLINT(build/include_order)
#include <variant>
#include <vector>

#include "external/span.hpp"
#include "io_string_buffer.h"

namespace eloqstore
{
enum class StoreMode
{
    Local = 0,
    StandbyMaster,
    StandbyReplica,
    Cloud
};

/**
 * @brief Plain snapshot of one shard's IO QoS statistics.
 *
 * The backing counters are single-writer relaxed atomics. Sampling them is
 * race-free but not coherent across fields while the shard is live; values
 * are exact once the shard is quiesced. See docs/design/io_qos.md.
 */
struct IoQosStats
{
    // Device rate budget (M4). rate_ is the foreground class; bg_rate_ is
    // all write-path IO, paced by its partitioned share; bg_read_rate_ is
    // the reads of background tasks, paced by what foreground leaves.
    struct Rate
    {
        uint64_t blocked_count_{0};   // acquisitions that had to wait
        uint64_t blocked_us_{0};      // cumulative wait time
        uint64_t admitted_ops_{0};    // cumulative device-op cost admitted
        uint64_t admitted_bytes_{0};  // cumulative bytes admitted
        // Of admitted_ops_, the ops granted from the OTHER class's idle
        // surplus (borrow-when-idle; see RateBudget).
        uint64_t borrowed_ops_{0};
    };
    Rate rate_;
    Rate bg_rate_;
    Rate bg_read_rate_;
    /** The part of their share of the rate that writes may use (WritePace). */
    double write_pace_{1};
    // Single class-blind in-flight device-command window (max_inflight_io).
    uint32_t io_window_inflight_{0};
    uint32_t io_window_hwm_{0};
    uint64_t io_window_blocked_{0};
    uint64_t fdatasync_count_{0};  // write-path fdatasync ops (FdatasyncFiles)
    uint64_t fdatasync_us_{0};     // cumulative batch wall time
};

using PageId = uint32_t;
constexpr PageId MaxPageId = UINT32_MAX;

using FilePageId = uint64_t;
constexpr FilePageId MaxFilePageId = UINT64_MAX;

using FileId = uint64_t;
static constexpr FileId MaxFileId = UINT64_MAX;
/**
 * @brief Identifies a data store shard: a set of partitions an embedder hosts
 * on this store as one unit, with its own term (in EloqDB, node group g's data
 * is data store shard g).
 *
 * One store hosts several of them at once (EloqStore::AttachShard). The id
 * names the shard's cloud term file, CURRENT_TERM_<branch>_<id>.
 */
using DsShardId = uint32_t;
/** @brief The data store shard id's former name, kept for embedders. */
using PartitonGroupId = DsShardId;
/** @brief A request that names no data store shard (see KvRequest). */
constexpr DsShardId kUnsetDsShard = UINT32_MAX;

constexpr char FileNameSeparator = '_';
static constexpr char FileNameData[] = "data";
static constexpr char FileNameSegment[] = "segment";
/// Prefix of a value file: a file of the data stream of a partition in the
/// separated layout (key-value separation).
static constexpr char FileNameValue[] = "value";
/// Prefix of a part of a partition's key log (docs/design/key_log.md).
static constexpr char FileNameKeyLog[] = "keylog";
static constexpr char FileNameManifest[] = "manifest";
static constexpr char CurrentTermFileName[] = "CURRENT_TERM";
/** The store-level file that WriteHasFullCopy() writes. */
static constexpr char HasFullCopyFileName[] = "HAS_FULL_COPY";
/** Begins the store-level directories that PrepareCopy() makes. */
static constexpr char IncomingCopyPrefix[] = ".incoming_";
static constexpr char TmpSuffix[] = ".tmp";
constexpr size_t kDefaultScanPrefetchPageCount = 6;

// Branch name constants
static constexpr char MainBranchName[] = "main";

// BranchFileRange: tracks file_id ranges (data and segment) per (branch, term).
// Both max_file_id (data) and max_segment_file_id (segment) are running maxima:
// they are non-decreasing across BranchFileMapping entries because file IDs
// inside a partition are allocated monotonically. New (branch, term)
// generations inherit the previous generation's maxima for the file class they
// don't write to, so binary searches by either field stay valid.
struct BranchFileRange
{
    std::string branch_name_;
    uint64_t term_{};
    FileId max_file_id_{};          // highest data file_id reached so far
    FileId max_segment_file_id_{};  // highest segment file_id reached so far
    /**
     * @brief Highest value file id reached so far (separated layout only).
     *
     * A running maximum like the two above. It is not part of the serialized
     * BranchFileMapping, whose encoding every partition shares: a separated
     * partition stores it in its own manifest section, so the manifest of a
     * classic partition stays as it is.
     */
    FileId max_value_file_id_{};

    // Natural order on the data file space (used for sorting / sanity).
    bool operator<(const BranchFileRange &other) const
    {
        return max_file_id_ < other.max_file_id_;
    }
};

// BranchFileMapping: sorted vector of branch ranges
// Sorted by max_file_id for efficient binary search lookup
// Use std::lower_bound to find branch given file_id
using BranchFileMapping = std::vector<BranchFileRange>;

// BranchManifestMetadata: branch-specific manifest metadata
// Stored in manifest to identify branch and track file ranges
struct BranchManifestMetadata
{
    std::string branch_name;  // unique branch identifier (e.g., "main",
                              // "feature-a3f7b2c1")
    uint64_t term{};          // current term for this branch
    BranchFileMapping
        file_ranges;  // per-branch file ranges (sorted by max_file_id)
};

// RetainedFileKey: identifies a data file uniquely by (file_id, branch, term)
// Used in GC to correctly distinguish files with the same FileId from
// different branches (which can happen when sibling branches fork from the
// same parent at the same time and allocate overlapping FileId ranges).
struct RetainedFileKey
{
    FileId file_id{};
    std::string branch_name;
    uint64_t term{};

    bool operator==(const RetainedFileKey &other) const
    {
        return file_id == other.file_id && branch_name == other.branch_name &&
               term == other.term;
    }

    bool operator!=(const RetainedFileKey &other) const
    {
        return !(*this == other);
    }
};

namespace fs = std::filesystem;

struct TableIdent
{
    static constexpr char separator = '.';
    friend bool operator==(const TableIdent &lhs, const TableIdent &rhs)
    {
        return lhs.tbl_name_ == rhs.tbl_name_ &&
               lhs.partition_id_ == rhs.partition_id_;
    }
    friend std::ostream &operator<<(std::ostream &os, const TableIdent &point);

    TableIdent() = default;
    TableIdent(std::string tbl_name, uint32_t id)
        : tbl_name_(std::move(tbl_name)), partition_id_(id) {};
    std::string ToString() const;
    static TableIdent FromString(const std::string &str);
    size_t StorePathIndex(size_t num_paths,
                          tcb::span<const uint32_t> store_path_lut = {}) const;
    fs::path StorePath(tcb::span<const std::string> store_paths,
                       tcb::span<const uint32_t> store_path_lut = {}) const;
    uint16_t ShardIndex(uint16_t num_shards) const;
    bool IsValid() const;

    std::string tbl_name_;
    uint32_t partition_id_{};
};

std::ostream &operator<<(std::ostream &out, const TableIdent &tid);

struct FileKey
{
    bool operator==(const FileKey &other) const
    {
        return tbl_id_ == other.tbl_id_ && filename_ == other.filename_;
    }
    TableIdent tbl_id_;
    std::string filename_;
};

struct KvEntry
{
    bool operator==(const KvEntry &other) const
    {
        return key_ == other.key_ && value_ == other.value_ &&
               timestamp_ == other.timestamp_ && expire_ts_ == other.expire_ts_;
    }
    std::string key_;
    std::string value_;
    uint64_t timestamp_;
    uint64_t expire_ts_;
};

enum class WriteOp : uint8_t
{
    Upsert = 0,
    Delete
};

class GlobalRegisteredMemory;

/** An expiry clock that follows the machine's clock
 * (BatchWriteRequest::expiry_clock_). */
inline constexpr uint64_t kMachineClock = UINT64_MAX;

struct WriteDataEntry
{
    /**
     * @brief Variant type backing the very-large-value sink:
     *  - `std::monostate`: no large value (inline value in `val_` only).
     *  - `IoStringBuffer`: zero-copy fragments owned by
     * `GlobalRegisteredMemory` (legacy path).
     *  - `std::pair<const char *, size_t>`: contiguous pinned memory owned by
     *    the caller (KV Cache mode). When this arm is active, `val_` may
     *    additionally carry the metadata blob.
     */
    using LargeValueVariant = std::variant<std::monostate,
                                           IoStringBuffer,
                                           std::pair<const char *, size_t>>;

    WriteDataEntry() = default;
    /// Inline value (no large value).
    WriteDataEntry(std::string key,
                   std::string val,
                   uint64_t ts,
                   WriteOp op,
                   uint64_t expire_ts = 0);
    /// Large value via the zero-copy IoStringBuffer path.
    WriteDataEntry(std::string key,
                   IoStringBuffer large_val,
                   uint64_t ts,
                   WriteOp op,
                   uint64_t expire_ts = 0);
    /// Large value via the KV Cache pinned-memory path. @p val is the metadata
    /// blob (may be empty); @p large is `(pinned_ptr, size_bytes)`.
    WriteDataEntry(std::string key,
                   std::string val,
                   std::pair<const char *, size_t> large,
                   uint64_t ts,
                   WriteOp op,
                   uint64_t expire_ts = 0);
    bool operator<(const WriteDataEntry &other) const;

    bool HasLargeValue() const
    {
        return !std::holds_alternative<std::monostate>(large_val_);
    }

    /// If this entry's large value is an IoStringBuffer, recycle its fragments
    /// back to @p mem; otherwise no-op (monostate / caller-owned pinned).
    /// Used by tests and any caller that takes ownership of an
    /// IoStringBuffer-backed entry.
    void RecycleLargeValue(GlobalRegisteredMemory *mem,
                           uint16_t reg_mem_index_base);

    std::string key_;
    std::string val_;
    LargeValueVariant large_val_;
    uint64_t timestamp_;
    WriteOp op_;
    uint64_t expire_ts_{0};  // 0 means never expire.
};

/**
 * @brief A typed file ID used as the key in PartitionFiles::fds_ and as the
 * file-class-tagged input to BranchFileMapping lookups
 * (GetBranchNameAndTerm / SetBranchFileIdTerm / FindBranchRange).
 *
 * Data files, segment files and value files share the same PartitionFiles
 * collection. To distinguish them, file IDs are encoded: shifted left by
 * kClassBits with the file class in the low bits (0 data, 1 segment, 2
 * value). On-disk file IDs are unshifted and differentiated by the file name
 * prefix ("data", "segment", "value"). The encoding exists in memory only.
 *
 * Sentinel values (Directory, Manifest) use reserved high values that
 * cannot collide with encoded data/segment file IDs.
 *
 * The single uint64_t constructor is explicit so a raw FileId / uint64_t
 * can never silently turn into a TypedFileId via implicit conversion or
 * brace-init at a call site. Callers must go through DataFileKey() /
 * SegmentFileKey() / ValueFileKey() / ManifestFileId() (or write
 * TypedFileId{value} when working with an already-encoded value).
 */
struct TypedFileId
{
    uint64_t value_;

    /// Number of low bits that hold the file class.
    static constexpr uint8_t kClassBits = 2;
    static constexpr uint64_t kClassMask = (uint64_t{1} << kClassBits) - 1;
    static constexpr uint64_t kClassData = 0;     ///< Class of a data file.
    static constexpr uint64_t kClassSegment = 1;  ///< Class of a segment file.
    static constexpr uint64_t kClassValue = 2;    ///< Class of a value file.

    constexpr TypedFileId() noexcept : value_(0)
    {
    }
    constexpr explicit TypedFileId(uint64_t v) noexcept : value_(v)
    {
    }

    bool operator==(const TypedFileId &other) const
    {
        return value_ == other.value_;
    }

    bool IsSegmentFile() const
    {
        return value_ < kMinReserved && (value_ & kClassMask) == kClassSegment;
    }

    bool IsDataFile() const
    {
        return value_ < kMinReserved && (value_ & kClassMask) == kClassData;
    }

    /**
     * @brief Whether this names a value file, a file of the data stream of a
     * partition in the separated layout.
     */
    bool IsValueFile() const
    {
        return value_ < kMinReserved && (value_ & kClassMask) == kClassValue;
    }

    /**
     * @brief Extract the original (on-disk) FileId from the encoded value.
     */
    FileId ToFileId() const
    {
        return value_ >> kClassBits;
    }

    std::string ToString() const
    {
        if (value_ == kMinReserved)
        {
            return "Manifest";
        }
        else if (value_ == kMinReserved + 1)
        {
            return "Directory";
        }
        else if (IsDataFile())
        {
            return std::format("{}(type: {})", ToFileId(), "data");
        }
        else if (IsSegmentFile())
        {
            return std::format("{}(type: {})", ToFileId(), "segment");
        }
        else if (IsValueFile())
        {
            return std::format("{}(type: {})", ToFileId(), "value");
        }
        else
        {
            return std::format("{}(type: {})", ToFileId(), "unknown");
        }
    }

    template <typename H>
    friend H AbslHashValue(H h, const TypedFileId &id)
    {
        return H::combine(std::move(h), id.value_);
    }

    static constexpr uint64_t kMinReserved = MaxFileId - 1;
};

// Heterogeneous less-than for std::lower_bound against a TypedFileId.
// Dispatches by file class so the binary search uses the correct
// max_*_file_id field. ADL finds this via BranchFileRange's namespace.
inline bool operator<(const BranchFileRange &r, TypedFileId fid)
{
    if (fid.IsSegmentFile())
    {
        return r.max_segment_file_id_ < fid.ToFileId();
    }
    if (fid.IsValueFile())
    {
        return r.max_value_file_id_ < fid.ToFileId();
    }
    return r.max_file_id_ < fid.ToFileId();
}

inline TypedFileId DataFileKey(FileId file_id)
{
    return TypedFileId{(file_id << TypedFileId::kClassBits) |
                       TypedFileId::kClassData};
}

inline TypedFileId SegmentFileKey(FileId file_id)
{
    return TypedFileId{(file_id << TypedFileId::kClassBits) |
                       TypedFileId::kClassSegment};
}

/**
 * @brief Build the TypedFileId of a value file.
 * @param file_id On-disk id of the value file, from the data stream's own
 * file-id sequence.
 * @return The id tagged with the value-file class.
 */
inline TypedFileId ValueFileKey(FileId file_id)
{
    return TypedFileId{(file_id << TypedFileId::kClassBits) |
                       TypedFileId::kClassValue};
}

/// Helper to create a TypedFileId for the manifest sentinel.
inline TypedFileId ManifestFileId()
{
    return TypedFileId{MaxFileId - 1};
}

}  // namespace eloqstore

template <>
struct std::hash<eloqstore::TypedFileId>
{
    std::size_t operator()(const eloqstore::TypedFileId &id) const
    {
        return std::hash<uint64_t>()(id.value_);
    }
};

template <>
struct std::hash<eloqstore::TableIdent>
{
    std::size_t operator()(const eloqstore::TableIdent &tbl_ident) const
    {
        size_t seed = 0;
        boost::hash_combine(seed, tbl_ident.tbl_name_);
        boost::hash_combine(seed, tbl_ident.partition_id_);
        return seed;
    }
};

template <>
struct std::hash<eloqstore::FileKey>
{
    std::size_t operator()(const eloqstore::FileKey &file_key) const
    {
        size_t seed = std::hash<eloqstore::TableIdent>()(file_key.tbl_id_);
        boost::hash_combine(seed, file_key.filename_);
        return seed;
    }
};

template <>
struct std::hash<eloqstore::RetainedFileKey>
{
    std::size_t operator()(const eloqstore::RetainedFileKey &key) const
    {
        size_t seed = 0;
        boost::hash_combine(seed, key.file_id);
        boost::hash_combine(seed, key.branch_name);
        boost::hash_combine(seed, key.term);
        return seed;
    }
};
