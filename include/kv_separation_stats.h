/**
 * @file kv_separation_stats.h
 * @brief Counters of the separated layout (key-value separation): the key-page
 * cache, the reads write tasks issue, range reads of the data stream, overflow
 * values, the two garbage collectors and file GC.
 *
 * Each shard owns one KvSeparationCounters, written by the shard's thread
 * only. EloqStore::GetKvSeparationStats() returns a plain snapshot, per shard
 * or summed over the shards. The fields and what they are for are described
 * in docs/architecture/11-kv-separation.md ("Metrics").
 */
#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace eloqstore
{
/**
 * @brief Plain snapshot of the counters of the separated layout.
 *
 * Every field is cumulative since the shard started, except the gauges (see
 * IsGauge), which hold a current value. The backing counters are relaxed
 * atomics with one writer: a snapshot taken while the shard runs is race-free
 * but its fields are not from one instant.
 *
 * A few fields count work that a classic partition does as well, because the
 * code is shared: the leaf cache (with KvOptions::enable_data_page_cache),
 * the page reads of write tasks, mapped-page GC and the file GC passes.
 */
struct KvSeparationStats
{
    /** @brief The counters. Name() gives the name each one is exported by. */
    enum Field : uint8_t
    {
        // Key-page cache, by who asked for the page.

        /** A batch write found the key page in the cache. */
        kKeyPageHitsWrite = 0,
        /** A batch write had to read the key page. */
        kKeyPageMissesWrite,
        /** A read, floor or scan found the key page in the cache. */
        kKeyPageHitsRead,
        /** A read, floor or scan had to read the key page. */
        kKeyPageMissesRead,
        /** A compaction task found the key page in the cache. */
        kKeyPageHitsGc,
        /** A compaction task had to read the key page. */
        kKeyPageMissesGc,

        // Storage reads issued by batch-write tasks.

        /** Pages a batch write read from data files: leaves (key pages). */
        kWritePageReadsKey,
        /** Pages a batch write read from data files: index pages. */
        kWritePageReadsIndex,
        /**
         * Pages a batch write read from data files: any other type (overflow
         * pages of a classic partition).
         */
        kWritePageReadsOther,
        /**
         * Cloud mode: reads of the already written prefix of a data file's
         * tail before the file is uploaded.
         */
        kUploadPrefixReadsData,
        /** Bytes of the reads counted by kUploadPrefixReadsData. */
        kUploadPrefixBytesData,
        /**
         * Cloud mode: reads of the already written prefix of a value file's
         * tail before the file is uploaded.
         */
        kUploadPrefixReadsValue,
        /** Bytes of the reads counted by kUploadPrefixReadsValue. */
        kUploadPrefixBytesValue,

        // Range reads of the data stream, by reader (ValueReader). Three
        // fields per reader, in the order requests, pages, splits; see
        // ValueReadField. A request is one device read: a run of pages inside
        // one value file. A split is a range that crossed a file boundary and
        // so took more than one request.

        /** Device reads issued by reads and floors. */
        kValueReadRequestsPoint,
        /** Pages read by reads and floors. */
        kValueReadPagesPoint,
        /** Ranges of reads and floors split at a file boundary. */
        kValueReadSplitsPoint,
        /** Device reads issued by scans. */
        kValueReadRequestsScan,
        /** Pages read by scans. */
        kValueReadPagesScan,
        /** Ranges of scans split at a file boundary. */
        kValueReadSplitsScan,
        /** Device reads issued by compaction tasks. */
        kValueReadRequestsGc,
        /** Pages read by compaction tasks. */
        kValueReadPagesGc,
        /** Ranges of compaction tasks split at a file boundary. */
        kValueReadSplitsGc,
        /** Device reads issued by any other task. Expected to stay zero. */
        kValueReadRequestsOther,
        /** Pages read by any other task. */
        kValueReadPagesOther,
        /** Ranges of any other task split at a file boundary. */
        kValueReadSplitsOther,

        // Overflow values (values larger than a page).

        /**
         * Overflow entries written to the data stream, by batch writes and
         * by GC relocation.
         */
        kOverflowValuesWritten,
        /** Continuation pages written for those entries. */
        kOverflowContinuationPages,
        /** Overflow entries whose pages are in more than one value file. */
        kOverflowValuesCrossingFile,

        // Space of the data stream.

        /**
         * Bytes of the data and continuation pages batch writes appended to
         * value files. Pages written by GC are in kValueGcRelocatedBytes.
         */
        kValueBytesWritten,
        /**
         * Gauge: size of the value files in the live tables of the shard's
         * loaded partitions, each file at its full size.
         */
        kValueFileBytes,
        /** Gauge: live bytes in those files (the sum of the live tables). */
        kValueLiveBytes,

        // Data-page GC.

        /** Rounds that had at least one victim. */
        kValueGcRounds,
        /** Total duration of those rounds in microseconds. */
        kValueGcRoundUs,
        /** Victim files scanned. */
        kValueGcVictims,
        /**
         * Rounds that ended before their last victim, for a waiting write or
         * a waiting partition, or at KvOptions::max_compact_value_files.
         */
        kValueGcRoundsEndedEarly,
        /**
         * Victims kept because the live bytes found in them did not match
         * the live table.
         */
        kValueGcUnreconciled,
        /** Entries copied to new pages. */
        kValueGcEntriesRelocated,
        /** Key pages written to point at the copies. */
        kValueGcKeyPagesRewritten,
        /** Bytes read from value files. */
        kValueGcBytesRead,
        /**
         * Of kValueGcBytesRead, the bytes in files that are not victims of
         * the round: parts of overflow values that reach into other files.
         */
        kValueGcBytesReadOutside,
        /**
         * Size of the value files the rounds emptied: the victims, and any
         * other file that lost its last live bytes to a relocation.
         */
        kValueGcReclaimedBytes,
        /** Bytes of the data and continuation pages the rounds wrote. */
        kValueGcRelocatedBytes,
        /** Bytes of the key pages the rounds rewrote. */
        kValueGcKeyPageBytes,

        // Mapped-page GC (compaction of data files).

        /** Data files compacted. */
        kMappedGcFiles,
        /** Leaves moved from the cache, without a read. */
        kMappedGcKeyPagesCached,
        /** Index pages moved from the cache. */
        kMappedGcIndexPagesCached,
        /** Leaves read from storage to be moved. */
        kMappedGcKeyPagesRead,
        /** Index pages read from storage to be moved. */
        kMappedGcIndexPagesRead,
        /** Pages of any other type read to be moved. */
        kMappedGcOtherPagesRead,

        // Dead value files and file GC.

        /**
         * Value files that left the live table in a committed write: dead,
         * waiting for file GC.
         */
        kValueFilesDead,
        /** Value files file GC deleted. */
        kValueFilesDeleted,
        /** Size of the deleted value files, each at its full size. */
        kValueFileBytesDeleted,
        /** File GC passes, whatever asked for them. */
        kFileGcPasses,
        /** Of kFileGcPasses, those run at the end of a compaction. */
        kFileGcPassesCompaction,
        /**
         * File GC requests made by a commit because dead value files piled
         * up (one eighth of the partition's value files).
         */
        kFileGcRequestsDeadFiles,

        // Scans of separated partitions.

        /**
         * Entries scans returned from separated partitions. The data pages
         * read for them are kValueReadPagesScan.
         */
        kScanEntriesReturned,

        // Short key pages.

        /** Short key pages merged into their left neighbour. */
        kKeyPagesMerged,
        /** Short key pages that took entries from their left neighbour. */
        kKeyPagesEvened,

        // The key log (docs/design/key_log.md).

        /** Log parts written: commits that wrote no key page. */
        kKeyLogParts,
        /** Size of those parts. */
        kKeyLogBytes,
        /** Commits that wrote every page that was in memory only. */
        kKeyLogWriteBacks,
        /** Pages written by those commits. */
        kKeyLogPagesWrittenBack,
        /**
         * Commits that wrote their pages instead of logging the changes
         * because pages in memory only had used up their share of the cache.
         */
        kKeyLogNoRoom,
        /** Gauge: size of the pages that are in memory only. */
        kUnwrittenPageBytes,

        /** Number of fields; not a counter. */
        kFieldCount
    };

    /** @brief Who issued a range read of the data stream. */
    enum ValueReader : uint8_t
    {
        kPointRead = 0,  ///< Read and floor requests.
        kScan,           ///< Scan requests.
        kGc,             ///< Compaction tasks (data-page GC).
        kOtherReader     ///< Anything else; nothing is expected here.
    };

    /** @brief Which of a reader's three range-read counters. */
    enum ValueReadCounter : uint8_t
    {
        kRequests = 0,  ///< Device reads.
        kPages,         ///< Pages read.
        kSplits         ///< Ranges that crossed a file boundary.
    };

    /**
     * @brief The field of one reader's range-read counter.
     * @param reader Who issued the read.
     * @param counter Which of the three counters.
     * @return The field.
     */
    static constexpr Field ValueReadField(ValueReader reader,
                                          ValueReadCounter counter)
    {
        return static_cast<Field>(kValueReadRequestsPoint + 3 * reader +
                                  counter);
    }

    /**
     * @brief Name a field is exported by, in snake case and without a prefix
     * (for example "value_gc_reclaimed_bytes").
     * @param field The field.
     * @return The name; empty for kFieldCount.
     */
    static std::string_view Name(Field field);

    /**
     * @brief Whether a field is a gauge: a current value that also goes
     * down, not a cumulative count.
     * @param field The field.
     * @return true for a gauge.
     */
    static constexpr bool IsGauge(Field field)
    {
        return field == kValueFileBytes || field == kValueLiveBytes ||
               field == kUnwrittenPageBytes;
    }

    /**
     * @brief Value of one field.
     * @param field The field.
     * @return Its value.
     */
    uint64_t operator[](Field field) const
    {
        return v_[field];
    }

    /**
     * @brief Add another snapshot field by field, to sum over shards.
     * @param rhs The snapshot to add.
     * @return *this.
     */
    KvSeparationStats &operator+=(const KvSeparationStats &rhs)
    {
        for (size_t i = 0; i < kFieldCount; ++i)
        {
            v_[i] += rhs.v_[i];
        }
        return *this;
    }

    /**
     * @brief Value-file reclamation efficiency of data-page GC: the bytes of
     * the value files the rounds emptied, divided by the bytes they wrote to
     * value files. Above 1 the value stream gains space; a ratio that stays
     * at or below 1 means the rounds rewrite value files for nothing.
     * @return The ratio, or 0 when no round has written anything.
     */
    double ValueFileReclamationEfficiency() const
    {
        const uint64_t relocated = v_[kValueGcRelocatedBytes];
        return relocated == 0
                   ? 0.0
                   : static_cast<double>(v_[kValueGcReclaimedBytes]) /
                         static_cast<double>(relocated);
    }

    /**
     * @brief Overall efficiency of data-page GC: the bytes of the value files
     * the rounds emptied, divided by everything they wrote (relocated pages
     * plus rewritten key pages). It is what a reclaimed byte costs in writes
     * and can be below 1 in a round that does its job.
     * @return The ratio, or 0 when no round has written anything.
     */
    double OverallGcEfficiency() const
    {
        const uint64_t written =
            v_[kValueGcRelocatedBytes] + v_[kValueGcKeyPageBytes];
        return written == 0 ? 0.0
                            : static_cast<double>(v_[kValueGcReclaimedBytes]) /
                                  static_cast<double>(written);
    }

    uint64_t v_[kFieldCount]{};  ///< The values, indexed by Field.
};

/**
 * @brief The counters of one shard behind KvSeparationStats.
 *
 * Written by the shard's thread only and read from any thread, so relaxed
 * atomics are enough: these are statistics, and no ordering between two
 * counters is promised.
 */
class KvSeparationCounters
{
public:
    using Field = KvSeparationStats::Field;

    /**
     * @brief Add to a counter or a gauge.
     * @param field The field.
     * @param n The amount.
     */
    void Add(Field field, uint64_t n = 1)
    {
        v_[field].fetch_add(n, std::memory_order_relaxed);
    }

    /**
     * @brief Take from a gauge.
     * @param field The field; a gauge.
     * @param n The amount, at most what was added before.
     */
    void Sub(Field field, uint64_t n)
    {
        v_[field].fetch_sub(n, std::memory_order_relaxed);
    }

    /**
     * @brief Current value of one field.
     * @param field The field.
     * @return Its value.
     */
    uint64_t Get(Field field) const
    {
        return v_[field].load(std::memory_order_relaxed);
    }

    /**
     * @brief Copy every field.
     * @return The snapshot.
     */
    KvSeparationStats Snapshot() const
    {
        KvSeparationStats stats;
        for (size_t i = 0; i < KvSeparationStats::kFieldCount; ++i)
        {
            stats.v_[i] = v_[i].load(std::memory_order_relaxed);
        }
        return stats;
    }

private:
    /// One relaxed atomic per field.
    std::array<std::atomic<uint64_t>, KvSeparationStats::kFieldCount> v_{};
};

}  // namespace eloqstore
