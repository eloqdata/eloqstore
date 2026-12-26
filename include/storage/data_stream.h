/**
 * @file data_stream.h
 * @brief The data stream of a partition in the separated layout
 * (key-value separation): the pointer a key page stores in place of a value,
 * the append position of the value files, and the file live table.
 *
 * In the separated layout the leaves of the tree (key pages) hold a pointer
 * for each value, and the entries themselves are appended to value files in
 * the order they are written. Those appended pages are the data stream. It
 * has its own file-id sequence, so a position in it is
 * `value_file_id * pages_per_file + page_in_file`, and positions are
 * consecutive across files.
 *
 * See docs/design/kv_separation.md.
 */
#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "types.h"

namespace eloqstore
{
/// Version byte that starts the separated layout's manifest snapshot section.
inline constexpr uint8_t kSeparatedLayoutVersion = 1;

/**
 * @brief What a key page stores in place of a value: where the entry that
 * holds the value is, and how many bytes it occupies.
 *
 * Encoded as `position(varint64) | entry_size(varint64)`.
 */
struct ValuePointer
{
    /// Position in the data stream of the data page that holds the entry.
    FilePageId position_{0};
    /**
     * @brief Bytes the entry occupies in the data stream.
     *
     * For an entry that fits in its data page this is the exact size of the
     * data-page entry. For an overflow entry it is `h + n * page_size`, with
     * `h` the size of the entry inside its data page and `n` the number of
     * continuation pages that follow. `h` is smaller than a page, so both
     * come back by division.
     */
    uint64_t entry_size_{0};

    /**
     * @brief Append the encoded pointer to a buffer.
     * @param[in,out] dst Buffer to append to.
     */
    void AppendTo(std::string &dst) const;

    /**
     * @brief Decode a pointer from the value bytes of a key-page entry.
     * @param encoded The value bytes of the entry.
     * @param[out] ptr The decoded pointer.
     * @return false if the bytes are not exactly one encoded pointer.
     */
    static bool Decode(std::string_view encoded, ValuePointer &ptr);

    /**
     * @brief Size of the entry inside its data page.
     * @param page_size The data page size.
     */
    uint32_t HeadSize(uint32_t page_size) const
    {
        return static_cast<uint32_t>(entry_size_ % page_size);
    }

    /**
     * @brief Number of continuation pages that follow the data page.
     * @param page_size The data page size.
     */
    uint64_t ContinuationPages(uint32_t page_size) const
    {
        return entry_size_ / page_size;
    }
};

/**
 * @brief The data stream of one partition in the separated layout.
 *
 * Holds the head of the stream (the next position to write) and the file
 * live table, which maps each value file to the bytes of the entries in it
 * that a key page still points to. A file is in the table while it has live
 * bytes.
 *
 * The object is copied for each write task, like the page mapper, and the
 * copy replaces the committed one when the task's manifest record is
 * written. Changes made since the last record are tracked so that the record
 * can carry them.
 */
class DataStream
{
public:
    /**
     * @brief Create the data stream of a new partition.
     * @param pages_per_file_shift log2 of the pages in a value file.
     * @param page_size Size of a page of the stream in bytes.
     */
    DataStream(uint8_t pages_per_file_shift, uint32_t page_size);

    /// The next position of the stream: nothing at or after it is written.
    FilePageId Head() const
    {
        return head_;
    }

    /// Id of the value file the head is in (the active tail).
    FileId HeadFileId() const
    {
        return head_ >> shift_;
    }

    /**
     * @brief Id of the value file a position is in.
     * @param position A position of the stream.
     */
    FileId FileOf(FilePageId position) const
    {
        return position >> shift_;
    }

    /// Number of pages in a value file.
    uint32_t PagesPerFile() const
    {
        return uint32_t{1} << shift_;
    }

    /// Size of a value file in bytes. A sealed file counts by its full size.
    uint64_t FileBytes() const
    {
        return (uint64_t{1} << shift_) * page_size_;
    }

    /// First position of a value file.
    FilePageId FirstPositionOf(FileId file_id) const
    {
        return FilePageId{file_id} << shift_;
    }

    /**
     * @brief Whether a value file is sealed: the head of the stream has moved
     * past it, so it is never appended to again. The file the head is in is
     * the active tail.
     * @param file_id Id of the value file.
     */
    bool IsSealed(FileId file_id) const
    {
        return file_id < HeadFileId();
    }

    /**
     * @brief The sealed value files that data-page GC should collect: those
     * whose live bytes are less than their size divided by @p amplify_factor.
     * @param amplify_factor KvOptions::file_amplify_factor.
     * @return Ids of the victims, lowest live bytes first; empty unless the
     * sealed files of the table together exceed the factor too.
     */
    std::vector<FileId> SelectVictims(uint32_t amplify_factor) const;

    /**
     * @brief How far the sealed files are over the GC trigger threshold:
     * their total size minus @p amplify_factor times their live bytes, in
     * bytes. Data-page GC is due while this is positive (SelectVictims
     * returns victims only then).
     *
     * Emptying a sealed file lowers it by GcGain() of that file, so a round
     * can tell, from the victims it has done, when the partition is back at
     * or under the threshold without waiting for its commit.
     *
     * @param amplify_factor KvOptions::file_amplify_factor.
     * @return The excess in bytes; zero or negative when no GC is due.
     */
    int64_t AmplificationExcess(uint32_t amplify_factor) const;

    /**
     * @brief What emptying one sealed file takes off AmplificationExcess():
     * its size minus @p amplify_factor times its live bytes. Positive for
     * every victim.
     * @param file_id The value file.
     * @param amplify_factor KvOptions::file_amplify_factor.
     * @return The gain in bytes.
     */
    int64_t GcGain(FileId file_id, uint32_t amplify_factor) const
    {
        return static_cast<int64_t>(FileBytes()) -
               static_cast<int64_t>(amplify_factor) *
                   static_cast<int64_t>(LiveBytes(file_id));
    }

    /**
     * @brief Call @p fn with each (file id, bytes) share of an entry, the way
     * the live table counts it.
     * @param ptr The pointer to the entry.
     * @param fn Callable taking (FileId, uint64_t).
     */
    template <typename F>
    void ForEachShareOf(const ValuePointer &ptr, F &&fn) const
    {
        ForEachShare(ptr, std::forward<F>(fn));
    }

    /// Size of a page of the stream in bytes.
    uint32_t PageSize() const
    {
        return page_size_;
    }

    /**
     * @brief Take the next position of the stream.
     * @return The position taken. The head moves past it.
     */
    FilePageId Allocate();

    /**
     * @brief Set the head, when the stream is rebuilt from a manifest.
     * @param head The next position of the stream.
     */
    void SetHead(FilePageId head);

    /**
     * @brief Leave the active tail file: move the head to the first page of
     * the next value file.
     *
     * Used when a process with another term takes the partition over, so
     * that no file is written across terms, and when a branch is created,
     * so that the branch and its parent never write a file of the same id.
     * The file left behind is sealed with only its first pages written.
     */
    void LeaveTailFile();

    /**
     * @brief Count a newly written entry as live.
     * @param ptr The pointer to the entry.
     */
    void AddLive(const ValuePointer &ptr);

    /**
     * @brief Stop counting an entry as live, when it is replaced, deleted,
     * expired, truncated or relocated.
     * @param ptr The pointer the key page held for the entry.
     */
    void RetireLive(const ValuePointer &ptr);

    /**
     * @brief Stop counting every entry as live, when the whole partition is
     * truncated. Every value file leaves the table; nothing is read.
     */
    void RetireAll();

    /**
     * @brief Live bytes of a value file.
     * @param file_id Id of the value file.
     * @return Its live bytes, or 0 if the file is not in the table.
     */
    uint64_t LiveBytes(FileId file_id) const;

    /// Sum of the live bytes of all value files. Kept up to date: O(1).
    uint64_t TotalLiveBytes() const;

    /// Size of the value files in the live table, each at its full size.
    uint64_t TotalFileBytes() const
    {
        return live_.size() * FileBytes();
    }

    /// The file live table: value file id to live bytes, zero entries absent.
    const std::map<FileId, uint64_t> &LiveTable() const
    {
        return live_;
    }

    /**
     * @brief Ids of the value files in the live table, in ascending order.
     * @return A list a mapping snapshot can keep, so that file GC retains
     * these files for as long as the snapshot is in use.
     */
    std::shared_ptr<const std::vector<FileId>> LiveFileIds() const;

    /**
     * @brief Set the live bytes of a file, when the table is rebuilt from a
     * manifest. Zero removes the file from the table.
     * @param file_id Id of the value file.
     * @param live_bytes Its live bytes.
     */
    void SetLive(FileId file_id, uint64_t live_bytes);

    /**
     * @brief Append the snapshot section of the manifest: the layout
     * version, the head, the value-file maxima of the branch ranges and the
     * whole live table.
     * @param[in,out] dst Buffer to append to.
     * @param ranges The partition's branch file ranges.
     */
    void AppendSnapshotSection(std::string &dst,
                               const BranchFileMapping &ranges) const;

    /**
     * @brief Append the log section of the manifest: the head, the
     * value-file maxima of the branch ranges and the live bytes of every
     * file whose live bytes changed since the last manifest record. Values
     * are absolute, so replaying a record twice gives the same table.
     * @param[in,out] dst Buffer to append to.
     * @param ranges The partition's branch file ranges.
     */
    void AppendLogSection(std::string &dst,
                          const BranchFileMapping &ranges) const;

    /// Forget which files changed; called once a manifest record is written.
    void ClearChanges();

    /**
     * @brief Keep a value file out of data-page GC from now on, because a
     * round found that it holds live entries it could not read. The file
     * stays in the live table. Kept in memory only: after a restart the file
     * is examined once more.
     * @param file_id Id of the value file.
     */
    void Quarantine(FileId file_id)
    {
        quarantined_.insert(file_id);
    }

    /**
     * @brief Whether enough value files have left the live table, since file
     * GC was last asked for, to ask for it again: one eighth of the
     * partition's value files. Without this, dead value files would wait for
     * the next compaction, and neither GC trigger counts them.
     * @return true if file GC should be requested; the count starts over.
     */
    bool TakeFileGcDue();

    /**
     * @brief Number of value files that left the live table since this was
     * last called, for the dead-file counter. A write task calls it when it
     * commits, so the copy the next task starts from counts from zero.
     * @return The count; it starts over.
     */
    uint64_t TakeNewlyDead();

    /**
     * @brief Rebuild a stream from the snapshot section of a manifest.
     * @param[in,out] section The payload from the section on; advanced past
     * the section.
     * @param[in,out] stream The stream to rebuild; its head and live table
     * are replaced.
     * @param[out] value_maxima The value-file maximum of each branch range,
     * in the order of the branch file mapping.
     * @return false if the section is malformed or of an unknown version.
     */
    static bool ReplaySnapshotSection(std::string_view &section,
                                      DataStream &stream,
                                      std::vector<FileId> &value_maxima);

    /**
     * @brief Apply the log section of a manifest record to a stream.
     * @param[in,out] section The payload from the section on; advanced past
     * the section.
     * @param[in,out] stream The stream to update.
     * @param[out] value_maxima The value-file maximum of each branch range,
     * in the order of the branch file mapping.
     * @return false if the section is malformed.
     */
    static bool ReplayLogSection(std::string_view &section,
                                 DataStream &stream,
                                 std::vector<FileId> &value_maxima);

private:
    /**
     * @brief Call @p fn with each (file, bytes) share of an entry.
     *
     * The entry's bytes inside its data page belong to that page's file.
     * Each continuation page counts in full, header and padding included,
     * for the file it is in.
     */
    template <typename F>
    void ForEachShare(const ValuePointer &ptr, F &&fn) const
    {
        const uint32_t head = ptr.HeadSize(page_size_);
        if (head != 0)
        {
            fn(FileOf(ptr.position_), uint64_t{head});
        }
        uint64_t pages = ptr.ContinuationPages(page_size_);
        FilePageId pos = ptr.position_ + 1;
        while (pages > 0)
        {
            const FileId file_id = FileOf(pos);
            const FilePageId file_end = (FilePageId{file_id} + 1) << shift_;
            const uint64_t in_file = std::min<uint64_t>(pages, file_end - pos);
            fn(file_id, in_file * page_size_);
            pos += in_file;
            pages -= in_file;
        }
    }

    uint8_t shift_;       ///< log2 of the pages in a value file.
    uint32_t page_size_;  ///< Size of a page of the stream in bytes.
    FilePageId head_{0};  ///< Next position of the stream.
    std::map<FileId, uint64_t>
        live_;                  ///< File live table, zero entries absent.
    std::set<FileId> changed_;  ///< Files changed since the last record.
    /// Files a GC round could not reconcile; never victims again (in memory).
    std::set<FileId> quarantined_;
    /// Files that left the live table since file GC was last requested.
    uint64_t dead_since_gc_{0};
    /// Files that left the live table since TakeNewlyDead (in memory only).
    uint64_t newly_dead_{0};
    /// Sum of live_, kept in step with it.
    uint64_t total_live_{0};
};

}  // namespace eloqstore
