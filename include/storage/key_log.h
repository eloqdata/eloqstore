#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "comparator.h"
#include "compression.h"
#include "manifest_buffer.h"
#include "storage/data_page.h"
#include "types.h"

/**
 * @file
 * @brief The key log of a partition in the separated layout: the changes to
 * its key pages since they were last written.
 *
 * See docs/design/key_log.md.
 */

namespace eloqstore
{
/** @brief One part of a key log: the changes of one commit, in one file. */
struct KeyLogPart
{
    uint64_t number_{0};  ///< Position in the log; never reused.
    uint64_t term_{0};    ///< Term in which the part was written.
    uint32_t bytes_{0};   ///< Size of the file.

    bool operator==(const KeyLogPart &) const = default;
};

/**
 * @brief The list of parts that make up a partition's key log, as the
 * manifest records it.
 *
 * Applying the parts in order to the tree the manifest maps gives the
 * partition's committed content.
 */
class KeyLog
{
public:
    /// The parts, oldest first.
    const std::vector<KeyLogPart> &Parts() const
    {
        return parts_;
    }

    /// Whether the log has no part: the mapped tree is the whole content.
    bool Empty() const
    {
        return parts_.empty();
    }

    /// Size of all parts together, in bytes.
    uint64_t Bytes() const
    {
        return bytes_;
    }

    /// Number that the next part gets.
    uint64_t NextNumber() const
    {
        return next_number_;
    }

    /**
     * @brief Whether the partition has ever had a part. Its manifest carries
     * the section from then on, so that numbers are not reused.
     */
    bool Used() const
    {
        return next_number_ != 0;
    }

    /**
     * @brief Append a part. It takes NextNumber().
     * @param term Term in which it was written.
     * @param bytes Size of its file.
     */
    void Add(uint64_t term, uint32_t bytes);

    /// Drop every part, when the key pages have been written.
    void Clear();

    /**
     * @brief Append the manifest section: the whole list. Appends nothing
     * for a partition that has never had a part.
     * @param[in,out] dst Buffer to append to.
     */
    void AppendSection(std::string &dst) const;

    /**
     * @brief Rebuild a log from its manifest section.
     * @param section The section bytes, to the end of the payload.
     * @param[out] log The log.
     * @return false if the section is malformed or of an unknown version.
     */
    static bool ParseSection(std::string_view section, KeyLog &log);

    bool operator==(const KeyLog &) const = default;

private:
    std::vector<KeyLogPart> parts_;  ///< Oldest first.
    uint64_t next_number_{0};        ///< Number of the next part.
    uint64_t bytes_{0};              ///< Sum of the parts' sizes.
};

/**
 * @brief Builds one part of a key log.
 *
 * A part is a sequence of sections. A section holds changes to one tree, in
 * key order.
 */
class KeyLogWriter
{
public:
    /// Drop everything and start a new part.
    void Reset();

    /**
     * @brief Start a section. It is written only when an entry follows.
     * @param ttl_tree Whether the changes are to the TTL tree.
     */
    void BeginSection(bool ttl_tree);

    /**
     * @brief Log that a key has a new entry in its leaf.
     * @param key The key; above the section's previous key.
     * @param value The value bytes as the leaf holds them.
     * @param kind What the value bytes are.
     * @param ts Timestamp of the entry.
     * @param expire_ts Expire timestamp, or 0 for none.
     * @param compression_kind Compression recorded in the entry.
     */
    void Put(std::string_view key,
             std::string_view value,
             ValueKind kind,
             uint64_t ts,
             uint64_t expire_ts,
             compression::CompressionType compression_kind);

    /**
     * @brief Log that a key has left its leaf.
     * @param key The key; above the section's previous key.
     */
    void Delete(std::string_view key);

    /// Whether nothing has been logged.
    bool Empty() const
    {
        return entries_ == 0;
    }

    /// Number of entries logged.
    uint64_t Entries() const
    {
        return entries_;
    }

    /// Size that the part's file would have now, padding included.
    size_t FileBytes() const;

    /**
     * @brief Finish the part.
     * @return The bytes of its file, aligned in memory and padded for direct
     * I/O. Valid until the next call of Reset().
     */
    std::string_view Finish();

private:
    /**
     * @brief Append what every entry starts with: flags and key.
     * @param flags The entry's flag byte.
     * @param key The entry's key.
     */
    void BeginEntry(uint8_t flags, std::string_view key);
    /// Fill in the entry count and length of the open section.
    void EndSection();

    ManifestBuffer buff_;          ///< The part so far.
    uint64_t entries_{0};          ///< Entries in the part.
    bool ttl_tree_{false};         ///< Tree of the current section.
    bool section_open_{false};     ///< Whether its header is in buff_.
    size_t section_offset_{0};     ///< Where its header starts.
    uint32_t section_entries_{0};  ///< Entries in it.
    std::string last_key_;         ///< Key of its last entry.
    uint64_t last_ts_{0};          ///< Timestamp of its last entry.
};

/** @brief Reads the entries of one section of a key log part in order. */
class KeyLogSection
{
public:
    /**
     * @brief Start before the first entry.
     * @param ttl_tree Whether the changes are to the TTL tree.
     * @param entry_cnt Number of entries.
     * @param body Bytes of the entries; must outlive the object.
     */
    KeyLogSection(bool ttl_tree, uint32_t entry_cnt, std::string_view body)
        : ttl_tree_(ttl_tree), remaining_(entry_cnt), body_(body)
    {
    }

    /// Whether the changes are to the TTL tree.
    bool TtlTree() const
    {
        return ttl_tree_;
    }

    /**
     * @brief Move to the next entry.
     * @return false at the end of the section, and on malformed bytes; see
     * Corrupted().
     */
    bool Next();

    /// Whether Next() stopped at malformed bytes.
    bool Corrupted() const
    {
        return corrupted_;
    }

    /// Key of the current entry.
    const std::string &Key() const
    {
        return key_;
    }

    /**
     * @brief The current entry as a change for BatchWriteTask's replay of the
     * log.
     * @return For an entry of a leaf, `val_` is one byte with the value kind
     * and compression (see DecodeKeyLogValue) and then the value bytes.
     */
    WriteDataEntry ToChange() const;

private:
    bool ttl_tree_;
    uint32_t remaining_;     ///< Entries not read yet.
    std::string_view body_;  ///< Bytes not read yet.
    bool corrupted_{false};
    uint8_t flags_{0};
    std::string key_;
    std::string_view value_;
    uint64_t ts_{0};
    uint64_t expire_ts_{0};
};

/**
 * @brief Check a key log part and find its sections.
 * @param part The bytes of the part's file.
 * @param[in,out] sections The part's sections are appended, in the order they
 * were written. They refer to the bytes of @p part.
 * @return false if the part is not intact or its version is unknown.
 */
bool ParseKeyLogPart(std::string_view part,
                     std::vector<KeyLogSection> &sections);

/**
 * @brief Take apart the value of a change made by KeyLogSection::ToChange.
 * @param encoded WriteDataEntry::val_ of the change.
 * @param[out] kind What the value bytes are.
 * @param[out] compression_kind Compression recorded in the entry.
 * @return The value bytes as the leaf holds them.
 */
std::string_view DecodeKeyLogValue(
    std::string_view encoded,
    ValueKind &kind,
    compression::CompressionType &compression_kind);

/**
 * @brief Merge the sections of a key log into one change per key.
 *
 * The state of a key after the log is its last entry in it. Called by a task
 * of a shard, it yields while it works.
 *
 * @param[in,out] sections The sections of all parts, oldest first. Read to
 * their ends.
 * @param cmp The order of the keys.
 * @param[out] changes The changes to the main tree, in key order.
 * @param[out] ttl_changes The changes to the TTL tree, in key order.
 * @return false if a section is malformed.
 */
bool MergeKeyLog(std::vector<KeyLogSection> &sections,
                 const Comparator *cmp,
                 std::vector<WriteDataEntry> &changes,
                 std::vector<WriteDataEntry> &ttl_changes);

}  // namespace eloqstore
