#pragma once

#include <string>
#include <string_view>
#include <vector>

#include "kv_options.h"
#include "storage/data_page.h"
#include "storage/page.h"

namespace eloqstore
{

class DataPageBuilder
{
public:
    explicit DataPageBuilder(const KvOptions *opt);

    DataPageBuilder(const DataPageBuilder &) = delete;
    DataPageBuilder &operator=(const DataPageBuilder &) = delete;

    // Reset the contents as if the DataPageBuilder was just constructed.
    void Reset();
    /**
     * @brief Append an entry to the page.
     *
     * REQUIRES: Finish() has not been called since the last call to Reset().
     * REQUIRES: key is larger than any previously added key.
     *
     * @param key Key of the entry.
     * @param value Value bytes to store in the entry, already in the form
     * that @p kind names (the value itself, encoded overflow pointers, a
     * segment encoding, or an encoded ValuePointer).
     * @param kind Kind of @p value.
     * @param ts Timestamp of the entry.
     * @param expire_ts Expire timestamp, or 0 for none.
     * @param compression_kind Compression of the value bytes. Ignored for
     * ValueKind::VeryLarge and ValueKind::Pointer.
     * @return false if the entry does not fit in the page; the page is left
     * unchanged.
     */
    bool Add(std::string_view key,
             std::string_view value,
             ValueKind kind,
             uint64_t ts,
             uint64_t expire_ts,
             compression::CompressionType compression_kind);

    /**
     * @brief Append the entry of a value that does not fit in a page, as the
     * last entry of the page (data pages of value files only).
     *
     * The entry is of kind ValueKind::Overflow. Its value field holds the
     * length of the whole value as a varint64, followed by as many of the
     * value's first bytes as the page has room for. The caller writes the
     * rest to the continuation pages that follow the page.
     *
     * REQUIRES: the same as Add. No entry may be added after this one.
     *
     * @param key Key of the entry.
     * @param value_len Length of the whole value, as it is stored (after
     * compression).
     * @param first_bytes The first bytes of the value: all of it, or at
     * least one page of it. A caller that copies a value piece by piece need
     * not hold more.
     * @param ts Timestamp of the entry.
     * @param expire_ts Expire timestamp, or 0 for none.
     * @param compression_kind Compression of the value bytes.
     * @param[out] entry_size Bytes the entry occupies in this page.
     * @return Number of value bytes placed in the page; 0 if the page has no
     * room for the entry's fixed part and at least one value byte, in which
     * case the page is left unchanged and the entry must start the next
     * page.
     */
    size_t AddOverflowHead(std::string_view key,
                           uint64_t value_len,
                           std::string_view first_bytes,
                           uint64_t ts,
                           uint64_t expire_ts,
                           compression::CompressionType compression_kind,
                           size_t &entry_size);

    // Finish building the block and return a view that refers to the page
    // contents. The returned view will remain valid for the lifetime of this
    // builder or until Reset() is called.
    std::string_view Finish();

    // Returns an estimate of the current (uncompressed) size of the block
    // we are building.
    size_t CurrentSizeEstimate() const;
    static bool IsOverflowKV(std::string_view key,
                             size_t val_size,
                             uint64_t ts,
                             uint64_t expire_ts,
                             const KvOptions *options);

    // Return true iff no entries have been added since the last Reset()
    bool IsEmpty() const
    {
        return cnt_ == 0;
    }

    bool NeedRestart() const
    {
        return counter_ >= options_->data_page_restart_interval;
    }

    static size_t HeaderSize();

private:
    static std::tuple<size_t, size_t, size_t, uint64_t> CalculateDelta(
        std::string_view key,
        size_t val_size,
        uint64_t ts,
        uint64_t expire_ts,
        std::string_view last_key,
        int64_t last_ts,
        bool restart);

    const KvOptions *const options_;
    std::string buffer_;              // Destination buffer
    std::vector<uint32_t> restarts_;  // Restart points
    int counter_;                     // Number of entries emitted since restart
    uint16_t cnt_{0};
    bool finished_;  // Has Finish() been called?
    std::string last_key_;
    int64_t last_timestamp_{0};
};

class FastPageBuilder
{
public:
    explicit FastPageBuilder(const KvOptions *options);
    void Reset(char *ptr, PageType type);
    bool AddRegion(std::string_view region);
    size_t CurrentSize() const;
    void Finish();

private:
    const KvOptions *const options_;
    char *ptr_{nullptr};
    uint16_t end_offset_{0};
    std::vector<uint16_t> region_offsets_;
};

}  // namespace eloqstore
