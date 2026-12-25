#include "storage/data_stream.h"

#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <utility>

#include "coding.h"

namespace eloqstore
{
namespace
{
/**
 * @brief Append the value-file maxima of the branch ranges.
 * @param[in,out] dst Buffer to append to.
 * @param ranges The partition's branch file ranges.
 */
void AppendValueMaxima(std::string &dst, const BranchFileMapping &ranges)
{
    PutVarint32(&dst, static_cast<uint32_t>(ranges.size()));
    for (const BranchFileRange &range : ranges)
    {
        PutVarint64(&dst, range.max_value_file_id_);
    }
}

/**
 * @brief Parse the value-file maxima of the branch ranges.
 * @param[in,out] input Bytes to parse; advanced past the maxima.
 * @param[out] value_maxima The parsed maxima.
 * @return false if the bytes are truncated.
 */
bool ParseValueMaxima(std::string_view &input,
                      std::vector<FileId> &value_maxima)
{
    uint32_t cnt = 0;
    if (!GetVarint32(&input, &cnt))
    {
        return false;
    }
    value_maxima.clear();
    value_maxima.reserve(cnt);
    for (uint32_t i = 0; i < cnt; ++i)
    {
        uint64_t max_id = 0;
        if (!GetVarint64(&input, &max_id))
        {
            return false;
        }
        value_maxima.push_back(max_id);
    }
    return true;
}

/**
 * @brief Take a length-prefixed block off the front of the input.
 * @param[in,out] input Bytes to parse; advanced past the block.
 * @param[out] block The block, without its 4-byte length.
 * @return false if the bytes are truncated.
 */
bool TakeBlock(std::string_view &input, std::string_view &block)
{
    if (input.size() < sizeof(uint32_t))
    {
        return false;
    }
    const uint32_t len = DecodeFixed32(input.data());
    input.remove_prefix(sizeof(uint32_t));
    if (input.size() < len)
    {
        return false;
    }
    block = input.substr(0, len);
    input.remove_prefix(len);
    return true;
}
}  // namespace

void ValuePointer::AppendTo(std::string &dst) const
{
    PutVarint64(&dst, position_);
    PutVarint64(&dst, entry_size_);
}

bool ValuePointer::Decode(std::string_view encoded, ValuePointer &ptr)
{
    uint64_t position = 0;
    uint64_t entry_size = 0;
    if (!GetVarint64(&encoded, &position) ||
        !GetVarint64(&encoded, &entry_size) || !encoded.empty() ||
        entry_size == 0)
    {
        return false;
    }
    ptr.position_ = position;
    ptr.entry_size_ = entry_size;
    return true;
}

DataStream::DataStream(uint8_t pages_per_file_shift, uint32_t page_size)
    : shift_(pages_per_file_shift), page_size_(page_size)
{
    assert(page_size_ > 0);
}

FilePageId DataStream::Allocate()
{
    return head_++;
}

void DataStream::SetHead(FilePageId head)
{
    head_ = head;
}

void DataStream::LeaveTailFile()
{
    head_ = (FilePageId{HeadFileId()} + 1) << shift_;
}

void DataStream::AddLive(const ValuePointer &ptr)
{
    ForEachShare(ptr,
                 [this](FileId file_id, uint64_t bytes)
                 {
                     live_[file_id] += bytes;
                     total_live_ += bytes;
                     changed_.insert(file_id);
                 });
}

void DataStream::RetireLive(const ValuePointer &ptr)
{
    ForEachShare(ptr,
                 [this](FileId file_id, uint64_t bytes)
                 {
                     auto it = live_.find(file_id);
                     // The accounting is exact: an entry is retired once, and
                     // only after it was counted. A shortfall means a pointer
                     // that does not match the live table, which must not pass
                     // silently.
                     CHECK(it != live_.end() && it->second >= bytes)
                         << "live table underflow for value file " << file_id
                         << ": retiring " << bytes << " bytes, have "
                         << (it == live_.end() ? 0 : it->second);
                     it->second -= bytes;
                     total_live_ -= bytes;
                     if (it->second == 0)
                     {
                         live_.erase(it);
                         ++dead_since_gc_;
                         ++newly_dead_;
                     }
                     changed_.insert(file_id);
                 });
}

void DataStream::RetireAll()
{
    for (const auto &[file_id, bytes] : live_)
    {
        changed_.insert(file_id);
    }
    dead_since_gc_ += live_.size();
    newly_dead_ += live_.size();
    live_.clear();
    total_live_ = 0;
}

uint64_t DataStream::TakeNewlyDead()
{
    return std::exchange(newly_dead_, 0);
}

bool DataStream::TakeFileGcDue()
{
    if (dead_since_gc_ == 0 ||
        dead_since_gc_ * 8 < live_.size() + dead_since_gc_)
    {
        return false;
    }
    dead_since_gc_ = 0;
    return true;
}

uint64_t DataStream::LiveBytes(FileId file_id) const
{
    auto it = live_.find(file_id);
    return it == live_.end() ? 0 : it->second;
}

uint64_t DataStream::TotalLiveBytes() const
{
    return total_live_;
}

std::vector<FileId> DataStream::SelectVictims(uint32_t amplify_factor) const
{
    std::vector<FileId> victims;
    if (amplify_factor == 0)
    {
        return victims;
    }
    // Only sealed files count, for the victims and for the trigger alike: the
    // active tail can never be a victim, so garbage in it must not start a
    // round that would find nothing to do.
    const uint64_t file_bytes = FileBytes();
    uint64_t sealed_size = 0;
    uint64_t sealed_live = 0;
    for (const auto &[file_id, bytes] : live_)
    {
        if (!IsSealed(file_id) || quarantined_.contains(file_id))
        {
            continue;
        }
        sealed_size += file_bytes;
        sealed_live += bytes;
        if (bytes * amplify_factor < file_bytes)
        {
            victims.push_back(file_id);
        }
    }
    if (sealed_size <= sealed_live * amplify_factor)
    {
        victims.clear();
        return victims;
    }
    std::sort(victims.begin(),
              victims.end(),
              [this](FileId lhs, FileId rhs)
              {
                  const uint64_t l = LiveBytes(lhs);
                  const uint64_t r = LiveBytes(rhs);
                  return l != r ? l < r : lhs < rhs;
              });
    return victims;
}

int64_t DataStream::AmplificationExcess(uint32_t amplify_factor) const
{
    // The same files SelectVictims counts: sealed and not quarantined.
    const int64_t file_bytes = static_cast<int64_t>(FileBytes());
    int64_t excess = 0;
    for (const auto &[file_id, bytes] : live_)
    {
        if (!IsSealed(file_id) || quarantined_.contains(file_id))
        {
            continue;
        }
        excess += file_bytes - static_cast<int64_t>(amplify_factor) *
                                   static_cast<int64_t>(bytes);
    }
    return excess;
}

std::shared_ptr<const std::vector<FileId>> DataStream::LiveFileIds() const
{
    auto ids = std::make_shared<std::vector<FileId>>();
    ids->reserve(live_.size());
    for (const auto &[file_id, bytes] : live_)
    {
        ids->push_back(file_id);
    }
    return ids;
}

void DataStream::SetLive(FileId file_id, uint64_t live_bytes)
{
    auto it = live_.find(file_id);
    if (it != live_.end())
    {
        total_live_ -= it->second;
        if (live_bytes == 0)
        {
            live_.erase(it);
        }
        else
        {
            it->second = live_bytes;
        }
    }
    else if (live_bytes != 0)
    {
        live_.emplace(file_id, live_bytes);
    }
    total_live_ += live_bytes;
}

void DataStream::AppendSnapshotSection(std::string &dst,
                                       const BranchFileMapping &ranges) const
{
    dst.push_back(static_cast<char>(kSeparatedLayoutVersion));
    PutVarint64(&dst, head_);
    AppendValueMaxima(dst, ranges);

    // The live table: a length-prefixed block of (file id delta, live bytes).
    const size_t len_offset = dst.size();
    PutFixed32(&dst, 0);
    FileId prev = 0;
    for (const auto &[file_id, bytes] : live_)
    {
        PutVarint64(&dst, file_id - prev);
        PutVarint64(&dst, bytes);
        prev = file_id;
    }
    EncodeFixed32(dst.data() + len_offset,
                  static_cast<uint32_t>(dst.size() - len_offset - 4));
}

void DataStream::AppendLogSection(std::string &dst,
                                  const BranchFileMapping &ranges) const
{
    PutVarint64(&dst, head_);
    AppendValueMaxima(dst, ranges);

    // The live updates: a length-prefixed block of (file id, live bytes),
    // absolute values. Zero live bytes removes the file from the table.
    const size_t len_offset = dst.size();
    PutFixed32(&dst, 0);
    for (FileId file_id : changed_)
    {
        PutVarint64(&dst, file_id);
        PutVarint64(&dst, LiveBytes(file_id));
    }
    EncodeFixed32(dst.data() + len_offset,
                  static_cast<uint32_t>(dst.size() - len_offset - 4));
}

void DataStream::ClearChanges()
{
    changed_.clear();
}

bool DataStream::ReplaySnapshotSection(std::string_view section,
                                       DataStream &stream,
                                       std::vector<FileId> &value_maxima)
{
    if (section.empty() ||
        static_cast<uint8_t>(section[0]) != kSeparatedLayoutVersion)
    {
        return false;
    }
    section.remove_prefix(1);

    uint64_t head = 0;
    if (!GetVarint64(&section, &head) ||
        !ParseValueMaxima(section, value_maxima))
    {
        return false;
    }
    std::string_view table;
    if (!TakeBlock(section, table) || !section.empty())
    {
        return false;
    }

    stream.head_ = head;
    stream.live_.clear();
    stream.total_live_ = 0;
    stream.changed_.clear();
    FileId file_id = 0;
    while (!table.empty())
    {
        uint64_t delta = 0;
        uint64_t bytes = 0;
        if (!GetVarint64(&table, &delta) || !GetVarint64(&table, &bytes))
        {
            return false;
        }
        file_id += delta;
        stream.SetLive(file_id, bytes);
    }
    return true;
}

bool DataStream::ReplayLogSection(std::string_view section,
                                  DataStream &stream,
                                  std::vector<FileId> &value_maxima)
{
    uint64_t head = 0;
    if (!GetVarint64(&section, &head) ||
        !ParseValueMaxima(section, value_maxima))
    {
        return false;
    }
    std::string_view updates;
    if (!TakeBlock(section, updates) || !section.empty())
    {
        return false;
    }

    stream.head_ = head;
    while (!updates.empty())
    {
        uint64_t file_id = 0;
        uint64_t bytes = 0;
        if (!GetVarint64(&updates, &file_id) || !GetVarint64(&updates, &bytes))
        {
            return false;
        }
        stream.SetLive(file_id, bytes);
    }
    return true;
}

}  // namespace eloqstore
