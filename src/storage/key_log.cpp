#include "storage/key_log.h"

#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <queue>
#include <utility>

#include "coding.h"
#include "tasks/task.h"

namespace eloqstore
{
namespace
{
/// Version of a part's format.
constexpr uint8_t kPartVersion = 1;
/// Version of the manifest section's format.
constexpr uint8_t kSectionVersion = 1;

/// Where the version of a part is.
constexpr size_t kPartVersionOffset = checksum_bytes;
/// Where the length of a part's body is.
constexpr size_t kPartLengthOffset = kPartVersionOffset + sizeof(uint8_t);
/// Where a part's body starts.
constexpr size_t kPartBodyOffset = kPartLengthOffset + sizeof(uint32_t);

/**
 * @brief Length of a section header in KeyLogWriter: the tree, the number of
 * entries and the length of the entries, all of fixed size so that they can
 * be filled in at the end.
 */
constexpr size_t kSectionHeaderBytes = sizeof(uint8_t) + 2 * sizeof(uint32_t);

/// Flag of an entry: the key has left its leaf.
constexpr uint8_t kDeleteFlag = 1;
/// Position of the value kind in an entry's flags.
constexpr uint8_t kKindShift = 1;
/// Position of the compression in an entry's flags.
constexpr uint8_t kCompressionShift = 3;
/// Mask of the value kind, and of the compression, after shifting.
constexpr uint8_t kTwoBits = 3;

/// Entries to work through between two looks at the clock.
constexpr size_t kEntriesPerPoll = 64;

/**
 * @brief Map a signed difference to an unsigned number that is small when the
 * difference is.
 */
uint64_t ZigZag(int64_t delta)
{
    return (static_cast<uint64_t>(delta) << 1) ^
           static_cast<uint64_t>(delta >> 63);
}

/// Undo ZigZag().
int64_t UnZigZag(uint64_t encoded)
{
    return static_cast<int64_t>((encoded >> 1) ^ (~(encoded & 1) + 1));
}

/// Pack value kind and compression into the bits of an entry's flags.
uint8_t EncodeFlags(ValueKind kind,
                    compression::CompressionType compression_kind)
{
    return static_cast<uint8_t>(
        (static_cast<uint8_t>(kind) << kKindShift) |
        (static_cast<uint8_t>(compression_kind) << kCompressionShift));
}
}  // namespace

void KeyLog::Add(uint64_t term, uint32_t bytes)
{
    parts_.push_back(KeyLogPart{next_number_, term, bytes});
    next_number_++;
    bytes_ += bytes;
}

void KeyLog::Clear()
{
    parts_.clear();
    bytes_ = 0;
}

void KeyLog::AppendSection(std::string &dst) const
{
    if (!Used())
    {
        return;
    }
    dst.push_back(static_cast<char>(kSectionVersion));
    PutVarint64(&dst, next_number_);
    PutVarint32(&dst, static_cast<uint32_t>(parts_.size()));
    for (const KeyLogPart &part : parts_)
    {
        PutVarint64(&dst, part.number_);
        PutVarint64(&dst, part.term_);
        PutVarint32(&dst, part.bytes_);
    }
}

bool KeyLog::ParseSection(std::string_view section, KeyLog &log)
{
    log = KeyLog();
    if (section.empty() || static_cast<uint8_t>(section[0]) != kSectionVersion)
    {
        return false;
    }
    section.remove_prefix(1);
    uint32_t part_cnt = 0;
    if (!GetVarint64(&section, &log.next_number_) || log.next_number_ == 0 ||
        !GetVarint32(&section, &part_cnt) || part_cnt > section.size())
    {
        return false;
    }
    log.parts_.reserve(part_cnt);
    for (uint32_t i = 0; i < part_cnt; ++i)
    {
        KeyLogPart part;
        if (!GetVarint64(&section, &part.number_) ||
            !GetVarint64(&section, &part.term_) ||
            !GetVarint32(&section, &part.bytes_) ||
            part.number_ >= log.next_number_ ||
            (i > 0 && part.number_ <= log.parts_.back().number_))
        {
            return false;
        }
        log.bytes_ += part.bytes_;
        log.parts_.push_back(part);
    }
    return section.empty();
}

void KeyLogWriter::Reset()
{
    buff_.clear();
    entries_ = 0;
    section_open_ = false;
}

void KeyLogWriter::BeginSection(bool ttl_tree)
{
    EndSection();
    ttl_tree_ = ttl_tree;
}

void KeyLogWriter::Put(std::string_view key,
                       std::string_view value,
                       ValueKind kind,
                       uint64_t ts,
                       uint64_t expire_ts,
                       compression::CompressionType compression_kind)
{
    BeginEntry(EncodeFlags(kind, compression_kind), key);
    buff_.AppendVarint32(static_cast<uint32_t>(value.size()));
    buff_.append(value);
    buff_.AppendVarint64(ZigZag(static_cast<int64_t>(ts - last_ts_)));
    buff_.AppendVarint64(expire_ts);
    last_ts_ = ts;
}

void KeyLogWriter::Delete(std::string_view key)
{
    BeginEntry(kDeleteFlag, key);
}

size_t KeyLogWriter::FileBytes() const
{
    return Empty() ? 0 : buff_.padded_size();
}

std::string_view KeyLogWriter::Finish()
{
    EndSection();
    if (Empty())
    {
        return {};
    }
    char *header = buff_.data();
    header[kPartVersionOffset] = static_cast<char>(kPartVersion);
    EncodeFixed32(header + kPartLengthOffset,
                  static_cast<uint32_t>(buff_.size() - kPartBodyOffset));
    SetChecksum(buff_.view());
    const size_t content = buff_.size();
    const size_t padded = buff_.padded_size();
    std::fill(buff_.data() + content, buff_.data() + padded, 0);
    return {buff_.data(), padded};
}

void KeyLogWriter::BeginEntry(uint8_t flags, std::string_view key)
{
    if (!section_open_)
    {
        if (buff_.empty())
        {
            buff_.resize(kPartBodyOffset);
        }
        section_offset_ = buff_.size();
        buff_.resize(section_offset_ + kSectionHeaderBytes);
        buff_.data()[section_offset_] = ttl_tree_ ? 1 : 0;
        section_open_ = true;
        section_entries_ = 0;
        last_key_.clear();
        last_ts_ = 0;
    }
    const size_t max_shared = std::min(last_key_.size(), key.size());
    size_t shared = 0;
    while (shared < max_shared && last_key_[shared] == key[shared])
    {
        shared++;
    }
    const std::string_view rest = key.substr(shared);
    const char flag_byte = static_cast<char>(flags);
    buff_.append(&flag_byte, 1);
    buff_.AppendVarint32(static_cast<uint32_t>(shared));
    buff_.AppendVarint32(static_cast<uint32_t>(rest.size()));
    buff_.append(rest);
    last_key_.resize(shared);
    last_key_.append(rest);
    section_entries_++;
    entries_++;
}

void KeyLogWriter::EndSection()
{
    if (!section_open_)
    {
        return;
    }
    char *header = buff_.data() + section_offset_;
    const size_t body = buff_.size() - section_offset_ - kSectionHeaderBytes;
    EncodeFixed32(header + 1, section_entries_);
    EncodeFixed32(header + 1 + sizeof(uint32_t), static_cast<uint32_t>(body));
    section_open_ = false;
}

bool KeyLogSection::Next()
{
    if (remaining_ == 0)
    {
        corrupted_ = corrupted_ || !body_.empty();
        return false;
    }
    corrupted_ = true;  // Until the entry has been read to its end.
    if (body_.empty())
    {
        return false;
    }
    flags_ = static_cast<uint8_t>(body_[0]);
    body_.remove_prefix(1);
    uint32_t shared = 0;
    uint32_t rest = 0;
    if (!GetVarint32(&body_, &shared) || !GetVarint32(&body_, &rest) ||
        shared > key_.size() || rest > body_.size())
    {
        return false;
    }
    key_.resize(shared);
    key_.append(body_.substr(0, rest));
    body_.remove_prefix(rest);
    if ((flags_ & kDeleteFlag) != 0)
    {
        value_ = {};
        expire_ts_ = 0;
    }
    else
    {
        uint32_t value_len = 0;
        uint64_t ts_delta = 0;
        if (!GetVarint32(&body_, &value_len) || value_len > body_.size())
        {
            return false;
        }
        value_ = body_.substr(0, value_len);
        body_.remove_prefix(value_len);
        if (!GetVarint64(&body_, &ts_delta) ||
            !GetVarint64(&body_, &expire_ts_))
        {
            return false;
        }
        ts_ += static_cast<uint64_t>(UnZigZag(ts_delta));
    }
    remaining_--;
    corrupted_ = false;
    return true;
}

WriteDataEntry KeyLogSection::ToChange() const
{
    if ((flags_ & kDeleteFlag) != 0)
    {
        return WriteDataEntry(key_, std::string(), 0, WriteOp::Delete);
    }
    std::string encoded;
    encoded.reserve(1 + value_.size());
    encoded.push_back(static_cast<char>(flags_));
    encoded.append(value_);
    return WriteDataEntry(
        key_, std::move(encoded), ts_, WriteOp::Upsert, expire_ts_);
}

bool ParseKeyLogPart(std::string_view part,
                     std::vector<KeyLogSection> &sections)
{
    if (part.size() < kPartBodyOffset ||
        static_cast<uint8_t>(part[kPartVersionOffset]) != kPartVersion)
    {
        return false;
    }
    const uint32_t body_len = DecodeFixed32(part.data() + kPartLengthOffset);
    if (body_len > part.size() - kPartBodyOffset ||
        !ValidateChecksum(part.substr(0, kPartBodyOffset + body_len)))
    {
        return false;
    }
    std::string_view body = part.substr(kPartBodyOffset, body_len);
    while (!body.empty())
    {
        if (body.size() < kSectionHeaderBytes)
        {
            return false;
        }
        const bool ttl_tree = body[0] != 0;
        const uint32_t entry_cnt = DecodeFixed32(body.data() + 1);
        const uint32_t len = DecodeFixed32(body.data() + 1 + sizeof(uint32_t));
        body.remove_prefix(kSectionHeaderBytes);
        if (len > body.size())
        {
            return false;
        }
        sections.emplace_back(ttl_tree, entry_cnt, body.substr(0, len));
        body.remove_prefix(len);
    }
    return true;
}

std::string_view DecodeKeyLogValue(
    std::string_view encoded,
    ValueKind &kind,
    compression::CompressionType &compression_kind)
{
    assert(!encoded.empty());
    const uint8_t flags = static_cast<uint8_t>(encoded[0]);
    kind = static_cast<ValueKind>((flags >> kKindShift) & kTwoBits);
    compression_kind = static_cast<compression::CompressionType>(
        (flags >> kCompressionShift) & kTwoBits);
    return encoded.substr(1);
}

bool MergeKeyLog(std::vector<KeyLogSection> &sections,
                 const Comparator *cmp,
                 std::vector<WriteDataEntry> &changes,
                 std::vector<WriteDataEntry> &ttl_changes)
{
    size_t polled = 0;
    for (const bool ttl_tree : {false, true})
    {
        std::vector<WriteDataEntry> &out = ttl_tree ? ttl_changes : changes;
        // The smallest key is on top, and of equal keys the newest entry.
        auto after = [&sections, cmp](size_t a, size_t b)
        {
            const int order =
                cmp->Compare(sections[a].Key(), sections[b].Key());
            return order != 0 ? order > 0 : a < b;
        };
        std::priority_queue<size_t, std::vector<size_t>, decltype(after)> heap(
            after);
        for (size_t i = 0; i < sections.size(); ++i)
        {
            if (sections[i].TtlTree() == ttl_tree && sections[i].Next())
            {
                heap.push(i);
            }
        }
        while (!heap.empty())
        {
            const size_t i = heap.top();
            heap.pop();
            if (out.empty() || out.back().key_ != sections[i].Key())
            {
                out.push_back(sections[i].ToChange());
            }
            if (sections[i].Next())
            {
                heap.push(i);
            }
            if (++polled % kEntriesPerPoll == 0)
            {
                MaybeYieldToNextRound();
            }
        }
    }
    return std::none_of(sections.begin(),
                        sections.end(),
                        [](const KeyLogSection &section)
                        { return section.Corrupted(); });
}

}  // namespace eloqstore
