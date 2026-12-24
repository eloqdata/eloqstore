/**
 * @file value_kind.cpp
 * @brief Tests of ValueKind: the mutually exclusive kind of a data-page
 * entry's value, how the builder and the iterator carry it, and how reads,
 * scans and writes treat a pointer entry in a classic partition, which never
 * writes one.
 */

#include <catch2/catch_test_macros.hpp>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <vector>

#include "../include/storage/data_page.h"
#include "../include/storage/data_page_builder.h"
#include "../include/storage/page.h"
#include "common.h"

using eloqstore::ValLenBit;
using eloqstore::ValueKind;
using eloqstore::compression::CompressionType;

namespace
{
constexpr uint32_t kOverflowBit = 1u << uint8_t(ValLenBit::Overflow);
constexpr uint32_t kExpireBit = 1u << uint8_t(ValLenBit::Expire);
constexpr uint8_t kCompressionShift = uint8_t(ValLenBit::DictionaryCompressed);

/**
 * @brief Find every regular file under a directory tree.
 * @param root Directory to walk.
 * @return Paths of the regular files below @p root.
 */
std::vector<std::filesystem::path> RegularFilesUnder(
    const std::filesystem::path &root)
{
    std::vector<std::filesystem::path> files;
    for (const auto &entry :
         std::filesystem::recursive_directory_iterator(root))
    {
        if (entry.is_regular_file())
        {
            files.push_back(entry.path());
        }
    }
    return files;
}

/**
 * @brief Turn the first entry of every data page of a stopped store into a
 * pointer entry, by setting the overflow bit and both compression bits of
 * its stored value length, and fix the page checksum.
 * @param opts Options of the store whose files are patched.
 * @return Number of data pages patched.
 */
size_t MarkFirstEntriesAsPointers(const eloqstore::KvOptions &opts)
{
    const size_t page_size = opts.data_page_size;
    size_t patched = 0;
    for (const std::string &store_path : opts.store_path)
    {
        for (const auto &file : RegularFilesUnder(store_path))
        {
            if (file.filename().string().rfind("data_", 0) != 0)
            {
                continue;
            }
            std::fstream io(file,
                            std::ios::in | std::ios::out | std::ios::binary);
            REQUIRE(io.good());
            std::string page(page_size, '\0');
            for (size_t offset = 0;; offset += page_size)
            {
                io.clear();
                io.seekg(static_cast<std::streamoff>(offset));
                io.read(page.data(), static_cast<std::streamsize>(page_size));
                if (static_cast<size_t>(io.gcount()) != page_size)
                {
                    break;
                }
                if (eloqstore::TypeOfPage(page.data()) !=
                        eloqstore::PageType::Data ||
                    !eloqstore::ValidateChecksum(page))
                {
                    continue;
                }
                // The first entry starts at content_offset with the triple
                // <shared><non_shared><stored value length>. shared is 0 and
                // the test keys are shorter than 128 bytes, so each of the
                // first two fields takes one byte.
                char &flags = page[eloqstore::DataPage::content_offset + 2];
                flags = static_cast<char>(static_cast<uint8_t>(flags) |
                                          kOverflowBit |
                                          (0b11u << kCompressionShift));
                eloqstore::SetChecksum(page);
                io.clear();
                io.seekp(static_cast<std::streamoff>(offset));
                io.write(page.data(), static_cast<std::streamsize>(page_size));
                REQUIRE(io.good());
                ++patched;
            }
        }
    }
    return patched;
}
}  // namespace

TEST_CASE("each flag combination decodes to exactly one value kind",
          "[value-kind]")
{
    // The kind depends on the overflow bit and the two compression bits only:
    // neither the expire bit nor the length bits change it.
    for (uint32_t len : {0u, 1u, 7u, 4096u})
    {
        for (uint32_t expire : {0u, kExpireBit})
        {
            const uint32_t base =
                (len << uint8_t(ValLenBit::BitsCount)) | expire;
            for (uint32_t comp : {0b00u, 0b01u, 0b10u})
            {
                const uint32_t bits = base | (comp << kCompressionShift);
                REQUIRE(eloqstore::DecodeValueKind(bits) == ValueKind::Normal);
                REQUIRE(eloqstore::DecodeValueKind(bits | kOverflowBit) ==
                        ValueKind::Overflow);
            }
            const uint32_t large = base | (0b11u << kCompressionShift);
            REQUIRE(eloqstore::DecodeValueKind(large) == ValueKind::VeryLarge);
            REQUIRE(eloqstore::DecodeValueKind(large | kOverflowBit) ==
                    ValueKind::Pointer);
        }
    }
}

TEST_CASE("an encoded value length decodes back to its kind", "[value-kind]")
{
    for (size_t len : {size_t{0}, size_t{5}, size_t{3000}})
    {
        for (bool expire : {false, true})
        {
            for (CompressionType comp : {CompressionType::None,
                                         CompressionType::Dictionary,
                                         CompressionType::Standalone})
            {
                for (ValueKind kind : {ValueKind::Normal, ValueKind::Overflow})
                {
                    const size_t stored = eloqstore::EncodeStoredValueLength(
                        len, kind, comp, expire);
                    REQUIRE(eloqstore::DecodeValueKind(stored) == kind);
                    REQUIRE((stored >> uint8_t(ValLenBit::BitsCount)) == len);
                    REQUIRE(((stored & kExpireBit) != 0) == expire);
                    REQUIRE(((stored >> kCompressionShift) & 0b11u) ==
                            static_cast<uint8_t>(comp));
                }
            }
            // A very large value and a pointer occupy the compression bits
            // themselves, so the compression type passed in is ignored.
            for (ValueKind kind : {ValueKind::VeryLarge, ValueKind::Pointer})
            {
                const size_t stored = eloqstore::EncodeStoredValueLength(
                    len, kind, CompressionType::Dictionary, expire);
                REQUIRE(eloqstore::DecodeValueKind(stored) == kind);
                REQUIRE((stored >> uint8_t(ValLenBit::BitsCount)) == len);
                REQUIRE(((stored & kExpireBit) != 0) == expire);
            }
        }
    }
}

TEST_CASE("builder and iterator round-trip every kind", "[value-kind]")
{
    struct Entry
    {
        std::string key;
        std::string value;
        ValueKind kind;
        CompressionType compression;
        uint64_t ts;
        uint64_t expire_ts;
    };
    // Twenty entries cross a restart point (the default interval is 16), so
    // the kind is checked on restart entries and on prefix-compressed ones.
    std::vector<Entry> entries;
    const ValueKind kinds[] = {ValueKind::Normal,
                               ValueKind::Overflow,
                               ValueKind::VeryLarge,
                               ValueKind::Pointer};
    const CompressionType comps[] = {CompressionType::None,
                                     CompressionType::Dictionary,
                                     CompressionType::Standalone};
    for (int i = 0; i < 20; ++i)
    {
        Entry e;
        e.key = "key" + std::string(1, static_cast<char>('a' + i));
        e.value = std::string(static_cast<size_t>(4 + i), 'v');
        e.kind = kinds[i % 4];
        const bool has_compression =
            e.kind == ValueKind::Normal || e.kind == ValueKind::Overflow;
        e.compression =
            has_compression ? comps[(i / 4) % 3] : CompressionType::None;
        e.ts = 1000 + static_cast<uint64_t>(i) * 7;
        e.expire_ts = (i % 4 == 0) ? 5000 + static_cast<uint64_t>(i) : 0;
        entries.push_back(std::move(e));
    }

    eloqstore::KvOptions opts;
    eloqstore::DataPageBuilder builder(&opts);
    builder.Reset();
    for (const Entry &e : entries)
    {
        REQUIRE(builder.Add(
            e.key, e.value, e.kind, e.ts, e.expire_ts, e.compression));
    }
    // The iterator reads the builder's bytes in place: a DataPage would need
    // a page from a shard's pool, which a store-free test does not have.
    const std::string page(builder.Finish());

    eloqstore::DataPageIter iter(std::string_view(page), &opts);
    for (const Entry &e : entries)
    {
        REQUIRE(iter.Next());
        REQUIRE(iter.Key() == e.key);
        REQUIRE(iter.Value() == e.value);
        REQUIRE(iter.Kind() == e.kind);
        REQUIRE(iter.CompressionType() == e.compression);
        REQUIRE(iter.Timestamp() == e.ts);
        REQUIRE(iter.ExpireTs() == e.expire_ts);
    }
    REQUIRE_FALSE(iter.Next());

    // Seek and SeekFloor report the kind of the entry they land on.
    for (const Entry &e : entries)
    {
        REQUIRE(iter.Seek(e.key));
        REQUIRE(iter.Key() == e.key);
        REQUIRE(iter.Kind() == e.kind);
        REQUIRE(iter.SeekFloor(e.key + "~"));
        REQUIRE(iter.Key() == e.key);
        REQUIRE(iter.Kind() == e.kind);
        REQUIRE(iter.Value() == e.value);
    }
}

TEST_CASE("the framing of an entry does not depend on its kind", "[value-kind]")
{
    eloqstore::KvOptions opts;
    eloqstore::DataPageBuilder builder(&opts);
    builder.Reset();
    REQUIRE(builder.Add(
        "a", "seg", ValueKind::VeryLarge, 10, 0, CompressionType::None));
    REQUIRE(builder.Add(
        "b", "plain", ValueKind::Normal, 20, 77, CompressionType::None));
    REQUIRE(builder.Add(
        "c", "ptrs", ValueKind::Overflow, 30, 0, CompressionType::Standalone));
    std::string page(builder.Finish());

    // Set the overflow bit of the first entry: together with both compression
    // bits that makes it a pointer, without touching any other byte.
    char &flags = page[eloqstore::DataPage::content_offset + 2];
    flags = static_cast<char>(static_cast<uint8_t>(flags) | kOverflowBit);

    eloqstore::DataPageIter iter(std::string_view(page), &opts);
    REQUIRE(iter.Next());
    REQUIRE(iter.Key() == "a");
    REQUIRE(iter.Kind() == ValueKind::Pointer);
    // The value bytes are still delimited, and the entries after it are read
    // correctly.
    REQUIRE(iter.Value() == "seg");
    REQUIRE(iter.Timestamp() == 10);

    REQUIRE(iter.Next());
    REQUIRE(iter.Key() == "b");
    REQUIRE(iter.Kind() == ValueKind::Normal);
    REQUIRE(iter.Value() == "plain");
    REQUIRE(iter.Timestamp() == 20);
    REQUIRE(iter.ExpireTs() == 77);

    REQUIRE(iter.Next());
    REQUIRE(iter.Key() == "c");
    REQUIRE(iter.Kind() == ValueKind::Overflow);
    REQUIRE(iter.CompressionType() == CompressionType::Standalone);
    REQUIRE_FALSE(iter.Next());

    REQUIRE(iter.Seek("a"));
    REQUIRE(iter.Kind() == ValueKind::Pointer);
    REQUIRE(iter.SeekFloor("b"));
    REQUIRE(iter.Key() == "b");
    REQUIRE(iter.Kind() == ValueKind::Normal);
}

TEST_CASE("a pointer entry in a classic partition is reported as corrupted",
          "[value-kind]")
{
    using eloqstore::KvError;

    // One store instance of our own: the files are patched between a stop and
    // a start, which InitStore would wipe.
    eloqstore::KvOptions opts = append_opts;
    CleanupLocalStore(opts);
    eloqstore::EloqStore store(opts);
    REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);

    {
        eloqstore::BatchWriteRequest write;
        std::vector<eloqstore::WriteDataEntry> batch;
        batch.emplace_back("a", "va", 1, eloqstore::WriteOp::Upsert);
        batch.emplace_back("b", "vb", 1, eloqstore::WriteOp::Upsert);
        batch.emplace_back("c", "vc", 1, eloqstore::WriteOp::Upsert);
        write.SetArgs(test_tbl_id, std::move(batch));
        store.ExecSync(&write);
        REQUIRE(write.Error() == KvError::NoError);
    }
    store.Stop();

    // "a" is the first entry of the only data page.
    REQUIRE(MarkFirstEntriesAsPointers(opts) == 1);
    REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);

    auto read = [&store](const char *key, std::string &value) -> KvError
    {
        eloqstore::ReadRequest req;
        req.SetArgs(test_tbl_id, key);
        store.ExecSync(&req);
        value = req.value_;
        return req.Error();
    };
    auto upsert = [&store](const char *key, const char *value) -> KvError
    {
        eloqstore::BatchWriteRequest req;
        std::vector<eloqstore::WriteDataEntry> batch;
        batch.emplace_back(key, value, 2, eloqstore::WriteOp::Upsert);
        req.SetArgs(test_tbl_id, std::move(batch));
        store.ExecSync(&req);
        return req.Error();
    };

    std::string value;
    SECTION("a point read fails for that key only")
    {
        REQUIRE(read("a", value) == KvError::Corrupted);
        REQUIRE(read("b", value) == KvError::NoError);
        REQUIRE(value == "vb");
        REQUIRE(read("c", value) == KvError::NoError);
        REQUIRE(value == "vc");

        eloqstore::FloorRequest floor;
        floor.SetArgs(test_tbl_id, "a");
        store.ExecSync(&floor);
        REQUIRE(floor.Error() == KvError::Corrupted);
    }

    SECTION("a scan that reaches the entry fails")
    {
        eloqstore::ScanRequest scan;
        scan.SetArgs(test_tbl_id, "", "");
        store.ExecSync(&scan);
        REQUIRE(scan.Error() == KvError::Corrupted);

        // A scan that starts after the entry is not affected.
        eloqstore::ScanRequest tail;
        tail.SetArgs(test_tbl_id, "b", "");
        store.ExecSync(&tail);
        REQUIRE(tail.Error() == KvError::NoError);
        auto entries = tail.Entries();
        REQUIRE(entries.size() == 2);
        REQUIRE(entries[0].key_ == "b");
        REQUIRE(entries[0].value_ == "vb");
        REQUIRE(entries[1].key_ == "c");
        REQUIRE(entries[1].value_ == "vc");
    }

    SECTION("a write that must rewrite the page fails and changes nothing")
    {
        // Updating a neighbour rewrites the page that holds "a".
        REQUIRE(upsert("b", "new") == KvError::Corrupted);
        // Replacing or deleting the entry itself would have to release a
        // pointer in a partition that has no data stream.
        REQUIRE(upsert("a", "new") == KvError::Corrupted);
        {
            eloqstore::BatchWriteRequest del;
            std::vector<eloqstore::WriteDataEntry> batch;
            batch.emplace_back("a", "", 3, eloqstore::WriteOp::Delete);
            del.SetArgs(test_tbl_id, std::move(batch));
            store.ExecSync(&del);
            REQUIRE(del.Error() == KvError::Corrupted);
        }
        {
            // Truncating from "b" keeps "a", which does not belong there.
            eloqstore::TruncateRequest trunc;
            trunc.SetArgs(test_tbl_id, std::string_view("b"));
            store.ExecSync(&trunc);
            REQUIRE(trunc.Error() == KvError::Corrupted);
        }

        REQUIRE(read("a", value) == KvError::Corrupted);
        REQUIRE(read("b", value) == KvError::NoError);
        REQUIRE(value == "vb");
        REQUIRE(read("c", value) == KvError::NoError);
        REQUIRE(value == "vc");
    }

    SECTION("truncating everything drops the pages without reading them")
    {
        eloqstore::TruncateRequest trunc;
        trunc.SetArgs(test_tbl_id, std::string_view(""));
        store.ExecSync(&trunc);
        REQUIRE(trunc.Error() == KvError::NoError);
        REQUIRE(read("a", value) == KvError::NotFound);
        REQUIRE(read("b", value) == KvError::NotFound);
    }

    store.Stop();
    CleanupLocalStore(opts);
}
