#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common.h"
#include "error.h"
#include "test_utils.h"

using namespace test_util;

TEST_CASE("simple delete", "[delete]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.Upsert(100, 300);
    verify.Delete(150, 200);
    verify.Upsert(200, 230);
    verify.Delete(0, 100);
    verify.Delete(100, 500);
    verify.Upsert(1000, 2000);
    verify.Delete(500, 1200);
}

TEST_CASE("delete from an empty table", "[delete]")
{
    eloqstore::EloqStore *store = InitStore(append_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.Delete(150, 200);
    verify.Delete(0, 100);
    verify.Delete(100, 500);
    verify.Delete(500, 1200);
}

TEST_CASE("clean data", "[delete]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store);
    constexpr uint64_t max_val = 1000;
    verify.Delete(0, 100);
    verify.SetAutoValidate(false);
    for (int i = 0; i < 10; i++)
    {
        verify.WriteRnd(1, max_val, 0, 20);
    }
    verify.Clean();
    verify.Validate();
}

TEST_CASE("decrease height", "[delete]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.Upsert(1, 1000);
    for (int i = 0; i < 1000; i += 50)
    {
        verify.Delete(i, i + 50);
    }
}

TEST_CASE("random upsert/delete and scan", "[delete]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetValueSize(100);
    constexpr uint64_t max_val = 50000;
    for (int i = 0; i < 10; i++)
    {
        verify.WriteRnd(1, max_val, 20, 30);
        for (int j = 0; j < 5; j++)
        {
            uint64_t start = std::rand() % max_val;
            verify.Scan(start, start + 100);
        }
    }
}

TEST_CASE("easy truncate table partition", "[truncate]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetValueSize(1000);

    verify.Upsert(0, 10);
    verify.Truncate(5);
    verify.Truncate(0);
}

TEST_CASE("truncate table partition", "[truncate]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(100);

    verify.Upsert(1, 100000);
    verify.Truncate(100000);
    verify.Validate();
    verify.Truncate(50000);
    verify.Validate();
    verify.Truncate(10000);
    verify.Truncate(1);
    verify.Validate();
    verify.Truncate(0);

    verify.Upsert(1, 100000);
    verify.Truncate(50000);
    verify.Validate();
    verify.Truncate(0);
    verify.Validate();

    verify.SetValueSize(10000);
    verify.Upsert(1, 10000);
    verify.Clean();
    verify.Validate();
}

TEST_CASE("rand write with expire timestamp", "[TTL]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetValueSize(10000);
    verify.SetMaxTTL(1000);

    for (size_t i = 0; i < 20; i++)
    {
        verify.WriteRnd(0, 5000);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        verify.Validate();
    }
}

TEST_CASE("write expired keys", "[TTL]")
{
    eloqstore::EloqStore *store = InitStore(append_opts);

    {
        std::vector<eloqstore::WriteDataEntry> entries;
        for (size_t idx = 0; idx < 10; ++idx)
        {
            entries.emplace_back(Key(idx),
                                 std::to_string(idx),
                                 1,
                                 eloqstore::WriteOp::Upsert,
                                 1);
        }
        eloqstore::TableIdent tbl{"t", 0};
        eloqstore::BatchWriteRequest req;
        req.SetArgs(tbl, std::move(entries));
        store->ExecSync(&req);
    }

    {
        std::vector<eloqstore::WriteDataEntry> entries;
        for (size_t idx = 0; idx < 10000; ++idx)
        {
            entries.emplace_back(
                Key(idx), Value(idx, 100000), 1, eloqstore::WriteOp::Upsert);
        }
        eloqstore::TableIdent tbl{"t", 0};
        eloqstore::BatchWriteRequest req;
        req.SetArgs(tbl, std::move(entries));
        store->ExecSync(&req);
    }

    std::vector<eloqstore::WriteDataEntry> entries;
    for (size_t idx = 0; idx < 10; ++idx)
    {
        entries.emplace_back(
            Key(idx), std::to_string(idx), 1, eloqstore::WriteOp::Upsert, 1);
    }
    eloqstore::TableIdent tbl{"t", 0};
    eloqstore::BatchWriteRequest req;
    req.SetArgs(tbl, std::move(entries));
    store->ExecSync(&req);
}

TEST_CASE("upsert with expire timestamp", "[TTL]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(1000);

    verify.SetMaxTTL(100);
    const uint32_t batch_size = 1000;
    for (size_t i = 0; i < 20; i++)
    {
        verify.Upsert(i * batch_size, (i + 1) * batch_size);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        verify.Validate();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    // Need a write operation to trigger the last clean operation.
    verify.Delete(0, 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    verify.Validate();
    // Make sure the last clean task finished.
    verify.Delete(0, 1);

    // All keys should have been expired and removed.
    eloqstore::ScanRequest req;
    req.SetArgs(test_tbl_id, {}, {});
    store->ExecSync(&req);
    CHECK(req.Error() == eloqstore::KvError::NoError ||
          req.Error() == eloqstore::KvError::NotFound);
    CHECK(req.Entries().empty());
    CHECK(verify.DataSet().empty());
}

TEST_CASE("expire timestamp", "[TTL]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetMaxTTL(200);

    const uint32_t range_size = 10000;
    for (size_t i = 0; i < 100; i++)
    {
        const uint32_t begin = std::rand() % range_size;
        switch (i % 5)
        {
        case 0:
            // Hybrid with overflow value.
            verify.SetValueSize(10000);
            verify.WriteRnd(begin, begin + range_size);
            break;
        case 1:
            // Hybrid with truncate operation.
            verify.Truncate(begin);
            break;
        default:
            verify.SetValueSize(1000);
            verify.WriteRnd(begin, begin + range_size);
            break;
        }
    }
}

namespace
{
/**
 * Writes one key, deciding what has expired by a given clock.
 * @param store The store.
 * @param key The key's number.
 * @param ts The write's timestamp.
 * @param expire_ts The key's expire_ts; 0 for none.
 * @param expiry_clock See BatchWriteRequest::expiry_clock_.
 */
void WriteAt(eloqstore::EloqStore *store,
             uint64_t key,
             uint64_t ts,
             uint64_t expire_ts,
             uint64_t expiry_clock)
{
    std::vector<eloqstore::WriteDataEntry> entries;
    entries.emplace_back(
        Key(key), Value(key, 100), ts, eloqstore::WriteOp::Upsert, expire_ts);
    eloqstore::BatchWriteRequest req;
    req.SetArgs(test_tbl_id, std::move(entries));
    req.expiry_clock_ = expiry_clock;
    store->ExecSync(&req);
    REQUIRE(req.Error() == eloqstore::KvError::NoError);
}

/** @return Whether the store has the key, expired or not. */
bool Stored(eloqstore::EloqStore *store, uint64_t key)
{
    eloqstore::ReadRequest req;
    const std::string name = Key(key);
    req.SetArgs(test_tbl_id, name);
    store->ExecSync(&req);
    REQUIRE((req.Error() == eloqstore::KvError::NoError ||
             req.Error() == eloqstore::KvError::NotFound));
    return req.Error() == eloqstore::KvError::NoError;
}

/** Waits up to 10 s for a TTL cleanup to drop the key. @return Whether it is.
 */
bool Dropped(eloqstore::EloqStore *store, uint64_t key)
{
    for (int i = 0; i < 1000 && Stored(store, key); ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return !Stored(store, key);
}
}  // namespace

TEST_CASE("a caller's clock decides what has expired", "[TTL]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    // By the machine's clock all of these expired long ago. The timestamps are
    // newer than its time: a cleanup must drop the keys all the same.
    constexpr uint64_t kTs = UINT64_MAX / 2;
    WriteAt(store, 1, kTs, 100, 0);
    WriteAt(store, 2, kTs, 200, 0);
    // Far from the others, so on a page of its own in the end.
    for (uint64_t key = 1000; key < 1200; ++key)
    {
        WriteAt(store, key, kTs, 0, 0);
    }
    WriteAt(store, 5000, kTs, 150, 0);
    CHECK(Stored(store, 1));
    CHECK(Stored(store, 2));
    CHECK(Stored(store, 5000));

    // The clock passes some of them.
    WriteAt(store, 3, kTs, 0, 99);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    CHECK(Stored(store, 1));
    WriteAt(store, 3, kTs + 1, 0, 150);
    CHECK(Dropped(store, 1));
    CHECK(Dropped(store, 5000));
    CHECK(Stored(store, 2));

    // A write that has expired by the request's clock is a delete.
    WriteAt(store, 3, kTs + 2, 160, 160);
    CHECK(Dropped(store, 3));

    // A clock that goes back, as with a new leader, drops nothing.
    WriteAt(store, 4, kTs, 10, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    CHECK(Stored(store, 4));
    CHECK(Stored(store, 2));

    // Without a clock of the caller's it is the machine's.
    eloqstore::BatchWriteRequest req;
    CHECK(req.expiry_clock_ == eloqstore::kMachineClock);
    WriteAt(store, 1000, kTs + 1, 0, eloqstore::kMachineClock);
    CHECK(Dropped(store, 2));
    CHECK(Dropped(store, 4));
    CHECK(Stored(store, 1000));
}
