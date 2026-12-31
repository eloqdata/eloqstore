#include <algorithm>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common.h"
#include "tasks/task_manager.h"
#include "test_utils.h"

using test_util::MapVerifier;

TEST_CASE("batch entry with smaller timestamp", "[batch_write]")
{
    // TODO:
    // Input batch entry of write has smaller timestamp than existing kv entry.
}

TEST_CASE("mixed batch write with read", "[batch_write]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(200);
    constexpr uint64_t max_val = 10000;
    for (int i = 0; i < 20; i++)
    {
        verify.WriteRnd(0, max_val, 0, 10);
        for (int j = 0; j < 10; j++)
        {
            uint64_t start = std::rand() % max_val;
            verify.Scan(start, start + 100);
            verify.Read(std::rand() % max_val);
            verify.Floor(std::rand() % max_val);
        }
    }
}

TEST_CASE("truncate from the first key", "[batch_write]")
{
    eloqstore::EloqStore *store = InitStore(append_opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(200);
    eloqstore::TableIdent tbl_id("t1", 1);
    {
        eloqstore::BatchWriteRequest batch_write_req;
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.reserve(1000000);
        for (int i = 1; i < 1000000; i++)
        {
            entries.emplace_back(
                std::to_string(i), "value", 1, eloqstore::WriteOp::Upsert);
        }
        std::sort(entries.begin(), entries.end());
        batch_write_req.SetArgs(tbl_id, std::move(entries));
        verify.ExecWrite(&batch_write_req);
    }
    {
        eloqstore::TruncateRequest batch_write_req;
        std::vector<eloqstore::WriteDataEntry> entries;
        std::string key = "0";
        batch_write_req.SetArgs(tbl_id, std::move(key));
        verify.ExecWrite(&batch_write_req);
    }
}

TEST_CASE("truncate twice overflow values", "[batch_write]")
{
    eloqstore::EloqStore *store = InitStore(append_opts);
    MapVerifier verify(test_tbl_id, store, false);
    eloqstore::TableIdent tbl_id("t1", 1);
    std::string s(5000, 'x');
    {
        eloqstore::BatchWriteRequest batch_write_req;
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.reserve(100000);
        for (int i = 1; i < 100000; i++)
        {
            entries.emplace_back(
                std::to_string(i), s, 1, eloqstore::WriteOp::Upsert);
        }
        std::sort(entries.begin(), entries.end());
        batch_write_req.SetArgs(tbl_id, std::move(entries));
        verify.ExecWrite(&batch_write_req);
    }
    {
        eloqstore::TruncateRequest batch_write_req;
        std::vector<eloqstore::WriteDataEntry> entries;
        std::string key = "40000";
        batch_write_req.SetArgs(tbl_id, std::move(key));
        verify.ExecWrite(&batch_write_req);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2000));
    {
        eloqstore::TruncateRequest batch_write_req;
        std::vector<eloqstore::WriteDataEntry> entries;
        std::string key = "1";
        batch_write_req.SetArgs(tbl_id, std::move(key));
        verify.ExecWrite(&batch_write_req);
    }
}

TEST_CASE("batch write with big key", "[batch_write]")
{
    eloqstore::EloqStore *store = InitStore(mem_store_opts);
    MapVerifier verify(test_tbl_id, store, false, 200);
    verify.SetValueSize(300);
    constexpr uint64_t max_val = 10000;
    for (int i = 0; i < 20; i++)
    {
        verify.WriteRnd(0, max_val, 0, 10);
        for (int j = 0; j < 10; j++)
        {
            uint64_t start = std::rand() % max_val;
            verify.Scan(start, start + 100);
            verify.Read(std::rand() % max_val);
            verify.Floor(std::rand() % max_val);
        }
    }
    verify.Validate();
}

TEST_CASE("batch write abort releases pinned index pages",
          "[batch_write][abort]")
{
    eloqstore::KvOptions opts = append_opts;
    opts.store_path = {test_path};
    opts.num_threads = 1;
    opts.data_page_size = 4096;
    opts.buffer_pool_size = 4096;  // Allow only a single MemCachedPage.
    opts.max_write_batch_pages = 4;
    opts.auto_oom_retry_times = 0;

    auto build_entries =
        [](uint32_t start, uint32_t count, size_t key_len, size_t value_len)
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.reserve(count);
        for (uint32_t i = 0; i < count; ++i)
        {
            std::string key = std::to_string(start + i);
            key.push_back('-');
            if (key.size() < key_len)
            {
                char fill = static_cast<char>('a' + ((start + i) % 26));
                key.append(key_len - key.size(), fill);
            }
            std::string value(value_len, 'v');
            entries.emplace_back(std::move(key),
                                 std::move(value),
                                 1,
                                 eloqstore::WriteOp::Upsert);
        }
        return entries;
    };

    eloqstore::EloqStore *store = InitStore(opts);

    const size_t key_len = 96;
    const size_t large_value_len = 3500;

    eloqstore::TableIdent tbl_id{"abort-oom", 0};
    eloqstore::BatchWriteRequest first_req;
    first_req.SetArgs(tbl_id, build_entries(0, 4, key_len, large_value_len));
    store->ExecSync(&first_req);
    REQUIRE(first_req.Error() == eloqstore::KvError::NoError);

    // The second write must allocate a fresh index page while the existing root
    // is pinned. With only one slot in the index buffer pool, this triggers
    // KvError::OutOfMem and calls BatchWriteTask::Abort to unpin/recycle pages.
    eloqstore::BatchWriteRequest oom_req;
    oom_req.SetArgs(tbl_id, build_entries(4, 2, key_len, large_value_len));
    store->ExecSync(&oom_req);
    REQUIRE(oom_req.Error() == eloqstore::KvError::OutOfMem);

    // After abort the pool should be reusable; a new partition can evict the
    // released page and finish normally.
    eloqstore::TableIdent recover_tbl{"abort-oom", 1};
    eloqstore::BatchWriteRequest recover_req;
    recover_req.SetArgs(recover_tbl, build_entries(0, 1, 32, 64));
    store->ExecSync(&recover_req);
    REQUIRE(recover_req.Error() == eloqstore::KvError::NoError);
}

TEST_CASE("batch write task pool handles many partitions concurrently",
          "[batch_write][task_pool]")
{
    eloqstore::KvOptions opts = append_opts;
    opts.store_path = {test_path};
    opts.num_threads = 1;                // single shard, many partitions
    opts.buffer_pool_size = 4096 * 400;  // enough for many pages
    opts.max_write_batch_pages = 8;

    auto make_entries = [](uint32_t base, uint32_t count)
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.reserve(count);
        for (uint32_t i = 0; i < count; ++i)
        {
            std::string key = "k" + std::to_string(base + i);
            std::string val = "v" + std::to_string(base + i);
            entries.emplace_back(
                std::move(key), std::move(val), 1, eloqstore::WriteOp::Upsert);
        }
        return entries;
    };

    eloqstore::EloqStore *store = InitStore(opts);
    constexpr uint32_t partitions = 3000;
    std::vector<eloqstore::BatchWriteRequest> wave1(partitions);
    std::vector<eloqstore::BatchWriteRequest> wave2(partitions);
    auto is_expected_resource_err = [](eloqstore::KvError err)
    {
        return err == eloqstore::KvError::NoError ||
               err == eloqstore::KvError::OutOfMem ||
               err == eloqstore::KvError::OpenFileLimit;
    };

    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        eloqstore::TableIdent tbl_id{"pool", pid};
        wave1[pid].SetArgs(tbl_id, make_entries(0, 4));
        REQUIRE(store->ExecAsyn(&wave1[pid]));
    }
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        wave1[pid].Wait();
    }
    // With many partitions sharing one shard, a few can exhaust bounded
    // resources. Drain the whole async wave before asserting so request
    // objects cannot be destroyed while shard tasks still hold their pointers.
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        REQUIRE(is_expected_resource_err(wave1[pid].Error()));
    }
    // Truncate everything to free index/data pages before the second wave.
    std::vector<eloqstore::TruncateRequest> trunc1(partitions);
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        eloqstore::TableIdent tbl_id{"pool", pid};
        trunc1[pid].SetTableId(tbl_id);
        REQUIRE(store->ExecAsyn(&trunc1[pid]));
    }
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        trunc1[pid].Wait();
    }
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        REQUIRE((trunc1[pid].Error() == eloqstore::KvError::NoError ||
                 trunc1[pid].Error() == eloqstore::KvError::NotFound ||
                 trunc1[pid].Error() == eloqstore::KvError::OpenFileLimit));
    }

    // Second wave reuses TaskPool slots and exercises reuse after completions.
    std::vector<uint32_t> succeeded;
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        eloqstore::TableIdent tbl_id{"pool", pid};
        wave2[pid].SetArgs(tbl_id, make_entries(100, 3));
        REQUIRE(store->ExecAsyn(&wave2[pid]));
    }
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        wave2[pid].Wait();
    }
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        if (wave2[pid].Error() == eloqstore::KvError::NoError)
        {
            succeeded.push_back(pid);
        }
        else
        {
            REQUIRE(is_expected_resource_err(wave2[pid].Error()));
        }
    }
    REQUIRE(succeeded.size() >= 3);

    // Spot-check a few partitions to ensure data landed after pooled reuse.
    auto pick = [&](size_t idx)
    { return succeeded[std::min(idx, succeeded.size() - 1)]; };
    for (uint32_t pid :
         {pick(0), pick(succeeded.size() / 2), pick(succeeded.size() - 1)})
    {
        eloqstore::TableIdent tbl_id{"pool", pid};
        eloqstore::ReadRequest read;
        read.SetArgs(tbl_id, "k100");
        store->ExecSync(&read);
        REQUIRE(read.Error() == eloqstore::KvError::NoError);
        REQUIRE(read.value_ == "v100");
    }

    // Final truncate across all partitions to make sure TaskPool objects and
    // mapping snapshots can be recycled repeatedly. Partitions whose wave2
    // write exhausted its OOM retries were never recreated after trunc1
    // cleaned them up, so Truncate on those surfaces NotFound rather than
    // NoError. Both outcomes are valid recycle paths -- the test only fails
    // on a different error class. (This case is rare in the regular build
    // but more frequent under ASan, where the slower scheduling causes more
    // wave2 batches to exhaust their retry budget.)
    std::vector<eloqstore::TruncateRequest> trunc2(partitions);
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        eloqstore::TableIdent tbl_id{"pool", pid};
        trunc2[pid].SetTableId(tbl_id);
        REQUIRE(store->ExecAsyn(&trunc2[pid]));
    }
    std::unordered_set<uint32_t> succeeded_set(succeeded.begin(),
                                               succeeded.end());
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        trunc2[pid].Wait();
    }
    for (uint32_t pid = 0; pid < partitions; ++pid)
    {
        eloqstore::KvError err = trunc2[pid].Error();
        if (succeeded_set.count(pid) != 0)
        {
            // Wave2 wrote data into this partition, so Truncate must clear it.
            REQUIRE((err == eloqstore::KvError::NoError ||
                     err == eloqstore::KvError::OpenFileLimit));
        }
        else
        {
            REQUIRE((err == eloqstore::KvError::NoError ||
                     err == eloqstore::KvError::NotFound ||
                     err == eloqstore::KvError::OpenFileLimit));
        }
    }
}

#ifndef NDEBUG
TEST_CASE("batch write arguments", "[batch_write]")
{
    // TODO: Batch write with duplicated or disordered keys
}
#endif

TEST_CASE("batch write task pool cleaned after abort", "[batch_write]")
{
    struct PoolSizeGuard
    {
        PoolSizeGuard()
        {
            eloqstore::TaskManager::SetPoolSizesForTest(1, 1, 1, 1, 1, 1);
        }
        ~PoolSizeGuard()
        {
            eloqstore::TaskManager::SetPoolSizesForTest(
                1024, 1024, 2048, 2048, 512, 256);
        }
    } guard;

    eloqstore::KvOptions opts = append_opts;
    opts.num_threads = 1;  // route all partitions to the same shard
    opts.buffer_pool_size = opts.data_page_size;  // only one index page buffer
    opts.auto_oom_retry_times = 0;

    eloqstore::EloqStore *store = InitStore(opts);
    const std::vector<eloqstore::TableIdent> partitions = {
        {"stress", 0}, {"stress", 1}, {"stress", 2}, {"stress", 3}};

    auto make_entries = [](int start, int count)
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.reserve(count);
        for (int i = 0; i < count; ++i)
        {
            entries.emplace_back(std::to_string(start + i),
                                 "v",
                                 /*ts=*/1,
                                 eloqstore::WriteOp::Upsert);
        }
        std::sort(entries.begin(), entries.end());
        return entries;
    };

    auto submit_batch =
        [&](const eloqstore::TableIdent &tbl, int start, int count)
    {
        eloqstore::BatchWriteRequest req;
        req.SetArgs(tbl, make_entries(start, count));
        REQUIRE(store->ExecAsyn(&req));
        req.Wait();
        return req.Error();
    };

    bool saw_abort = false;
    // Alternate between two partition pairs; heavy batches are prone to OOM and
    // abort.
    for (int round = 0; round < 20; ++round)
    {
        eloqstore::BatchWriteRequest req_a;
        eloqstore::BatchWriteRequest req_b;
        req_a.SetArgs(partitions[0], make_entries(round * 1000, 800));
        req_b.SetArgs(partitions[1], make_entries(round * 2000, 800));
        REQUIRE(store->ExecAsyn(&req_a));
        REQUIRE(store->ExecAsyn(&req_b));
        req_a.Wait();
        req_b.Wait();
        saw_abort = saw_abort ||
                    req_a.Error() == eloqstore::KvError::OutOfMem ||
                    req_b.Error() == eloqstore::KvError::OutOfMem;

        // Smaller batches on the other partitions should still succeed even
        // after aborts.
        auto err_c = submit_batch(partitions[2], round * 10, 8);
        auto err_d = submit_batch(partitions[3], round * 10, 8);
        REQUIRE(err_c == eloqstore::KvError::NoError);
        REQUIRE(err_d == eloqstore::KvError::NoError);
    }

    REQUIRE(saw_abort);
}

// An empty BatchWriteRequest is a no-op. It must complete (not hang) and must
// not wedge the partition's write queue: dispatching an empty batch used to
// skip StartTask while leaving the per-table queue running_, so the request
// never completed and every later write to the same partition stalled behind
// it forever.
TEST_CASE("empty batch write completes and leaves the partition writable",
          "[batch_write]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);
    eloqstore::TableIdent tbl_id("empty_batch", 0);

    // The empty batch itself must return (before the fix ExecSync hung here).
    eloqstore::BatchWriteRequest empty_req;
    empty_req.SetArgs(tbl_id, std::vector<eloqstore::WriteDataEntry>{});
    store->ExecSync(&empty_req);
    REQUIRE(empty_req.Error() == eloqstore::KvError::NoError);

    // A subsequent write to the same partition must still complete (the queue
    // was not left wedged) and be readable back.
    eloqstore::BatchWriteRequest next_req;
    std::vector<eloqstore::WriteDataEntry> entries;
    entries.emplace_back("k", "v", 1, eloqstore::WriteOp::Upsert);
    next_req.SetArgs(tbl_id, std::move(entries));
    store->ExecSync(&next_req);
    REQUIRE(next_req.Error() == eloqstore::KvError::NoError);

    eloqstore::ReadRequest read;
    read.SetArgs(tbl_id, "k");
    store->ExecSync(&read);
    REQUIRE(read.Error() == eloqstore::KvError::NoError);
    REQUIRE(read.value_ == "v");
}

namespace
{
/**
 * @brief Writes a batch whose keys and values the caller keeps
 * (EloqStoreBytes::Borrow), then a second one that overwrites half of it, and
 * reads everything back.
 * @param opts Options of the store.
 */
void WriteBorrowedBatches(const eloqstore::KvOptions &opts)
{
    eloqstore::EloqStore *store = InitStore(opts);
    const eloqstore::TableIdent tbl_id{"borrowed", 0};
    constexpr size_t kKeys = 3000;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    for (size_t i = 0; i < kKeys; ++i)
    {
        char key[16];
        snprintf(key, sizeof(key), "key%08zu", i);
        keys.emplace_back(key);
        // Short and long values, and an empty one now and then.
        values.emplace_back(i % 97 == 0 ? 0 : 20 + (i * 37) % 1500,
                            static_cast<char>('a' + i % 26));
    }
    const std::vector<std::string> keys_before = keys;
    const std::vector<std::string> values_before = values;

    auto write = [&](size_t step, uint64_t ts)
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        for (size_t i = 0; i < kKeys; i += step)
        {
            eloqstore::WriteDataEntry &entry = entries.emplace_back();
            entry.key_ = eloqstore::EloqStoreBytes::Borrow(keys[i]);
            entry.val_ = eloqstore::EloqStoreBytes::Borrow(values[i]);
            entry.timestamp_ = ts;
            entry.op_ = eloqstore::WriteOp::Upsert;
            REQUIRE(entry.key_.IsBorrowed());
            REQUIRE(entry.key_.data() == keys[i].data());
            REQUIRE(entry.val_.data() == values[i].data());
        }
        eloqstore::BatchWriteRequest request;
        request.SetArgs(tbl_id, std::move(entries));
        store->ExecSync(&request);
        REQUIRE(request.Error() == eloqstore::KvError::NoError);
    };
    write(1, 1);
    // The store did not change the caller's bytes.
    REQUIRE(keys == keys_before);
    REQUIRE(values == values_before);
    // The second batch updates existing keys, so it reads their pages first.
    for (size_t i = 0; i < kKeys; i += 2)
    {
        values[i].assign(50 + i % 700, static_cast<char>('A' + i % 26));
    }
    const std::vector<std::string> values_after = values;
    write(2, 2);

    REQUIRE(keys == keys_before);
    REQUIRE(values == values_after);
    for (size_t i = 0; i < kKeys; ++i)
    {
        eloqstore::ReadRequest read;
        read.SetArgs(tbl_id, keys[i]);
        store->ExecSync(&read);
        REQUIRE(read.Error() == eloqstore::KvError::NoError);
        REQUIRE(read.value_ == values[i]);
        REQUIRE(read.ts_ == (i % 2 == 0 ? 2u : 1u));
    }
}
}  // namespace

TEST_CASE("a write of borrowed keys and values in append mode", "[batch_write]")
{
    WriteBorrowedBatches(append_opts);
}

TEST_CASE("a write of borrowed keys and values in memory", "[batch_write]")
{
    WriteBorrowedBatches(mem_store_opts);
}

TEST_CASE("EloqStoreBytes compare and convert as their bytes", "[batch_write]")
{
    const std::string backing = "abc";
    const eloqstore::EloqStoreBytes owned(std::string("abc"));
    const eloqstore::EloqStoreBytes borrowed =
        eloqstore::EloqStoreBytes::Borrow(backing);
    REQUIRE_FALSE(owned.IsBorrowed());
    REQUIRE(borrowed.IsBorrowed());
    REQUIRE(owned == borrowed);
    REQUIRE(owned == std::string("abc"));
    REQUIRE(borrowed == std::string_view("abc"));
    REQUIRE(borrowed < eloqstore::EloqStoreBytes(std::string("abd")));
    REQUIRE(borrowed.ToString() == "abc");
    REQUIRE(std::string_view(borrowed).data() == backing.data());
    REQUIRE(eloqstore::EloqStoreBytes().empty());

    // A copy of a borrowed value still points at the caller's bytes; a copy of
    // an owned one has its own.
    const eloqstore::EloqStoreBytes borrowed_copy = borrowed;
    const eloqstore::EloqStoreBytes owned_copy = owned;
    REQUIRE(borrowed_copy.data() == backing.data());
    REQUIRE(owned_copy.data() != owned.data());
    REQUIRE(owned_copy == owned);
}

TEST_CASE("EloqStoreBytes keep short bytes inside and long ones in a block",
          "[batch_write]")
{
    using eloqstore::EloqStoreBytes;
    static_assert(sizeof(EloqStoreBytes) == 24);
    // Every length around the largest one that is kept inside the object.
    for (size_t len : {size_t{0},
                       size_t{1},
                       EloqStoreBytes::kInlineCapacity - 1,
                       EloqStoreBytes::kInlineCapacity,
                       EloqStoreBytes::kInlineCapacity + 1,
                       size_t{100},
                       size_t{70000}})
    {
        std::string text(len, 'x');
        for (size_t i = 0; i < len; ++i)
        {
            text[i] = static_cast<char>('a' + i % 26);
        }
        EloqStoreBytes bytes = EloqStoreBytes::Copy(text);
        REQUIRE_FALSE(bytes.IsBorrowed());
        REQUIRE(bytes.size() == len);
        REQUIRE(bytes == text);
        REQUIRE(bytes.data() != text.data());
        // Bytes kept inside the object lie within it.
        const char *begin = reinterpret_cast<const char *>(&bytes);
        const bool inside =
            bytes.data() >= begin && bytes.data() < begin + sizeof(bytes);
        REQUIRE(inside == (len <= EloqStoreBytes::kInlineCapacity));

        // A copy is equal and separate; the original is untouched.
        EloqStoreBytes copy = bytes;
        REQUIRE(copy == text);
        REQUIRE((len == 0 || copy.data() != bytes.data()));
        REQUIRE(bytes == text);

        // A move takes the bytes and leaves the source empty.
        const char *before = bytes.data();
        EloqStoreBytes moved = std::move(bytes);
        REQUIRE(moved == text);
        REQUIRE(bytes.empty());  // NOLINT(bugprone-use-after-move)
        REQUIRE((inside || moved.data() == before));

        // Assignment over a value of the other kind, and over itself.
        EloqStoreBytes target =
            EloqStoreBytes::Copy(std::string(len == 100 ? 3 : 100, 'y'));
        target = moved;
        REQUIRE(target == text);
        target = EloqStoreBytes::Borrow(text);
        REQUIRE(target.data() == text.data());
        target = copy;
        REQUIRE(target == text);
        EloqStoreBytes &self = target;
        target = self;
        REQUIRE(target == text);
    }

    // Bytes that the caller fills in and changes in place.
    EloqStoreBytes built;
    char *room = built.ResizeOwned(5);
    std::memcpy(room, "hello", 5);
    REQUIRE(built == "hello");
    built.MutableData()[0] = 'j';
    REQUIRE(built == "jello");
    room = built.ResizeOwned(40);
    std::memset(room, 'z', 40);
    REQUIRE(built == std::string(40, 'z'));
    built.clear();
    REQUIRE(built.empty());
}

TEST_CASE("a chunked vector keeps its elements in chunks", "[batch_write]")
{
    using WriteEntryList = eloqstore::ChunkedVector<eloqstore::WriteDataEntry>;
    constexpr size_t kChunk = WriteEntryList::kChunkElements;
    // 512 entries: the largest power of two in 64 KB.
    REQUIRE(kChunk == 512);
    auto key_of = [](size_t i)
    {
        char key[16];
        snprintf(key, sizeof(key), "k%08zu", i);
        return std::string(key);
    };

    WriteEntryList list;
    REQUIRE(list.empty());
    REQUIRE(list.AllocatedChunks() == 0);

    // More than the chunks a cleared list keeps, and not a whole number of
    // chunks.
    const size_t count = (WriteEntryList::kDefaultKeptChunks + 3) * kChunk + 7;
    for (size_t i = 0; i < count; ++i)
    {
        eloqstore::WriteDataEntry &entry = list.emplace_back();
        // Descending keys, so that the sort below has work to do.
        entry.key_ = key_of(count - 1 - i);
        entry.val_ = std::string(i % 40, 'v');
        entry.timestamp_ = i;
        entry.op_ = eloqstore::WriteOp::Upsert;
    }
    REQUIRE(list.size() == count);
    REQUIRE(list.AllocatedChunks() == WriteEntryList::kDefaultKeptChunks + 4);
    // An entry does not move when later ones are added.
    const eloqstore::WriteDataEntry *first = &list[0];
    list.emplace_back(
        key_of(count), std::string("x"), 0, eloqstore::WriteOp::Upsert);
    REQUIRE(&list[0] == first);
    list.pop_back();
    REQUIRE(list.size() == count);

    // Entries on both sides of a chunk boundary.
    REQUIRE(list[kChunk - 1].key_ == key_of(count - kChunk));
    REQUIRE(list[kChunk].key_ == key_of(count - kChunk - 1));
    REQUIRE(list.back().key_ == key_of(0));

    // The iterators are random access: sorting and binary search work.
    std::sort(list.begin(), list.end());
    REQUIRE(std::is_sorted(list.begin(), list.end()));
    for (size_t i = 0; i < count; i += 97)
    {
        REQUIRE(list[i].key_ == key_of(i));
    }
    auto found = std::lower_bound(
        list.begin(),
        list.end(),
        key_of(3 * kChunk + 1),
        [](const eloqstore::WriteDataEntry &entry, const std::string &key)
        { return entry.key_ < key; });
    REQUIRE(found - list.begin() ==
            static_cast<std::ptrdiff_t>(3 * kChunk + 1));
    REQUIRE(found->key_ == key_of(3 * kChunk + 1));
    size_t seen = 0;
    const WriteEntryList &const_list = list;
    for (const eloqstore::WriteDataEntry &entry : const_list)
    {
        REQUIRE(entry.key_ == key_of(seen));
        ++seen;
    }
    REQUIRE(seen == count);

    // Removing entries from the end frees the chunks they leave empty, down to
    // the ones that are kept.
    while (list.size() > 2 * kChunk)
    {
        list.pop_back();
    }
    REQUIRE(list.AllocatedChunks() == WriteEntryList::kDefaultKeptChunks);
    REQUIRE(list.back().key_ == key_of(2 * kChunk - 1));

    // A cleared list keeps its chunks for the next batch, and a moved-from one
    // has none.
    list.clear();
    REQUIRE(list.empty());
    REQUIRE(list.AllocatedChunks() == WriteEntryList::kDefaultKeptChunks);
    list.emplace_back(
        key_of(1), std::string("v"), 1, eloqstore::WriteOp::Upsert);
    WriteEntryList moved = std::move(list);
    REQUIRE(moved.size() == 1);
    REQUIRE(moved[0].key_ == key_of(1));
    REQUIRE(list.empty());  // NOLINT(bugprone-use-after-move)
    REQUIRE(list.AllocatedChunks() == 0);

    // A list told to keep nothing frees everything when it is cleared.
    moved.SetKeptChunks(0);
    moved.clear();
    REQUIRE(moved.AllocatedChunks() == 0);
}

TEST_CASE("a chunked vector is cleared a chunk at a time", "[batch_write]")
{
    // Elements that count how many of them are alive, in small chunks.
    struct Counted
    {
        explicit Counted(size_t *alive) : alive_(alive)
        {
            ++*alive_;
        }
        Counted(const Counted &) = delete;
        Counted &operator=(const Counted &) = delete;
        ~Counted()
        {
            --*alive_;
        }
        size_t *alive_;
        char padding_[56];
    };
    using Vector = eloqstore::ChunkedVector<Counted, 1024>;
    constexpr size_t kChunk = Vector::kChunkElements;
    REQUIRE(kChunk == 16);
    constexpr size_t kKept = Vector::kDefaultKeptChunks;

    size_t alive = 0;
    Vector vector;
    const size_t count = (kKept + 5) * kChunk + 3;
    for (size_t i = 0; i < count; ++i)
    {
        vector.emplace_back(&alive);
    }
    REQUIRE(alive == count);
    REQUIRE(vector.AllocatedChunks() == kKept + 6);

    // A step removes the last chunk's elements: first the three of the chunk
    // that is not full, then a whole chunk.
    REQUIRE(vector.PopChunk() == count - 3);
    REQUIRE(alive == count - 3);
    REQUIRE(vector.AllocatedChunks() == kKept + 5);
    REQUIRE(vector.PopChunk() == count - 3 - kChunk);
    REQUIRE(alive == count - 3 - kChunk);
    REQUIRE(vector.AllocatedChunks() == kKept + 4);

    // With no time at all a call still removes one chunk, and says that
    // elements are left.
    REQUIRE_FALSE(vector.ClearFor(std::chrono::nanoseconds(0)));
    REQUIRE(vector.size() == count - 3 - 2 * kChunk);
    REQUIRE(alive == vector.size());
    size_t calls = 1;
    while (!vector.ClearFor(std::chrono::nanoseconds(0)))
    {
        ++calls;
        REQUIRE(alive == vector.size());
    }
    // One chunk per call; the last call finds the last chunk and the end.
    REQUIRE(calls == kKept + 3);
    REQUIRE(vector.empty());
    REQUIRE(alive == 0);
    REQUIRE(vector.AllocatedChunks() == kKept);

    // With enough time one call removes everything.
    for (size_t i = 0; i < count; ++i)
    {
        vector.emplace_back(&alive);
    }
    REQUIRE(vector.ClearFor(std::chrono::seconds(10)));
    REQUIRE(alive == 0);
    REQUIRE(vector.AllocatedChunks() == kKept);

    // On an empty vector a step only frees chunks that are not kept: one per
    // step within a time, all of them without.
    vector.SetKeptChunks(1);
    REQUIRE_FALSE(vector.ClearFor(std::chrono::nanoseconds(0)));
    REQUIRE(vector.AllocatedChunks() == kKept - 1);
    REQUIRE(vector.PopChunk() == 0);
    REQUIRE(vector.AllocatedChunks() == 1);
    vector.SetKeptChunks(0);
    REQUIRE(vector.ClearFor(std::chrono::nanoseconds(0)));
    REQUIRE(vector.AllocatedChunks() == 0);
}

TEST_CASE("a batch larger than the kept chunks is written and its chunks freed",
          "[batch_write]")
{
    using WriteEntryList = eloqstore::ChunkedVector<eloqstore::WriteDataEntry>;
    eloqstore::EloqStore *store = InitStore(append_opts);
    const eloqstore::TableIdent tbl_id{"chunks", 0};
    const size_t count = (WriteEntryList::kDefaultKeptChunks + 2) *
                             WriteEntryList::kChunkElements +
                         11;
    eloqstore::BatchWriteRequest request;
    request.SetTableId(tbl_id);
    for (size_t i = 0; i < count; ++i)
    {
        char key[16];
        snprintf(key, sizeof(key), "k%08zu", i);
        eloqstore::WriteDataEntry &entry = request.batch_.emplace_back();
        entry.key_ = std::string(key);
        entry.val_ = std::string(30 + i % 50, static_cast<char>('a' + i % 26));
        entry.timestamp_ = 1;
        entry.op_ = eloqstore::WriteOp::Upsert;
    }
    store->ExecSync(&request);
    REQUIRE(request.Error() == eloqstore::KvError::NoError);
    // Cleared in steps, as a thread that must not be held does it.
    size_t steps = 1;
    while (!request.ClearFor(std::chrono::microseconds(0)))
    {
        ++steps;
    }
    REQUIRE(steps == WriteEntryList::kDefaultKeptChunks + 3);
    REQUIRE(request.batch_.empty());
    REQUIRE(request.batch_.AllocatedChunks() ==
            WriteEntryList::kDefaultKeptChunks);

    for (size_t i : {size_t{0},
                     WriteEntryList::kChunkElements - 1,
                     WriteEntryList::kChunkElements,
                     count / 2,
                     count - 1})
    {
        char key[16];
        snprintf(key, sizeof(key), "k%08zu", i);
        eloqstore::ReadRequest read;
        read.SetArgs(tbl_id, key);
        store->ExecSync(&read);
        REQUIRE(read.Error() == eloqstore::KvError::NoError);
        REQUIRE(read.value_ ==
                std::string(30 + i % 50, static_cast<char>('a' + i % 26)));
    }
}
