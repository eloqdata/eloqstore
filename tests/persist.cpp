#include <glog/logging.h>

#include <algorithm>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "coding.h"
#include "common.h"
#include "error.h"
#include "fail_point.h"
#include "kv_options.h"
#include "storage/root_meta.h"
#include "test_utils.h"
#include "types.h"
#include "utils.h"

using namespace test_util;

namespace fs = std::filesystem;

TEST_CASE("simple persist", "[persist]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.Upsert(100, 200);
    verify.Delete(100, 150);
    verify.Upsert(0, 50);
    verify.WriteRnd(0, 200);
    verify.WriteRnd(0, 200);
}

TEST_CASE("append mode preallocates every data file", "[persist]")
{
    // 1 MiB data files. The first file of a partition and the ones after it
    // must be created the same way: at full length, so that appends never
    // extend a file.
    eloqstore::EloqStore *store = InitStore(append_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetValueSize(1000);
    size_t data_files = 0;
    for (int round = 0; round < 50 && data_files < 4; ++round)
    {
        verify.Upsert(round * 1000, round * 1000 + 1000);
        data_files = 0;
        for (const auto &entry : std::filesystem::recursive_directory_iterator(
                 append_opts.store_path[0]))
        {
            if (entry.is_regular_file() &&
                entry.path().filename().string().rfind("data_", 0) == 0)
            {
                REQUIRE(entry.file_size() == append_opts.DataFileSize());
                ++data_files;
            }
        }
    }
    REQUIRE(data_files >= 4);
    verify.Validate();
    store->Stop();
    REQUIRE(store->Start(eloqstore::MainBranchName, 0) ==
            eloqstore::KvError::NoError);
    verify.Validate();
}

TEST_CASE("complex persist", "[persist]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);
    MapVerifier verify(test_tbl_id, store);
    for (int i = 0; i < 5; i++)
    {
        verify.WriteRnd(0, 2000);
    }
}

TEST_CASE("persist with restart", "[persist]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);

    std::vector<std::unique_ptr<MapVerifier>> tbls;
    for (uint32_t i = 0; i < 3; i++)
    {
        eloqstore::TableIdent tbl_id{"t1", i};
        tbls.push_back(std::make_unique<MapVerifier>(tbl_id, store));
    }

    for (int i = 0; i < 5; i++)
    {
        for (auto &tbl : tbls)
        {
            tbl->WriteRnd(0, 1000);
        }
        store->Stop();
        REQUIRE(store->Start(eloqstore::MainBranchName, 0) ==
                eloqstore::KvError::NoError);
    }
}

TEST_CASE("drop table clears all partitions", "[persist][droptable]")
{
    const std::string tbl_name = "drop-table-persist";
    const std::vector<uint32_t> partitions = {0, 1, 2};
    constexpr size_t kNumKeysPerPartition = 16;

    auto run_drop_table_case =
        [&](const eloqstore::KvOptions &opts, std::string_view mode)
    {
        INFO("drop-table mode=" << mode);
        eloqstore::EloqStore *store = InitStore(opts);
        auto table_ident = [&tbl_name](uint32_t partition)
        { return eloqstore::TableIdent{tbl_name, partition}; };
        std::vector<std::vector<std::string>> expected_keys(partitions.size());

        for (int round = 0; round < 3; ++round)
        {
            uint64_t ts = static_cast<uint64_t>(round + 1);
            for (size_t idx = 0; idx < partitions.size(); ++idx)
            {
                uint32_t partition = partitions[idx];
                expected_keys[idx].clear();
                std::vector<eloqstore::WriteDataEntry> entries;
                entries.reserve(kNumKeysPerPartition);
                uint32_t base_key =
                    static_cast<uint32_t>(round * 1000 + partition * 100);
                for (size_t i = 0; i < kNumKeysPerPartition; ++i)
                {
                    uint32_t key_id = base_key + static_cast<uint32_t>(i);
                    std::string key = test_util::Key(key_id);
                    std::string value = test_util::Value(key_id, 32);
                    expected_keys[idx].push_back(key);
                    entries.emplace_back(std::move(key),
                                         std::move(value),
                                         ts,
                                         eloqstore::WriteOp::Upsert);
                }

                eloqstore::BatchWriteRequest write_req;
                write_req.SetArgs(table_ident(partition), std::move(entries));
                store->ExecSync(&write_req);
                REQUIRE(write_req.Error() == eloqstore::KvError::NoError);
            }

            for (size_t idx = 0; idx < partitions.size(); ++idx)
            {
                uint32_t partition = partitions[idx];
                eloqstore::ScanRequest scan_req;
                uint32_t base_key =
                    static_cast<uint32_t>(round * 1000 + partition * 100);
                std::string begin_key = test_util::Key(base_key);
                std::string end_key = test_util::Key(
                    base_key + static_cast<uint32_t>(kNumKeysPerPartition));
                scan_req.SetArgs(table_ident(partition), begin_key, end_key);
                store->ExecSync(&scan_req);
                REQUIRE(scan_req.Error() == eloqstore::KvError::NoError);

                std::unordered_set<std::string> actual_keys;
                auto entries = scan_req.Entries();
                for (const auto &entry : entries)
                {
                    actual_keys.insert(entry.key_);
                }
                REQUIRE(actual_keys.size() == expected_keys[idx].size());
                for (const auto &key : expected_keys[idx])
                {
                    REQUIRE(actual_keys.count(key) == 1);
                }
            }

            if (!opts.cloud_store_path.empty())
            {
                for (uint32_t partition : partitions)
                {
                    const std::vector<std::string> files =
                        ListCloudFiles(opts,
                                       opts.cloud_store_path,
                                       table_ident(partition).ToString());
                    REQUIRE(std::any_of(
                        files.begin(),
                        files.end(),
                        [](const std::string &file)
                        { return file.find("data_") != std::string::npos; }));
                }
            }

            eloqstore::DropTableRequest drop_req;
            drop_req.SetArgs(tbl_name);
            store->ExecSync(&drop_req);
            REQUIRE(drop_req.Error() == eloqstore::KvError::NoError);

            for (size_t idx = 0; idx < partitions.size(); ++idx)
            {
                uint32_t partition = partitions[idx];
                eloqstore::ScanRequest scan_req;
                uint32_t base_key =
                    static_cast<uint32_t>(round * 1000 + partition * 100);
                std::string begin_key = test_util::Key(base_key);
                std::string end_key = test_util::Key(
                    base_key + static_cast<uint32_t>(kNumKeysPerPartition));
                scan_req.SetArgs(table_ident(partition), begin_key, end_key);
                store->ExecSync(&scan_req);
                REQUIRE(scan_req.Error() == eloqstore::KvError::NotFound);
                REQUIRE(scan_req.Entries().empty());

                for (const auto &key : expected_keys[idx])
                {
                    eloqstore::ReadRequest read_req;
                    read_req.SetArgs(table_ident(partition), key);
                    store->ExecSync(&read_req);
                    REQUIRE(read_req.Error() == eloqstore::KvError::NotFound);
                }
            }

            if (!opts.cloud_store_path.empty())
            {
                bool cloud_partitions_empty = false;
                const auto deadline =
                    std::chrono::steady_clock::now() + std::chrono::seconds(10);
                do
                {
                    cloud_partitions_empty = true;
                    for (uint32_t partition : partitions)
                    {
                        if (!ListCloudFiles(opts,
                                            opts.cloud_store_path,
                                            table_ident(partition).ToString())
                                 .empty())
                        {
                            cloud_partitions_empty = false;
                            break;
                        }
                    }
                    if (!cloud_partitions_empty)
                    {
                        std::this_thread::sleep_for(
                            std::chrono::milliseconds(50));
                    }
                } while (!cloud_partitions_empty &&
                         std::chrono::steady_clock::now() < deadline);
                REQUIRE(cloud_partitions_empty);
            }
        }

        store->Stop();
        CleanupStore(opts);
    };

    run_drop_table_case(default_opts, "local");
    run_drop_table_case(cloud_options, "cloud");
}

TEST_CASE("drop table cloud list respects table name boundary",
          "[persist][droptable][cloud]")
{
    eloqstore::EloqStore *store = InitStore(cloud_options);
    const std::string key = test_util::Key(1);

    auto write_table = [&](std::string_view table_name)
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.emplace_back(
            key, test_util::Value(1, 32), 1, eloqstore::WriteOp::Upsert);
        eloqstore::BatchWriteRequest write_req;
        write_req.SetArgs(eloqstore::TableIdent{std::string(table_name), 0},
                          std::move(entries));
        store->ExecSync(&write_req);
        REQUIRE(write_req.Error() == eloqstore::KvError::NoError);
    };

    write_table("a");
    write_table("aa");

    eloqstore::DropTableRequest drop_req;
    drop_req.SetArgs("a");
    store->ExecSync(&drop_req);
    REQUIRE(drop_req.Error() == eloqstore::KvError::NoError);

    eloqstore::ReadRequest dropped_read;
    dropped_read.SetArgs(eloqstore::TableIdent{"a", 0}, key);
    store->ExecSync(&dropped_read);
    REQUIRE(dropped_read.Error() == eloqstore::KvError::NotFound);

    eloqstore::ReadRequest adjacent_read;
    adjacent_read.SetArgs(eloqstore::TableIdent{"aa", 0}, key);
    store->ExecSync(&adjacent_read);
    REQUIRE(adjacent_read.Error() == eloqstore::KvError::NoError);

    store->Stop();
    CleanupStore(cloud_options);
}

TEST_CASE("simple LRU for opened fd", "[persist]")
{
    eloqstore::KvOptions options{
        .fd_limit = 20 + eloqstore::num_reserved_fd,
        .store_path = {test_path},
        .data_page_size = static_cast<uint16_t>(eloqstore::page_align),
        .pages_per_file_shift = 1,
    };
    eloqstore::EloqStore *store = InitStore(options);

    MapVerifier verify(test_tbl_id, store);
    verify.Upsert(1, 5000);
    verify.Upsert(5000, 10000);
    verify.Upsert(1, 10000);
}

TEST_CASE("complex LRU for opened fd", "[persist]")
{
    eloqstore::KvOptions options{
        .fd_limit = 20 + eloqstore::num_reserved_fd,
        .store_path = {test_path},
        .data_page_size = static_cast<uint16_t>(eloqstore::page_align),
        .pages_per_file_shift = 1,
    };
    eloqstore::EloqStore *store = InitStore(options);

    std::vector<std::unique_ptr<MapVerifier>> tbls;
    for (uint32_t i = 0; i < 10; i++)
    {
        eloqstore::TableIdent tbl_id{"t1", i};
        tbls.push_back(std::make_unique<MapVerifier>(tbl_id, store));
    }

    for (uint32_t i = 0; i < 3; i++)
    {
        for (auto &tbl : tbls)
        {
            tbl->Upsert(0, 5000);
        }
    }
}

TEST_CASE("detect corrupted page", "[persist][checksum]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);
    eloqstore::TableIdent tbl_id = {"detect-corrupted", 1};
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        for (size_t idx = 0; idx < 10; ++idx)
        {
            entries.emplace_back(
                Key(idx), std::to_string(idx), 1, eloqstore::WriteOp::Upsert);
        }
        eloqstore::BatchWriteRequest req;
        req.SetArgs(tbl_id, std::move(entries));
        store->ExecSync(&req);
    }

    // corrupt it
    std::string datafile =
        std::string(test_path) + '/' + tbl_id.ToString() + '/' +
        eloqstore::BranchDataFileName(0, eloqstore::MainBranchName, 0);
    std::fstream file(datafile,
                      std::ios::binary | std::ios::out | std::ios::in);
    REQUIRE(file);
    char c;
    file.seekg(10, std::ios::beg);
    file.read(&c, 1);
    REQUIRE(file);
    c += 1;
    file.seekp(10, std::ios::beg);
    file.write(&c, 1);
    REQUIRE(file);
    file.sync();
    REQUIRE(file);
    file.close();

    {
        eloqstore::ScanRequest req;
        req.SetArgs(tbl_id, Key(0), Key(10));
        store->ExecSync(&req);
        REQUIRE(req.Error() == eloqstore::KvError::Corrupted);
    }

    {
        // can't read success if the target key locate on the same page
        eloqstore::ReadRequest req;
        req.SetArgs(tbl_id, Key(0));
        store->ExecSync(&req);
        REQUIRE(req.Error() == eloqstore::KvError::Corrupted);
    }
}

TEST_CASE("overflow kv", "[persist][overflow_kv]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);

    const eloqstore::TableIdent tbl_id("overflow", 0);
    const uint32_t biggest = (128 << 20);
    MapVerifier verifier(tbl_id, store);

    eloqstore::BatchWriteRequest write_req;
    write_req.SetTableId(tbl_id);

    for (uint32_t sz = 1; sz <= biggest; sz <<= 1)
    {
        write_req.AddWrite(
            Key(sz), Value(sz, sz), 1, eloqstore::WriteOp::Upsert);
    }
    verifier.ExecWrite(&write_req);
    write_req.batch_.clear();

    verifier.Read(Key(1 << 20));

    verifier.Scan(Key(2 << 10), Key(16 << 20));

    for (uint32_t i : {1, 100, 1024, 5000, 131072})
    {
        write_req.AddWrite(
            Key(i), Value(i + 1, i), 2, eloqstore::WriteOp::Upsert);
    }
    verifier.ExecWrite(&write_req);

    verifier.Read(Key(5000));
}

TEST_CASE("random overflow kv", "[persist][overflow_kv]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);
    MapVerifier verifier(test_tbl_id, store);
    verifier.SetValueSize(5000);
    verifier.WriteRnd(1, 100);
    verifier.SetValueSize(10000);
    verifier.WriteRnd(1, 100);
    verifier.SetValueSize(1 << 20);
    verifier.WriteRnd(1, 100, 20, 10);
    verifier.WriteRnd(1, 100, 20, 10);
    verifier.SetValueSize(5000);
    verifier.WriteRnd(1, 100);
}

TEST_CASE("concurrency with overflow kv", "[overflow_kv]")
{
    eloqstore::KvOptions options{
        .num_threads = 4,
        .store_path = {test_path},
    };
    eloqstore::EloqStore *store = InitStore(options);
    // Each partition is seeded with seg_size*seg_count = 4000 x 50KB overflow
    // values (~200MB), written independently, and InitStore wipes the store so
    // the seed is rewritten every run. Seeding dominated wall time and blew the
    // ctest timeout, so keep the partition count small -- the overflow
    // read/write concurrency coverage is preserved with fewer partitions.
    ConcurrencyTester tester(store, "t0", 3, 1000, 4, 50000);
    tester.Init();
    tester.Run(100, 100, 100);
}

// ProcessReq's ListObject case downcasts io_mgr_ to
// CloudStoreMgr with no mode check. In a non-cloud store io_mgr_ is not a
// CloudStoreMgr, so the cast + AcquireCloudSlot/GetObjectStore reads past the
// object -> out-of-bounds / UB. It must return InvalidArgs instead (like the
// sibling ListStandbyPartition request).
TEST_CASE("ListObject on a non-cloud store returns InvalidArgs", "[persist]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);
    std::vector<std::string> objects;
    eloqstore::ListObjectRequest req(&objects);
    req.SetRemotePath("any/prefix");
    store->ExecSync(&req);
    REQUIRE(req.Error() == eloqstore::KvError::InvalidArgs);
}

TEST_CASE("easy append only mode", "[persist][append]")
{
    eloqstore::KvOptions options{
        .store_path = {test_path},
        .data_append_mode = true,
    };
    eloqstore::EloqStore *store = InitStore(options);

    MapVerifier verify(test_tbl_id, store);
    verify.SetValueSize(1000);

    verify.WriteRnd(0, 1000);
    verify.WriteRnd(1000, 2000);
    verify.WriteRnd(500, 1500);
}

TEST_CASE("hard append only mode", "[persist][append]")
{
    eloqstore::KvOptions options{
        .file_amplify_factor = 2,
        .store_path = {test_path},
        .pages_per_file_shift = 8,
        .data_append_mode = true,
    };
    eloqstore::EloqStore *store = InitStore(options);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(10000);

    for (int i = 0; i < 50; i += 5)
    {
        verify.WriteRnd(0, 1000, i);
    }
    verify.Validate();
}

TEST_CASE("file garbage collector", "[GC]")
{
    eloqstore::KvOptions options{
        .num_retained_archives = 0,
        .file_amplify_factor = 2,
        .store_path = {test_path},
        .pages_per_file_shift = 8,
        .data_append_mode = true,
    };
    eloqstore::EloqStore *store = InitStore(options);
    const fs::path dir_path = fs::path(test_path) / test_tbl_id.ToString();

    MapVerifier tester(test_tbl_id, store, false);
    tester.SetValueSize(10000);

    tester.Upsert(0, 1000);
    tester.Upsert(0, 1000);
    size_t max_cnt = utils::DirEntryCount(dir_path);
    for (int i = 0; i < 20; i++)
    {
        tester.Upsert(500, 1000);
        // Do validate after each write to try to ensure the file GC is
        // finished.
        tester.Validate();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        size_t cnt = utils::DirEntryCount(dir_path);
        CHECK(cnt <= max_cnt);
    }
}

TEST_CASE("append mode with restart", "[persist]")
{
    eloqstore::KvOptions options{
        .num_retained_archives = 0,
        .file_amplify_factor = 2,
        .store_path = {test_path},
        .pages_per_file_shift = 8,
        .data_append_mode = true,
    };

    eloqstore::EloqStore *store = InitStore(options);

    std::vector<std::unique_ptr<MapVerifier>> tbls;
    for (uint32_t i = 0; i < 3; i++)
    {
        eloqstore::TableIdent tbl_id{"t1", i};
        auto tester = std::make_unique<MapVerifier>(tbl_id, store, false);
        tester->SetValueSize(10000);
        tbls.push_back(std::move(tester));
    }

    for (int i = 0; i < 5; i++)
    {
        for (auto &tbl : tbls)
        {
            tbl->WriteRnd(0, 1000, 10, 90);
        }
        store->Stop();
        REQUIRE(store->Start(eloqstore::MainBranchName, 0) ==
                eloqstore::KvError::NoError);
        for (auto &tbl : tbls)
        {
            tbl->Validate();
        }
    }
}

TEST_CASE("write an overflow page without a write buffer pool (cloud)",
          "[persist][overflow_kv][cloud]")
{
    eloqstore::KvOptions options = cloud_options;
    options.buffer_pool_size = 1 * eloqstore::MB;  // 1MB buffer pool
    options.pages_per_file_shift = 0;              // one 4K page per data file
    eloqstore::EloqStore *store = InitStore(options);

    const eloqstore::TableIdent tbl_id{"overflow-no-wbuf-cloud", 0};

    MapVerifier verify(tbl_id, store);
    verify.SetValueSize(20 * 1024);  // 20K value (stored via overflow pages)

    // Write the 20K key-value once. MapVerifier::Upsert asserts the write
    // returns NoError and validates the readback.
    constexpr uint64_t kKey = 1;
    verify.Upsert(kKey);

    store->Stop();
}

// A write task that aborts after advancing the BranchFileMapping file-id
// high-water must roll that advance back. Otherwise the next write to the same
// table allocates a lower file id than the stale recorded max and trips the
// ascending-order CHECK in SetBranchFileIdTerm (which aborts the process). The
// SyncFiles fail point forces the abort deterministically; the tiny data files
// (one 4K page each) make the first write span several files so its high-water
// is well past file 0.
TEST_CASE("write task abort rolls back branch file-id high-water (cloud)",
          "[persist][overflow_kv][cloud][abort]")
{
    eloqstore::KvOptions options = cloud_options;
    options.buffer_pool_size = 1 * eloqstore::MB;  // no write-buffer pool
    options.pages_per_file_shift = 0;              // one 4K page per data file
    eloqstore::EloqStore *store = InitStore(options);

    const eloqstore::TableIdent tbl_id{"abort-rollback-cloud", 0};

    auto write = [&](uint64_t key, uint32_t value_len, uint64_t ts)
    {
        eloqstore::BatchWriteRequest req;
        req.SetTableId(tbl_id);
        req.AddWrite(
            Key(key), Value(key, value_len), ts, eloqstore::WriteOp::Upsert);
        store->ExecSync(&req);
        return req.Error();
    };

    // Arm the flush fail point: the first SyncFiles returns Corrupted, aborting
    // the write task after it has stamped file ids well past file 0.
    eloqstore::FailPoint::GetInstance().ArmOnce("SyncFiles");
    REQUIRE(write(1, 20 * 1024, 1) == eloqstore::KvError::Corrupted);
    eloqstore::FailPoint::GetInstance().Disarm();

    // The next write must succeed: Abort rolled the high-water back to its
    // pre-task value. Without the rollback it regresses and aborts the process.
    REQUIRE(write(2, 64, 2) == eloqstore::KvError::NoError);
}

// A failed index-page (MemCachedPage) write must not
// CHECK-abort the process. WritePage() takes a temporary IO pin on top of the
// submitting task's handle, and the completion runs from the shard loop while
// the WriteTask coroutine is suspended in WaitWrite holding that handle (via
// FlushIndexPage). The error branch of WritePageCallback used to
// CHECK(!IsPinned()) on the caller's legitimate pin -> SIGABRT. It must instead
// surface the error to the client and leave the store usable.
//
// Keep this case before the append-mode one below: that test drives its own
// EloqStore instances, which clears the global eloq_store pointer while the
// static InitStore store keeps running, so a later InitStore teardown of that
// store crashes in code reading the global (e.g. Prewarmer::Shutdown).
TEST_CASE("failed index-page write surfaces error without aborting",
          "[persist][writepage_fail]")
{
    eloqstore::KvOptions opts = default_opts;
    // Force WaitWrite() after every submitted page so the failed completion is
    // driven while the caller still holds its pin.
    opts.max_write_batch_pages = 1;
    eloqstore::EloqStore *store = InitStore(opts);
    eloqstore::TableIdent tbl_id = {"writepage-fail", 0};

    // Enough keys to split into several leaves => at least one internal index
    // page flushed through FinishIndexPage/FlushIndexPage.
    std::vector<eloqstore::WriteDataEntry> entries;
    entries.reserve(4000);
    for (uint64_t i = 0; i < 4000; ++i)
    {
        entries.emplace_back(
            Key(i), std::string(24, 'v'), 1, eloqstore::WriteOp::Upsert);
    }
    eloqstore::BatchWriteRequest req;
    req.SetArgs(tbl_id, std::move(entries));

    eloqstore::FailPoint::GetInstance().ArmOnce("IndexPageWriteFail");
    store->ExecSync(&req);  // must not SIGABRT
    // Disarm before REQUIRE so an unfired point can't leak into later tests.
    eloqstore::FailPoint::GetInstance().Disarm();
    REQUIRE(req.Error() != eloqstore::KvError::NoError);

    // The store is still usable after the injected disk error.
    {
        std::vector<eloqstore::WriteDataEntry> ok_entries;
        ok_entries.emplace_back(
            Key(0), std::string("ok"), 2, eloqstore::WriteOp::Upsert);
        eloqstore::BatchWriteRequest ok_req;
        ok_req.SetArgs(eloqstore::TableIdent{"writepage-fail", 1},
                       std::move(ok_entries));
        store->ExecSync(&ok_req);
        REQUIRE(ok_req.Error() == eloqstore::KvError::NoError);
    }
}

TEST_CASE("append mode survives compression toggles across restarts",
          "[persist]")
{
    eloqstore::KvOptions base_opts = append_opts;
    base_opts.enable_compression = false;
    CleanupStore(base_opts);

    auto start_store = [&](bool enable_compression)
    {
        eloqstore::KvOptions opts = base_opts;
        opts.enable_compression = enable_compression;
        auto new_store = std::make_unique<eloqstore::EloqStore>(opts);
        REQUIRE(new_store->Start(eloqstore::MainBranchName, 0) ==
                eloqstore::KvError::NoError);
        return new_store;
    };

    auto store = start_store(false);
    MapVerifier verify(test_tbl_id, store.get(), false);
    verify.SetAutoClean(false);
    verify.SetValueSize(1024);

    verify.Upsert(0, 100);
    verify.Validate();

    store->Stop();
    store = start_store(true);
    verify.SetStore(store.get());
    verify.Upsert(100, 200);
    verify.Validate();

    store->Stop();
    store = start_store(false);
    verify.SetStore(store.get());
    verify.Scan(0, 200);
    verify.Validate();

    store->Stop();
    store = start_store(true);
    verify.SetStore(store.get());
    verify.Scan(0, 200);
    verify.Validate();

    store->Stop();
    store.reset();
    CleanupStore(base_opts);
}

// Requests submitted concurrently with Stop() must all complete: none may be
// stranded in a shard queue whose consumer exited, and Stop() must not crash on
// the shards_ vector. Before the fix, a submitter racing Stop() could index a
// torn-down shards_ (partition_id_ % 0 -> SIGFPE) or enqueue into a queue that
// was never drained, hanging its caller forever. Each iteration submits from a
// separate thread while the main thread stops; then Start() again (exercises
// shards_ retention + rebuild). ExecAsyn is non-blocking, so a regression shows
// up as a crash or an accepted-but-not-done request, never as a test hang.
TEST_CASE("requests racing Stop all complete", "[persist][shutdown]")
{
    eloqstore::EloqStore *store = InitStore(default_opts);

    constexpr int kIters = 8;
    constexpr int kReqs = 400;
    for (int iter = 0; iter < kIters; ++iter)
    {
        if (iter > 0)
        {
            REQUIRE(store->Start(eloqstore::MainBranchName, 0) ==
                    eloqstore::KvError::NoError);
        }

        std::vector<eloqstore::BatchWriteRequest> reqs(kReqs);
        std::vector<char> accepted(kReqs, 0);
        std::atomic<int> submitted{0};

        std::thread submitter(
            [&]
            {
                for (int i = 0; i < kReqs; ++i)
                {
                    std::vector<eloqstore::WriteDataEntry> batch;
                    batch.emplace_back(Key(i),
                                       std::to_string(i),
                                       1,
                                       eloqstore::WriteOp::Upsert);
                    reqs[i].SetArgs(
                        eloqstore::TableIdent{"race", static_cast<uint32_t>(i)},
                        std::move(batch));
                    accepted[i] = store->ExecAsyn(&reqs[i]) ? 1 : 0;
                    submitted.fetch_add(1, std::memory_order_relaxed);
                }
            });

        // Let the submitter get underway so Stop() genuinely races in-flight
        // submissions rather than completing before the thread ramps up.
        while (submitted.load(std::memory_order_relaxed) < kReqs / 4)
        {
            std::this_thread::yield();
        }
        store->Stop();
        submitter.join();

        // Every accepted request completed (processed or drained NotRunning).
        for (int i = 0; i < kReqs; ++i)
        {
            if (accepted[i])
            {
                REQUIRE(reqs[i].IsDone());
            }
        }
    }
}

TEST_CASE("a partition in a format the binary does not know is refused",
          "[persist][format-guard]")
{
    using eloqstore::KvError;
    using eloqstore::ManifestBuilder;
    eloqstore::EloqStore *store = InitStore(default_opts);
    const eloqstore::TableIdent tbl_id = {"format-guard", 1};
    auto write = [&](size_t begin, size_t end)
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        for (size_t idx = begin; idx < end; ++idx)
        {
            entries.emplace_back(
                Key(idx), std::to_string(idx), 1, eloqstore::WriteOp::Upsert);
        }
        eloqstore::BatchWriteRequest req;
        req.SetArgs(tbl_id, std::move(entries));
        store->ExecSync(&req);
        return req.Error();
    };
    auto read = [&](size_t idx)
    {
        eloqstore::ReadRequest req;
        req.SetArgs(tbl_id, Key(idx));
        store->ExecSync(&req);
        return req.Error();
    };
    auto scan = [&]
    {
        eloqstore::ScanRequest req;
        req.SetArgs(tbl_id, Key(0), Key(10));
        store->ExecSync(&req);
        return req.Error();
    };
    auto slurp = [](const std::string &path)
    {
        std::ifstream in(path, std::ios::binary);
        REQUIRE(in);
        return std::string(std::istreambuf_iterator<char>(in), {});
    };
    auto spit = [](const std::string &path, const std::string &bytes)
    {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
        REQUIRE(out);
    };

    REQUIRE(write(0, 10) == KvError::NoError);
    store->Stop();

    // Make the manifest look as a newer binary would leave it: the first
    // record, the snapshot, gets one more section at its end. The records
    // after it stay as they are.
    const std::string path =
        std::string(test_path) + '/' + tbl_id.ToString() + '/' +
        eloqstore::BranchManifestFileName(eloqstore::MainBranchName, 0);
    const std::string original = slurp(path);
    REQUIRE(original.size() > ManifestBuilder::header_bytes);
    const uint32_t payload_len =
        eloqstore::DecodeFixed32(original.data() + ManifestBuilder::offset_len);
    const eloqstore::PageId root = eloqstore::DecodeFixed32(
        original.data() + ManifestBuilder::offset_root);
    const eloqstore::PageId ttl_root = eloqstore::DecodeFixed32(
        original.data() + ManifestBuilder::offset_ttl_root);
    const size_t first_record = (ManifestBuilder::header_bytes + payload_len +
                                 eloqstore::page_align - 1) &
                                ~(size_t{eloqstore::page_align} - 1);
    REQUIRE(original.size() >= first_record);
    ManifestBuilder builder;
    builder.Reset();
    builder.AppendSegmentMapping(
        original.substr(ManifestBuilder::header_bytes, payload_len) +
        std::string("\x01unknown section"));
    const std::string newer = std::string(builder.Finalize(root, ttl_root)) +
                              original.substr(first_record);
    spit(path, newer);

    // Every request on the partition fails with the status, and the
    // partition's manifest is left as it was found.
    REQUIRE(store->Start(eloqstore::MainBranchName, 0) == KvError::NoError);
    REQUIRE(read(0) == KvError::UnsupportedFormat);
    REQUIRE(scan() == KvError::UnsupportedFormat);
    REQUIRE(write(10, 20) == KvError::UnsupportedFormat);
    REQUIRE(read(0) == KvError::UnsupportedFormat);
    store->Stop();
    REQUIRE(slurp(path) == newer);

    // With the manifest it had before, the partition holds what was written.
    spit(path, original);
    REQUIRE(store->Start(eloqstore::MainBranchName, 0) == KvError::NoError);
    REQUIRE(read(0) == KvError::NoError);
    REQUIRE(read(9) == KvError::NoError);
    REQUIRE(read(10) == KvError::NotFound);
    REQUIRE(scan() == KvError::NoError);
    REQUIRE(write(10, 20) == KvError::NoError);
    REQUIRE(read(10) == KvError::NoError);
}
