/**
 * @file kv_separation.cpp
 * @brief Tests of the separated layout (KvOptions::kv_separation): leaves
 * that hold a pointer for each value (key pages), entries appended to value
 * files in write order, values larger than a page continued in the pages
 * that follow their entry, and the manifest section that records the data
 * stream.
 *
 * MapVerifier checks every read, floor and scan against an in-memory map, so
 * a test that drives it over a separated partition is a differential test
 * against the expected contents.
 */

#include <algorithm>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "coding.h"
#include "common.h"
#include "storage/root_meta.h"
#include "test_utils.h"

using eloqstore::KvError;
using test_util::MapVerifier;

namespace
{
/**
 * @brief Options of a local store whose new partitions use the separated
 * layout. Value files hold 256 pages (1 MiB), so a modest workload spans
 * several of them. Data files hold 512 pages: the two sizes differ on
 * purpose, so that a position split by the size of the wrong kind of file
 * lands in the wrong place and fails the test.
 *
 * With ELOQ_TEST_KEY_LOG set, the partitions also log the changes to their key
 * pages (SetKeyLogFromEnvironment).
 * @return The options.
 */
eloqstore::KvOptions SeparatedOpts()
{
    eloqstore::KvOptions opts = append_opts;
    opts.kv_separation = true;
    opts.pages_per_file_shift = 9;
    opts.value_pages_per_file_shift = 8;
    SetKeyLogFromEnvironment(opts);
    return opts;
}

/**
 * @brief Check the size of every data file and value file of a store: none
 * is larger than its kind's file size. A position split by the size of the
 * other kind writes past that limit when the other kind's files are larger.
 * @param opts Options of the store.
 * @param[out] data_files Number of data files seen.
 * @param[out] value_files Number of value files seen.
 */
void RequireFileSizes(const eloqstore::KvOptions &opts,
                      size_t &data_files,
                      size_t &value_files)
{
    data_files = 0;
    value_files = 0;
    for (const std::string &store_path : opts.store_path)
    {
        for (const auto &entry :
             std::filesystem::recursive_directory_iterator(store_path))
        {
            if (!entry.is_regular_file())
            {
                continue;
            }
            const std::string name = entry.path().filename().string();
            // Every file is preallocated when it is created, so its length
            // is the full size of its kind whatever has been written to it.
            if (name.rfind("value_", 0) == 0)
            {
                REQUIRE(entry.file_size() == opts.ValueFileSize());
                ++value_files;
            }
            else if (name.rfind("data_", 0) == 0)
            {
                REQUIRE(entry.file_size() == opts.DataFileSize());
                ++data_files;
            }
        }
    }
}

/**
 * @brief Count the files of a store whose name starts with a prefix.
 * @param opts Options of the store.
 * @param prefix File name prefix, for example "value_".
 * @param dir_name When not empty, count only files whose directory has this
 * name (a partition directory).
 * @return Number of matching regular files.
 */
size_t CountFiles(const eloqstore::KvOptions &opts,
                  const std::string &prefix,
                  const std::string &dir_name = {})
{
    size_t cnt = 0;
    for (const std::string &store_path : opts.store_path)
    {
        if (!std::filesystem::exists(store_path))
        {
            continue;
        }
        for (const auto &entry :
             std::filesystem::recursive_directory_iterator(store_path))
        {
            if (!entry.is_regular_file())
            {
                continue;
            }
            if (!dir_name.empty() &&
                entry.path().parent_path().filename().string() != dir_name)
            {
                continue;
            }
            if (entry.path().filename().string().rfind(prefix, 0) == 0)
            {
                ++cnt;
            }
        }
    }
    return cnt;
}

/**
 * @brief Run file GC on a partition and wait for it.
 * @param store The store.
 * @param tbl_id The partition.
 */
void RunFileGc(eloqstore::EloqStore *store, const eloqstore::TableIdent &tbl_id)
{
    eloqstore::FileGcRequest req;
    req.SetTableId(tbl_id);
    store->ExecSync(&req);
    REQUIRE(req.Error() == KvError::NoError);
}

/**
 * @brief Run a compaction task on a partition and wait for it. For a
 * partition in the separated layout that is data-page GC, then the pass over
 * the data files, then file GC.
 * @param store The store.
 * @param tbl_id The partition.
 */
void RunCompact(eloqstore::EloqStore *store,
                const eloqstore::TableIdent &tbl_id)
{
    eloqstore::CompactRequest req;
    req.SetTableId(tbl_id);
    store->ExecSync(&req);
    REQUIRE(req.Error() == KvError::NoError);
}

/**
 * @brief Stop and start a store on the same files.
 * @param store The store to restart.
 */
void Restart(eloqstore::EloqStore *store)
{
    store->Stop();
    REQUIRE(store->Start(eloqstore::MainBranchName, 0) == KvError::NoError);
}
}  // namespace

TEST_CASE("kv separation: writes, reads, floors and scans", "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);

    verify.Upsert(0, 2000);
    // The entries are in value files; the data files hold the tree.
    REQUIRE(CountFiles(opts, "value_") > 0);
    REQUIRE(CountFiles(opts, "data_") > 0);

    for (uint64_t key : {0, 1, 999, 1998, 1999})
    {
        verify.Read(key);
        verify.Floor(key);
    }
    verify.Scan(0, 2000);
    verify.Scan(500, 700, 37);

    // Updates and deletes spread over the key space, then a mixed batch.
    verify.Upsert(300, 900);
    verify.Delete(100, 400);
    verify.WriteRnd(0, 3000);
    verify.WriteRnd(1000, 5000, 40, 60);
    verify.Validate();
    for (uint64_t key = 0; key < 5000; key += 97)
    {
        verify.Read(key);
        verify.Floor(key);
    }
}

TEST_CASE("kv separation: contents survive a restart", "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);

    verify.Upsert(0, 3000);
    verify.WriteRnd(0, 3000);
    Restart(store);
    verify.Validate();

    // The data stream continues where the manifest says it ended, and the
    // live table still matches the pointers: retiring entries written before
    // the restart must not underflow it.
    verify.WriteRnd(0, 4000, 50, 80);
    verify.Upsert(0, 4000);
    verify.Delete(0, 4000);
    verify.Validate();
    Restart(store);
    verify.Validate();
    verify.Upsert(0, 100);
    verify.Validate();
}

TEST_CASE("kv separation: many manifest records and a snapshot rewrite",
          "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    // A small manifest limit forces the manifest to be rewritten as a
    // snapshot several times, so both the log and the snapshot section are
    // replayed.
    opts.manifest_limit = 16 << 10;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    for (int round = 0; round < 40; ++round)
    {
        verify.WriteRnd(0, 2000, 30, 20);
        if (round % 10 == 9)
        {
            Restart(store);
            verify.Validate();
        }
    }
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: values larger than a page", "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);

    // From one byte over what fits in a page to several files long: a file
    // holds 256 pages here, so a 3 MiB value covers three files, and one of
    // more than 128 pages is longer than a batched page read can take.
    const uint32_t sizes[] = {
        4000, 4096, 4100, 8192, 20000, 100000, 600000, 3u << 20};
    uint64_t key = 0;
    for (uint32_t size : sizes)
    {
        verify.SetValueSize(size);
        verify.Upsert(key, key + 3);
        key += 3;
    }
    for (uint64_t k = 0; k < key; ++k)
    {
        verify.Read(k);
        verify.Floor(k);
    }
    verify.Validate();
    Restart(store);
    verify.Validate();

    // Small entries packed around large ones: an overflow entry is the last
    // entry of a page that already holds others.
    verify.SetValueSize(100);
    verify.Upsert(100, 200);
    verify.SetValueSize(9000);
    verify.Upsert(150, 160);
    verify.SetValueSize(50);
    verify.Upsert(155, 300);
    verify.Validate();

    // Replacing and deleting large values needs no read of their pages; the
    // live table must stay exact through it.
    verify.SetValueSize(30);
    verify.Upsert(0, key);
    verify.Delete(100, 300);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: empty values stay in the key page", "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);

    eloqstore::BatchWriteRequest write;
    std::vector<eloqstore::WriteDataEntry> batch;
    batch.emplace_back("a", "", 1, eloqstore::WriteOp::Upsert);
    batch.emplace_back("b", "", 1, eloqstore::WriteOp::Upsert);
    write.SetArgs(test_tbl_id, std::move(batch));
    store->ExecSync(&write);
    REQUIRE(write.Error() == KvError::NoError);
    // Nothing was appended to the data stream.
    REQUIRE(CountFiles(opts, "value_") == 0);

    eloqstore::ReadRequest read;
    read.SetArgs(test_tbl_id, "a");
    store->ExecSync(&read);
    REQUIRE(read.Error() == KvError::NoError);
    REQUIRE(read.value_.empty());

    // An empty value replaced by a value, and the other way round.
    std::vector<eloqstore::WriteDataEntry> batch2;
    batch2.emplace_back("a", "now-a-value", 2, eloqstore::WriteOp::Upsert);
    write.SetArgs(test_tbl_id, std::move(batch2));
    store->ExecSync(&write);
    REQUIRE(write.Error() == KvError::NoError);
    REQUIRE(CountFiles(opts, "value_") == 1);
    store->ExecSync(&read);
    REQUIRE(read.Error() == KvError::NoError);
    REQUIRE(read.value_ == "now-a-value");

    std::vector<eloqstore::WriteDataEntry> batch3;
    batch3.emplace_back("a", "", 3, eloqstore::WriteOp::Upsert);
    write.SetArgs(test_tbl_id, std::move(batch3));
    store->ExecSync(&write);
    REQUIRE(write.Error() == KvError::NoError);
    store->ExecSync(&read);
    REQUIRE(read.Error() == KvError::NoError);
    REQUIRE(read.value_.empty());
}

TEST_CASE("kv separation: an update of a cached key page reads no leaf",
          "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    // The option is off: key pages are cached regardless.
    REQUIRE_FALSE(opts.enable_data_page_cache);
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoValidate(false);

    verify.Upsert(0, 2000);
    // Every key page was cached when it was written. Rewriting them all
    // finds each one in the cache.
    store->ResetDataCacheCounters();
    verify.Upsert(0, 2000);
    REQUIRE(store->DataCacheMisses() == 0);
    REQUIRE(store->DataCacheHits() > 0);

    store->ResetDataCacheCounters();
    verify.Delete(500, 1500);
    verify.WriteRnd(0, 2000);
    REQUIRE(store->DataCacheMisses() == 0);
    verify.Validate();
}

TEST_CASE("kv separation: compressed values", "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.enable_compression = true;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);

    verify.SetValueSize(200);
    verify.Upsert(0, 1500);
    verify.SetValueSize(20000);
    verify.Upsert(1500, 1520);
    verify.WriteRnd(0, 1500);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: truncate", "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);

    verify.Upsert(0, 3000);
    verify.SetValueSize(12000);
    verify.Upsert(2000, 2020);
    verify.Truncate(1500);
    verify.Validate();
    verify.SetValueSize(40);
    verify.Upsert(1000, 2500);
    verify.Validate();
    verify.Truncate(0, true);
    verify.Validate();
    // The partition is empty and still usable.
    verify.Upsert(0, 500);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: entries with a TTL", "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    // Long TTLs: nothing expires during the test, so the comparison with the
    // expected contents is exact. The TTL tree is written alongside.
    verify.SetMaxTTL(3600 * 1000);

    verify.WriteRnd(0, 3000, 10, 80);
    verify.WriteRnd(0, 3000, 30, 50);
    verify.Validate();
    Restart(store);
    verify.Validate();
    verify.WriteRnd(0, 3000, 60, 90);
    verify.Validate();
}

TEST_CASE("kv separation: value files with no live entry are deleted",
          "[kv_separation]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    // About 4 MiB of entries: four value files of 1 MiB, the last one the
    // active tail.
    verify.SetValueSize(2000);
    verify.Upsert(0, 2000);
    const size_t first_round = CountFiles(opts, "value_");
    REQUIRE(first_round >= 3);

    // Replace every value. The files written first hold nothing live any
    // more and have left the live table; file GC deletes them. (File GC may
    // also have been requested in the background already, since so many
    // files died at once; the explicit pass makes the outcome certain.)
    verify.Upsert(0, 2000);
    RunFileGc(store, test_tbl_id);
    const size_t after_gc = CountFiles(opts, "value_");
    // Without the deletion there would be about twice first_round files.
    REQUIRE(after_gc <= first_round + 1);
    verify.Validate();

    // The live table and the files agree after a restart, and file GC then
    // deletes nothing that is still needed.
    Restart(store);
    RunFileGc(store, test_tbl_id);
    REQUIRE(CountFiles(opts, "value_") == after_gc);
    verify.Validate();

    // With the whole partition truncated no entry is live. Only the active
    // tail of the data stream may remain.
    verify.Truncate(0, true);
    RunFileGc(store, test_tbl_id);
    REQUIRE(CountFiles(opts, "value_") <= 1);
    verify.Validate();

    verify.SetValueSize(500);
    verify.Upsert(0, 1000);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: dead value files are deleted without a compaction",
          "[kv_separation][gc]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    verify.SetValueSize(2000);
    verify.Upsert(0, 4000);
    const size_t loaded = CountFiles(opts, "value_");
    REQUIRE(loaded >= 7);

    // Replace every value in one batch. Every file of the load dies at once:
    // none is ever a victim of data-page GC, and the commit asks for file GC
    // by itself, because far more than one eighth of the files are dead.
    verify.Upsert(0, 4000);
    size_t files = CountFiles(opts, "value_");
    for (int i = 0; i < 100 && files > loaded + 2; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        files = CountFiles(opts, "value_");
    }
    REQUIRE(files <= loaded + 2);
    verify.Validate();
}

TEST_CASE("kv separation: data-page GC collects half-dead value files",
          "[kv_separation][gc]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    REQUIRE(opts.file_amplify_factor == 2);
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    // About 8 MiB of entries in 1 MiB value files.
    verify.SetValueSize(2000);
    verify.Upsert(0, 4000);
    const size_t loaded = CountFiles(opts, "value_");
    REQUIRE(loaded >= 7);

    // Replace about 70 percent of the values, spread over the key space.
    // Every file written by the load is then about 30 percent live: under
    // one half, so a victim.
    verify.WriteRnd(0, 4000, 0, 70);
    verify.Validate();

    // That commit flags the partition for compaction, which may already have
    // run in the background; the explicit round makes the outcome certain.
    RunCompact(store, test_tbl_id);
    // The victims were emptied and deleted; their live entries, about 30
    // percent of the load, were packed into new files. The partition holds
    // as many live bytes as after the load, so about as many files. Without
    // GC it would hold the load's files plus 70 percent as many again.
    const size_t after_gc = CountFiles(opts, "value_");
    REQUIRE(after_gc <= loaded + 2);
    verify.Validate();
    for (uint64_t key = 0; key < 4000; key += 61)
    {
        verify.Read(key);
        verify.Floor(key);
    }

    // A second round finds nothing left to collect.
    RunCompact(store, test_tbl_id);
    REQUIRE(CountFiles(opts, "value_") == after_gc);
    verify.Validate();

    // The relocated entries and the live table survive a restart, and the
    // partition keeps working after it.
    Restart(store);
    verify.Validate();
    verify.WriteRnd(0, 4000, 30, 50);
    RunCompact(store, test_tbl_id);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: data-page GC relocates values larger than a page",
          "[kv_separation][gc]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    // Large values between small ones. A file holds 256 pages, so the
    // 600 KB values cross file boundaries and the 3 MiB ones cover whole
    // files: victims begin in the middle of a value, and values run past the
    // end of a victim.
    verify.SetValueSize(1500);
    verify.Upsert(0, 1500);
    verify.SetValueSize(20000);
    verify.Upsert(2000, 2040);
    verify.SetValueSize(1500);
    verify.Upsert(3000, 3600);
    verify.SetValueSize(600000);
    verify.Upsert(4000, 4006);
    verify.SetValueSize(1500);
    verify.Upsert(5000, 5600);
    verify.SetValueSize(3u << 20);
    verify.Upsert(6000, 6002);
    verify.SetValueSize(1500);
    verify.Upsert(7000, 7400);
    verify.Validate();
    const size_t loaded = CountFiles(opts, "value_");

    // Kill most of the small entries and some of the large ones, so the files
    // around the surviving large values become victims.
    verify.Delete(0, 1400);
    verify.Delete(3000, 3550);
    verify.Delete(5000, 5550);
    verify.Delete(7000, 7350);
    verify.Delete(2000, 2030);
    verify.Delete(4000, 4003);
    verify.Delete(6000, 6001);
    verify.Validate();

    RunCompact(store, test_tbl_id);
    verify.Validate();
    REQUIRE(CountFiles(opts, "value_") < loaded);
    for (uint64_t key : {2030, 2039, 4003, 4005, 6001})
    {
        verify.Read(key);
        verify.Floor(key);
    }
    Restart(store);
    verify.Validate();

    // Relocated large values can be replaced and collected again.
    verify.SetValueSize(100);
    verify.Upsert(4003, 4006);
    verify.Upsert(6001, 6002);
    RunCompact(store, test_tbl_id);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: writes, GC rounds and restarts interleaved",
          "[kv_separation][gc]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    // A small manifest limit makes the manifest switch to a new snapshot
    // between rounds, so the live table is replayed from both forms.
    opts.manifest_limit = 64 << 10;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    const uint32_t sizes[] = {40, 900, 2500, 7000, 30};
    for (int round = 0; round < 30; ++round)
    {
        verify.SetValueSize(sizes[round % 5]);
        // Compaction is also triggered in the background by these commits;
        // the explicit rounds below run in the same write queue.
        verify.WriteRnd(0, 3000, 25, 40);
        if (round % 3 == 2)
        {
            RunCompact(store, test_tbl_id);
            verify.Validate();
        }
        if (round % 10 == 9)
        {
            Restart(store);
            verify.Validate();
        }
    }
    RunCompact(store, test_tbl_id);
    RunFileGc(store, test_tbl_id);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("kv separation: a GC round hands the partition to a waiting write",
          "[kv_separation][gc]")
{
    const eloqstore::TableIdent tbl{"gcyield", 0};
    // Value files left after the round, without and with a write waiting.
    size_t files_after[2] = {0, 0};
    for (int write_waiting = 0; write_waiting < 2; ++write_waiting)
    {
        eloqstore::KvOptions opts = SeparatedOpts();
        // No GC while the garbage is made: the round under test is the first.
        opts.file_amplify_factor = 100;
        StopSharedStore();
        CleanupLocalStore(opts);
        MapVerifier verify(tbl, nullptr);
        verify.SetAutoClean(false);
        verify.SetAutoValidate(false);
        // One 3000-byte value per page, so 256 per 1 MiB value file and a
        // full file is about three quarters live bytes.
        verify.SetValueSize(3000);
        {
            eloqstore::EloqStore store(opts);
            REQUIRE(store.Start(eloqstore::MainBranchName, 0) ==
                    KvError::NoError);
            verify.SetStore(&store);
            // Twelve files. Then four of every five keys of the first ten
            // are replaced: those ten files are left one fifth live, and the
            // replacements fill eight more files.
            verify.Upsert(0, 3072);
            for (uint64_t key = 0; key < 2560; key += 5)
            {
                verify.Upsert(key + 1, key + 5);
            }
            verify.Validate();
            store.Stop();
        }

        // With the factor back at 2 the ten files are victims and the sealed
        // files are over the threshold, by the gain of about three of them.
        opts.file_amplify_factor = 2;
        eloqstore::EloqStore store(opts);
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        verify.SetStore(&store);
        const size_t before = CountFiles(opts, "value_", "gcyield.0");
        REQUIRE(before >= 18);

        eloqstore::CompactRequest compact;
        compact.SetTableId(tbl);
        REQUIRE(store.ExecAsyn(&compact));
        if (write_waiting != 0)
        {
            // Queued behind the round while it scans its first victims. One
            // page in the tail file: it seals nothing, so its own commit
            // does not take the partition over the threshold again.
            verify.Upsert(9000, 9001);
        }
        compact.Wait();
        REQUIRE(compact.Error() == KvError::NoError);
        files_after[write_waiting] = CountFiles(opts, "value_", "gcyield.0");
        REQUIRE(files_after[write_waiting] < before);

        verify.Validate();
        for (uint64_t key : {0, 1, 5, 2559, 2560, 3071})
        {
            verify.Read(key);
            verify.Floor(key);
        }
        // What the round left is still readable after a restart, and the
        // partition keeps working: later rounds collect the rest.
        store.Stop();
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        verify.Validate();
        for (uint64_t key = 0; key < 2560; key += 5)
        {
            verify.Upsert(key + 1, key + 5);
        }
        RunCompact(&store, tbl);
        verify.Validate();
        store.Stop();
    }
    // Alone, the round collects all ten victims. With a write waiting it
    // stops once the sealed files are back under the threshold, after about
    // four of them, so at least three more files are left.
    REQUIRE(files_after[1] >= files_after[0] + 3);
}

TEST_CASE(
    "kv separation: a compaction round collects a limited number of files",
    "[kv_separation][gc]")
{
    using Stats = eloqstore::KvSeparationStats;
    /** How the round is started, and whether the limit applies to it. */
    struct Case
    {
        bool key_log_;   ///< KvOptions::key_log.
        bool explicit_;  ///< Started by a CompactRequest, not by the store.
        bool limited_;   ///< Whether max_compact_value_files applies.
    };
    for (const Case c : {Case{true, false, true},
                         Case{true, true, false},
                         Case{false, false, false}})
    {
        CAPTURE(c.key_log_, c.explicit_);
        const eloqstore::TableIdent tbl{"gcfiles", 0};
        eloqstore::KvOptions opts = SeparatedOpts();
        opts.key_log = c.key_log_;
        // At least 1 MB: the log must not fill up during the test.
        opts.key_log_limit = 0;
        opts.max_compact_value_files = 2;
        // No GC while the garbage is made.
        opts.file_amplify_factor = 100;
        StopSharedStore();
        CleanupLocalStore(opts);
        MapVerifier verify(tbl, nullptr);
        verify.SetAutoClean(false);
        verify.SetAutoValidate(false);
        verify.SetValueSize(3000);
        {
            eloqstore::EloqStore store(opts);
            REQUIRE(store.Start(eloqstore::MainBranchName, 0) ==
                    KvError::NoError);
            verify.SetStore(&store);
            // Ten of twelve files are left one fifth live (see the first test
            // of waiting writes).
            verify.Upsert(0, 3072);
            for (uint64_t key = 0; key < 2560; key += 5)
            {
                verify.Upsert(key + 1, key + 5);
            }
            store.Stop();
        }

        // Over the threshold by the gain of about three of the ten victims.
        opts.file_amplify_factor = 2;
        eloqstore::EloqStore store(opts);
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        verify.SetStore(&store);
        if (c.explicit_)
        {
            RunCompact(&store, tbl);
        }
        else
        {
            // Its commit asks for the first round. No other write follows, so
            // the store has to ask for the next one itself.
            verify.Upsert(9000, 9001);
        }
        const uint64_t rounds_expected = c.limited_ ? 2 : 1;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(60);
        eloqstore::KvSeparationStats stats;
        int stable = 0;
        while (stable < 10 && std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            const eloqstore::KvSeparationStats now =
                store.GetKvSeparationStats();
            const bool moved = now[Stats::kValueGcReclaimedBytes] !=
                               stats[Stats::kValueGcReclaimedBytes];
            stats = now;
            stable = !moved && now[Stats::kValueGcRounds] >= rounds_expected
                         ? stable + 1
                         : 0;
        }
        const uint64_t rounds = stats[Stats::kValueGcRounds];
        const uint64_t victims = stats[Stats::kValueGcVictims];
        CAPTURE(rounds, victims);
        if (c.limited_)
        {
            // Full rounds until the partition is under the threshold.
            REQUIRE(rounds >= 2);
            REQUIRE(victims == 2 * rounds);
            REQUIRE(victims < 10);
            REQUIRE(stats[Stats::kValueGcRoundsEndedEarly] == rounds);
            // Each round logged the new places of the values and wrote no key
            // page, which is what makes small rounds cheap.
            REQUIRE(stats[Stats::kKeyLogParts] >= rounds);
            REQUIRE(stats[Stats::kKeyLogPagesWrittenBack] == 0);
        }
        else
        {
            REQUIRE(rounds == 1);
            REQUIRE(victims == 10);
        }
        verify.Validate();
        store.Stop();
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        verify.Validate();
        store.Stop();
    }
}

TEST_CASE("kv separation: a compaction round does not keep the disk for long",
          "[kv_separation][gc]")
{
    using Stats = eloqstore::KvSeparationStats;
    // Whether another partition on the same disk keeps writing.
    for (const bool others_write : {false, true})
    {
        CAPTURE(others_write);
        eloqstore::KvOptions opts = SeparatedOpts();
        opts.num_threads = 1;
        opts.key_log = true;
        opts.key_log_limit = 0;
        opts.max_compact_value_files = 10'000;
        opts.max_write_tasks_per_disk = 1;
        // No GC while the garbage is made.
        opts.file_amplify_factor = 100;
        StopSharedStore();
        CleanupLocalStore(opts);
        const eloqstore::TableIdent tbl{"gcturn", 0};
        MapVerifier verify(tbl, nullptr);
        verify.SetAutoClean(false);
        verify.SetAutoValidate(false);
        verify.SetValueSize(3000);
        {
            eloqstore::EloqStore store(opts);
            REQUIRE(store.Start(eloqstore::MainBranchName, 0) ==
                    KvError::NoError);
            verify.SetStore(&store);
            // 160 files of 256 values, of which a quarter stays.
            constexpr uint64_t kGarbage = 1'000'000;
            for (uint64_t file = 0; file < 160; ++file)
            {
                verify.Upsert(file * 64, (file + 1) * 64);
                verify.Upsert(kGarbage + file * 192,
                              kGarbage + (file + 1) * 192);
            }
            verify.Delete(kGarbage, kGarbage + 160 * 192);
            store.Stop();
        }

        // To get under the threshold, more than 120 files have to go, which
        // means to write more than 30 MB: nearly two turns.
        opts.file_amplify_factor = 2;
        eloqstore::EloqStore store(opts);
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        verify.SetStore(&store);
        std::atomic<bool> stop{false};
        std::atomic<uint64_t> other_writes{0};
        std::thread others;
        if (others_write)
        {
            others = std::thread(
                [&]
                {
                    while (!stop.load(std::memory_order_relaxed))
                    {
                        std::vector<eloqstore::WriteDataEntry> batch;
                        batch.emplace_back(test_util::Key(other_writes.load()),
                                           "value",
                                           1,
                                           eloqstore::WriteOp::Upsert);
                        eloqstore::BatchWriteRequest req;
                        req.SetArgs({"gcturn", 1}, std::move(batch));
                        store.ExecSync(&req);
                        if (req.Error() != KvError::NoError)
                        {
                            break;
                        }
                        other_writes.fetch_add(1);
                    }
                });
        }
        // Its commit asks for the first round.
        verify.Upsert(500'000, 500'001);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(60);
        uint64_t reclaimed = 0;
        int stable = 0;
        while (stable < 10 && std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            const uint64_t now =
                store.GetKvSeparationStats()[Stats::kValueGcReclaimedBytes];
            stable = now == reclaimed && now > 0 ? stable + 1 : 0;
            reclaimed = now;
        }
        stop.store(true);
        if (others.joinable())
        {
            others.join();
        }
        const eloqstore::KvSeparationStats stats = store.GetKvSeparationStats();
        CAPTURE(stats[Stats::kValueGcRounds], stats[Stats::kValueGcVictims]);
        CAPTURE(other_writes.load());
        REQUIRE(stats[Stats::kValueGcVictims] > 120);
        if (others_write)
        {
            // One turn is 16 MB, that is 64 files.
            REQUIRE(other_writes.load() > 10);
            REQUIRE(stats[Stats::kValueGcRounds] >= 2);
            REQUIRE(stats[Stats::kValueGcRounds] <= 4);
            REQUIRE(stats[Stats::kValueGcRoundsEndedEarly] >= 1);
        }
        else
        {
            // Nobody waits, so the round does it all.
            REQUIRE(stats[Stats::kValueGcRounds] == 1);
        }
        verify.Validate();
        store.Stop();
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        verify.Validate();
        store.Stop();
    }
}

TEST_CASE("kv separation: one compaction round at a time per shard",
          "[kv_separation][gc]")
{
    constexpr uint32_t kPartitions = 4;
    // Value files each partition is left with, without and with the limit.
    std::vector<size_t> files_after[2];
    for (uint32_t limit = 0; limit < 2; ++limit)
    {
        eloqstore::KvOptions opts = SeparatedOpts();
        // No GC while the garbage is made.
        opts.file_amplify_factor = 100;
        opts.max_compact_concurrency = limit;
        StopSharedStore();
        CleanupLocalStore(opts);
        std::vector<std::unique_ptr<MapVerifier>> verify;
        for (uint32_t part = 0; part < kPartitions; ++part)
        {
            verify.push_back(std::make_unique<MapVerifier>(
                eloqstore::TableIdent{"gclimit", part}, nullptr));
            verify.back()->SetAutoClean(false);
            verify.back()->SetAutoValidate(false);
            verify.back()->SetValueSize(3000);
        }
        {
            eloqstore::EloqStore store(opts);
            REQUIRE(store.Start(eloqstore::MainBranchName, 0) ==
                    KvError::NoError);
            // In every partition: twelve value files, ten of them left one
            // fifth live (see the test above).
            for (auto &v : verify)
            {
                v->SetStore(&store);
                v->Upsert(0, 3072);
                for (uint64_t key = 0; key < 2560; key += 5)
                {
                    v->Upsert(key + 1, key + 5);
                }
            }
            store.Stop();
        }

        // With the factor back at 2 every partition has ten victims and is
        // over the threshold by the gain of about three of them.
        opts.file_amplify_factor = 2;
        eloqstore::EloqStore store(opts);
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        std::vector<size_t> before(kPartitions);
        for (uint32_t part = 0; part < kPartitions; ++part)
        {
            verify[part]->SetStore(&store);
            before[part] =
                CountFiles(opts, "value_", "gclimit." + std::to_string(part));
            REQUIRE(before[part] >= 18);
        }

        // One small write to every partition at the same time. Each commit
        // finds its partition over the threshold and asks for a round, while
        // the round of the first one has barely begun. Nothing is written
        // after that: a partition that had to wait gets its round only
        // because the shard starts it when another round ends.
        {
            std::vector<std::thread> writers;
            for (auto &v : verify)
            {
                writers.emplace_back([&v] { v->Upsert(9000, 9001); });
            }
            for (std::thread &writer : writers)
            {
                writer.join();
            }
        }

        // Wait until every partition has had its round and the file counts
        // have stopped moving.
        std::vector<size_t> after(kPartitions, 0);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(120);
        int stable = 0;
        while (stable < 10 && std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            bool all_collected = true;
            bool moved = false;
            for (uint32_t part = 0; part < kPartitions; ++part)
            {
                const size_t now = CountFiles(
                    opts, "value_", "gclimit." + std::to_string(part));
                moved = moved || now != after[part];
                after[part] = now;
                all_collected = all_collected && now < before[part];
            }
            stable = all_collected && !moved ? stable + 1 : 0;
        }
        for (uint32_t part = 0; part < kPartitions; ++part)
        {
            INFO("limit " << limit << ", partition " << part << ": "
                          << before[part] << " -> " << after[part]);
            REQUIRE(after[part] < before[part]);
        }
        files_after[limit] = after;

        for (auto &v : verify)
        {
            v->Validate();
            for (uint64_t key : {0, 1, 5, 2559, 2560, 3071, 9000})
            {
                v->Read(key);
            }
        }
        // What the rounds left is readable after a restart, and every
        // partition keeps working: an explicit round collects the rest.
        store.Stop();
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        for (uint32_t part = 0; part < kPartitions; ++part)
        {
            verify[part]->Validate();
            for (uint64_t key = 0; key < 2560; key += 5)
            {
                verify[part]->Upsert(key + 1, key + 5);
            }
            RunCompact(&store, eloqstore::TableIdent{"gclimit", part});
            verify[part]->Validate();
        }
        store.Stop();
    }

    // Without a limit the four rounds run together and nobody waits: each
    // collects all ten victims, so the partitions end alike.
    const auto [min0, max0] =
        std::minmax_element(files_after[0].begin(), files_after[0].end());
    REQUIRE(*max0 - *min0 <= 1);
    // With one round at a time, a round ends once its partition is back
    // under the threshold, after about four victims, as long as another
    // partition waits. The last one has nobody waiting and collects all ten.
    const auto [min1, max1] =
        std::minmax_element(files_after[1].begin(), files_after[1].end());
    REQUIRE(*max1 >= *min1 + 3);
    REQUIRE(*min1 <= *max0 + 1);
}

TEST_CASE("kv separation: value files have their own size", "[kv_separation]")
{
    // The default is 8 MiB value files, whatever the data file size is.
    {
        const eloqstore::KvOptions defaults;
        REQUIRE(defaults.value_pages_per_file_shift == 11);
        REQUIRE(defaults.ValueFileSize() == size_t{8} << 20);
        REQUIRE(defaults.ValueFileSize() != defaults.DataFileSize());
    }

    // 1 MiB data files and 128 KiB value files: 32 pages, so even this small
    // load fills many value files, and a 600 KB value covers several.
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.pages_per_file_shift = 8;
    opts.value_pages_per_file_shift = 5;
    REQUIRE(opts.ValueFileSize() == size_t{128} << 10);
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    verify.SetValueSize(1000);
    verify.Upsert(0, 3000);
    verify.SetValueSize(20000);
    verify.Upsert(4000, 4020);
    verify.SetValueSize(600000);
    verify.Upsert(5000, 5003);
    verify.SetValueSize(1000);
    verify.Upsert(6000, 6500);
    verify.Validate();
    for (uint64_t key : {0, 1499, 2999, 4000, 4019, 5000, 5002, 6000, 6499})
    {
        verify.Read(key);
        verify.Floor(key);
    }

    // About 5.5 MiB of values in 128 KiB files, none larger than that on
    // disk: with value positions split by the data file size there would be
    // a handful of files of up to 1 MiB.
    size_t data_files = 0;
    size_t value_files = 0;
    RequireFileSizes(opts, data_files, value_files);
    REQUIRE(data_files > 0);
    REQUIRE(value_files >= 40);

    Restart(store);
    verify.Validate();

    // Data-page GC reads the victims by the value file size too: kill most
    // of the small values, so their files become victims around the large
    // ones.
    verify.Delete(0, 2700);
    verify.Delete(6000, 6450);
    verify.Delete(5000, 5001);
    verify.Validate();
    RunCompact(store, test_tbl_id);
    verify.Validate();
    size_t value_files_after = 0;
    RequireFileSizes(opts, data_files, value_files_after);
    REQUIRE(value_files_after < value_files);
    for (uint64_t key : {2700, 2999, 4000, 4019, 5001, 5002, 6450, 6499})
    {
        verify.Read(key);
        verify.Floor(key);
    }

    Restart(store);
    verify.Validate();
    verify.SetValueSize(1000);
    verify.Upsert(0, 1000);
    verify.Validate();
    RequireFileSizes(opts, data_files, value_files_after);
}

TEST_CASE("kv separation: the layout is fixed when a partition is created",
          "[kv_separation]")
{
    const eloqstore::TableIdent classic_tbl{"classic", 0};
    const eloqstore::TableIdent separated_tbl{"separated", 0};

    // A store with the option off creates a classic partition.
    eloqstore::KvOptions opts = append_opts;
    // 1 MiB value files, as in the other tests, once the option is on.
    opts.value_pages_per_file_shift = 8;
    StopSharedStore();
    CleanupLocalStore(opts);
    {
        eloqstore::EloqStore store(opts);
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        MapVerifier verify(classic_tbl, &store);
        verify.SetAutoClean(false);
        verify.Upsert(0, 500);
        store.Stop();
    }
    REQUIRE(CountFiles(opts, "value_") == 0);

    // Turned on later, the option affects only partitions created afterwards.
    opts.kv_separation = true;
    {
        eloqstore::EloqStore store(opts);
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        MapVerifier classic(classic_tbl, &store);
        classic.SetAutoClean(false);
        classic.SetAutoValidate(false);
        // A new verifier starts its timestamps at zero; move past the ones
        // already stored so its writes are not ignored as stale.
        classic.SetTimestamp(1000);
        classic.Upsert(0, 500);
        classic.Upsert(200, 800);
        classic.Validate();
        REQUIRE(CountFiles(opts, "value_", "classic.0") == 0);

        MapVerifier separated(separated_tbl, &store);
        separated.SetAutoClean(false);
        separated.Upsert(0, 500);
        REQUIRE(CountFiles(opts, "value_", "separated.0") > 0);
        store.Stop();
    }

    // Turned off again, the separated partition keeps its layout.
    opts.kv_separation = false;
    {
        eloqstore::EloqStore store(opts);
        REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
        MapVerifier separated(separated_tbl, &store);
        separated.SetAutoClean(false);
        separated.SetAutoValidate(false);
        separated.SetTimestamp(1000);
        separated.Upsert(0, 500);
        separated.Validate();
        const size_t value_files = CountFiles(opts, "value_", "separated.0");
        // Enough bytes to run past the end of the current value file.
        separated.SetValueSize(2000);
        separated.Upsert(500, 4000);
        separated.Validate();
        REQUIRE(CountFiles(opts, "value_", "separated.0") > value_files);
        store.Stop();
    }
    StopSharedStore();
    CleanupLocalStore(opts);
}

TEST_CASE("kv separation: scans read the data pages ahead together",
          "[kv_separation][scan]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoValidate(false);
    verify.SetValueSize(1000);
    // Loaded in key order: neighbouring keys share data pages, so the pages
    // a scan needs are adjacent and merge into few ranges.
    verify.Upsert(0, 3000);
    for (size_t page_entries : {size_t{1}, size_t{7}, size_t{100}, SIZE_MAX})
    {
        verify.Scan(0, 3000, page_entries);
        verify.Scan(1234, 1300, page_entries);
    }
    // A byte limit ends a page of results before the entry limit does.
    verify.Scan(0, 3000, SIZE_MAX, 4096);
    verify.Scan(100, 2900, 50, 64 * 1024);

    // Rewritten in strides, several times over: the entries of one key page
    // now point all over the data stream, one data page per entry or so, and
    // some of them into the same page.
    for (uint64_t stride : {7, 5, 3})
    {
        for (uint64_t first = 0; first < stride; first += 2)
        {
            for (uint64_t key = first; key < 3000; key += stride)
            {
                verify.Upsert(key, key + 1);
            }
        }
    }
    // Values larger than a page among them: their first page is read ahead
    // with the others, their continuation pages by the entry itself.
    verify.SetValueSize(9000);
    for (uint64_t key = 50; key < 3000; key += 211)
    {
        verify.Upsert(key, key + 1);
    }
    verify.SetValueSize(1000);
    for (size_t page_entries : {size_t{1}, size_t{7}, size_t{100}, SIZE_MAX})
    {
        verify.Scan(0, 3000, page_entries);
        verify.Scan(1234, 1300, page_entries);
    }
    verify.Scan(0, 3000, SIZE_MAX, 4096);
    verify.Scan(100, 2900, 50, 64 * 1024);
    verify.Validate();

    Restart(store);
    verify.Scan(0, 3000, 300);
    verify.Validate();
}

TEST_CASE(
    "kv separation: a manifest section the binary cannot decode is "
    "refused",
    "[kv_separation][format-guard]")
{
    using eloqstore::ManifestBuilder;
    const eloqstore::KvOptions opts = SeparatedOpts();
    StopSharedStore();
    CleanupLocalStore(opts);
    const eloqstore::TableIdent tbl{"sepguard", 0};
    eloqstore::EloqStore store(opts);
    REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
    MapVerifier verify(tbl, &store);
    verify.SetAutoClean(false);
    verify.SetValueSize(1000);
    verify.Upsert(0, 500);
    verify.Validate();
    store.Stop();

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
    auto read = [&](uint64_t key)
    {
        eloqstore::ReadRequest req;
        const std::string k = test_util::Key(key, 7);
        req.SetArgs(tbl, k);
        store.ExecSync(&req);
        return req.Error();
    };
    auto write_one = [&]
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.emplace_back(
            test_util::Key(9000, 7), "v", 1, eloqstore::WriteOp::Upsert);
        eloqstore::BatchWriteRequest req;
        req.SetArgs(tbl, std::move(entries));
        store.ExecSync(&req);
        return req.Error();
    };

    // The snapshot of a separated partition ends with the separated layout
    // section. Give it bytes after that section, as a later version of the
    // section might have.
    const std::string path =
        opts.store_path[0] + '/' + tbl.ToString() + '/' +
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
        std::string("\x01newer"));
    const std::string newer = std::string(builder.Finalize(root, ttl_root)) +
                              original.substr(first_record);
    spit(path, newer);

    REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
    REQUIRE(read(0) == KvError::UnsupportedFormat);
    REQUIRE(write_one() == KvError::UnsupportedFormat);
    store.Stop();
    REQUIRE(slurp(path) == newer);

    // With its own manifest back the partition is whole.
    spit(path, original);
    REQUIRE(store.Start(eloqstore::MainBranchName, 0) == KvError::NoError);
    verify.Validate();
    verify.Upsert(500, 600);
    verify.Validate();
    store.Stop();
}

TEST_CASE("kv separation: which store modes take the option", "[kv_separation]")
{
    using eloqstore::EloqStore;
    // A local store needs append mode.
    eloqstore::KvOptions opts = SeparatedOpts();
    REQUIRE(EloqStore::ValidateOptions(opts));
    opts.data_append_mode = false;
    REQUIRE_FALSE(EloqStore::ValidateOptions(opts));

    // So does a store that pushes its checkpoints to a backup, and the backup.
    // One that pulls the files itself does not copy value files.
    opts = append_opts;
    opts.enable_local_standby = true;
    opts.kv_separation = true;
    REQUIRE(EloqStore::ValidateOptions(opts));
    opts.standby_master_addr = "local";
    opts.standby_master_store_paths = opts.store_path;
    REQUIRE_FALSE(EloqStore::ValidateOptions(opts));
    opts.kv_separation = false;
    REQUIRE(EloqStore::ValidateOptions(opts));

    // Cloud storage takes it, given cloud buffers for a task's two upload
    // states and a reserve.
    opts = cloud_options;
    opts.kv_separation = true;
    REQUIRE(EloqStore::ValidateOptions(opts));
    opts.direct_io_buffer_pool_size = 2;
    REQUIRE_FALSE(EloqStore::ValidateOptions(opts));
}

namespace
{
/**
 * @brief Delete, in one batch, the keys of a range that a predicate picks.
 *
 * The batch goes through the verifier, so its expected contents follow.
 *
 * @param verify The verifier of the partition.
 * @param begin First key number of the range.
 * @param end One past the last key number of the range.
 * @param key_len Key length the verifier was built with.
 * @param[in,out] ts Timestamp of the deletes; must be above the timestamp of
 * every entry written so far. The verifier continues from the timestamp
 * after it, one per write, and @p ts is advanced far beyond that for the
 * next call.
 * @param pred Called with a key number; true to delete the key.
 */
template <typename Pred>
void DeleteWhere(MapVerifier &verify,
                 uint64_t begin,
                 uint64_t end,
                 uint16_t key_len,
                 uint64_t &ts,
                 Pred pred)
{
    std::vector<eloqstore::WriteDataEntry> entries;
    for (uint64_t key = begin; key < end; ++key)
    {
        if (pred(key))
        {
            entries.emplace_back(test_util::Key(key, key_len),
                                 "",
                                 ts,
                                 eloqstore::WriteOp::Delete);
        }
    }
    eloqstore::BatchWriteRequest req;
    req.SetArgs(test_tbl_id, std::move(entries));
    verify.ExecWrite(&req);
    verify.SetTimestamp(ts + 1);
    ts += 1 << 20;
}

/**
 * @brief Read every key the verifier expects with a point read.
 *
 * A point read goes down the index, so it fails for an entry that sits in a
 * key page the separators do not lead to. A scan follows the links between
 * key pages and would still find it. MapVerifier::Read is not used: it takes
 * a missing key for an expired one.
 *
 * @param store The store.
 * @param verify The verifier of the partition; none of its entries may have
 * expired.
 */
void RequirePointReads(eloqstore::EloqStore *store, const MapVerifier &verify)
{
    size_t missing = 0;
    size_t wrong = 0;
    std::string first_bad;
    for (const auto &[key, entry] : verify.DataSet())
    {
        eloqstore::ReadRequest req;
        req.SetArgs(test_tbl_id, std::string_view(key));
        store->ExecSync(&req);
        if (req.Error() != KvError::NoError)
        {
            ++missing;
        }
        else if (req.value_ != entry.value_ || req.ts_ != entry.timestamp_)
        {
            ++wrong;
        }
        else
        {
            continue;
        }
        if (first_bad.empty())
        {
            first_bad = key;
        }
    }
    INFO("first key read wrongly: " << first_bad);
    REQUIRE(missing == 0);
    REQUIRE(wrong == 0);
}

/**
 * @brief Ask for the floor of key numbers of a range and compare each answer
 * with the verifier's expected contents.
 *
 * A floor that lands on a key page with no entry at or below the key goes to
 * the page before it, so it checks the links and the separators together.
 *
 * @param store The store.
 * @param verify The verifier of the partition; none of its entries may have
 * expired.
 * @param key_len Key length the verifier was built with.
 * @param begin First key number.
 * @param end One past the last key number.
 * @param step Distance between the key numbers asked for.
 */
void RequireFloors(eloqstore::EloqStore *store,
                   const MapVerifier &verify,
                   uint16_t key_len,
                   uint64_t begin,
                   uint64_t end,
                   uint64_t step)
{
    const auto &expected = verify.DataSet();
    size_t wrong = 0;
    std::string first_bad;
    for (uint64_t num = begin; num < end; num += step)
    {
        const std::string key = test_util::Key(num, key_len);
        eloqstore::FloorRequest req;
        req.SetArgs(test_tbl_id, std::string_view(key));
        store->ExecSync(&req);
        auto it = expected.upper_bound(key);
        bool ok;
        if (it == expected.begin())
        {
            ok = req.Error() == KvError::NotFound;
        }
        else
        {
            --it;
            ok = req.Error() == KvError::NoError &&
                 req.floor_key_ == it->first && req.value_ == it->second.value_;
        }
        if (!ok)
        {
            ++wrong;
            if (first_bad.empty())
            {
                first_bad = key;
            }
        }
    }
    INFO("first key with a wrong floor: " << first_bad);
    REQUIRE(wrong == 0);
}
}  // namespace

namespace
{
/**
 * @brief Count the key pages of the test partition.
 *
 * A scan of a separated partition takes each key page it walks from the
 * page cache with one lookup, and reads data pages another way, so the
 * lookups of one scan over the whole key space are the key pages.
 *
 * @param store The store.
 * @param verify The verifier of the partition; the scan is checked against
 * its expected contents.
 * @param keys One past the largest key number written.
 * @return Number of key pages the scan walked.
 */
size_t CountKeyPages(eloqstore::EloqStore *store,
                     MapVerifier &verify,
                     uint64_t keys)
{
    store->ResetDataCacheCounters();
    verify.Scan(0, keys);
    return store->DataCacheHits() + store->DataCacheMisses();
}
}  // namespace

TEST_CASE("kv separation: short key pages merge into their left neighbour",
          "[kv_separation][merge]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    const uint16_t key_len = 7;
    const uint64_t keys = 40000;
    uint64_t ts = 1 << 20;

    // Loaded in key order, every key page but the last is full. Nothing is
    // short, so nothing merges.
    verify.Upsert(0, keys);
    REQUIRE(store->KeyPagesMerged() == 0);
    REQUIRE(store->KeyPagesEvened() == 0);
    const size_t pages_loaded = CountKeyPages(store, verify, keys);

    // One key in ten is left, all over the key space. Every key page ends up
    // at about a tenth of its size and none is empty: without the rule the
    // tree would keep every page. With it they merge in runs of six or
    // seven, until a page is three quarters full.
    DeleteWhere(verify,
                0,
                keys,
                key_len,
                ts,
                [](uint64_t key) { return key % 10 != 0; });
    const size_t merged = store->KeyPagesMerged();
    const size_t pages_thinned = CountKeyPages(store, verify, keys);
    INFO("key pages: " << pages_loaded << " after the load, " << pages_thinned
                       << " after the thinning; merged " << merged);
    REQUIRE(pages_loaded >= 40);
    REQUIRE(pages_thinned * 3 <= pages_loaded);
    REQUIRE(merged * 2 >= pages_loaded);
    verify.Validate();
    RequirePointReads(store, verify);
    RequireFloors(store, verify, key_len, 0, keys + 20, 3);

    // The merged pages take new entries and split again like any other.
    verify.Upsert(5000, 15000);
    verify.Validate();
    RequirePointReads(store, verify);

    // A relocation batch of data-page GC rewrites key pages too, and the
    // tree that comes back after a restart is the merged one.
    DeleteWhere(verify,
                0,
                keys,
                key_len,
                ts,
                [](uint64_t key) { return key % 7 != 0; });
    RunCompact(store, test_tbl_id);
    verify.Validate();
    Restart(store);
    verify.Validate();
    RequirePointReads(store, verify);
    RequireFloors(store, verify, key_len, 0, keys + 20, 7);

    // Down to nothing and back.
    verify.Delete(0, keys);
    verify.Validate();
    verify.Upsert(100, 3000);
    verify.Validate();
    RequirePointReads(store, verify);
}

TEST_CASE(
    "kv separation: a short key page takes entries from a long left "
    "neighbour",
    "[kv_separation][merge]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    const uint16_t key_len = 7;
    const uint64_t keys = 150000;
    uint64_t ts = 1 << 20;

    // Loaded in key order, every key page is full and they all hold about
    // the same number of entries.
    verify.Upsert(0, keys);
    const size_t pages = CountKeyPages(store, verify, keys);
    REQUIRE(pages >= 100);
    const uint64_t per_page = keys / pages;

    // Runs of consecutive keys are deleted, with at least one untouched full
    // page between two runs.
    //  - A run of nine tenths of a page that starts in the first quarter of
    //    a page, or ends in the last quarter of the next, leaves one short
    //    page next to a full one: the short page takes entries from it.
    //  - A run of 1.9 pages that starts in the last tenth of a page barely
    //    touches that page, empties the next and leaves a few entries of the
    //    third. The third page takes entries from the first, and its new
    //    separator sorts below the separator of the emptied page, whose
    //    removal is already queued for the parent.
    // Where a key page starts is known only roughly, so each length is tried
    // at 32 starting points, a sixteenth of a page further into a page each
    // time. Every other run is a batch of its own; the rest go into one
    // batch, in which the parent takes the changes of all of them together.
    std::vector<std::pair<uint64_t, uint64_t>> together;
    size_t runs = 0;
    uint64_t start = 2 * per_page;
    for (uint64_t tenths : {9, 19})
    {
        const uint64_t len = per_page * tenths / 10;
        const uint64_t gap = (tenths == 9 ? 3 : 4) * per_page + per_page / 16;
        for (int phase = 0; phase < 32; ++phase)
        {
            REQUIRE(start + len + 2 * per_page < keys);
            if (phase % 2 == 0)
            {
                verify.Delete(start, start + len);
            }
            else
            {
                together.emplace_back(start, start + len);
            }
            ++runs;
            start += gap;
        }
    }
    const size_t evened_alone = store->KeyPagesEvened();
    DeleteWhere(verify,
                0,
                keys,
                key_len,
                ts,
                [&together](uint64_t key)
                {
                    for (const auto &[begin, end] : together)
                    {
                        if (key >= begin && key < end)
                        {
                            return true;
                        }
                    }
                    return false;
                });
    const size_t evened_together = store->KeyPagesEvened() - evened_alone;
    INFO("entries per key page: "
         << per_page << ", runs: " << runs
         << ", key pages evened: " << evened_alone
         << " by the runs in their own batch, " << evened_together
         << " by the runs in one batch; merged " << store->KeyPagesMerged());
    // Of 32 runs each way: about four starting points in ten of the first
    // length, and at least one in eight of the second.
    REQUIRE(evened_alone >= 6);
    REQUIRE(evened_together >= 6);
    verify.Validate();
    RequirePointReads(store, verify);
    RequireFloors(store, verify, key_len, 0, keys + 20, 1);

    Restart(store);
    verify.Validate();
    RequirePointReads(store, verify);
}

TEST_CASE(
    "kv separation: key pages under different index pages are not combined",
    "[kv_separation][merge]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    // Keys of 600 bytes: a key page holds about six entries, so 12000 keys
    // make about 2000 key pages, more than one index page has room for. The
    // tree has several index pages over the key pages.
    const uint16_t key_len = 600;
    const uint64_t keys = 12000;
    MapVerifier verify(test_tbl_id, store, false, key_len);
    verify.SetAutoClean(false);
    uint64_t ts = 1 << 20;

    // Each round fills the partition and then leaves one key in `keep`.
    //  - 31: about one key page in five keeps an entry and the others are
    //    removed. The first page left under an index page is rarely its
    //    first child, and its left neighbour is under the index page before:
    //    the two must stay apart, although the page has a separator of its
    //    own.
    //  - 13 and 7: more pages are left, each with an entry or two.
    //  - 2: half of each page is left; little merges.
    size_t merged_before = store->KeyPagesMerged();
    for (uint64_t keep : {31, 13, 7, 2})
    {
        verify.Upsert(0, keys);
        DeleteWhere(verify,
                    0,
                    keys,
                    key_len,
                    ts,
                    [keep](uint64_t key) { return key % keep != 0; });
        const size_t merged = store->KeyPagesMerged();
        INFO("keep one in " << keep << ": key pages merged "
                            << merged - merged_before);
        if (keep != 2)
        {
            REQUIRE(merged > merged_before);
        }
        merged_before = merged;
        verify.Validate();
        // A key moved under the wrong index page is still found by the scan
        // above and not by a point read.
        RequirePointReads(store, verify);
        RequireFloors(store, verify, key_len, 0, keys + 20, 1);
    }

    Restart(store);
    verify.Validate();
    RequirePointReads(store, verify);
}

TEST_CASE("kv separation: key pages thinned by expiry merge",
          "[kv_separation][merge]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    const uint16_t key_len = 7;
    const uint64_t keys = 30000;

    // Nine keys in ten expire a second and a half from now.
    const uint64_t now_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    std::vector<eloqstore::WriteDataEntry> entries;
    for (uint64_t key = 0; key < keys; ++key)
    {
        entries.emplace_back(test_util::Key(key, key_len),
                             test_util::Value(key, 40),
                             1,
                             eloqstore::WriteOp::Upsert,
                             key % 10 != 0 ? now_ms + 1500 : 0);
    }
    eloqstore::BatchWriteRequest load;
    load.SetArgs(test_tbl_id, std::move(entries));
    verify.ExecWrite(&load);
    verify.SetTimestamp(2);
    REQUIRE(store->KeyPagesMerged() == 0);

    // A write after the expiry time starts the task that deletes expired
    // keys; a second write queues behind that task and so waits for it.
    std::this_thread::sleep_for(std::chrono::milliseconds(1800));
    verify.Upsert(keys, keys + 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    verify.Upsert(keys + 1, keys + 2);
    INFO("key pages merged by the expiry: " << store->KeyPagesMerged());
    REQUIRE(store->KeyPagesMerged() >= 20);

    // The scan drops the expired entries from the expected contents.
    verify.Validate();
    REQUIRE(verify.DataSet().size() == keys / 10 + 2);
    RequirePointReads(store, verify);
    RequireFloors(store, verify, key_len, 0, keys + 20, 3);
    Restart(store);
    verify.Validate();
    RequirePointReads(store, verify);
}

TEST_CASE("kv separation: leaves of a classic partition do not merge",
          "[kv_separation][merge]")
{
    // The same thinning in the classic layout: its leaves follow the old
    // rule, and so do the leaves of both layouts' TTL trees.
    eloqstore::EloqStore *store = InitStore(append_opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoValidate(false);
    const uint16_t key_len = 7;
    const uint64_t keys = 20000;
    uint64_t ts = 1 << 20;

    verify.Upsert(0, keys);
    DeleteWhere(verify,
                0,
                keys,
                key_len,
                ts,
                [](uint64_t key) { return key % 10 != 0; });
    verify.Validate();
    RequirePointReads(store, verify);
    REQUIRE(store->KeyPagesMerged() == 0);
    REQUIRE(store->KeyPagesEvened() == 0);
}

TEST_CASE("kv separation: merges and splits mixed at random",
          "[kv_separation][merge]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.manifest_limit = 64 << 10;
    eloqstore::EloqStore *store = InitStore(opts);

    // The counters start again with the store, so they are added up before
    // each restart.
    size_t merged = 0;
    size_t evened = 0;
    // Short keys give key pages of many regions; 600-byte keys give key
    // pages of one region and a tree with several index pages.
    for (uint16_t key_len : {uint16_t{7}, uint16_t{600}})
    {
        const uint64_t keys = key_len == 7 ? 30000 : 9000;
        eloqstore::TableIdent tbl_id{"merge" + std::to_string(key_len), 0};
        MapVerifier verify(tbl_id, store, false, key_len);
        verify.SetAutoClean(false);
        verify.Upsert(0, keys);
        for (int round = 0; round < 24; ++round)
        {
            // Rounds that mostly delete, in sparse and in dense batches,
            // alternate with rounds that mostly insert.
            const uint8_t del = round % 3 == 2 ? 15 : 85;
            const uint8_t density = round % 2 == 0 ? 60 : 8;
            const uint64_t begin = (round * 977) % (keys / 2);
            verify.WriteRnd(begin, begin + keys / 2 + 500, del, density);
            verify.Validate();
            if (round % 6 == 5)
            {
                // Point reads of every key: MapVerifier::Read would take a
                // lost key for an expired one.
                size_t bad = 0;
                for (const auto &[key, entry] : verify.DataSet())
                {
                    eloqstore::ReadRequest req;
                    req.SetArgs(tbl_id, std::string_view(key));
                    store->ExecSync(&req);
                    if (req.Error() != KvError::NoError ||
                        req.value_ != entry.value_)
                    {
                        ++bad;
                    }
                }
                REQUIRE(bad == 0);
            }
            if (round % 8 == 7)
            {
                RunCompact(store, tbl_id);
                merged += store->KeyPagesMerged();
                evened += store->KeyPagesEvened();
                Restart(store);
                verify.Validate();
            }
        }
    }
    merged += store->KeyPagesMerged();
    evened += store->KeyPagesEvened();
    INFO("key pages merged: " << merged << ", evened: " << evened);
    REQUIRE(merged > 0);
}

namespace
{
using Stats = eloqstore::KvSeparationStats;

/**
 * @brief How much one counter grew between two snapshots.
 * @param after The later snapshot.
 * @param before The earlier snapshot.
 * @param field The counter.
 * @return The difference.
 */
uint64_t Grew(const Stats &after, const Stats &before, Stats::Field field)
{
    return after[field] - before[field];
}

/**
 * @brief Wait until the compaction a commit started in the background has
 * finished: at least one data-page GC round and the file GC pass that ends
 * a compaction, and then no counter of either moving for a while.
 *
 * A test that wants a round to collect every victim must wait like this and
 * not send a compaction request of its own: a request for the partition is
 * a waiting write, for which the running round ends early (as soon as the
 * partition is back under the trigger threshold).
 *
 * @param store The store.
 * @return The counters once the compaction has finished.
 */
Stats WaitForBackgroundGc(eloqstore::EloqStore *store)
{
    auto done = [](const Stats &s)
    {
        return s[Stats::kValueGcRounds] >= 1 &&
               s[Stats::kFileGcPassesCompaction] >= 1;
    };
    auto same = [](const Stats &a, const Stats &b)
    {
        for (Stats::Field field : {Stats::kValueGcRounds,
                                   Stats::kValueGcVictims,
                                   Stats::kValueGcRelocatedBytes,
                                   Stats::kFileGcPasses,
                                   Stats::kValueFilesDeleted,
                                   Stats::kMappedGcFiles})
        {
            if (a[field] != b[field])
            {
                return false;
            }
        }
        return true;
    };
    Stats last = store->GetKvSeparationStats();
    int quiet = 0;
    for (int i = 0; i < 600 && quiet < 6; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        const Stats now = store->GetKvSeparationStats();
        quiet = done(now) && same(now, last) ? quiet + 1 : 0;
        last = now;
    }
    REQUIRE(quiet >= 6);
    return last;
}
}  // namespace

TEST_CASE("kv separation: every counter has a name", "[kv_separation][metrics]")
{
    std::set<std::string_view> names;
    for (size_t i = 0; i < Stats::kFieldCount; ++i)
    {
        const std::string_view name = Stats::Name(static_cast<Stats::Field>(i));
        REQUIRE_FALSE(name.empty());
        REQUIRE(names.insert(name).second);
    }
    REQUIRE(Stats::Name(Stats::kFieldCount).empty());

    // The names are a table in the order of the fields: check it at the ends
    // and at the first field of each group, where a missing line would show.
    REQUIRE(Stats::Name(Stats::kKeyPageHitsWrite) == "key_page_hits_write");
    REQUIRE(Stats::Name(Stats::kWritePageReadsKey) == "write_page_reads_key");
    REQUIRE(Stats::Name(Stats::kUploadPrefixBytesValue) ==
            "upload_prefix_bytes_value");
    REQUIRE(Stats::Name(Stats::kOverflowValuesWritten) ==
            "overflow_values_written");
    REQUIRE(Stats::Name(Stats::kValueFileBytes) == "value_file_bytes");
    REQUIRE(Stats::Name(Stats::kValueGcRounds) == "value_gc_rounds");
    REQUIRE(Stats::Name(Stats::kValueGcReclaimedBytes) ==
            "value_gc_reclaimed_bytes");
    REQUIRE(Stats::Name(Stats::kMappedGcFiles) == "mapped_gc_files");
    REQUIRE(Stats::Name(Stats::kValueFilesDead) == "value_files_dead");
    REQUIRE(Stats::Name(Stats::kFileGcRequestsDeadFiles) ==
            "file_gc_requests_dead_files");
    REQUIRE(Stats::Name(Stats::kScanEntriesReturned) ==
            "scan_entries_returned");
    REQUIRE(Stats::Name(Stats::kKeyPagesEvened) == "key_pages_evened");
    REQUIRE(Stats::Name(Stats::kKeyLogParts) == "key_log_parts");
    REQUIRE(Stats::Name(Stats::kUnwrittenPageBytes) == "unwritten_page_bytes");

    // The range-read counters are addressed by reader and counter.
    REQUIRE(Stats::Name(
                Stats::ValueReadField(Stats::kPointRead, Stats::kRequests)) ==
            "value_read_requests_point");
    REQUIRE(Stats::Name(Stats::ValueReadField(Stats::kScan, Stats::kPages)) ==
            "value_read_pages_scan");
    REQUIRE(Stats::Name(Stats::ValueReadField(Stats::kGc, Stats::kSplits)) ==
            "value_read_splits_gc");
    REQUIRE(Stats::Name(
                Stats::ValueReadField(Stats::kOtherReader, Stats::kSplits)) ==
            "value_read_splits_other");

    REQUIRE(Stats::IsGauge(Stats::kValueFileBytes));
    REQUIRE(Stats::IsGauge(Stats::kValueLiveBytes));
    REQUIRE(Stats::IsGauge(Stats::kUnwrittenPageBytes));
    REQUIRE_FALSE(Stats::IsGauge(Stats::kValueBytesWritten));

    // The two ratios of data-page GC, on the example of the design: a round
    // that empties an 8 MiB victim by relocating 4 MiB of values and
    // rewriting 6 MiB of key pages.
    Stats example;
    REQUIRE(example.ValueFileReclamationEfficiency() == 0.0);
    REQUIRE(example.OverallGcEfficiency() == 0.0);
    example.v_[Stats::kValueGcReclaimedBytes] = 8u << 20;
    example.v_[Stats::kValueGcRelocatedBytes] = 4u << 20;
    example.v_[Stats::kValueGcKeyPageBytes] = 6u << 20;
    REQUIRE(example.ValueFileReclamationEfficiency() == 2.0);
    REQUIRE(example.OverallGcEfficiency() == 0.8);
}

TEST_CASE("kv separation: counters of the write and read paths",
          "[kv_separation][metrics]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    const uint64_t page = opts.data_page_size;
    const uint64_t file_bytes = opts.ValueFileSize();

    // A store that just started counts from zero.
    const Stats started = store->GetKvSeparationStats();
    for (size_t i = 0; i < Stats::kFieldCount; ++i)
    {
        REQUIRE(started.v_[i] == 0);
    }
    REQUIRE(store->GetKvSeparationStats(
                opts.num_threads)[Stats::kValueGcRounds] == 0);

    // Values that fit in a page: data pages only, written in whole pages.
    verify.SetValueSize(1000);
    verify.Upsert(0, 1000);
    const Stats loaded = store->GetKvSeparationStats();
    REQUIRE(loaded[Stats::kValueBytesWritten] >= 1000 * 1000);
    REQUIRE(loaded[Stats::kValueBytesWritten] % page == 0);
    REQUIRE(loaded[Stats::kOverflowValuesWritten] == 0);
    // The space gauges: the live bytes are the entries, never more than the
    // pages that hold them, and the files count at their full size.
    REQUIRE(loaded[Stats::kValueLiveBytes] >= 1000 * 1000);
    REQUIRE(loaded[Stats::kValueLiveBytes] <=
            loaded[Stats::kValueBytesWritten]);
    REQUIRE(loaded[Stats::kValueFileBytes] % file_bytes == 0);
    REQUIRE(loaded[Stats::kValueFileBytes] >= loaded[Stats::kValueLiveBytes]);
    // The shard-level snapshots add up to the total.
    Stats by_shard;
    for (size_t i = 0; i < opts.num_threads; ++i)
    {
        by_shard += store->GetKvSeparationStats(i);
    }
    REQUIRE(by_shard[Stats::kValueBytesWritten] ==
            loaded[Stats::kValueBytesWritten]);
    REQUIRE(by_shard[Stats::kValueLiveBytes] == loaded[Stats::kValueLiveBytes]);

    // A point read of such a value: the key page from the cache, then one
    // request for one data page.
    for (uint64_t key = 0; key < 1000; key += 20)
    {
        verify.Read(key);
    }
    const Stats read = store->GetKvSeparationStats();
    REQUIRE(Grew(read, loaded, Stats::kValueReadRequestsPoint) == 50);
    REQUIRE(Grew(read, loaded, Stats::kValueReadPagesPoint) == 50);
    REQUIRE(Grew(read, loaded, Stats::kValueReadSplitsPoint) == 0);
    REQUIRE(Grew(read, loaded, Stats::kKeyPageHitsRead) == 50);
    REQUIRE(Grew(read, loaded, Stats::kKeyPageMissesRead) == 0);

    // Values larger than a page: an overflow entry each, with two or three
    // continuation pages, depending on how much room its data page had.
    verify.SetValueSize(10000);
    verify.Upsert(2000, 2010);
    const Stats big = store->GetKvSeparationStats();
    REQUIRE(Grew(big, read, Stats::kOverflowValuesWritten) == 10);
    REQUIRE(Grew(big, read, Stats::kOverflowContinuationPages) >= 20);
    REQUIRE(Grew(big, read, Stats::kOverflowContinuationPages) <= 30);
    REQUIRE(Grew(big, read, Stats::kValueBytesWritten) >= 10 * 10000);
    // Reading one takes its data page, then its continuation pages as one
    // range (one more request if the range crosses into the next file).
    verify.Read(2005);
    const Stats big_read = store->GetKvSeparationStats();
    const uint64_t splits = Grew(big_read, big, Stats::kValueReadSplitsPoint);
    REQUIRE(splits <= 1);
    REQUIRE(Grew(big_read, big, Stats::kValueReadRequestsPoint) == 2 + splits);
    REQUIRE(Grew(big_read, big, Stats::kValueReadPagesPoint) >= 3);
    REQUIRE(Grew(big_read, big, Stats::kValueReadPagesPoint) <= 4);

    // A scan: every entry returned is counted. Loaded in key order, four
    // entries of 1,000 bytes share a data page and the pages are adjacent,
    // so the scan reads about a quarter as many pages as it returns entries,
    // in far fewer requests.
    verify.Scan(0, 1000);
    const Stats scanned = store->GetKvSeparationStats();
    REQUIRE(Grew(scanned, big_read, Stats::kScanEntriesReturned) == 1000);
    const uint64_t scan_pages =
        Grew(scanned, big_read, Stats::kValueReadPagesScan);
    INFO("data pages read by the scan: " << scan_pages);
    REQUIRE(scan_pages >= 250);
    REQUIRE(scan_pages <= 300);
    REQUIRE(Grew(scanned, big_read, Stats::kValueReadRequestsScan) <
            scan_pages / 4);
    REQUIRE(Grew(scanned, big_read, Stats::kValueReadRequestsPoint) == 0);

    // A batch write decides everything from the cached key pages: it finds
    // each one in the cache, reads no page of the tree, and nothing but
    // reads, scans and GC ever reads the data stream.
    verify.SetValueSize(1000);
    verify.Upsert(0, 1000);
    const Stats updated = store->GetKvSeparationStats();
    REQUIRE(Grew(updated, scanned, Stats::kKeyPageHitsWrite) > 0);
    REQUIRE(updated[Stats::kKeyPageMissesWrite] == 0);
    REQUIRE(updated[Stats::kWritePageReadsKey] == 0);
    REQUIRE(updated[Stats::kWritePageReadsIndex] == 0);
    REQUIRE(updated[Stats::kWritePageReadsOther] == 0);
    REQUIRE(updated[Stats::kValueReadRequestsOther] == 0);
    REQUIRE(updated[Stats::kValueReadPagesOther] == 0);
    verify.Validate();
}

TEST_CASE("kv separation: counters of data-page GC and file GC",
          "[kv_separation][metrics][gc]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    REQUIRE(opts.file_amplify_factor == 2);
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    const uint64_t page = opts.data_page_size;
    const uint64_t file_bytes = opts.ValueFileSize();

    // About 8 MiB in 1 MiB value files, then 70 percent of the values
    // replaced all over the key space: every file of the load is about 30
    // percent live and so a victim.
    verify.SetValueSize(2000);
    verify.Upsert(0, 4000);
    REQUIRE(store->GetKvSeparationStats()[Stats::kValueGcRounds] == 0);
    verify.WriteRnd(0, 4000, 0, 70);
    // That commit starts a compaction in the background. Nothing waits for
    // the partition, so its round collects every victim.
    const Stats s = WaitForBackgroundGc(store);
    verify.Validate();

    REQUIRE(s[Stats::kValueGcRounds] >= 1);
    REQUIRE(s[Stats::kValueGcRoundUs] > 0);
    REQUIRE(s[Stats::kValueGcVictims] >= 5);
    REQUIRE(s[Stats::kValueGcUnreconciled] == 0);
    REQUIRE(s[Stats::kValueGcEntriesRelocated] > 0);
    REQUIRE(s[Stats::kValueGcKeyPagesRewritten] > 0);
    REQUIRE(s[Stats::kValueGcKeyPageBytes] ==
            s[Stats::kValueGcKeyPagesRewritten] * page);
    // The rounds read their victims and nothing else: the values fit in a
    // page, so no value reaches into another file.
    REQUIRE(s[Stats::kValueGcBytesRead] > 0);
    REQUIRE(s[Stats::kValueGcBytesRead] <=
            s[Stats::kValueGcVictims] * file_bytes);
    REQUIRE(s[Stats::kValueGcBytesReadOutside] == 0);
    REQUIRE(s[Stats::kValueReadPagesGc] * page >= s[Stats::kValueGcBytesRead]);
    REQUIRE(s[Stats::kValueReadRequestsGc] > 0);
    REQUIRE(s[Stats::kValueGcRelocatedBytes] > 0);
    REQUIRE(s[Stats::kValueGcRelocatedBytes] % page == 0);
    // Every victim reconciled, so every victim was emptied, and nothing
    // else was: reclaimed is the victims at their full size.
    REQUIRE(s[Stats::kValueGcReclaimedBytes] ==
            s[Stats::kValueGcVictims] * file_bytes);
    // Victims about 30 percent live: a round frees about three times what
    // it writes to value files, a little less once the key pages count.
    INFO("value-file reclamation efficiency "
         << s.ValueFileReclamationEfficiency() << ", overall "
         << s.OverallGcEfficiency());
    REQUIRE(s.ValueFileReclamationEfficiency() > 1.5);
    REQUIRE(s.OverallGcEfficiency() > 1.0);
    REQUIRE(s.OverallGcEfficiency() < s.ValueFileReclamationEfficiency());

    // File GC ran at the end of each compaction and deleted the emptied
    // victims. Files that died without GC (all their values replaced) count
    // as dead too.
    REQUIRE(s[Stats::kFileGcPasses] >= 1);
    REQUIRE(s[Stats::kFileGcPassesCompaction] >= 1);
    REQUIRE(s[Stats::kFileGcPassesCompaction] <= s[Stats::kFileGcPasses]);
    REQUIRE(s[Stats::kValueFilesDead] >= s[Stats::kValueGcVictims]);
    REQUIRE(s[Stats::kValueFilesDeleted] >= s[Stats::kValueGcVictims]);
    REQUIRE(s[Stats::kValueFilesDeleted] <= s[Stats::kValueFilesDead]);
    REQUIRE(s[Stats::kValueFileBytesDeleted] ==
            s[Stats::kValueFilesDeleted] * file_bytes);
    // What is left: the files in the live table, on disk.
    REQUIRE(s[Stats::kValueFileBytes] % file_bytes == 0);
    REQUIRE(s[Stats::kValueFileBytes] / file_bytes <=
            CountFiles(opts, "value_"));
    REQUIRE(s[Stats::kValueLiveBytes] <= s[Stats::kValueFileBytes]);

    // The space gauges follow the partitions in memory: nothing right after
    // a restart, the same again once the partition is loaded.
    Restart(store);
    const Stats restarted = store->GetKvSeparationStats();
    REQUIRE(restarted[Stats::kValueLiveBytes] == 0);
    REQUIRE(restarted[Stats::kValueFileBytes] == 0);
    REQUIRE(restarted[Stats::kValueGcRounds] == 0);
    verify.Read(1);
    const Stats reloaded = store->GetKvSeparationStats();
    REQUIRE(reloaded[Stats::kValueLiveBytes] == s[Stats::kValueLiveBytes]);
    REQUIRE(reloaded[Stats::kValueFileBytes] == s[Stats::kValueFileBytes]);
    // The key page was not in the cache after the restart. Applying a key log
    // reads the pages that it changes as well.
    REQUIRE(reloaded[Stats::kKeyPageMissesRead] >= 1);
    REQUIRE((opts.key_log || reloaded[Stats::kKeyPageMissesRead] == 1));

    // With the whole partition truncated nothing is live, and every file
    // that was in the table is dead.
    verify.Truncate(0, true);
    const Stats truncated = store->GetKvSeparationStats();
    REQUIRE(truncated[Stats::kValueLiveBytes] == 0);
    REQUIRE(truncated[Stats::kValueFileBytes] == 0);
    REQUIRE(truncated[Stats::kValueFilesDead] ==
            reloaded[Stats::kValueFileBytes] / file_bytes);
    verify.Validate();
}

TEST_CASE("kv separation: counters of overflow values in GC",
          "[kv_separation][metrics][gc]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    const uint64_t page = opts.data_page_size;
    const uint64_t file_bytes = opts.ValueFileSize();
    // 300,000 bytes: an overflow entry with 73 or 74 continuation pages
    // (4,079 payload bytes each), under a third of a 1 MiB value file.
    constexpr uint32_t large_size = 300000;
    constexpr uint64_t large_pages = 74;

    // Small values, thirteen large ones, small values again. The large ones
    // fill almost four value files, so some of them cross a file boundary.
    verify.SetValueSize(1500);
    verify.Upsert(0, 1500);
    verify.SetValueSize(large_size);
    verify.Upsert(4000, 4013);
    verify.SetValueSize(1500);
    verify.Upsert(5000, 5600);
    const Stats loaded = store->GetKvSeparationStats();
    REQUIRE(loaded[Stats::kOverflowValuesWritten] == 13);
    REQUIRE(loaded[Stats::kOverflowContinuationPages] >=
            13 * (large_pages - 1));
    REQUIRE(loaded[Stats::kOverflowContinuationPages] <= 13 * large_pages);
    REQUIRE(loaded[Stats::kOverflowValuesCrossingFile] >= 2);
    REQUIRE(loaded[Stats::kOverflowValuesCrossingFile] <= 5);
    REQUIRE(loaded[Stats::kValueGcRounds] == 0);

    // One batch deletes nearly all the small values and all but every third
    // large one. A file then holds at most one surviving large value and a
    // part of another, under half of it: every sealed file is a victim or
    // dead. Nothing waits for the partition, so the round the commit starts
    // collects them all and relocates the five survivors.
    uint64_t ts = uint64_t{1} << 40;
    DeleteWhere(verify,
                0,
                6000,
                7,
                ts,
                [](uint64_t key)
                {
                    if (key >= 4000 && key < 4013)
                    {
                        return (key - 4000) % 3 != 0;
                    }
                    return key % 50 != 0;
                });
    const Stats s = WaitForBackgroundGc(store);
    verify.Validate();

    INFO("victims " << s[Stats::kValueGcVictims] << ", bytes read "
                    << s[Stats::kValueGcBytesRead] << ", of them outside "
                    << s[Stats::kValueGcBytesReadOutside]);
    REQUIRE(s[Stats::kValueGcUnreconciled] == 0);
    // GC wrote the surviving large values again as overflow entries.
    REQUIRE(Grew(s, loaded, Stats::kOverflowValuesWritten) == 5);
    REQUIRE(Grew(s, loaded, Stats::kOverflowContinuationPages) >=
            5 * (large_pages - 1));
    REQUIRE(s[Stats::kValueGcRelocatedBytes] >= 5 * uint64_t{large_size});
    REQUIRE(s[Stats::kValueGcRelocatedBytes] % page == 0);
    // Every file a survivor has bytes in is a victim of the round, so no
    // read left the victims.
    REQUIRE(s[Stats::kValueGcBytesReadOutside] == 0);
    // Reclaimed counts whole files: every victim reconciled and was emptied.
    REQUIRE(s[Stats::kValueGcReclaimedBytes] ==
            s[Stats::kValueGcVictims] * file_bytes);
    REQUIRE(s.ValueFileReclamationEfficiency() > 1.0);

    // Reading a relocated value takes its data page and its continuation
    // pages.
    for (uint64_t key : {4000, 4003, 4012})
    {
        verify.Read(key);
    }
    const Stats read = store->GetKvSeparationStats();
    REQUIRE(Grew(read, s, Stats::kValueReadPagesPoint) >= 3 * large_pages);
    REQUIRE(Grew(read, s, Stats::kValueReadPagesPoint) <=
            3 * (large_pages + 1));
}

TEST_CASE(
    "kv separation: a classic partition leaves the data stream counters "
    "at zero",
    "[kv_separation][metrics]")
{
    eloqstore::KvOptions opts = append_opts;
    REQUIRE_FALSE(opts.kv_separation);
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    verify.SetValueSize(2000);
    verify.Upsert(0, 2000);
    verify.WriteRnd(0, 2000, 0, 70);
    verify.SetValueSize(10000);
    verify.Upsert(3000, 3010);
    for (uint64_t key = 0; key < 2000; key += 40)
    {
        verify.Read(key);
    }
    verify.Read(3005);
    verify.Scan(0, 4000);
    RunCompact(store, test_tbl_id);
    verify.Validate();

    const Stats s = store->GetKvSeparationStats();
    // Nothing of the data stream exists in a classic partition.
    for (Stats::Field field : {Stats::kValueBytesWritten,
                               Stats::kValueFileBytes,
                               Stats::kValueLiveBytes,
                               Stats::kOverflowValuesWritten,
                               Stats::kOverflowContinuationPages,
                               Stats::kOverflowValuesCrossingFile,
                               Stats::kValueGcRounds,
                               Stats::kValueGcVictims,
                               Stats::kValueGcBytesRead,
                               Stats::kValueGcReclaimedBytes,
                               Stats::kValueGcRelocatedBytes,
                               Stats::kValueGcKeyPageBytes,
                               Stats::kValueFilesDead,
                               Stats::kValueFilesDeleted,
                               Stats::kFileGcRequestsDeadFiles,
                               Stats::kScanEntriesReturned,
                               Stats::kKeyPagesMerged,
                               Stats::kKeyPagesEvened,
                               Stats::kKeyLogParts,
                               Stats::kKeyLogWriteBacks,
                               Stats::kKeyLogNoRoom,
                               Stats::kUnwrittenPageBytes})
    {
        INFO("counter " << Stats::Name(field));
        REQUIRE(s[field] == 0);
    }
    for (Stats::ValueReader reader :
         {Stats::kPointRead, Stats::kScan, Stats::kGc, Stats::kOtherReader})
    {
        REQUIRE(s[Stats::ValueReadField(reader, Stats::kRequests)] == 0);
        REQUIRE(s[Stats::ValueReadField(reader, Stats::kPages)] == 0);
    }
    // The counters of shared code do count: without a leaf cache, a batch
    // write of a classic partition reads the leaves it changes, and the
    // overflow pages of the values it replaces.
    REQUIRE(s[Stats::kWritePageReadsKey] > 0);
    REQUIRE(s[Stats::kFileGcPasses] >= 1);
}

TEST_CASE("kv separation: a scan reads no data page past its end key",
          "[kv_separation][metrics][scan]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);

    // One entry per data page: two values of 3,000 bytes do not share one.
    verify.SetValueSize(3000);
    verify.Upsert(0, 2000);

    // A scan of ten keys with no limit on entries or bytes. The read-ahead
    // looks at the entries that follow in the key page, up to 128 pages: it
    // has to stop at the end key, or the scan reads the data pages of a
    // hundred entries it never returns.
    const Stats before = store->GetKvSeparationStats();
    verify.Scan(100, 110);
    const Stats ten = store->GetKvSeparationStats();
    REQUIRE(Grew(ten, before, Stats::kScanEntriesReturned) == 10);
    REQUIRE(Grew(ten, before, Stats::kValueReadPagesScan) == 10);

    // The same with the end key included, and with the range starting after
    // its begin key.
    const std::string begin = test_util::Key(500, 7);
    const std::string end = test_util::Key(520, 7);
    for (bool end_inclusive : {false, true})
    {
        const Stats start = store->GetKvSeparationStats();
        eloqstore::ScanRequest req;
        req.SetArgs(test_tbl_id,
                    std::string_view(begin),
                    std::string_view(end),
                    /*begin_inclusive=*/false,
                    end_inclusive);
        store->ExecSync(&req);
        REQUIRE(req.Error() == KvError::NoError);
        const size_t expected = end_inclusive ? 20 : 19;
        REQUIRE(req.Entries().size() == expected);
        const Stats done = store->GetKvSeparationStats();
        REQUIRE(Grew(done, start, Stats::kScanEntriesReturned) == expected);
        REQUIRE(Grew(done, start, Stats::kValueReadPagesScan) == expected);
    }

    // A scan to the end of the partition still reads ahead: far fewer
    // requests than pages.
    const Stats start = store->GetKvSeparationStats();
    verify.Scan(1000, 2000);
    const Stats done = store->GetKvSeparationStats();
    REQUIRE(Grew(done, start, Stats::kScanEntriesReturned) == 1000);
    REQUIRE(Grew(done, start, Stats::kValueReadPagesScan) == 1000);
    REQUIRE(Grew(done, start, Stats::kValueReadRequestsScan) < 100);
    verify.Validate();
}
