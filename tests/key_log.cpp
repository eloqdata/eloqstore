/**
 * @file key_log.cpp
 * @brief Tests of the log of key page changes (KvOptions::key_log,
 * docs/design/key_log.md): the format of its files, and stores that use it.
 * MapVerifier compares every read and scan with an in-memory map. A store
 * writes nothing when it stops, so a restart shows what a crash after the
 * last commit would leave.
 */

#include "storage/key_log.h"

#include <algorithm>
#include <atomic>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <filesystem>
#include <functional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "common.h"
#include "comparator.h"
#include "fail_point.h"
#include "storage/shard.h"
#include "test_utils.h"

using namespace eloqstore;
using test_util::ConcurrencyTester;
using test_util::MapVerifier;

namespace
{
/// Description of a change, for comparisons.
std::string Describe(const WriteDataEntry &change)
{
    if (change.op_ == WriteOp::Delete)
    {
        return change.key_ + " deleted";
    }
    ValueKind kind = ValueKind::Normal;
    auto compression = compression::CompressionType::None;
    const std::string_view value =
        DecodeKeyLogValue(change.val_, kind, compression);
    return change.key_ + "=" + std::string(value) + " kind " +
           std::to_string(static_cast<int>(kind)) + " compression " +
           std::to_string(static_cast<int>(compression)) + " ts " +
           std::to_string(change.timestamp_) + " expire " +
           std::to_string(change.expire_ts_);
}

/// Descriptions of a list of changes.
std::vector<std::string> Describe(const std::vector<WriteDataEntry> &changes)
{
    std::vector<std::string> out;
    for (const WriteDataEntry &change : changes)
    {
        out.push_back(Describe(change));
    }
    return out;
}

/**
 * @brief Options of a local store that logs key page changes.
 * @param limit Size of a partition's log above which its pages are written.
 */
KvOptions KeyLogOpts(uint64_t limit)
{
    KvOptions opts = append_opts;
    opts.kv_separation = true;
    opts.value_pages_per_file_shift = 8;
    opts.key_log = true;
    opts.key_log_limit = limit;
    return opts;
}

/// A limit that these tests never reach.
constexpr uint64_t kNoLimit = uint64_t{1} << 40;

/**
 * @brief Names of the files of the test partition.
 * @param opts Options of the store.
 * @param prefix What the names start with.
 */
std::vector<std::string> Files(const KvOptions &opts, std::string_view prefix)
{
    std::vector<std::string> names;
    const std::filesystem::path dir =
        std::filesystem::path(opts.store_path.front()) / test_tbl_id.ToString();
    if (!std::filesystem::exists(dir))
    {
        return names;
    }
    for (const auto &entry : std::filesystem::directory_iterator(dir))
    {
        std::string name = entry.path().filename().string();
        if (name.starts_with(prefix))
        {
            names.push_back(std::move(name));
        }
    }
    std::sort(names.begin(), names.end());
    return names;
}

/// Size of the partition's current manifest.
uint64_t ManifestBytes(const KvOptions &opts)
{
    return std::filesystem::file_size(
        std::filesystem::path(opts.store_path.front()) /
        test_tbl_id.ToString() / BranchManifestFileName(MainBranchName, 0));
}

/// Run a request on the test partition and require that it succeeds.
template <typename Request>
void Run(EloqStore *store)
{
    Request req;
    req.SetTableId(test_tbl_id);
    store->ExecSync(&req);
    REQUIRE(req.Error() == KvError::NoError);
}

/**
 * @brief Stop and start a store on the same files.
 * @param store The store.
 * @param branch Branch to start on.
 */
void Restart(EloqStore *store, std::string_view branch = MainBranchName)
{
    store->Stop();
    REQUIRE(store->Start(branch, 0) == KvError::NoError);
}

/// Write one batch that is expected to fail.
void FailedWrite(EloqStore *store, uint64_t begin, uint64_t end, uint64_t ts)
{
    std::vector<WriteDataEntry> batch;
    for (uint64_t key = begin; key < end; ++key)
    {
        batch.emplace_back(test_util::Key(key, 7), "lost", ts, WriteOp::Upsert);
    }
    BatchWriteRequest req;
    req.SetArgs(test_tbl_id, std::move(batch));
    store->ExecSync(&req);
    REQUIRE(req.Error() == KvError::IoFail);
}
}  // namespace

TEST_CASE("key log part keeps what was logged", "[key_log]")
{
    KeyLogWriter writer;
    REQUIRE(writer.Empty());
    REQUIRE(writer.Finish().empty());

    writer.BeginSection(false);
    writer.Put("apple",
               "ptr1",
               ValueKind::Pointer,
               100,
               0,
               compression::CompressionType::None);
    writer.Delete("apple2");
    writer.Put("apricot",
               "",
               ValueKind::Normal,
               50,
               777,
               compression::CompressionType::Dictionary);
    writer.BeginSection(true);
    writer.BeginSection(false);
    writer.BeginSection(true);
    writer.Put(
        "ttl", "", ValueKind::Normal, 0, 0, compression::CompressionType::None);
    REQUIRE(writer.Entries() == 4);
    const size_t expected_bytes = writer.FileBytes();
    std::string part(writer.Finish());
    REQUIRE(part.size() == expected_bytes);
    REQUIRE(part.size() % page_align == 0);

    std::vector<KeyLogSection> sections;
    REQUIRE(ParseKeyLogPart(part, sections));
    REQUIRE(sections.size() == 2);
    std::vector<WriteDataEntry> changes;
    std::vector<WriteDataEntry> ttl_changes;
    REQUIRE(MergeKeyLog(
        sections, Comparator::DefaultComparator(), changes, ttl_changes));
    REQUIRE(Describe(changes) ==
            std::vector<std::string>{
                "apple=ptr1 kind 3 compression 0 ts 100 expire 0",
                "apple2 deleted",
                "apricot= kind 0 compression 1 ts 50 expire 777"});
    REQUIRE(
        Describe(ttl_changes) ==
        std::vector<std::string>{"ttl= kind 0 compression 0 ts 0 expire 0"});

    // A damaged byte anywhere in the content, or a cut, is noticed.
    for (size_t pos : {size_t{0}, size_t{8}, size_t{10}, size_t{20}})
    {
        std::string damaged = part;
        damaged[pos] ^= 1;
        sections.clear();
        REQUIRE_FALSE(ParseKeyLogPart(damaged, sections));
    }
    sections.clear();
    REQUIRE_FALSE(ParseKeyLogPart(part.substr(0, 30), sections));
    REQUIRE_FALSE(ParseKeyLogPart("", sections));

    // The writer can be used again, and leaves nothing of the old part.
    writer.Reset();
    REQUIRE(writer.Empty());
    writer.BeginSection(false);
    writer.Delete("k");
    std::string small(writer.Finish());
    sections.clear();
    REQUIRE(ParseKeyLogPart(small, sections));
    REQUIRE(sections.size() == 1);
}

TEST_CASE("merging a key log keeps the last entry of each key", "[key_log]")
{
    const auto none = compression::CompressionType::None;
    std::vector<std::string> parts;
    KeyLogWriter writer;
    auto put = [&](std::string_view key, std::string_view value, uint64_t ts)
    { writer.Put(key, value, ValueKind::Pointer, ts, 0, none); };

    writer.BeginSection(false);
    put("a", "a1", 1);
    put("b", "b1", 1);
    put("c", "c1", 9);
    put("d", "d1", 1);
    parts.emplace_back(writer.Finish());
    writer.Reset();
    writer.BeginSection(false);
    writer.Delete("b");
    put("c", "c2", 2);
    // A second section of the same part is newer than the first.
    writer.BeginSection(false);
    put("c", "c3", 2);
    put("e", "e1", 3);
    parts.emplace_back(writer.Finish());
    writer.Reset();
    writer.BeginSection(false);
    put("a", "a2", 4);
    writer.Delete("e");
    parts.emplace_back(writer.Finish());

    std::vector<KeyLogSection> sections;
    for (const std::string &part : parts)
    {
        REQUIRE(ParseKeyLogPart(part, sections));
    }
    std::vector<WriteDataEntry> changes;
    std::vector<WriteDataEntry> ttl_changes;
    REQUIRE(MergeKeyLog(
        sections, Comparator::DefaultComparator(), changes, ttl_changes));
    REQUIRE(ttl_changes.empty());
    REQUIRE(Describe(changes) ==
            std::vector<std::string>{"a=a2 kind 3 compression 0 ts 4 expire 0",
                                     "b deleted",
                                     "c=c3 kind 3 compression 0 ts 2 expire 0",
                                     "d=d1 kind 3 compression 0 ts 1 expire 0",
                                     "e deleted"});
}

TEST_CASE("key log section of the manifest", "[key_log]")
{
    KeyLog log;
    std::string section;
    log.AppendSection(section);
    REQUIRE(section.empty());  // Never used: the manifest stays as it is.

    log.Add(3, 4096);
    log.Add(3, 8192);
    log.Add(5, 4096);
    REQUIRE(log.Bytes() == 16384);
    REQUIRE(log.Parts()[2] == KeyLogPart{2, 5, 4096});
    log.AppendSection(section);
    KeyLog parsed;
    REQUIRE(KeyLog::ParseSection(section, parsed));
    REQUIRE(parsed == log);

    // Numbers are not used again after a write-back.
    log.Clear();
    REQUIRE(log.Empty());
    REQUIRE(log.NextNumber() == 3);
    std::string empty_section;
    log.AppendSection(empty_section);
    REQUIRE(KeyLog::ParseSection(empty_section, parsed));
    REQUIRE(parsed == log);
    log.Add(5, 4096);
    REQUIRE(log.Parts()[0].number_ == 3);

    for (size_t len = 0; len < section.size(); ++len)
    {
        REQUIRE_FALSE(KeyLog::ParseSection(section.substr(0, len), parsed));
    }
    REQUIRE_FALSE(KeyLog::ParseSection(section + "x", parsed));
    section[0] = 2;
    REQUIRE_FALSE(KeyLog::ParseSection(section, parsed));
}

TEST_CASE("key log: commits log changes until the limit", "[key_log]")
{
    // The default limit: 1 MB for a small partition, of which this partition
    // gets between half and all.
    const KvOptions opts = KeyLogOpts(0);
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.Upsert(0, 3000);
    // A new partition is written as a whole.
    REQUIRE(Files(opts, "keylog_").empty());

    for (size_t commit = 1; commit <= 20; ++commit)
    {
        verify.Upsert(commit * 10, commit * 10 + 5);
        REQUIRE(Files(opts, "keylog_").size() == commit);
    }
    REQUIRE(Files(opts, "keylog_").front() == "keylog_0_main_0");
    Restart(store);
    verify.Validate();
    REQUIRE(Files(opts, "keylog_").size() == 20);

    // Up to 250 parts of 4 KB fit in 1 MB. The write-back empties the log and
    // asks for a file GC, which deletes the parts.
    size_t max_parts = 0;
    verify.SetAutoValidate(false);
    for (size_t commit = 0; commit < 600; ++commit)
    {
        verify.Upsert(commit * 7 % 3000);
        max_parts = std::max(max_parts, Files(opts, "keylog_").size());
    }
    REQUIRE(max_parts >= 128);
    REQUIRE(max_parts <= 257);
    const KvSeparationStats stats = store->GetKvSeparationStats();
    const uint64_t write_backs = stats[KvSeparationStats::kKeyLogWriteBacks];
    REQUIRE(write_backs >= 2);
    REQUIRE(write_backs <= 5);
    // Rounds of garbage collection commit too, some with larger parts.
    const uint64_t parts = stats[KvSeparationStats::kKeyLogParts];
    REQUIRE(parts + write_backs >= 600);
    REQUIRE(parts <= 600 + write_backs);
    REQUIRE(stats[KvSeparationStats::kKeyLogBytes] >= parts * 4096);
    REQUIRE(stats[KvSeparationStats::kKeyLogPagesWrittenBack] >= write_backs);
    REQUIRE(stats[KvSeparationStats::kKeyLogNoRoom] == 0);
    REQUIRE(stats[KvSeparationStats::kUnwrittenPageBytes] > 0);
    verify.Validate();
    Restart(store);
    verify.Validate();
    // A log that goes on after a restart continues the numbers.
    verify.Upsert(5);
    Restart(store);
    verify.Validate();
}

TEST_CASE("key log: random writes, compactions and restarts", "[key_log]")
{
    // Write back at almost every commit, now and then, or never.
    const uint64_t limit =
        GENERATE(uint64_t{8} << 10, uint64_t{200} << 10, kNoLimit);
    const uint32_t seed = GENERATE(1, 2);
    CAPTURE(limit, seed);
    KvOptions opts = KeyLogOpts(limit);
    // Replace the manifest often, so that both of its record types occur.
    opts.manifest_limit = 64 << 10;
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    std::mt19937 rnd(seed);
    auto below = [&](uint32_t n) { return rnd() % n; };

    verify.Upsert(0, 2000);
    for (int step = 0; step < 150; ++step)
    {
        const uint64_t at = below(5000);
        verify.SetValueSize(below(4) == 0 ? 3000 : 10 + below(200));
        switch (below(12))
        {
        case 0:
            verify.Delete(at, at + below(1500));
            break;
        case 1:
            verify.Upsert(at, at + below(1500));
            break;
        case 2:
            verify.WriteRnd(0, 5000, 30, 10);
            break;
        case 3:
            if (below(4) == 0)
            {
                verify.Truncate(4000 + below(1000));
            }
            break;
        case 4:
            Run<CompactRequest>(store);
            break;
        case 5:
            Run<FileGcRequest>(store);
            break;
        case 6:
        case 7:
            Restart(store);
            verify.Validate();
            break;
        default:
            verify.WriteRnd(at, at + 200, 20, 20);
        }
    }
    verify.Validate();
    Restart(store);
    verify.Validate();
    verify.Truncate(0, true);
    verify.Validate();
    Restart(store);
    verify.Validate();
    // Nothing is left of the log of an empty partition.
    Run<FileGcRequest>(store);
    REQUIRE(Files(opts, "keylog_").empty());
    verify.Upsert(0, 100);
    verify.Upsert(50, 60);
    Restart(store);
    verify.Validate();
}

TEST_CASE("key log: entries that expire", "[key_log]")
{
    const KvOptions opts = KeyLogOpts(kNoLimit);
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetMaxTTL(400);
    verify.WriteRnd(0, 1000, 0, 90);
    for (int round = 0; round < 12; ++round)
    {
        verify.WriteRnd(0, 1000, 10, 10);
        if (round % 4 == 3)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(150));
            Restart(store);
            verify.Validate();
        }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    Run<CleanExpiredRequest>(store);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

#ifndef NDEBUG
TEST_CASE("key log: a failed commit changes nothing", "[key_log]")
{
    // The second limit is below one part: every commit writes pages.
    const uint64_t limit = GENERATE(kNoLimit, uint64_t{1});
    CAPTURE(limit);
    const KvOptions opts = KeyLogOpts(limit);
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.Upsert(0, 3000);
    FailPoint &fail = FailPoint::GetInstance();
    uint64_t ts = uint64_t{1} << 62;
    for (int round = 0; round < 6; ++round)
    {
        verify.WriteRnd(0, 3000, 20, 5);
        if (limit == kNoLimit)
        {
            fail.ArmOnce("KeyLogPartWritten");
            FailedWrite(store, 100, 400, ts++);
            verify.Validate();
        }
        fail.ArmOnce("BeforeManifest");
        FailedWrite(store, 0, 3500, ts++);
        verify.Validate();
        if (round % 2 == 1)
        {
            // The failed commit left a part, or pages, that nothing lists.
            Restart(store);
            verify.Validate();
        }
    }
    // A write-back of a log that fails keeps the log.
    if (limit == kNoLimit)
    {
        Restart(store);
        const size_t parts = Files(opts, "keylog_").size();
        store->Stop();
        KvOptions off = opts;
        off.key_log = false;
        EloqStore writer(off);
        REQUIRE(writer.Start(MainBranchName, 0) == KvError::NoError);
        verify.SetStore(&writer);
        fail.ArmOnce("BeforeManifest");
        FailedWrite(&writer, 0, 100, ts++);
        verify.Validate();
        Restart(&writer);
        verify.Validate();
        REQUIRE(Files(off, "keylog_").size() >= parts);
        verify.Upsert(0, 100);
        Run<FileGcRequest>(&writer);
        // The part of the last failed commit may stay: it has the number that
        // the next part would get.
        REQUIRE(Files(off, "keylog_").size() <= 1);
        Restart(&writer);
        verify.Validate();
        writer.Stop();
        verify.SetStore(store);
        REQUIRE(store->Start(MainBranchName, 0) == KvError::NoError);
        verify.Validate();
    }
}
#endif

TEST_CASE("key log: turning the option on and off", "[key_log]")
{
    KvOptions opts = KeyLogOpts(kNoLimit);
    StopSharedStore();
    CleanupLocalStore(opts);
    MapVerifier verify(test_tbl_id, nullptr);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    for (int round = 0; round < 6; ++round)
    {
        opts.key_log = round % 2 == 1;
        EloqStore store(opts);
        REQUIRE(store.Start(MainBranchName, 0) == KvError::NoError);
        verify.SetStore(&store);
        if (round > 0)
        {
            verify.Validate();
        }
        verify.WriteRnd(0, 3000, 10, 50);
        verify.WriteRnd(0, 3000, 20, 3);
        verify.Validate();
        REQUIRE(Files(opts, "keylog_").empty() == !opts.key_log);
        store.Stop();
    }

    // Only partitions in the separated layout have a log.
    KvOptions classic = opts;
    classic.kv_separation = false;
    classic.key_log = true;
    REQUIRE_FALSE(EloqStore::ValidateOptions(classic));
    KvOptions standby = KeyLogOpts(0);
    standby.enable_local_standby = true;
    REQUIRE(EloqStore::ValidateOptions(standby));
}

TEST_CASE("key log: a missing or damaged part is an error", "[key_log]")
{
    const KvOptions opts = KeyLogOpts(kNoLimit);
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.Upsert(0, 1000);
    verify.Upsert(0, 10);
    verify.Upsert(20, 30);
    verify.Upsert(40, 50);
    store->Stop();
    const std::filesystem::path part =
        std::filesystem::path(opts.store_path.front()) /
        test_tbl_id.ToString() / "keylog_1_main_0";
    const std::filesystem::path aside = opts.store_path.front() + ".aside";
    std::filesystem::rename(part, aside);

    // Not "not found": the partition would pass for an empty one, and a write
    // would replace it.
    auto require_error = [&](KvError expected)
    {
        REQUIRE(store->Start(MainBranchName, 0) == KvError::NoError);
        REQUIRE(verify.CheckKey(500) == expected);
        std::vector<WriteDataEntry> batch;
        batch.emplace_back(
            test_util::Key(1, 7), "x", uint64_t{1} << 62, WriteOp::Upsert);
        BatchWriteRequest req;
        req.SetArgs(test_tbl_id, std::move(batch));
        store->ExecSync(&req);
        REQUIRE(req.Error() == expected);
        store->Stop();
    };
    require_error(KvError::ResourceMissing);
    std::filesystem::copy_file(aside, part);
    std::filesystem::resize_file(part, 2048);
    require_error(KvError::Corrupted);

    std::filesystem::remove(part);
    std::filesystem::rename(aside, part);
    REQUIRE(store->Start(MainBranchName, 0) == KvError::NoError);
    verify.Validate();
}

TEST_CASE("key log: pages in memory leave room in the cache", "[key_log]")
{
    KvOptions opts = KeyLogOpts(kNoLimit);
    opts.buffer_pool_size = 2 << 20;  // 512 pages.
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    // About 500 key pages: a write all over the keys changes more pages than
    // fit, and has to write them.
    verify.Upsert(0, 60000);
    size_t max_parts = 0;
    uint64_t no_room = 0;
    for (int round = 0; round < 8; ++round)
    {
        verify.WriteRnd(0, 60000, 5, 2);
        for (uint64_t key = 0; key < 20; ++key)
        {
            verify.Upsert(key * 100);
            max_parts = std::max(max_parts, Files(opts, "keylog_").size());
            // Three quarters of the cache, and the pages of one commit.
            REQUIRE(store->GetKvSeparationStats()
                        [KvSeparationStats::kUnwrittenPageBytes] <=
                    opts.buffer_pool_size / 4 * 3 + 16 * 4096);
        }
        if (round % 4 == 3)
        {
            no_room +=
                store->GetKvSeparationStats()[KvSeparationStats::kKeyLogNoRoom];
            Restart(store);
        }
    }
    REQUIRE(max_parts > 0);
    REQUIRE(no_room > 0);
    verify.Validate();
    Restart(store);
    verify.Validate();
}

TEST_CASE("key log: a finished compaction does not keep the partition",
          "[key_log]")
{
    EloqStore *store = InitStore(KeyLogOpts(0));
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.Upsert(0, 3000);
    // With a log that is not empty, a compaction commits to the log and has
    // nothing to do in the data files.
    verify.Upsert(10, 15);
    REQUIRE_FALSE(Files(KeyLogOpts(0), "keylog_").empty());
    Run<CompactRequest>(store);
    REQUIRE_FALSE(Files(KeyLogOpts(0), "keylog_").empty());

    // Drops the partition from memory, which nothing may use any more.
    REQUIRE(store->DetachShard(store->DefaultDsShard()) == KvError::NoError);
    Restart(store);
    verify.Validate();
}

TEST_CASE("key log: archives and branches", "[key_log]")
{
    const KvOptions opts = KeyLogOpts(kNoLimit);
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    verify.Upsert(0, 3000);
    for (int i = 0; i < 5; ++i)
    {
        verify.WriteRnd(0, 3000, 20, 5);
    }
    REQUIRE(Files(opts, "keylog_").size() == 5);

    // An archive lists the parts of the log, and keeps them.
    ArchiveRequest archive;
    archive.SetTableId(test_tbl_id);
    archive.SetTag("7");
    store->ExecSync(&archive);
    REQUIRE(archive.Error() == KvError::NoError);
    const std::map<std::string, KvEntry> archived = verify.DataSet();

    // A branch starts without a log: creating it writes the pages.
    verify.WriteRnd(0, 3000, 20, 5);
    CreateBranchRequest create;
    create.SetTableId(test_tbl_id);
    create.branch_name = "side";
    store->ExecSync(&create);
    REQUIRE(create.Error() == KvError::NoError);
    const std::map<std::string, KvEntry> branched = verify.DataSet();

    // The main branch goes on, far enough for its files to be replaced.
    for (int i = 0; i < 5; ++i)
    {
        verify.WriteRnd(0, 3000, 20, 50);
        Run<CompactRequest>(store);
    }
    verify.Validate();
    Restart(store);
    verify.Validate();
    const std::map<std::string, KvEntry> main_data = verify.DataSet();

    // The branch has its own data, log and numbers.
    Restart(store, "side");
    verify.SwitchDataSet(branched);
    verify.Validate();
    verify.WriteRnd(0, 3000, 20, 5);
    verify.WriteRnd(0, 3000, 20, 5);
    Run<CompactRequest>(store);
    Restart(store, "side");
    verify.Validate();

    Restart(store);
    verify.SwitchDataSet(main_data);
    verify.Validate();

    // Roll the main branch back to the archive.
    store->Stop();
    const std::filesystem::path dir =
        std::filesystem::path(opts.store_path.front()) / test_tbl_id.ToString();
    std::filesystem::copy_file(
        dir / BranchArchiveName(MainBranchName, 0, "7"),
        dir / BranchManifestFileName(MainBranchName, 0),
        std::filesystem::copy_options::overwrite_existing);
    REQUIRE(store->Start(MainBranchName, 0) == KvError::NoError);
    verify.SwitchDataSet(archived);
    verify.Validate();
}

TEST_CASE("key log: readers during writes and write-backs", "[key_log]")
{
    const uint64_t limit = GENERATE(uint64_t{30} << 10, kNoLimit);
    CAPTURE(limit);
    KvOptions opts = KeyLogOpts(limit);
    // Small enough for pages in storage to come and go.
    opts.buffer_pool_size = 4 << 20;
    EloqStore *store = InitStore(opts);
    ConcurrencyTester tester(store, "t1", 4, 512);
    tester.Init();
    tester.Run(300, 40, 0);
    tester.Clear();
}

TEST_CASE("key log: other reads go on while a long log is applied", "[key_log]")
{
    EloqStore *store = InitStore(KeyLogOpts(kNoLimit));
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    // Many entries for few pages, so that merging them takes most of the time.
    for (int i = 0; i < 30; ++i)
    {
        verify.Upsert(0, 10000);
    }
    const TableIdent other{"t1", 0};
    MapVerifier other_verify(other, store, false);
    other_verify.SetAutoClean(false);
    other_verify.Upsert(0, 10);
    Restart(store);

    // The first read opens the partition and applies its log. Meanwhile, reads
    // of another partition follow each other, one per round.
    ReadRequest first;
    first.SetArgs(test_tbl_id, test_util::Key(5, 7));
    ReadRequest next;
    std::atomic<bool> opened{false};
    std::atomic<bool> stopped{false};
    uint64_t begin = 0;
    uint64_t last = 0;
    uint64_t longest = 0;
    const std::function<void(KvRequest *)> read_again = [&](KvRequest *)
    {
        // The time when this round began.
        const uint64_t now = shard->ts_;
        begin = begin == 0 ? now : begin;
        longest = std::max(longest, last == 0 ? 0 : now - last);
        last = now;
        if (opened)
        {
            stopped = true;
            stopped.notify_all();
            return;
        }
        next.SetArgs(other, "none");
        store->ExecAsyn(&next, 0, read_again);
    };
    next.SetArgs(other, "none");
    store->ExecAsyn(&next, 0, read_again);
    store->ExecAsyn(&first, 0, [&](KvRequest *) { opened = true; });
    stopped.wait(false);
    REQUIRE(first.Error() == KvError::NoError);
    // No round took a large part of the time: applying the log gives up the
    // rest of a round after 100 us.
    CAPTURE(longest, last - begin);
    REQUIRE(longest * 5 < last - begin);
    verify.Validate();
}

TEST_CASE("key log: parts in the cloud", "[key_log][cloud]")
{
    KvOptions opts = cloud_options;
    opts.kv_separation = true;
    opts.value_pages_per_file_shift = 7;
    opts.key_log = true;
    opts.key_log_limit = kNoLimit;
    EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    // The parts among the partition's objects, sorted by name.
    auto parts = [&]
    {
        std::vector<std::string> names =
            ListCloudFiles(opts, opts.cloud_store_path, test_tbl_id.ToString());
        std::erase_if(names,
                      [](const std::string &name)
                      { return !name.starts_with("keylog_"); });
        std::sort(names.begin(), names.end());
        return names;
    };
    // Start as a node that has nothing in its local cache.
    auto start_empty = [&](uint64_t term)
    {
        store->Stop();
        CleanupLocalStore(opts);
        REQUIRE(store->Start(MainBranchName, term) == KvError::NoError);
    };

    verify.Upsert(0, 3000);
    for (int i = 0; i < 5; ++i)
    {
        verify.WriteRnd(0, 3000, 20, 5);
    }
    REQUIRE(parts().size() == 5);
    REQUIRE(Files(opts, "keylog_").empty());
    verify.Validate();
    start_empty(0);
    verify.Validate();

    // The next owner adds to the log in its own term.
    start_empty(3);
    verify.Validate();
    verify.WriteRnd(0, 3000, 20, 5);
    REQUIRE(parts().size() == 6);
    REQUIRE(parts().back() == "keylog_5_main_3");
    start_empty(3);
    verify.Validate();
    Run<CompactRequest>(store);
    Run<FileGcRequest>(store);
    start_empty(3);
    verify.Validate();

    // A branch starts without a log, and deleting it deletes its parts.
    CreateBranchRequest create;
    create.SetTableId(test_tbl_id);
    create.branch_name = "side";
    store->ExecSync(&create);
    REQUIRE(create.Error() == KvError::NoError);
    Run<FileGcRequest>(store);
    REQUIRE(parts().empty());
    verify.WriteRnd(0, 3000, 20, 5);
    REQUIRE(parts().size() == 1);
    start_empty(3);
    verify.Validate();

    // Without the option the next commit writes the pages, and the parts go.
    store->Stop();
    CleanupLocalStore(opts);
    KvOptions off = opts;
    off.key_log = false;
    {
        EloqStore plain(off);
        REQUIRE(plain.Start(MainBranchName, 4) == KvError::NoError);
        verify.SetStore(&plain);
        verify.Validate();
        verify.WriteRnd(0, 3000, 20, 5);
        Run<FileGcRequest>(&plain);
        REQUIRE(parts().empty());
        verify.Validate();
        plain.Stop();
    }
    CleanupLocalStore(opts);
    REQUIRE(store->Start(MainBranchName, 5) == KvError::NoError);
    verify.SetStore(store);
    verify.Validate();
}
