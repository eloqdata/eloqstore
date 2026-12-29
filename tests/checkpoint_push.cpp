#include "checkpoint_push.h"

#include <sys/fsuid.h>
#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <chrono>
#include <cstdint>
#include <filesystem>  // NOLINT(build/c++17)
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common.h"
#include "eloq_store.h"
#include "test_utils.h"
#include "types.h"

namespace fs = std::filesystem;
using eloqstore::KvError;
using eloqstore::TableIdent;
using test_util::Key;

namespace
{
/** The data store shard that all tests push. */
constexpr eloqstore::DsShardId kShard = 0;

/** Makes file permissions apply to this thread, also if the user is root. */
class NoRootAccess
{
public:
    NoRootAccess() : saved_uid_(setfsuid(kNobody))
    {
    }
    ~NoRootAccess()
    {
        setfsuid(saved_uid_);
    }
    NoRootAccess(const NoRootAccess &) = delete;
    NoRootAccess &operator=(const NoRootAccess &) = delete;

private:
    static constexpr uid_t kNobody = 65534;
    const uid_t saved_uid_;  ///< Unchanged if the user is not root.
};

/**
 * @brief The directories of a primary and its backup.
 *
 * Only one store can run in a process, so a test runs the primary and the
 * backup one after the other. Each test runs twice: with partitions in the
 * classic and in the separated layout.
 */
class PushFixture
{
public:
    PushFixture()
    {
        separated_ = GENERATE(false, true);
        fs::remove_all(root_);
        primary_ = MakeOptions({"primary-a", "primary-b"});
        primary_.store_path_weights = {1, 2};
        backup_ = MakeOptions({"backup-a", "backup-b", "backup-c"});
        backup_.store_path_weights = {1, 1, 1};
    }
    ~PushFixture()
    {
        fs::remove_all(root_);
    }

    /**
     * @brief Options of a store that names its files after terms.
     * @param dirs The names of its store paths.
     * @return The options. A data file holds 64 KB, and so does a value file.
     */
    eloqstore::KvOptions MakeOptions(const std::vector<std::string> &dirs) const
    {
        eloqstore::KvOptions opts;
        opts.enable_local_standby = true;
        opts.kv_separation = separated_;
        if (separated_)
        {
            SetKeyLogFromEnvironment(opts);
        }
        opts.pages_per_file_shift = 4;
        opts.value_pages_per_file_shift = 4;
        opts.file_amplify_factor = 2;
        opts.archive_interval_secs = 0;
        opts.standby_max_concurrency = 4;
        for (const std::string &dir : dirs)
        {
            fs::create_directories(root_ / dir);
            opts.store_path.push_back((root_ / dir).string());
        }
        return opts;
    }

    /** @brief Where a primary pushes to if the backup has these options. */
    static eloqstore::BackupLocation LocationOf(
        const eloqstore::KvOptions &backup)
    {
        return {"local", backup.store_path, backup.store_path_weights};
    }

    /**
     * @brief Installs a push in the directories of a node.
     * @param opts The node's options.
     * @param pushed The push.
     * @return What InstallCheckpoint returned.
     */
    static KvError Install(const eloqstore::KvOptions &opts,
                           const eloqstore::PushedCheckpoint &pushed)
    {
        return eloqstore::InstallCheckpoint(opts.store_path,
                                            opts.store_path_weights,
                                            eloqstore::MainBranchName,
                                            pushed,
                                            [](const TableIdent &)
                                            { return true; });
    }

    /** @brief The partition's directory in the store with these options. */
    static fs::path DirOf(const eloqstore::KvOptions &opts,
                          const TableIdent &partition)
    {
        return partition.StorePath(
            opts.store_path,
            eloqstore::ComputeStorePathLut(opts.store_path_weights));
    }

    fs::path root_ = fs::temp_directory_path() / "checkpoint-push-test";
    bool separated_{false};         ///< KvOptions::kv_separation of both.
    eloqstore::KvOptions primary_;  ///< Has two store paths.
    eloqstore::KvOptions backup_;   ///< Has three store paths.
};

/** @brief A push that never gives up. */
bool KeepGoing()
{
    return true;
}

/**
 * @brief Writes one batch.
 * @param store The store.
 * @param partition The partition.
 * @param begin The first key.
 * @param end The key after the last one.
 * @param value The value of all of them; empty deletes them.
 */
void Write(eloqstore::EloqStore &store,
           const TableIdent &partition,
           uint64_t begin,
           uint64_t end,
           const std::string &value)
{
    std::vector<eloqstore::WriteDataEntry> entries;
    for (uint64_t i = begin; i < end; ++i)
    {
        entries.emplace_back(Key(i),
                             value,
                             0,
                             value.empty() ? eloqstore::WriteOp::Delete
                                           : eloqstore::WriteOp::Upsert);
    }
    eloqstore::BatchWriteRequest req;
    req.SetArgs(partition, std::move(entries));
    store.ExecSync(&req);
    REQUIRE(req.Error() == KvError::NoError);
}

/**
 * @brief Checks the value of a range of keys.
 * @param store The store.
 * @param partition The partition.
 * @param begin The first key.
 * @param end The key after the last one.
 * @param value The value they must have; empty if they must not exist.
 */
void Verify(eloqstore::EloqStore &store,
            const TableIdent &partition,
            uint64_t begin,
            uint64_t end,
            const std::string &value)
{
    for (uint64_t i = begin; i < end; ++i)
    {
        eloqstore::ReadRequest req;
        req.SetArgs(partition, Key(i));
        store.ExecSync(&req);
        INFO(partition.ToString() << " key " << i << ", separated: "
                                  << store.Options().kv_separation);
        REQUIRE(req.Error() ==
                (value.empty() ? KvError::NotFound : KvError::NoError));
        REQUIRE((value.empty() || req.value_ == value));
    }
}

/**
 * @brief Pushes and installs a checkpoint.
 * @param pusher The pusher.
 * @param tag The push's name.
 * @param partitions The partitions; empty for all.
 * @param backup The backup's options.
 * @return What was pushed.
 */
eloqstore::PushedCheckpoint PushAndInstall(eloqstore::CheckpointPusher &pusher,
                                           const std::string &tag,
                                           std::vector<TableIdent> partitions,
                                           const eloqstore::KvOptions &backup)
{
    const std::string copy_name = partitions.empty() ? tag : "";
    if (!copy_name.empty())
    {
        REQUIRE(eloqstore::PrepareCopy(backup.store_path, copy_name) ==
                KvError::NoError);
    }
    eloqstore::PushedCheckpoint pushed;
    REQUIRE(
        pusher.Push(tag, std::move(partitions), copy_name, KeepGoing, pushed) ==
        KvError::NoError);
    REQUIRE(PushFixture::Install(backup, pushed) == KvError::NoError);
    pusher.OnInstalled();
    return pushed;
}

/**
 * @brief The names of a partition's files of one type.
 * @param dir The partition's directory.
 * @param type "data", "value", "keylog" or "manifest".
 * @return The names.
 */
std::vector<std::string> FilesOf(const fs::path &dir, std::string_view type)
{
    std::vector<std::string> names;
    if (!fs::exists(dir))
    {
        return names;
    }
    for (const fs::directory_entry &entry : fs::directory_iterator(dir))
    {
        std::string name = entry.path().filename().string();
        if (eloqstore::ParseFileName(name).first == type)
        {
            names.push_back(std::move(name));
        }
    }
    return names;
}

/**
 * @brief The names of a partition's data files and value files.
 * @param dir The partition's directory.
 * @return The names. There are value files only in the separated layout.
 */
std::vector<std::string> ContentFilesOf(const fs::path &dir)
{
    std::vector<std::string> names = FilesOf(dir, "data");
    for (std::string &name : FilesOf(dir, "value"))
    {
        names.push_back(std::move(name));
    }
    return names;
}

/**
 * @brief The files that later writes may add to: the last one of each type.
 * @param names Names of data files and value files.
 * @return Their names.
 */
std::unordered_set<std::string> GrowingFilesOf(
    const std::vector<std::string> &names)
{
    std::map<std::string_view, std::pair<eloqstore::FileId, std::string>> last;
    for (const std::string &name : names)
    {
        const auto [type, suffix] = eloqstore::ParseFileName(name);
        eloqstore::FileId file_id = 0;
        std::string_view branch;
        uint64_t term = 0;
        REQUIRE(eloqstore::ParseDataFileSuffix(suffix, file_id, branch, term));
        auto &newest = last.try_emplace(type, file_id, name).first->second;
        if (file_id > newest.first)
        {
            newest = {file_id, name};
        }
    }
    std::unordered_set<std::string> growing;
    for (const auto &[type, file] : last)
    {
        growing.insert(file.second);
    }
    return growing;
}

/**
 * @brief The inodes of a partition's data files and value files.
 * @param dir The partition's directory.
 * @return The inodes by file name.
 */
std::unordered_map<std::string, uint64_t> InodesOf(const fs::path &dir)
{
    std::unordered_map<std::string, uint64_t> inodes;
    for (const std::string &name : ContentFilesOf(dir))
    {
        struct stat status = {};
        REQUIRE(stat((dir / name).c_str(), &status) == 0);
        inodes.try_emplace(name, status.st_ino);
    }
    return inodes;
}

/**
 * @brief The directories of copies that are not installed.
 * @param opts The options of the backup.
 * @return Their paths.
 */
std::vector<fs::path> IncomingDirs(const eloqstore::KvOptions &opts)
{
    std::vector<fs::path> dirs;
    for (const std::string &store_path : opts.store_path)
    {
        for (const fs::directory_entry &entry :
             fs::directory_iterator(store_path))
        {
            if (entry.path().filename().string().starts_with(
                    eloqstore::IncomingCopyPrefix))
            {
                dirs.push_back(entry.path());
            }
        }
    }
    return dirs;
}

const std::string kOld(300, 'o');    ///< A value.
const std::string kNew(300, 'n');    ///< Another value.
const std::string kThird(300, 't');  ///< A third value.
}  // namespace

TEST_CASE_METHOD(PushFixture,
                 "a pushed checkpoint opens on the backup",
                 "[checkpoint_push]")
{
    std::vector<TableIdent> partitions;
    for (uint32_t i = 0; i < 12; ++i)
    {
        partitions.push_back({"t", i});
    }
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        for (const TableIdent &partition : partitions)
        {
            Write(primary, partition, 0, 2000, kOld);
        }
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        const eloqstore::PushedCheckpoint pushed =
            PushAndInstall(pusher, "push_1", {}, backup_);
        CHECK(pushed.partitions_.size() == partitions.size());
        CHECK(pushed.removed_.empty());
        CHECK(pushed.term_ == 3);
        // The archives are gone on both sides.
        for (const TableIdent &partition : partitions)
        {
            CHECK(FilesOf(DirOf(primary_, partition), "manifest") ==
                  std::vector<std::string>{"manifest_main_3"});
            CHECK(FilesOf(DirOf(backup_, partition), "manifest") ==
                  std::vector<std::string>{"manifest_main_3"});
        }
        primary.Stop();
    }
    {
        // The backup reads in the primary's term, and then takes over.
        eloqstore::EloqStore backup(backup_);
        REQUIRE(backup.StartInstance() == KvError::NoError);
        REQUIRE(backup.AttachShard(kShard, 3, /*read_only=*/true) ==
                KvError::NoError);
        Verify(backup, partitions[5], 0, 2000, kOld);
        REQUIRE(backup.DetachShard(kShard) == KvError::NoError);
        REQUIRE(backup.AttachShard(kShard, 4) == KvError::NoError);
        Write(backup, partitions[5], 1000, 3000, kNew);
        for (const TableIdent &partition : partitions)
        {
            const bool written = partition == partitions[5];
            Verify(backup, partition, 0, 1000, kOld);
            Verify(backup, partition, 1000, 2000, written ? kNew : kOld);
            Verify(backup, partition, 2000, 3000, written ? kNew : "");
        }
        backup.Stop();
    }
}

TEST_CASE_METHOD(PushFixture,
                 "later pushes send only what changed",
                 "[checkpoint_push]")
{
    const TableIdent changed{"t", 0};
    const TableIdent unchanged{"t", 1};
    const TableIdent dropped{"gone", 0};
    const TableIdent created{"t", 2};
    eloqstore::EloqStore primary(primary_);
    REQUIRE(primary.Start("main", 3) == KvError::NoError);
    Write(primary, changed, 0, 5000, kOld);
    Write(primary, unchanged, 0, 5000, kOld);
    Write(primary, dropped, 0, 100, kOld);
    eloqstore::CheckpointPusher pusher(&primary, kShard, LocationOf(backup_));
    const eloqstore::PushedCheckpoint first =
        PushAndInstall(pusher, "push_1", {}, backup_);
    REQUIRE(first.partitions_.size() == 3);

    // Many small checkpoints: each adds to the file that the one before it
    // pushed, and sometimes fills it.
    for (uint64_t i = 0; i < 40; ++i)
    {
        Write(primary, changed, i * 10, i * 10 + 10, kNew);
        const eloqstore::PushedCheckpoint pushed = PushAndInstall(
            pusher, "push_2_" + std::to_string(i), {changed}, backup_);
        CHECK(pushed.partitions_ == std::vector<TableIdent>{changed});
        CHECK(pushed.files_ < first.files_ / 4);
    }

    eloqstore::DropTableRequest drop;
    drop.SetArgs("gone");
    primary.ExecSync(&drop);
    REQUIRE(drop.Error() == KvError::NoError);
    Write(primary, created, 0, 100, kThird);
    const eloqstore::PushedCheckpoint last =
        PushAndInstall(pusher, "push_3", {changed, dropped, created}, backup_);
    CHECK(last.removed_ == std::vector<TableIdent>{dropped});

    // A new copy of everything keeps the full files that the backup has.
    const std::unordered_map<std::string, uint64_t> before =
        InodesOf(DirOf(backup_, unchanged));
    REQUIRE(before.size() > 3);
    const eloqstore::PushedCheckpoint all =
        PushAndInstall(pusher, "push_4", {}, backup_);
    CHECK(all.partitions_.size() == 3);
    const std::unordered_set<std::string> growing =
        GrowingFilesOf(ContentFilesOf(DirOf(backup_, unchanged)));
    CHECK(growing.size() == (separated_ ? 2 : 1));
    for (const auto &[name, inode] : InodesOf(DirOf(backup_, unchanged)))
    {
        INFO(name);
        const auto it = before.find(name);
        REQUIRE(it != before.end());
        CHECK((it->second == inode) == !growing.contains(name));
    }
    CHECK(IncomingDirs(backup_).empty());
    primary.Stop();

    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.Start("main", 4) == KvError::NoError);
    Verify(backup, changed, 0, 400, kNew);
    Verify(backup, changed, 400, 5000, kOld);
    Verify(backup, unchanged, 0, 5000, kOld);
    Verify(backup, created, 0, 100, kThird);
    Verify(backup, dropped, 0, 100, "");
    backup.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a running backup sees a checkpoint once it reopens",
                 "[checkpoint_push]")
{
    const TableIdent partition{"t", 0};
    const TableIdent dropped{"gone", 0};
    const TableIdent created{"new", 0};
    eloqstore::PushedCheckpoint second;
    size_t primary_files = 0;
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        Write(primary, partition, 0, 5000, kOld);
        Write(primary, dropped, 0, 100, kOld);
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        PushAndInstall(pusher, "push_1", {}, backup_);

        // Rewrites everything, so that no old file is needed any more.
        Write(primary, partition, 0, 5000, kNew);
        Write(primary, created, 0, 100, kNew);
        eloqstore::DropTableRequest drop;
        drop.SetArgs("gone");
        primary.ExecSync(&drop);
        REQUIRE(drop.Error() == KvError::NoError);
        REQUIRE(pusher.Push("push_2",
                            {partition, dropped, created},
                            "",
                            KeepGoing,
                            second) == KvError::NoError);
        primary.Stop();
        primary_files = ContentFilesOf(DirOf(primary_, partition)).size();
    }

    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.StartInstance() == KvError::NoError);
    REQUIRE(backup.AttachShard(kShard, 3, /*read_only=*/true) ==
            KvError::NoError);
    Verify(backup, partition, 0, 5000, kOld);
    Verify(backup, dropped, 0, 100, kOld);
    Verify(backup, created, 0, 100, "");
    REQUIRE(Install(backup_, second) == KvError::NoError);

    eloqstore::GlobalReopenRequest reopen;
    reopen.SetPartitions({partition, dropped, created});
    backup.ExecSync(&reopen);
    REQUIRE(reopen.Error() == KvError::NoError);
    Verify(backup, partition, 0, 5000, kNew);
    Verify(backup, dropped, 0, 100, "");
    Verify(backup, created, 0, 100, kNew);

    // The files that only the old state used go away.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    size_t files = 0;
    size_t dropped_files = 0;
    do
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        files = ContentFilesOf(DirOf(backup_, partition)).size();
        dropped_files = ContentFilesOf(DirOf(backup_, dropped)).size();
    } while ((files > primary_files || dropped_files > 0) &&
             std::chrono::steady_clock::now() < deadline);
    CHECK(files <= primary_files);
    CHECK(dropped_files == 0);
    Verify(backup, partition, 0, 5000, kNew);
    backup.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a pushed checkpoint brings the key log",
                 "[checkpoint_push]")
{
    if (!separated_)
    {
        return;
    }
    for (eloqstore::KvOptions *opts : {&primary_, &backup_})
    {
        opts->key_log = true;
        // Between two and four parts of 4 KB.
        opts->key_log_limit = 20000;
    }
    const TableIdent partition{"t", 0};
    eloqstore::PushedCheckpoint last;
    size_t max_parts = 0;
    bool written_back = false;
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        Write(primary, partition, 0, 5000, kOld);
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        PushAndInstall(pusher, "push_1", {}, backup_);

        uint64_t pushed_parts = 0;
        for (uint64_t i = 0; i < 12; ++i)
        {
            Write(primary, partition, i * 10, i * 10 + 10, kNew);
            const eloqstore::KvSeparationStats stats =
                primary.GetKvSeparationStats();
            const uint64_t parts =
                stats[eloqstore::KvSeparationStats::kKeyLogParts];
            const eloqstore::PushedCheckpoint pushed = PushAndInstall(
                pusher, "push_2_" + std::to_string(i), {partition}, backup_);
            if (parts > pushed_parts)
            {
                // One new part, and the tails of the other two file types.
                CHECK(pushed.files_ <= 5);
            }
            pushed_parts = parts;
            max_parts = std::max(
                max_parts, FilesOf(DirOf(backup_, partition), "keylog").size());
        }
        written_back =
            primary.GetKvSeparationStats()
                [eloqstore::KvSeparationStats::kKeyLogWriteBacks] > 0;
        Write(primary, partition, 1000, 1010, kNew);
        Write(primary, partition, 0, 10, kThird);
        REQUIRE(pusher.Push("push_3", {partition}, "", KeepGoing, last) ==
                KvError::NoError);
        primary.Stop();
    }
    CHECK(max_parts >= 2);
    CHECK(written_back);

    // A running backup applies the log each time it reopens the partition.
    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.StartInstance() == KvError::NoError);
    REQUIRE(backup.AttachShard(kShard, 3, /*read_only=*/true) ==
            KvError::NoError);
    Verify(backup, partition, 0, 120, kNew);
    Verify(backup, partition, 120, 5000, kOld);
    REQUIRE(Install(backup_, last) == KvError::NoError);
    eloqstore::GlobalReopenRequest reopen;
    reopen.SetPartitions({partition});
    backup.ExecSync(&reopen);
    REQUIRE(reopen.Error() == KvError::NoError);
    Verify(backup, partition, 0, 10, kThird);
    Verify(backup, partition, 10, 120, kNew);
    Verify(backup, partition, 120, 1000, kOld);
    Verify(backup, partition, 1000, 1010, kNew);

    // As the new primary it goes on with the log, and deletes the parts that
    // are not used any more, whoever wrote them.
    REQUIRE(backup.DetachShard(kShard) == KvError::NoError);
    REQUIRE(backup.AttachShard(kShard, 4) == KvError::NoError);
    for (uint64_t i = 0; i < 12; ++i)
    {
        Write(backup, partition, 2000 + i * 10, 2010 + i * 10, kThird);
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    size_t parts = 0;
    do
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        parts = FilesOf(DirOf(backup_, partition), "keylog").size();
    } while (parts > 4 && std::chrono::steady_clock::now() < deadline);
    CHECK(parts <= 4);
    backup.Stop();

    eloqstore::EloqStore again(backup_);
    REQUIRE(again.Start("main", 5) == KvError::NoError);
    Verify(again, partition, 0, 10, kThird);
    Verify(again, partition, 10, 120, kNew);
    Verify(again, partition, 2000, 2120, kThird);
    Verify(again, partition, 2120, 5000, kOld);
    again.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a table dropped in a later term stays dropped",
                 "[checkpoint_push]")
{
    const TableIdent kept{"kept", 0};
    std::vector<TableIdent> dropped;
    for (uint32_t i = 0; i < 20; ++i)
    {
        dropped.push_back({"gone", i});
    }
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        Write(primary, kept, 0, 100, kOld);
        for (const TableIdent &partition : dropped)
        {
            Write(primary, partition, 0, 1000, kOld);
        }
        primary.Stop();
    }
    {
        // The next primary has opened none of the partitions, so their
        // manifests still have the names of the term before.
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 5) == KvError::NoError);
        eloqstore::DropTableRequest drop;
        drop.SetArgs("gone");
        primary.ExecSync(&drop);
        REQUIRE(drop.Error() == KvError::NoError);
        for (const TableIdent &partition : dropped)
        {
            CHECK(FilesOf(DirOf(primary_, partition), "manifest").empty());
        }

        // A push of everything right after the drop does not bring it back.
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        const eloqstore::PushedCheckpoint pushed =
            PushAndInstall(pusher, "push_1", {}, backup_);
        CHECK(pushed.partitions_ == std::vector<TableIdent>{kept});
        Verify(primary, kept, 0, 100, kOld);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        auto data_files = [&]()
        {
            size_t files = 0;
            for (const TableIdent &partition : dropped)
            {
                Verify(primary, partition, 0, 1, "");
                files += ContentFilesOf(DirOf(primary_, partition)).size();
            }
            return files;
        };
        while (data_files() > 0 && std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        CHECK(data_files() == 0);
        primary.Stop();
    }
}

TEST_CASE_METHOD(PushFixture,
                 "directories that disappear do not stop a push",
                 "[checkpoint_push]")
{
    // The cleanup after a drop deletes the partitions' directories while a push
    // of everything looks for partitions.
    const TableIdent kept{"kept", 0};
    eloqstore::EloqStore primary(primary_);
    REQUIRE(primary.Start("main", 3) == KvError::NoError);
    Write(primary, kept, 0, 100, kOld);

    std::atomic<bool> stop{false};
    std::thread cleanup(
        [&]
        {
            while (!stop)
            {
                for (uint32_t i = 0; i < 50; ++i)
                {
                    fs::create_directories(DirOf(primary_, {"gone", i}));
                }
                for (uint32_t i = 0; i < 50; ++i)
                {
                    fs::remove(DirOf(primary_, {"gone", i}));
                }
            }
        });
    size_t failed = 0;
    for (uint32_t i = 0; i < 300; ++i)
    {
        eloqstore::GlobalArchiveRequest request;
        request.SetAction(eloqstore::GlobalArchiveRequest::Action::Create);
        request.SetTag("push_" + std::to_string(i));
        request.SetCollectFiles(true);
        request.SetDsShard(kShard);
        primary.ExecSync(&request);
        failed += request.Error() != KvError::NoError;
    }
    stop = true;
    cleanup.join();
    REQUIRE(failed == 0);
    primary.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a running backup opens many new partitions at once",
                 "[checkpoint_push]")
{
    // Every partition has several hundred pages, so that the cleanup that
    // follows its reopen pauses while other partitions are added.
    constexpr uint64_t kKeys = 4000;
    std::vector<TableIdent> partitions;
    for (uint32_t i = 0; i < 200; ++i)
    {
        partitions.push_back({"t", i});
    }
    eloqstore::PushedCheckpoint pushed;
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        for (const TableIdent &partition : partitions)
        {
            Write(primary, partition, 0, kKeys, kOld);
        }
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        REQUIRE(pusher.Push("push_1", partitions, "", KeepGoing, pushed) ==
                KvError::NoError);
        primary.Stop();
    }

    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.StartInstance() == KvError::NoError);
    REQUIRE(backup.AttachShard(kShard, 3, /*read_only=*/true) ==
            KvError::NoError);
    REQUIRE(Install(backup_, pushed) == KvError::NoError);
    eloqstore::GlobalReopenRequest reopen;
    reopen.SetPartitions(partitions);
    backup.ExecSync(&reopen);
    REQUIRE(reopen.Error() == KvError::NoError);
    for (const TableIdent &partition : partitions)
    {
        Verify(backup, partition, 0, 1, kOld);
        Verify(backup, partition, kKeys - 1, kKeys, kOld);
    }
    backup.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "reads go on while checkpoints are installed",
                 "[checkpoint_push]")
{
    const TableIdent partition{"t", 0};
    constexpr int kPushes = 20;
    constexpr uint64_t kKeys = 1000;
    auto value_of = [](int push)
    { return std::string(300, static_cast<char>('a' + push)); };
    const fs::path aside = root_ / "aside";
    fs::create_directories(aside);
    const fs::path dir = DirOf(backup_, partition);

    // The primary writes a new value to all keys before each push. The pushes'
    // manifests are kept aside to be installed one by one.
    std::vector<eloqstore::PushedCheckpoint> pushes(kPushes);
    std::vector<std::string> manifests(kPushes);
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        for (int i = 0; i < kPushes; ++i)
        {
            const std::string tag = "push_" + std::to_string(i);
            manifests[i] = "manifest_main_3_" + tag;
            Write(primary, partition, 0, kKeys, value_of(i));
            if (i == 0)
            {
                PushAndInstall(pusher, tag, {}, backup_);
                continue;
            }
            REQUIRE(pusher.Push(tag, {partition}, "", KeepGoing, pushes[i]) ==
                    KvError::NoError);
            pusher.OnInstalled();
            fs::rename(dir / manifests[i], aside / manifests[i]);
        }
        primary.Stop();
    }

    auto install = [&](int i)
    {
        fs::rename(aside / manifests[i], dir / manifests[i]);
        REQUIRE(Install(backup_, pushes[i]) == KvError::NoError);
    };
    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.StartInstance() == KvError::NoError);
    REQUIRE(backup.AttachShard(kShard, 3, /*read_only=*/true) ==
            KvError::NoError);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> reads{0};
    std::string failure;
    std::thread reader(
        [&]()
        {
            std::string newest = value_of(0);
            for (uint64_t i = 0; !stop.load(); ++i)
            {
                eloqstore::ReadRequest req;
                req.SetArgs(partition, Key(i % kKeys));
                backup.ExecSync(&req);
                if (req.Error() != KvError::NoError ||
                    req.value_.size() != newest.size() || req.value_ < newest)
                {
                    failure = std::string("read ") + std::to_string(i) + ": " +
                              req.ErrMessage() + ", value " +
                              req.value_.substr(0, 1) + " after " +
                              newest.substr(0, 1);
                    return;
                }
                newest = req.value_;
                reads.fetch_add(1);
            }
        });
    for (int i = 1; i < kPushes; ++i)
    {
        install(i);
        eloqstore::GlobalReopenRequest reopen;
        reopen.SetPartitions({partition});
        backup.ExecSync(&reopen);
        CHECK(reopen.Error() == KvError::NoError);
        const uint64_t before = reads.load();
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (reads.load() < before + 200 &&
               std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    stop.store(true);
    reader.join();
    CHECK(failure == "");
    Verify(backup, partition, 0, kKeys, value_of(kPushes - 1));
    backup.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a push sends its checkpoint while compaction runs",
                 "[checkpoint_push]")
{
    const TableIdent partition{"t", 0};
    const std::string large(10000, 'l');  // Takes several pages.
    constexpr uint64_t kKeys = 3000;
    const fs::path dir = DirOf(primary_, partition);
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        Write(primary, partition, 0, kKeys, kOld);
        PushAndInstall(pusher, "push_1", {}, backup_);

        Write(primary, partition, 0, kKeys, kNew);
        Write(primary, partition, kKeys, kKeys + 100, large);
        // With the key log the data files are needed until a write-back.
        const std::vector<std::string> sent =
            primary_.key_log ? FilesOf(dir, "value") : ContentFilesOf(dir);
        // The files that hold the state being pushed.
        auto left = [&]()
        {
            const std::vector<std::string> names = ContentFilesOf(dir);
            return std::count_if(sent.begin(),
                                 sent.end(),
                                 [&](const std::string &name) {
                                     return std::find(names.begin(),
                                                      names.end(),
                                                      name) != names.end();
                                 });
        };
        // Once the first files are on their way, everything is written again,
        // so that the store needs none of the files any more.
        bool rewritten = false;
        eloqstore::PushedCheckpoint pushed;
        REQUIRE(pusher.Push(
                    "push_2",
                    {partition},
                    "",
                    [&]()
                    {
                        if (!rewritten)
                        {
                            rewritten = true;
                            for (int i = 0; i < 3; ++i)
                            {
                                Write(
                                    primary, partition, 0, kKeys + 100, kThird);
                            }
                        }
                        return true;
                    },
                    pushed) == KvError::NoError);
        CHECK(rewritten);
        REQUIRE(Install(backup_, pushed) == KvError::NoError);
        Verify(primary, partition, 0, kKeys + 100, kThird);

        // They go once the push is over.
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        do
        {
            Write(primary, partition, 0, kKeys + 100, kThird);
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        } while (left() > 0 && std::chrono::steady_clock::now() < deadline);
        CHECK(left() == 0);
        primary.Stop();
    }
    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.Start("main", 4) == KvError::NoError);
    Verify(backup, partition, 0, kKeys, kNew);
    Verify(backup, partition, kKeys, kKeys + 100, large);
    // The new primary compacts the files that it was sent.
    for (int i = 0; i < 3; ++i)
    {
        Write(backup, partition, 0, kKeys, kOld);
    }
    Verify(backup, partition, 0, kKeys, kOld);
    Verify(backup, partition, kKeys, kKeys + 100, large);
    backup.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "an unfinished push changes nothing on the backup",
                 "[checkpoint_push]")
{
    const TableIdent first{"t", 0};
    const TableIdent second{"t", 1};
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        Write(primary, first, 0, 3000, kOld);
        Write(primary, second, 0, 3000, kOld);
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        PushAndInstall(pusher, "push_1", {}, backup_);

        Write(primary, first, 0, 3000, kNew);
        Write(primary, second, 0, 3000, kNew);
        eloqstore::PushedCheckpoint pushed;
        CHECK(pusher.Push(
                  "push_2",
                  {first, second},
                  "",
                  []() { return false; },
                  pushed) == KvError::NotRunning);
        CHECK(FilesOf(DirOf(primary_, first), "manifest").size() == 1);

        // The files of this one arrive, but one manifest is lost.
        REQUIRE(pusher.Push("push_3", {first, second}, "", KeepGoing, pushed) ==
                KvError::NoError);
        REQUIRE(fs::remove(DirOf(backup_, second) / "manifest_main_3_push_3"));
        CHECK(Install(backup_, pushed) == KvError::NotFound);
        primary.Stop();
    }
    {
        eloqstore::EloqStore backup(backup_);
        REQUIRE(backup.StartInstance() == KvError::NoError);
        REQUIRE(backup.AttachShard(kShard, 3, /*read_only=*/true) ==
                KvError::NoError);
        Verify(backup, first, 0, 3000, kOld);
        Verify(backup, second, 0, 3000, kOld);
        backup.Stop();
    }
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        PushAndInstall(pusher, "push_4", {}, backup_);
        CHECK(FilesOf(DirOf(backup_, first), "manifest").size() == 1);
        primary.Stop();
    }
    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.Start("main", 4) == KvError::NoError);
    Verify(backup, first, 0, 3000, kNew);
    Verify(backup, second, 0, 3000, kNew);
    backup.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a former primary takes the state of the new one",
                 "[checkpoint_push]")
{
    const TableIdent shared{"t", 0};
    const TableIdent only_old{"t", 1};
    const TableIdent only_new{"t", 2};
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        Write(primary, shared, 0, 3000, kOld);
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        PushAndInstall(pusher, "push_1", {}, backup_);
        // These never reach the backup.
        Write(primary, shared, 0, 3000, kThird);
        Write(primary, only_old, 0, 100, kThird);
        primary.Stop();
    }
    {
        eloqstore::EloqStore backup(backup_);
        REQUIRE(backup.Start("main", 4) == KvError::NoError);
        Write(backup, shared, 0, 1000, kNew);
        Write(backup, only_new, 0, 100, kNew);
        eloqstore::CheckpointPusher pusher(
            &backup, kShard, LocationOf(primary_));
        const eloqstore::PushedCheckpoint pushed =
            PushAndInstall(pusher, "push_1", {}, primary_);
        CHECK(pushed.partitions_.size() == 2);
        backup.Stop();
    }
    eloqstore::EloqStore primary(primary_);
    REQUIRE(primary.StartInstance() == KvError::NoError);
    REQUIRE(primary.AttachShard(kShard, 4, /*read_only=*/true) ==
            KvError::NoError);
    eloqstore::GlobalReopenRequest reopen;
    primary.ExecSync(&reopen);
    REQUIRE(reopen.Error() == KvError::NoError);
    Verify(primary, shared, 0, 1000, kNew);
    Verify(primary, shared, 1000, 3000, kOld);
    Verify(primary, only_old, 0, 100, "");
    Verify(primary, only_new, 0, 100, kNew);
    REQUIRE(primary.DetachShard(kShard) == KvError::NoError);
    REQUIRE(primary.AttachShard(kShard, 5) == KvError::NoError);
    Write(primary, shared, 2000, 4000, kThird);
    Verify(primary, shared, 0, 1000, kNew);
    Verify(primary, shared, 1000, 2000, kOld);
    Verify(primary, shared, 2000, 4000, kThird);
    primary.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "only full files keep their time on the backup",
                 "[checkpoint_push]")
{
    const TableIdent partition{"t", 0};
    eloqstore::EloqStore primary(primary_);
    REQUIRE(primary.Start("main", 3) == KvError::NoError);
    Write(primary, partition, 0, 1003, kOld);
    eloqstore::CheckpointPusher pusher(&primary, kShard, LocationOf(backup_));
    PushAndInstall(pusher, "push_1", {}, backup_);

    auto mtime = [&](const eloqstore::KvOptions &opts, const std::string &name)
    {
        struct stat status = {};
        REQUIRE(stat((DirOf(opts, partition) / name).c_str(), &status) == 0);
        return std::make_pair(status.st_mtim.tv_sec, status.st_mtim.tv_nsec);
    };
    const std::vector<std::string> names =
        ContentFilesOf(DirOf(backup_, partition));
    REQUIRE(names.size() > 3);
    const std::unordered_set<std::string> growing = GrowingFilesOf(names);
    CHECK(growing.size() == (separated_ ? 2 : 1));
    for (const std::string &name : names)
    {
        INFO(name);
        CHECK((mtime(primary_, name) == mtime(backup_, name)) ==
              !growing.contains(name));
    }
    primary.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a copy that is not installed changes nothing",
                 "[checkpoint_push]")
{
    // Both nodes have led: the last file that the old primary wrote is longer
    // than the copy of it that the new primary has.
    const TableIdent first{"t", 0};
    const TableIdent second{"t", 1};
    const TableIdent only_old{"t", 2};
    auto write_old_primary = [&](uint64_t end)
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        Write(primary, first, 0, end, kOld);
        Write(primary, second, 0, end, kOld);
        if (end == 1000)
        {
            eloqstore::CheckpointPusher pusher(
                &primary, kShard, LocationOf(backup_));
            PushAndInstall(pusher, "push_1", {}, backup_);
            // These never reach the backup.
            Write(primary, first, 990, 1003, kThird);
            Write(primary, second, 990, 1003, kThird);
            Write(primary, only_old, 0, 100, kThird);
        }
        primary.Stop();
    };
    write_old_primary(1000);
    auto verify_old_primary = [&]()
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.StartInstance() == KvError::NoError);
        REQUIRE(primary.AttachShard(kShard, 3, /*read_only=*/true) ==
                KvError::NoError);
        for (const TableIdent &partition : {first, second})
        {
            Verify(primary, partition, 0, 990, kOld);
            Verify(primary, partition, 990, 1003, kThird);
        }
        Verify(primary, only_old, 0, 100, kThird);
        primary.Stop();
    };

    eloqstore::PushedCheckpoint pushed;
    {
        eloqstore::EloqStore backup(backup_);
        REQUIRE(backup.Start("main", 4) == KvError::NoError);
        Write(backup, first, 0, 500, kNew);
        Write(backup, second, 0, 500, kNew);
        eloqstore::CheckpointPusher pusher(
            &backup, kShard, LocationOf(primary_));

        // Ends in the middle.
        REQUIRE(eloqstore::PrepareCopy(primary_.store_path, "copy_1") ==
                KvError::NoError);
        int calls = 0;
        CHECK(pusher.Push(
                  "push_2",
                  {},
                  "copy_1",
                  [&calls]() { return ++calls < 3; },
                  pushed) == KvError::NotRunning);
        CHECK_FALSE(IncomingDirs(primary_).empty());

        // Arrives, but one manifest is lost.
        REQUIRE(eloqstore::PrepareCopy(primary_.store_path, "copy_2") ==
                KvError::NoError);
        for (const fs::path &dir : IncomingDirs(primary_))
        {
            CHECK(dir.filename() == ".incoming_copy_2");
        }
        REQUIRE(pusher.Push("push_3", {}, "copy_2", KeepGoing, pushed) ==
                KvError::NoError);
        const fs::path dir = DirOf(primary_, second);
        REQUIRE(fs::remove(dir.parent_path() / ".incoming_copy_2" /
                           dir.filename() / "manifest_main_4_push_3"));
        CHECK(Install(primary_, pushed) == KvError::NotFound);

        // Arrives.
        REQUIRE(eloqstore::PrepareCopy(primary_.store_path, "copy_3") ==
                KvError::NoError);
        REQUIRE(pusher.Push("push_4", {}, "copy_3", KeepGoing, pushed) ==
                KvError::NoError);
        backup.Stop();
    }
    verify_old_primary();

    // A store that has the old state open sees the copy once the shard is
    // detached, the copy installed and the shard attached again.
    eloqstore::EloqStore primary(primary_);
    REQUIRE(primary.StartInstance() == KvError::NoError);
    REQUIRE(primary.AttachShard(kShard, 3, /*read_only=*/true) ==
            KvError::NoError);
    Verify(primary, first, 990, 1003, kThird);
    REQUIRE(primary.DetachShard(kShard) == KvError::NoError);
    REQUIRE(Install(primary_, pushed) == KvError::NoError);
    CHECK(IncomingDirs(primary_).empty());
    CHECK_FALSE(fs::exists(DirOf(primary_, only_old)));
    REQUIRE(primary.AttachShard(kShard, 4, /*read_only=*/true) ==
            KvError::NoError);
    for (const TableIdent &partition : {first, second})
    {
        Verify(primary, partition, 0, 500, kNew);
        Verify(primary, partition, 500, 1000, kOld);
        Verify(primary, partition, 1000, 1003, "");
    }
    Verify(primary, only_old, 0, 100, "");
    REQUIRE(primary.DetachShard(kShard) == KvError::NoError);
    REQUIRE(primary.AttachShard(kShard, 5) == KvError::NoError);
    Write(primary, first, 400, 1200, kThird);
    Verify(primary, first, 0, 400, kNew);
    Verify(primary, first, 400, 1200, kThird);
    primary.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "a copy that is installed half-way leaves whole partitions",
                 "[checkpoint_push]")
{
    std::vector<TableIdent> partitions;
    for (uint32_t i = 0; i < 6; ++i)
    {
        partitions.push_back({"t", i});
    }
    eloqstore::PushedCheckpoint pushed;
    {
        eloqstore::EloqStore primary(primary_);
        REQUIRE(primary.Start("main", 3) == KvError::NoError);
        for (const TableIdent &partition : partitions)
        {
            Write(primary, partition, 0, 1000, kOld);
        }
        eloqstore::CheckpointPusher pusher(
            &primary, kShard, LocationOf(backup_));
        PushAndInstall(pusher, "push_1", {}, backup_);
        for (const TableIdent &partition : partitions)
        {
            Write(primary, partition, 0, 1000, kNew);
        }
        REQUIRE(eloqstore::PrepareCopy(backup_.store_path, "copy") ==
                KvError::NoError);
        REQUIRE(pusher.Push("push_2", {}, "copy", KeepGoing, pushed) ==
                KvError::NoError);
        primary.Stop();
    }
    // Nothing can be swapped in the store path of the third one.
    const fs::path blocked =
        DirOf(backup_, pushed.partitions_[2]).parent_path();
    for (const std::string &store_path : backup_.store_path)
    {
        fs::permissions(store_path, fs::perms::all);
        for (const auto &entry : fs::recursive_directory_iterator(store_path))
        {
            fs::permissions(entry.path(), fs::perms::all);
        }
    }
    REQUIRE(chmod(blocked.c_str(), 0555) == 0);
    {
        const NoRootAccess no_root_access;
        REQUIRE(Install(backup_, pushed) != KvError::NoError);
    }
    REQUIRE(chmod(blocked.c_str(), 0755) == 0);

    int installed = 0;
    int not_installed = 0;
    eloqstore::EloqStore backup(backup_);
    REQUIRE(backup.Start("main", 4) == KvError::NoError);
    for (const TableIdent &partition : partitions)
    {
        eloqstore::ReadRequest req;
        req.SetArgs(partition, Key(0));
        backup.ExecSync(&req);
        REQUIRE(req.Error() == KvError::NoError);
        const std::string value = req.value_;
        CHECK((value == kOld || value == kNew));
        (value == kNew ? installed : not_installed) += 1;
        Verify(backup, partition, 0, 1000, value);
        Write(backup, partition, 500, 1500, kThird);
        Verify(backup, partition, 0, 500, value);
        Verify(backup, partition, 500, 1500, kThird);
    }
    CHECK(installed > 0);
    CHECK(not_installed > 0);
    backup.Stop();
}

TEST_CASE_METHOD(PushFixture,
                 "the record of a full copy survives and disturbs no store",
                 "[checkpoint_push]")
{
    std::optional<bool> has_full_copy(true);
    REQUIRE(eloqstore::ReadHasFullCopy(
                backup_.store_path, kShard, has_full_copy) == KvError::NoError);
    CHECK_FALSE(has_full_copy.has_value());
    for (const bool value : {false, true, false})
    {
        REQUIRE(eloqstore::WriteHasFullCopy(
                    backup_.store_path, kShard, value) == KvError::NoError);
        REQUIRE(eloqstore::ReadHasFullCopy(backup_.store_path,
                                           kShard,
                                           has_full_copy) == KvError::NoError);
        CHECK(has_full_copy == value);
    }
    REQUIRE(eloqstore::ReadHasFullCopy(backup_.store_path,
                                       kShard + 1,
                                       has_full_copy) == KvError::NoError);
    CHECK_FALSE(has_full_copy.has_value());

    REQUIRE(eloqstore::PrepareCopy(backup_.store_path, "left_over") ==
            KvError::NoError);
    eloqstore::EloqStore store(backup_);
    REQUIRE(store.Start("main", 1) == KvError::NoError);
    Write(store, {"t", 0}, 0, 10, kOld);
    store.Stop();
    REQUIRE(eloqstore::PrepareCopy(backup_.store_path, "") == KvError::NoError);
    CHECK(IncomingDirs(backup_).empty());
}
