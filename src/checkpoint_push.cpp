#include "checkpoint_push.h"

#include <fcntl.h>
#include <glog/logging.h>
#include <spawn.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <utility>

#include "async_io_manager.h"
#include "common.h"
#include "eloq_store.h"
#include "utils.h"

extern char **environ;

namespace eloqstore
{
namespace fs = std::filesystem;

namespace
{
/** Files per rsync process below which another process is not worth it. */
constexpr size_t kMinFilesPerProcess = 32;

/** How often the push looks at its rsync processes. */
constexpr auto kPollInterval = std::chrono::milliseconds(20);

/**
 * How rsync reaches the backup: it never asks for a password, and gives up
 * within seconds if the backup does not answer.
 */
constexpr char kRemoteShell[] =
    "ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 "
    "-o ServerAliveCountMax=3";

/** @name The content of the file that WriteHasFullCopy() writes
 * @{ */
constexpr std::string_view kYes = "yes\n";
constexpr std::string_view kNo = "no\n";
/** @} */

/** Closes a file descriptor when it goes out of scope. */
class FdGuard
{
public:
    explicit FdGuard(int fd) : fd_(fd)
    {
    }
    FdGuard(FdGuard &&other) noexcept : fd_(std::exchange(other.fd_, -1))
    {
    }
    FdGuard(const FdGuard &) = delete;
    FdGuard &operator=(const FdGuard &) = delete;
    FdGuard &operator=(FdGuard &&) = delete;
    ~FdGuard()
    {
        if (fd_ >= 0)
        {
            close(fd_);
        }
    }
    int Get() const
    {
        return fd_;
    }

private:
    int fd_{-1};
};

/**
 * @brief Writes a whole buffer.
 * @param fd The file.
 * @param data The buffer.
 * @return Whether all of it was written; else errno says why.
 */
bool WriteAll(int fd, std::string_view data)
{
    while (!data.empty())
    {
        const ssize_t written = write(fd, data.data(), data.size());
        if (written < 0)
        {
            if (errno == EINTR)
            {
                continue;
            }
            return false;
        }
        data.remove_prefix(static_cast<size_t>(written));
    }
    return true;
}

/**
 * @brief Writes a directory's entries to disk.
 * @param dir The directory.
 * @return NoError, or the file system error.
 */
KvError SyncDirectory(const fs::path &dir)
{
    const FdGuard fd(open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (fd.Get() < 0 || fsync(fd.Get()) != 0)
    {
        const int err = errno;
        LOG(ERROR) << "Failed to sync " << dir << ": " << strerror(err);
        return ToKvError(-err);
    }
    return KvError::NoError;
}

/**
 * @brief Starts a process that reads a list from its standard input.
 * @param args The program and its arguments.
 * @param input The list.
 * @param[out] pid The process.
 * @return NoError if it runs.
 */
KvError Spawn(const std::vector<std::string> &args,
              std::string_view input,
              pid_t &pid)
{
    const FdGuard input_fd(memfd_create("rsync-files", MFD_CLOEXEC));
    if (input_fd.Get() < 0 || !WriteAll(input_fd.Get(), input) ||
        lseek(input_fd.Get(), 0, SEEK_SET) != 0)
    {
        const int err = errno;
        LOG(ERROR) << "Failed to list the files for " << args.front() << ": "
                   << strerror(err);
        return ToKvError(-err);
    }

    std::vector<char *> argv;
    argv.reserve(args.size() + 1);
    for (const std::string &arg : args)
    {
        argv.push_back(const_cast<char *>(arg.c_str()));
    }
    argv.push_back(nullptr);

    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_adddup2(&actions, input_fd.Get(), STDIN_FILENO);
    const int rc = posix_spawnp(
        &pid, argv.front(), &actions, nullptr, argv.data(), environ);
    posix_spawn_file_actions_destroy(&actions);
    if (rc != 0)
    {
        LOG(ERROR) << "Failed to start " << args.front() << ": "
                   << strerror(rc);
        return ToKvError(-rc);
    }
    return KvError::NoError;
}

/**
 * @brief The path index of partitions for a list of store paths
 * (TableIdent::StorePath).
 * @param store_paths The store paths.
 * @param weights Their weights; empty if all weigh the same.
 * @return The index.
 */
std::vector<uint32_t> StorePathLut(const std::vector<std::string> &store_paths,
                                   std::vector<uint64_t> weights)
{
    if (weights.empty())
    {
        weights.resize(store_paths.size(), 1);
    }
    return ComputeStorePathLut(weights);
}

/**
 * @brief Removes a partition's manifests, archives included, and what rsync
 * left of them when it was stopped.
 * @param dir The partition's directory; it may not exist.
 * @param keep The name of a manifest to keep; empty to remove all, which
 * leaves the partition without data.
 * @return NoError, or the file system error.
 */
KvError RemoveManifests(const fs::path &dir, std::string_view keep)
{
    std::error_code ec;
    std::vector<fs::path> manifests;
    fs::directory_iterator it(dir, ec);
    for (; !ec && it != fs::directory_iterator(); it.increment(ec))
    {
        const std::string name = it->path().filename().string();
        std::string_view type = ParseFileName(name).first;
        if (type.starts_with('.'))
        {
            type.remove_prefix(1);
        }
        if (type == FileNameManifest && name != keep)
        {
            manifests.push_back(it->path());
        }
    }
    if (ec && ec != std::errc::no_such_file_or_directory)
    {
        LOG(ERROR) << "Failed to list " << dir << ": " << ec.message();
        return ToKvError(-ec.value());
    }
    for (const fs::path &manifest : manifests)
    {
        fs::remove(manifest, ec);
        if (ec)
        {
            LOG(ERROR) << "Failed to remove " << manifest << ": "
                       << ec.message();
            return ToKvError(-ec.value());
        }
    }
    return KvError::NoError;
}

/**
 * @brief The file that WriteHasFullCopy() writes.
 * @param store_paths The store's paths.
 * @param ds_shard_id The shard.
 * @return Its path.
 */
fs::path HasFullCopyPath(const std::vector<std::string> &store_paths,
                         DsShardId ds_shard_id)
{
    std::string name(HasFullCopyFileName);
    name.push_back(FileNameSeparator);
    name.append(std::to_string(ds_shard_id));
    return fs::path(store_paths.front()) / name;
}

/**
 * @brief The directory in each store path that receives a copy of all
 * partitions.
 * @param copy_name The copy's name.
 * @return The directory's name.
 */
std::string IncomingDirName(const std::string &copy_name)
{
    return IncomingCopyPrefix + copy_name;
}

/**
 * @brief Moves a directory to another place in the same file system. If there
 * is one already, the two trade places in one step.
 * @param from The directory.
 * @param to Its new place.
 * @return NoError, or the file system error.
 */
KvError SwapDirectory(const fs::path &from, const fs::path &to)
{
    int rc = renameat2(
        AT_FDCWD, from.c_str(), AT_FDCWD, to.c_str(), RENAME_EXCHANGE);
    if (rc != 0 && errno == ENOENT)
    {
        rc = rename(from.c_str(), to.c_str());
    }
    if (rc != 0)
    {
        const int err = errno;
        LOG(ERROR) << "Failed to put " << from << " in the place of " << to
                   << ": " << strerror(err);
        return ToKvError(-err);
    }
    return KvError::NoError;
}

/**
 * @brief Finds the partitions of the store that a copy does not have.
 * @param store_paths The store's paths.
 * @param copied The partitions of the copy.
 * @param owns_partition Whether a partition belongs to the copied shard.
 * @param[out] stale Their directories.
 * @return NoError, or the file system error.
 */
KvError FindStalePartitions(
    const std::vector<std::string> &store_paths,
    const std::vector<TableIdent> &copied,
    const std::function<bool(const TableIdent &)> &owns_partition,
    std::vector<fs::path> &stale)
{
    const std::unordered_set<TableIdent> partitions(copied.begin(),
                                                    copied.end());
    for (const std::string &store_path : store_paths)
    {
        std::error_code ec;
        fs::directory_iterator it(store_path, ec);
        for (; !ec && it != fs::directory_iterator(); it.increment(ec))
        {
            const TableIdent partition =
                TableIdent::FromString(it->path().filename().string());
            if (partition.IsValid() && !partitions.contains(partition) &&
                owns_partition(partition))
            {
                stale.push_back(it->path());
            }
        }
        if (ec)
        {
            LOG(ERROR) << "Failed to list " << store_path << ": "
                       << ec.message();
            return ToKvError(-ec.value());
        }
    }
    return KvError::NoError;
}

/**
 * @brief InstallCheckpoint() for a copy of all partitions.
 * @param store_paths The store's paths.
 * @param lut Picks a partition's store path (TableIdent::StorePath).
 * @param pushed_name The name that the manifests arrived under.
 * @param manifest_name The name that the store opens them by.
 * @param pushed The push.
 * @param owns_partition Whether a partition belongs to the pushed shard.
 * @return See InstallCheckpoint().
 */
KvError InstallCopy(
    const std::vector<std::string> &store_paths,
    const std::vector<uint32_t> &lut,
    const std::string &pushed_name,
    const std::string &manifest_name,
    const PushedCheckpoint &pushed,
    const std::function<bool(const TableIdent &)> &owns_partition)
{
    const std::string incoming = IncomingDirName(pushed.copy_name_);
    /** Where the copy of a partition's directory is. */
    auto copy_of = [&](const fs::path &dir)
    { return dir.parent_path() / incoming / dir.filename(); };

    for (const TableIdent &partition : pushed.partitions_)
    {
        const fs::path dir = copy_of(partition.StorePath(store_paths, lut));
        std::error_code ec;
        fs::rename(dir / pushed_name, dir / manifest_name, ec);
        if (ec)
        {
            LOG(ERROR) << "The copied manifest " << dir / pushed_name
                       << " cannot be used: " << ec.message();
            return ec == std::errc::no_such_file_or_directory
                       ? KvError::NotFound
                       : ToKvError(-ec.value());
        }
    }
    std::vector<fs::path> stale;
    KvError err = FindStalePartitions(
        store_paths, pushed.partitions_, owns_partition, stale);
    CHECK_KV_ERR(err);

    // The copy must be on disk before anything of it is used.
    err = SyncStorePaths(store_paths);
    CHECK_KV_ERR(err);
    for (const TableIdent &partition : pushed.partitions_)
    {
        const fs::path dir = partition.StorePath(store_paths, lut);
        err = SwapDirectory(copy_of(dir), dir);
        CHECK_KV_ERR(err);
    }
    for (const fs::path &dir : stale)
    {
        err = SwapDirectory(dir, copy_of(dir));
        CHECK_KV_ERR(err);
    }
    err = SyncStorePaths(store_paths);
    CHECK_KV_ERR(err);

    // What the copy has replaced.
    err = PrepareCopy(store_paths, {});
    LOG_IF(WARNING, err != KvError::NoError)
        << "The files that copy " << pushed.copy_name_ << " has replaced are "
        << "left: " << ErrorString(err);
    return KvError::NoError;
}
}  // namespace

CheckpointPusher::CheckpointPusher(EloqStore *store,
                                   DsShardId ds_shard_id,
                                   BackupLocation backup)
    : store_(store),
      ds_shard_id_(ds_shard_id),
      backup_(std::move(backup)),
      backup_path_lut_(
          StorePathLut(backup_.store_paths_, backup_.store_path_weights_))
{
}

KvError CheckpointPusher::Push(const std::string &tag,
                               std::vector<TableIdent> partitions,
                               const std::string &copy_name,
                               const std::function<bool()> &keep_going,
                               PushedCheckpoint &pushed)
{
    pushed = PushedCheckpoint();
    pushed.tag_ = tag;
    pushed.term_ = store_->ShardTerm(ds_shard_id_);
    pushed.copy_name_ = copy_name;
    const bool all_partitions = !copy_name.empty();
    last_push_.clear();
    last_push_all_ = all_partitions;
    if (backup_path_lut_.empty())
    {
        LOG(ERROR) << "The backup " << backup_.addr_ << " has no store path";
        return KvError::InvalidArgs;
    }
    if (!all_partitions && partitions.empty())
    {
        return KvError::NoError;
    }

    GlobalArchiveRequest archive_req;
    archive_req.SetAction(GlobalArchiveRequest::Action::Create);
    archive_req.SetTag(tag);
    archive_req.SetCollectFiles(true);
    archive_req.SetDsShard(ds_shard_id_);
    if (!all_partitions)
    {
        archive_req.SetPartitions(std::move(partitions));
    }
    store_->ExecSync(&archive_req);

    // Also after a failure: some partitions may have an archive.
    KvError err = archive_req.Error();
    std::vector<TableIdent> archived;
    std::vector<Transfer> transfers;
    const std::string manifest =
        BranchArchiveName(store_->Branch(), pushed.term_, tag);
    for (const std::unique_ptr<ArchiveRequest> &req : archive_req.Archives())
    {
        const ArchivedFiles &files = req->Files();
        if (req->Error() != KvError::NoError)
        {
            LOG(ERROR) << "Failed to archive partition " << req->TableId()
                       << " with tag " << tag << ": "
                       << ErrorString(req->Error());
            archived.push_back(req->TableId());
            continue;
        }
        if (!files.exists_)
        {
            pushed.removed_.push_back(req->TableId());
            last_push_.try_emplace(req->TableId());
            continue;
        }
        archived.push_back(req->TableId());
        pushed.partitions_.push_back(req->TableId());
        const KvError add_err = AddFiles(
            req->TableId(), manifest, files, all_partitions, transfers);
        err = err == KvError::NoError ? add_err : err;
    }
    for (const Transfer &transfer : transfers)
    {
        pushed.files_ +=
            transfer.full_files_.size() + transfer.growing_files_.size();
    }

    if (err == KvError::NoError)
    {
        err = Copy(transfers,
                   &Transfer::full_files_,
                   CopyMode::Full,
                   copy_name,
                   keep_going);
    }
    if (err == KvError::NoError)
    {
        err = Copy(transfers,
                   &Transfer::growing_files_,
                   CopyMode::Growing,
                   copy_name,
                   keep_going);
    }
    // Last, so that a manifest on the backup never refers to a file that is not
    // there.
    if (err == KvError::NoError)
    {
        err = Copy(transfers,
                   &Transfer::manifests_,
                   CopyMode::Manifest,
                   copy_name,
                   keep_going);
    }

    if (!archived.empty())
    {
        GlobalArchiveRequest delete_req;
        delete_req.SetAction(GlobalArchiveRequest::Action::Delete);
        delete_req.SetTag(tag);
        delete_req.SetDsShard(ds_shard_id_);
        delete_req.SetPartitions(std::move(archived));
        store_->ExecSync(&delete_req);
        LOG_IF(WARNING,
               delete_req.Error() != KvError::NoError &&
                   archive_req.Error() == KvError::NoError)
            << "Failed to delete the archives with tag " << tag << ": "
            << ErrorString(delete_req.Error());
    }
    return err;
}

void CheckpointPusher::OnInstalled()
{
    if (last_push_all_)
    {
        installed_ = std::move(last_push_);
    }
    else
    {
        for (auto &[partition, files] : last_push_)
        {
            installed_.insert_or_assign(partition, std::move(files));
        }
    }
    last_push_.clear();
    last_push_all_ = false;
}

KvError CheckpointPusher::AddFiles(const TableIdent &partition,
                                   const std::string &manifest,
                                   const ArchivedFiles &files,
                                   bool check_all,
                                   std::vector<Transfer> &transfers)
{
    const KvOptions &options = store_->Options();
    const fs::path source = options.store_path.at(partition.StorePathIndex(
        options.store_path.size(), options.store_path_lut));
    const std::string &destination =
        backup_.store_paths_.at(partition.StorePathIndex(
            backup_.store_paths_.size(), backup_path_lut_));
    auto transfer = std::find_if(transfers.begin(),
                                 transfers.end(),
                                 [&](const Transfer &other) {
                                     return other.source_ == source &&
                                            other.destination_ == destination;
                                 });
    if (transfer == transfers.end())
    {
        transfer = transfers.insert(transfers.end(), Transfer());
        transfer->source_ = source;
        transfer->destination_ = destination;
    }

    const std::string dir = partition.ToString();
    const auto installed = installed_.find(partition);
    FullFiles &full_files = last_push_.try_emplace(partition).first->second;
    auto add_file = [&](std::string name, bool full) -> KvError
    {
        std::string path = dir + "/" + name;
        if (!full)
        {
            transfer->growing_files_.push_back(std::move(path));
            return KvError::NoError;
        }
        struct stat status = {};
        if (stat((source / path).c_str(), &status) != 0)
        {
            const int err = errno;
            LOG(ERROR) << "Failed to read " << source / path << ": "
                       << strerror(err);
            return ToKvError(-err);
        }
        const FileStamp stamp{status.st_ino,
                              status.st_mtim.tv_sec * int64_t{1000000000} +
                                  status.st_mtim.tv_nsec};
        bool on_backup = false;
        if (!check_all && installed != installed_.end())
        {
            const auto file = installed->second.find(name);
            on_backup =
                file != installed->second.end() && file->second == stamp;
        }
        if (!on_backup)
        {
            transfer->full_files_.push_back(std::move(path));
        }
        full_files.insert_or_assign(std::move(name), stamp);
        return KvError::NoError;
    };
    for (const RetainedFileKey &file : files.data_files_)
    {
        KvError err = add_file(
            BranchDataFileName(file.file_id, file.branch_name, file.term),
            file.file_id < files.data_file_end_);
        CHECK_KV_ERR(err);
    }
    for (const RetainedFileKey &file : files.segment_files_)
    {
        KvError err =
            add_file(SegmentFileName(file.file_id, file.branch_name, file.term),
                     file.file_id < files.segment_file_end_);
        CHECK_KV_ERR(err);
    }
    for (const RetainedFileKey &file : files.value_files_)
    {
        KvError err =
            add_file(ValueFileName(file.file_id, file.branch_name, file.term),
                     file.file_id < files.value_file_end_);
        CHECK_KV_ERR(err);
    }
    for (const RetainedFileKey &part : files.key_log_parts_)
    {
        KvError err =
            add_file(KeyLogFileName(part.file_id, part.branch_name, part.term),
                     /*full=*/true);
        CHECK_KV_ERR(err);
    }
    transfer->manifests_.push_back(dir + "/" + manifest);
    return KvError::NoError;
}

KvError CheckpointPusher::Copy(const std::vector<Transfer> &transfers,
                               std::vector<std::string> Transfer::*files,
                               CopyMode mode,
                               const std::string &copy_name,
                               const std::function<bool()> &keep_going) const
{
    const size_t max_processes =
        std::max<size_t>(1, store_->Options().standby_max_concurrency);
    const bool local = backup_.addr_.empty() || backup_.addr_ == "local";

    /** One rsync process to run: the paths, and its files for --files-from. */
    struct Job
    {
        const Transfer *transfer_{nullptr};
        std::string files_;
    };
    std::vector<Job> jobs;
    for (const Transfer &transfer : transfers)
    {
        const std::vector<std::string> &names = transfer.*files;
        if (names.empty())
        {
            continue;
        }
        const size_t processes = std::min(
            max_processes,
            (names.size() + kMinFilesPerProcess - 1) / kMinFilesPerProcess);
        const size_t first_job = jobs.size();
        jobs.resize(first_job + processes);
        for (size_t i = 0; i < names.size(); ++i)
        {
            Job &job = jobs[first_job + i % processes];
            job.transfer_ = &transfer;
            job.files_.append(names[i]);
            job.files_.push_back('\0');
        }
    }

    std::vector<pid_t> running;
    size_t next_job = 0;
    KvError err = KvError::NoError;
    while (next_job < jobs.size() || !running.empty())
    {
        while (err == KvError::NoError && next_job < jobs.size() &&
               running.size() < max_processes)
        {
            const Job &job = jobs[next_job++];
            std::vector<std::string> args = {
                "rsync", "--from0", "--files-from=-", "--timeout=30"};
            std::string destination = job.transfer_->destination_ + "/";
            if (!copy_name.empty())
            {
                destination += IncomingDirName(copy_name) + "/";
            }
            // A copy of all partitions uses the files in the backup's store,
            // one level up, but must not change them.
            switch (mode)
            {
            case CopyMode::Full:
                args.emplace_back(copy_name.empty() ? "--inplace"
                                                    : "--link-dest=..");
                args.emplace_back("--fsync");
                args.emplace_back("--times");
                args.emplace_back("--omit-dir-times");
                // Otherwise times that differ by less than a second are equal.
                args.emplace_back("--modify-window=-1");
                break;
            case CopyMode::Growing:
                args.emplace_back(copy_name.empty() ? "--inplace"
                                                    : "--copy-dest=..");
                args.emplace_back("--ignore-times");
                // Most of the file may be empty still.
                args.emplace_back("--sparse");
                args.emplace_back("--compress");
                args.emplace_back("--compress-level=1");
                break;
            case CopyMode::Manifest:
                args.emplace_back("--whole-file");
                args.emplace_back("--ignore-times");
                break;
            }
            if (!local)
            {
                args.emplace_back("--rsh");
                args.emplace_back(kRemoteShell);
                destination = backup_.addr_ + ":" + destination;
            }
            args.push_back(job.transfer_->source_ + "/");
            args.push_back(std::move(destination));
            pid_t pid = -1;
            err = Spawn(args, job.files_, pid);
            if (err == KvError::NoError)
            {
                running.push_back(pid);
            }
        }

        for (auto it = running.begin(); it != running.end();)
        {
            int status = 0;
            const pid_t res = waitpid(*it, &status, WNOHANG);
            if (res == 0 || (res < 0 && errno == EINTR))
            {
                ++it;
                continue;
            }
            const bool failed =
                res < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0;
            // The first failure ends the others.
            if (failed && err == KvError::NoError)
            {
                LOG(ERROR) << "rsync to " << backup_.addr_ << " failed: "
                           << (res < 0 ? strerror(errno)
                               : WIFEXITED(status)
                                   ? "exit code " +
                                         std::to_string(WEXITSTATUS(status))
                                   : "signal " +
                                         std::to_string(WTERMSIG(status)));
                err = KvError::IoFail;
            }
            it = running.erase(it);
        }
        if (err == KvError::NoError && !keep_going())
        {
            err = KvError::NotRunning;
        }
        if (err != KvError::NoError)
        {
            next_job = jobs.size();
            for (pid_t pid : running)
            {
                kill(pid, SIGTERM);
            }
        }
        if (!running.empty())
        {
            std::this_thread::sleep_for(kPollInterval);
        }
    }
    return err;
}

KvError SyncStorePaths(const std::vector<std::string> &store_paths)
{
    for (const std::string &store_path : store_paths)
    {
        const FdGuard fd(
            open(store_path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
        if (fd.Get() < 0 || syncfs(fd.Get()) != 0)
        {
            const int err = errno;
            LOG(ERROR) << "Failed to sync the file system of " << store_path
                       << ": " << strerror(err);
            return ToKvError(-err);
        }
    }
    return KvError::NoError;
}

KvError PrepareCopy(const std::vector<std::string> &store_paths,
                    const std::string &copy_name)
{
    for (const std::string &store_path : store_paths)
    {
        std::error_code ec;
        fs::create_directories(store_path, ec);
        std::vector<fs::path> old_copies;
        if (!ec)
        {
            fs::directory_iterator it(store_path, ec);
            for (; !ec && it != fs::directory_iterator(); it.increment(ec))
            {
                if (it->path().filename().string().starts_with(
                        IncomingCopyPrefix))
                {
                    old_copies.push_back(it->path());
                }
            }
        }
        for (size_t i = 0; !ec && i < old_copies.size(); ++i)
        {
            fs::remove_all(old_copies[i], ec);
        }
        if (!ec && !copy_name.empty())
        {
            fs::create_directory(
                fs::path(store_path) / IncomingDirName(copy_name), ec);
        }
        if (ec)
        {
            LOG(ERROR) << "Failed to prepare " << store_path << " for copy "
                       << copy_name << ": " << ec.message();
            return ToKvError(-ec.value());
        }
    }
    return KvError::NoError;
}

KvError InstallCheckpoint(
    const std::vector<std::string> &store_paths,
    const std::vector<uint64_t> &store_path_weights,
    std::string_view branch,
    const PushedCheckpoint &pushed,
    const std::function<bool(const TableIdent &)> &owns_partition)
{
    const std::vector<uint32_t> lut =
        StorePathLut(store_paths, store_path_weights);
    if (lut.empty())
    {
        return KvError::InvalidArgs;
    }
    const std::string pushed_name =
        BranchArchiveName(branch, pushed.term_, pushed.tag_);
    const std::string manifest_name =
        BranchManifestFileName(branch, pushed.term_);
    if (!pushed.copy_name_.empty())
    {
        return InstallCopy(store_paths,
                           lut,
                           pushed_name,
                           manifest_name,
                           pushed,
                           owns_partition);
    }

    std::error_code ec;
    for (const TableIdent &partition : pushed.partitions_)
    {
        const fs::path manifest =
            partition.StorePath(store_paths, lut) / pushed_name;
        if (!fs::exists(manifest, ec))
        {
            LOG(ERROR) << "The pushed manifest " << manifest << " is missing";
            return ec ? ToKvError(-ec.value()) : KvError::NotFound;
        }
    }

    // The files must be on disk before a manifest that refers to them is used.
    KvError err = SyncStorePaths(store_paths);
    CHECK_KV_ERR(err);

    for (const TableIdent &partition : pushed.partitions_)
    {
        const fs::path dir = partition.StorePath(store_paths, lut);
        fs::rename(dir / pushed_name, dir / manifest_name, ec);
        if (ec)
        {
            LOG(ERROR) << "Failed to install " << dir / pushed_name << ": "
                       << ec.message();
            return ToKvError(-ec.value());
        }
        // Those of older terms, and those of pushes that did not finish.
        err = RemoveManifests(dir, manifest_name);
        CHECK_KV_ERR(err);
    }
    // The files of these partitions go when the store reopens them.
    for (const TableIdent &partition : pushed.removed_)
    {
        err = RemoveManifests(partition.StorePath(store_paths, lut), {});
        CHECK_KV_ERR(err);
    }
    return SyncStorePaths(store_paths);
}

KvError WriteHasFullCopy(const std::vector<std::string> &store_paths,
                         DsShardId ds_shard_id,
                         bool has_full_copy)
{
    std::error_code ec;
    fs::create_directories(store_paths.front(), ec);
    const fs::path path = HasFullCopyPath(store_paths, ds_shard_id);
    const fs::path tmp_path = path.string() + TmpSuffix;
    {
        const FdGuard fd(open(
            tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644));
        if (fd.Get() < 0 || !WriteAll(fd.Get(), has_full_copy ? kYes : kNo) ||
            fsync(fd.Get()) != 0)
        {
            const int err = errno;
            LOG(ERROR) << "Failed to write " << tmp_path << ": "
                       << strerror(err);
            return ToKvError(-err);
        }
    }
    fs::rename(tmp_path, path, ec);
    if (ec)
    {
        LOG(ERROR) << "Failed to write " << path << ": " << ec.message();
        return ToKvError(-ec.value());
    }
    return SyncDirectory(store_paths.front());
}

KvError ReadHasFullCopy(const std::vector<std::string> &store_paths,
                        DsShardId ds_shard_id,
                        std::optional<bool> &has_full_copy)
{
    has_full_copy.reset();
    const fs::path path = HasFullCopyPath(store_paths, ds_shard_id);
    std::error_code ec;
    if (!fs::exists(path, ec))
    {
        return ec ? ToKvError(-ec.value()) : KvError::NoError;
    }
    std::ifstream file(path);
    const std::string content{std::istreambuf_iterator<char>(file),
                              std::istreambuf_iterator<char>()};
    if (content != kYes && content != kNo)
    {
        LOG(ERROR) << "Failed to read " << path;
        return KvError::Corrupted;
    }
    has_full_copy = content == kYes;
    return KvError::NoError;
}
}  // namespace eloqstore
