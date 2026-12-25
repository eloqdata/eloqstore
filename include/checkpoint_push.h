#pragma once

/**
 * @file
 * Copies a data store shard from the node that owns it to the disks of a
 * backup node.
 *
 * The owner pushes (CheckpointPusher): it archives the partitions that changed,
 * so that compaction keeps their files, sends the files the archives refer to
 * and then the archives' manifests, and deletes the archives. On the backup the
 * manifests arrive under the archive's tag, which no one opens by itself, so an
 * unfinished push changes nothing there. When all of them have arrived, the
 * backup makes them the partitions' manifests (InstallCheckpoint). It sees the
 * new data once it reopens its partitions (GlobalReopenRequest).
 *
 * The first push to a backup is a copy of all partitions. The backup may have
 * its own version of the same files, written when it was the owner, so the copy
 * goes to a directory of its own (PrepareCopy). InstallCheckpoint then swaps
 * each partition's directory for the copied one in one step.
 */

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "error.h"
#include "types.h"

namespace eloqstore
{
class EloqStore;
struct ArchivedFiles;

/** @brief Where a backup node keeps its copy. */
struct BackupLocation
{
    /** "user@host", reached over ssh, or "local" for this host. */
    std::string addr_;
    std::vector<std::string> store_paths_;  ///< Its KvOptions::store_path.
    /** Its KvOptions::store_path_weights; empty if all paths weigh the same. */
    std::vector<uint64_t> store_path_weights_;
};

/** @brief What a push sent; the backup installs it. */
struct PushedCheckpoint
{
    std::string tag_;   ///< The tag of the archives.
    uint64_t term_{0};  ///< The term in the archives' names.
    /**
     * The name of the copy (PrepareCopy()) if all partitions with data were
     * sent; the backup drops those it has besides. Empty if only some were.
     */
    std::string copy_name_;
    std::vector<TableIdent> partitions_;  ///< The partitions sent.
    std::vector<TableIdent> removed_;  ///< Partitions that have no data left.
    uint64_t files_{0};                ///< How many files were sent.
};

/**
 * @brief Pushes one data store shard to one backup node, again and again.
 *
 * Remembers which files the backup has, so that the next push sends only the
 * files written since. Not thread-safe.
 *
 * @note Needs rsync 3.2.4 or later on both nodes, and ssh without a password
 * to the backup.
 */
class CheckpointPusher
{
public:
    /**
     * @param store The store that hosts the shard.
     * @param ds_shard_id The shard.
     * @param backup Where the copy goes.
     */
    CheckpointPusher(EloqStore *store,
                     DsShardId ds_shard_id,
                     BackupLocation backup);

    /**
     * @brief Sends the current state of some partitions, and everything
     * written to them before the call. Blocks until the backup has the files;
     * the backup sees them once it has installed them.
     *
     * @param tag Names the push. No earlier push or archive may have used it.
     * @param partitions The partitions. Ignored with a @p copy_name.
     * @param copy_name Sends a copy of all partitions of the shard, for which
     * the backup has called PrepareCopy() with this name. The first push to a
     * backup must do so. Empty to send only the given partitions, and of these
     * only the files that earlier pushes have not sent.
     * @param keep_going Called several times a second; the push gives up when
     * it returns false.
     * @param[out] pushed What was sent.
     * @return NoError if the backup has all the files. NotRunning if
     * @p keep_going ended the push.
     */
    KvError Push(const std::string &tag,
                 std::vector<TableIdent> partitions,
                 const std::string &copy_name,
                 const std::function<bool()> &keep_going,
                 PushedCheckpoint &pushed);

    /**
     * @brief Tells that the backup has installed the last push, which the next
     * one builds on.
     */
    void OnInstalled();

private:
    /** @brief Tells a file from another one that later gets its name. */
    struct FileStamp
    {
        /**
         * @brief Compares two stamps.
         * @param other The other stamp.
         * @return Whether they are of the same file with the same content.
         */
        bool operator==(const FileStamp &other) const = default;

        uint64_t inode_{0};    ///< The file's inode.
        int64_t mtime_ns_{0};  ///< When it was last written.
    };

    /** @brief A partition's files that are full, by name. */
    using FullFiles = std::unordered_map<std::string, FileStamp>;

    /** @brief Files to copy from one store path to one of the backup's. */
    struct Transfer
    {
        std::string source_;       ///< This node's store path.
        std::string destination_;  ///< The backup's store path.
        /** Files that are full: they never change again. */
        std::vector<std::string> full_files_;
        /** Files that later writes add to. */
        std::vector<std::string> growing_files_;
        std::vector<std::string> manifests_;  ///< The archives' manifests.
    };

    /**
     * @brief How rsync copies files.
     *
     * Files are allocated at their full size, and a file can be copied while a
     * write to it is under way, so equal sizes and times say nothing about a
     * file that still grows. Its copy therefore does not get the time of the
     * original. The copy of a full file does, after its content is on disk:
     * a file on the backup with the size and the time of the original is
     * complete, even after a crash. A copy of all partitions links to it.
     */
    enum class CopyMode
    {
        Full,      ///< Does not send files whose size and time are equal.
        Growing,   ///< Compares the content; empty parts become holes.
        Manifest,  ///< The file appears on the backup when it is complete.
    };

    /**
     * @brief Adds an archived partition's files to the transfer between its
     * store path here and the one on the backup.
     * @param partition The partition.
     * @param manifest The name of the archive's manifest.
     * @param files The files the archive refers to.
     * @param check_all Whether to add the files that the backup should have,
     * too.
     * @param[in,out] transfers The transfers.
     * @return NoError, or why a file cannot be read.
     */
    KvError AddFiles(const TableIdent &partition,
                     const std::string &manifest,
                     const ArchivedFiles &files,
                     bool check_all,
                     std::vector<Transfer> &transfers);

    /**
     * @brief Copies one kind of files of all transfers with several rsync
     * processes, and waits for them.
     * @param transfers The transfers.
     * @param files Which of their lists to copy.
     * @param mode How to copy them.
     * @param copy_name See Push().
     * @param keep_going See Push().
     * @return NoError if every file was copied.
     */
    KvError Copy(const std::vector<Transfer> &transfers,
                 std::vector<std::string> Transfer::*files,
                 CopyMode mode,
                 const std::string &copy_name,
                 const std::function<bool()> &keep_going) const;

    EloqStore *const store_;       ///< The store that hosts the shard.
    const DsShardId ds_shard_id_;  ///< The shard.
    const BackupLocation backup_;  ///< Where the copy goes.
    /** Picks the backup's store path of a partition (TableIdent::StorePath). */
    std::vector<uint32_t> backup_path_lut_;
    /** The full files that each partition has on the backup. */
    std::unordered_map<TableIdent, FullFiles> installed_;
    /** Those of the last push, which may not be installed. */
    std::unordered_map<TableIdent, FullFiles> last_push_;
    bool last_push_all_{false};  ///< Whether it held all partitions.
};

/**
 * @brief Makes room on the backup for a copy of all partitions, and deletes
 * copies that were never installed.
 *
 * What the backup has stays as it is until InstallCheckpoint(). The copy takes
 * space only for files that differ: the others are linked.
 *
 * @param store_paths The backup's KvOptions::store_path. Created if missing.
 * @param copy_name Names the copy, not like an earlier one: a process that
 * still writes to that one must not find this one. Empty to only delete.
 * @return NoError, or the file system error.
 */
KvError PrepareCopy(const std::vector<std::string> &store_paths,
                    const std::string &copy_name);

/**
 * @brief Makes what was pushed the state of its partitions, on the backup.
 * When it returns NoError, the disks hold the pushed state.
 *
 * If this fails or the node crashes half-way, each partition has either its
 * old state or the new one.
 *
 * @note The store must not write to the shard. It may be running, unless this
 * is a copy of all partitions: that replaces files the store has open.
 *
 * @param store_paths The backup's KvOptions::store_path.
 * @param store_path_weights Its KvOptions::store_path_weights.
 * @param branch The branch of the manifests.
 * @param pushed The push.
 * @param owns_partition Whether a partition belongs to the pushed data store
 * shard.
 * @return NoError; NotFound if a manifest is missing, and no partition has
 * changed then; else the file system error.
 */
KvError InstallCheckpoint(
    const std::vector<std::string> &store_paths,
    const std::vector<uint64_t> &store_path_weights,
    std::string_view branch,
    const PushedCheckpoint &pushed,
    const std::function<bool(const TableIdent &)> &owns_partition);

/**
 * @brief Writes all files of the store paths' file systems to disk.
 * @param store_paths The store paths.
 * @return NoError, or the file system error.
 */
KvError SyncStorePaths(const std::vector<std::string> &store_paths);

/**
 * @brief Records on disk whether a data store shard's local files are complete:
 * the shard was written here, or a copy of all its partitions was installed.
 * @param store_paths The store's paths; the record is kept in the first one.
 * @param ds_shard_id The shard.
 * @param has_full_copy Whether they are.
 * @return NoError, or the file system error.
 */
KvError WriteHasFullCopy(const std::vector<std::string> &store_paths,
                         DsShardId ds_shard_id,
                         bool has_full_copy);

/**
 * @brief Reads the record of WriteHasFullCopy().
 * @param store_paths The store's paths.
 * @param ds_shard_id The shard.
 * @param[out] has_full_copy The record; unset if there is none.
 * @return NoError, or why the record could not be read.
 */
KvError ReadHasFullCopy(const std::vector<std::string> &store_paths,
                        DsShardId ds_shard_id,
                        std::optional<bool> &has_full_copy);
}  // namespace eloqstore
