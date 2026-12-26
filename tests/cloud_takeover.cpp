/**
 * @file cloud_takeover.cpp
 * @brief Cloud mode with two nodes over the same data: one owns a data store
 * shard and keeps writing, the other caches its files and takes over. Also the
 * lookup of the largest term in existing data (FindLargestTerm).
 *
 * A process runs one store at a time, so the owner writes first, and the test
 * saves the cloud objects after each batch. It then runs the other node's
 * store, with its own local directory, and puts the saved states in the cloud
 * one after the other.
 */
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common.h"
#include "eloq_store.h"
#include "utils.h"

namespace
{
namespace fs = std::filesystem;
using eloqstore::EloqStore;
using eloqstore::KvError;
using eloqstore::KvOptions;
using eloqstore::MainBranchName;
using eloqstore::TableIdent;

const TableIdent kTable{"takeover", 0};
constexpr uint32_t kSegmentSize = 256 << 10;

/** @brief The node whose store runs, by its local directory. */
enum class Node
{
    Owner,
    Successor
};

/** @brief Whether the running test keeps keys and values apart; see Layout. */
bool separated_layout = false;

/**
 * @brief Sets the layout of the partitions that a test creates, for its whole
 * run.
 */
class Layout
{
public:
    /** @param separated Whether values are in files of their own. */
    explicit Layout(bool separated)
    {
        separated_layout = separated;
    }
    ~Layout()
    {
        separated_layout = false;
    }
    Layout(const Layout &) = delete;
    Layout &operator=(const Layout &) = delete;

    /** @return The type, in file names, of the files that hold the values. */
    const char *ValuesIn() const
    {
        return separated_layout ? eloqstore::FileNameValue
                                : eloqstore::FileNameData;
    }
};

/** @brief A node's options; both nodes share the cloud path. */
KvOptions NodeOptions(Node node)
{
    KvOptions options = cloud_options;
    options.store_path = {node == Node::Owner ? "/tmp/takeover-owner"
                                              : "/tmp/takeover-successor"};
    options.cloud_store_path += "/takeover";
    options.allow_reuse_local_caches = true;
    options.fd_limit += utils::CountUsedFD();
    options.kv_separation = separated_layout;
    options.value_pages_per_file_shift = options.pages_per_file_shift;
    if (separated_layout)
    {
        SetKeyLogFromEnvironment(options);
    }
    return options;
}

/** @brief Removes both local directories, the cloud path and saved states. */
void CleanAll()
{
    CleanupStore(NodeOptions(Node::Owner));
    KvOptions options = NodeOptions(Node::Successor);
    options.cloud_store_path = "eloqstore/takeover-saved";
    CleanupStore(options);
}

/** @brief Copies every object under one cloud path to another one. */
void CopyCloudPath(const std::string &from, const std::string &to)
{
    const KvOptions options = NodeOptions(Node::Owner);
    const ParsedCloudPath from_path = ParseCloudPathSpec(from);
    const ParsedCloudPath to_path = ParseCloudPathSpec(to);
    S3TestClient client(options);
    const std::vector<std::string> names = ListCloudFiles(options, from);
    REQUIRE_FALSE(names.empty());
    for (const std::string &name : names)
    {
        REQUIRE(client.CopyObject(from_path.bucket,
                                  ComposeObjectKey(from_path, name),
                                  ComposeObjectKey(to_path, name)));
    }
}

/** @brief Saves the cloud objects as they are now under a name. */
void SaveCloud(const std::string &name)
{
    CopyCloudPath(NodeOptions(Node::Owner).cloud_store_path,
                  "eloqstore/takeover-saved/" + name);
}

/** @brief Writes a saved state over the cloud objects. */
void RestoreCloud(const std::string &name)
{
    CopyCloudPath("eloqstore/takeover-saved/" + name,
                  NodeOptions(Node::Owner).cloud_store_path);
}

/** @brief The partition's files of one type in a saved state, sorted. */
std::vector<std::string> SavedFiles(const std::string &name,
                                    std::string_view file_type)
{
    std::vector<std::string> files;
    for (std::string &file : ListCloudFiles(NodeOptions(Node::Owner),
                                            "eloqstore/takeover-saved/" + name,
                                            kTable.ToString()))
    {
        if (eloqstore::ParseFileName(file).first == file_type)
        {
            files.push_back(std::move(file));
        }
    }
    std::sort(files.begin(), files.end());
    return files;
}

/** @brief Starts a store at a term; the test stops it by destroying it. */
std::unique_ptr<EloqStore> StartStore(const KvOptions &options, uint64_t term)
{
    auto store = std::make_unique<EloqStore>(options);
    REQUIRE(store->Start(MainBranchName, term) == KvError::NoError);
    return store;
}

std::string KeyName(int i)
{
    const std::string digits = std::to_string(i);
    return "k" + std::string(6 - digits.size(), '0') + digits;
}

/** @brief The value of key @p i in version @p version. */
std::string ValueOf(int i, uint64_t version, size_t size)
{
    std::string value = std::to_string(i) + "/" + std::to_string(version) + "/";
    value.resize(size, static_cast<char>('a' + (i + version) % 26));
    return value;
}

/** @brief Writes keys [from, to) in one batch. */
void WriteKeys(EloqStore *store,
               int from,
               int to,
               uint64_t version,
               size_t size,
               const TableIdent &table = kTable)
{
    eloqstore::BatchWriteRequest req;
    req.SetTableId(table);
    for (int i = from; i < to; ++i)
    {
        req.AddWrite(KeyName(i),
                     ValueOf(i, version, size),
                     version,
                     eloqstore::WriteOp::Upsert);
    }
    store->ExecSync(&req);
    REQUIRE(req.Error() == KvError::NoError);
}

/** @brief Counts the keys in [from, to) that do not read as @p version. */
int CountWrongKeys(EloqStore *store,
                   int from,
                   int to,
                   uint64_t version,
                   size_t size,
                   const TableIdent &table = kTable)
{
    int wrong = 0;
    for (int i = from; i < to; ++i)
    {
        eloqstore::ReadRequest req;
        req.SetArgs(table, KeyName(i));
        store->ExecSync(&req);
        if (req.Error() != KvError::NoError ||
            req.value_ != ValueOf(i, version, size))
        {
            if (++wrong == 1)
            {
                UNSCOPED_INFO("key " << i << ": "
                                     << eloqstore::ErrorString(req.Error()));
            }
        }
    }
    return wrong;
}

/** @brief How the successor learns that the owner wrote more. */
enum class Step
{
    TakeOver,  ///< It detaches the shard and attaches it at a larger term.
    Refresh    ///< It stays attached and reloads the partition.
};

void MoveOn(EloqStore *store, Step step)
{
    if (step == Step::TakeOver)
    {
        REQUIRE(store->DetachShard(0) == KvError::NoError);
        REQUIRE(store->AttachShard(0, 2) == KvError::NoError);
        return;
    }
    eloqstore::ReopenRequest req;
    req.SetArgs(kTable);
    store->ExecSync(&req);
    REQUIRE(req.Error() == KvError::NoError);
}

/** @brief Memory registered with the store for large values. */
class PinnedMemory
{
public:
    static constexpr size_t kSize = 32 << 20;

    PinnedMemory()
    {
        void *raw = nullptr;
        REQUIRE(posix_memalign(&raw, 4096, kSize) == 0);
        base_ = static_cast<char *>(raw);
        std::memset(base_, 0, kSize);
    }
    ~PinnedMemory()
    {
        std::free(base_);
    }
    PinnedMemory(const PinnedMemory &) = delete;
    PinnedMemory &operator=(const PinnedMemory &) = delete;

    /** @brief The @p i-th segment-sized piece. */
    char *Segment(size_t i) const
    {
        return base_ + i * kSegmentSize;
    }

    /** @brief Sets up a store to read and write large values here. */
    void Apply(KvOptions &options) const
    {
        options.segment_size = kSegmentSize;
        options.segments_per_file_shift = 3;
        options.buffer_pool_size = 16 * eloqstore::MB;
        options.write_buffer_size = 0;
        options.write_buffer_ratio = 0.0;
        options.pinned_memory_chunks = {{base_, kSize}};
        options.gc_global_mem_size_per_shard = 32ULL * eloqstore::MB;
        options.pinned_tail_scratch_slots = eloqstore::max_segments_batch;
    }

private:
    char *base_{nullptr};
};

/**
 * @brief Forwards connections to the object store, and runs a function when a
 * given request passes, before it reaches the store.
 *
 * It stands for another node that writes to the cloud in the middle of what
 * the store under test does. The store's requests are signed for the address
 * they are sent to, so they pass unchanged.
 */
class CloudForwarder
{
public:
    /**
     * @param request The start of the request line to look for.
     * @param object What the same line must contain.
     * @param before_request Run once, before the first such request is passed
     * on.
     * @param watching False to look for requests only after Watch().
     */
    CloudForwarder(std::string request,
                   std::string object,
                   std::function<void()> before_request,
                   bool watching = true)
        : request_(std::move(request)),
          object_(std::move(object)),
          before_request_(std::move(before_request)),
          watching_(watching)
    {
        const std::string &store = cloud_options.cloud_endpoint;
        const size_t colon = store.rfind(':');
        store_port_ = static_cast<uint16_t>(std::stoi(store.substr(colon + 1)));
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        REQUIRE(listen_fd_ >= 0);
        sockaddr_in addr = LocalAddress(0);
        REQUIRE(::bind(listen_fd_,
                       reinterpret_cast<sockaddr *>(&addr),
                       sizeof(addr)) == 0);
        REQUIRE(::listen(listen_fd_, 64) == 0);
        socklen_t len = sizeof(addr);
        REQUIRE(::getsockname(listen_fd_,
                              reinterpret_cast<sockaddr *>(&addr),
                              &len) == 0);
        port_ = ntohs(addr.sin_port);
        accept_thread_ = std::thread([this] { Accept(); });
    }

    ~CloudForwarder()
    {
        stop_ = true;
        accept_thread_.join();
        for (std::thread &thread : connection_threads_)
        {
            thread.join();
        }
        ::close(listen_fd_);
    }

    CloudForwarder(const CloudForwarder &) = delete;
    CloudForwarder &operator=(const CloudForwarder &) = delete;

    /** @brief The endpoint a store connects to instead of the real one. */
    std::string Endpoint() const
    {
        return "http://127.0.0.1:" + std::to_string(port_);
    }

    /** @brief Looks for requests from now on. */
    void Watch()
    {
        watching_ = true;
    }

    /** @brief Whether the request passed. */
    bool Seen() const
    {
        return seen_;
    }

    /** @brief How many such requests came. */
    int Count() const
    {
        return count_;
    }

private:
    static sockaddr_in LocalAddress(uint16_t port)
    {
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(port);
        return addr;
    }

    void Accept()
    {
        while (!stop_)
        {
            pollfd poll_fd{listen_fd_, POLLIN, 0};
            if (::poll(&poll_fd, 1, 50) <= 0)
            {
                continue;
            }
            const int client = ::accept(listen_fd_, nullptr, nullptr);
            if (client >= 0)
            {
                connection_threads_.emplace_back([this, client]
                                                 { Forward(client); });
            }
        }
    }

    static bool WriteAll(int fd, const char *data, size_t size)
    {
        while (size > 0)
        {
            const ssize_t written = ::send(fd, data, size, MSG_NOSIGNAL);
            if (written <= 0)
            {
                return false;
            }
            data += written;
            size -= static_cast<size_t>(written);
        }
        return true;
    }

    void Forward(int client)
    {
        const int store = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr = LocalAddress(store_port_);
        bool open = store >= 0 && ::connect(store,
                                            reinterpret_cast<sockaddr *>(&addr),
                                            sizeof(addr)) == 0;
        std::vector<char> buffer(256 << 10);
        while (open && !stop_)
        {
            pollfd poll_fds[2] = {{client, POLLIN, 0}, {store, POLLIN, 0}};
            if (::poll(poll_fds, 2, 50) <= 0)
            {
                continue;
            }
            for (int from = 0; from < 2 && open; ++from)
            {
                if (poll_fds[from].revents == 0)
                {
                    continue;
                }
                const ssize_t size =
                    ::recv(poll_fds[from].fd, buffer.data(), buffer.size(), 0);
                if (size <= 0)
                {
                    open = false;
                    break;
                }
                if (from == 0)
                {
                    // The client sends a request line at the start of a
                    // packet: it waits for each answer.
                    Inspect({buffer.data(), static_cast<size_t>(size)});
                }
                open = WriteAll(poll_fds[1 - from].fd,
                                buffer.data(),
                                static_cast<size_t>(size));
            }
        }
        ::close(client);
        if (store >= 0)
        {
            ::close(store);
        }
    }

    void Inspect(std::string_view data)
    {
        const std::string_view line = data.substr(0, data.find("\r\n"));
        if (watching_ && line.starts_with(request_) &&
            line.find(object_) != std::string_view::npos)
        {
            ++count_;
            std::call_once(once_,
                           [this]
                           {
                               before_request_();
                               seen_ = true;
                           });
        }
    }

    const std::string request_;
    const std::string object_;
    const std::function<void()> before_request_;
    std::atomic<bool> watching_;
    std::once_flag once_;
    std::atomic<bool> seen_{false};
    std::atomic<int> count_{0};
    std::atomic<bool> stop_{false};
    uint16_t store_port_{0};
    uint16_t port_{0};
    int listen_fd_{-1};
    std::thread accept_thread_;
    std::vector<std::thread> connection_threads_;  ///< Accept thread's.
};
}  // namespace

TEST_CASE("the next owner rereads the last data file", "[cloud][takeover]")
{
    const Layout layout(GENERATE(false, true));
    const Step step = GENERATE(Step::TakeOver, Step::Refresh);
    CleanAll();
    {
        auto owner = StartStore(NodeOptions(Node::Owner), 1);
        WriteKeys(owner.get(), 0, 100, 1, 100);
        SaveCloud("early");
        WriteKeys(owner.get(), 50, 200, 2, 100);
        SaveCloud("late");
    }
    // The second batch went to the same file, under the same name.
    REQUIRE(SavedFiles("early", layout.ValuesIn()).size() == 1);
    REQUIRE(SavedFiles("early", layout.ValuesIn()) ==
            SavedFiles("late", layout.ValuesIn()));

    RestoreCloud("early");
    auto successor = StartStore(NodeOptions(Node::Successor), 1);
    REQUIRE(CountWrongKeys(successor.get(), 0, 100, 1, 100) == 0);
    RestoreCloud("late");
    MoveOn(successor.get(), step);
    REQUIRE(CountWrongKeys(successor.get(), 0, 50, 1, 100) == 0);
    REQUIRE(CountWrongKeys(successor.get(), 50, 200, 2, 100) == 0);

    if (step == Step::TakeOver)
    {
        // The new owner's writes hold, for it and after a restart.
        WriteKeys(successor.get(), 0, 60, 3, 100);
        REQUIRE(CountWrongKeys(successor.get(), 0, 60, 3, 100) == 0);
        successor.reset();
        successor = StartStore(NodeOptions(Node::Successor), 2);
        REQUIRE(CountWrongKeys(successor.get(), 0, 60, 3, 100) == 0);
        REQUIRE(CountWrongKeys(successor.get(), 60, 200, 2, 100) == 0);
    }
    successor.reset();
    CleanAll();
}

TEST_CASE("the next owner drops a table that it has not opened",
          "[cloud][takeover]")
{
    const Layout layout(GENERATE(false, true));
    CleanAll();
    {
        auto owner = StartStore(NodeOptions(Node::Owner), 1);
        WriteKeys(owner.get(), 0, 100, 1, 100);
    }

    auto successor = StartStore(NodeOptions(Node::Successor), 2);
    eloqstore::DropTableRequest drop;
    drop.SetArgs(kTable.tbl_name_);
    successor->ExecSync(&drop);
    REQUIRE(drop.Error() == KvError::NoError);
    REQUIRE(CountWrongKeys(successor.get(), 0, 1, 1, 100) == 1);

    // The cleanup deletes the files from the cloud.
    const KvOptions options = NodeOptions(Node::Owner);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(20);
    std::vector<std::string> left;
    do
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        left = ListCloudFiles(
            options, options.cloud_store_path, kTable.ToString());
    } while (!left.empty() && std::chrono::steady_clock::now() < deadline);
    INFO((left.empty() ? std::string() : left.front()));
    CHECK(left.empty());

    successor.reset();
    successor = StartStore(NodeOptions(Node::Successor), 3);
    CHECK(CountWrongKeys(successor.get(), 0, 1, 1, 100) == 1);
    successor.reset();
    CleanAll();
}

TEST_CASE("a read-only node writes nothing to the cloud", "[cloud][takeover]")
{
    const Layout layout(GENERATE(false, true));
    CleanAll();
    {
        auto owner = StartStore(NodeOptions(Node::Owner), 1);
        WriteKeys(owner.get(), 0, 100, 1, 100);
        SaveCloud("early");
        owner.reset();
        owner = StartStore(NodeOptions(Node::Owner), 2);
        WriteKeys(owner.get(), 0, 100, 2, 100);
    }
    SaveCloud("late");
    CleanupStore(NodeOptions(Node::Owner));
    RestoreCloud("early");
    const KvOptions owner_options = NodeOptions(Node::Owner);
    const std::vector<std::string> early_files =
        ListCloudFiles(owner_options, owner_options.cloud_store_path);

    // The owner of term 2 has not written the partition yet: the reader finds
    // the manifest and the term file of term 1.
    // Creating the bucket, which every start tries, has no path in its request.
    const std::string cloud_path =
        ParseCloudPathSpec(owner_options.cloud_store_path).prefix;
    CloudForwarder forwarder("PUT ", cloud_path + "/", [] {});
    KvOptions options = NodeOptions(Node::Successor);
    options.cloud_endpoint = forwarder.Endpoint();
    auto reader = std::make_unique<EloqStore>(options);
    REQUIRE(reader->StartInstance() == KvError::NoError);
    REQUIRE(reader->AttachShard(0, 2, true) == KvError::NoError);
    REQUIRE(reader->ShardReadOnly(0));
    if (GENERATE(false, true))
    {
        // It refreshes the partition before it has loaded it.
        MoveOn(reader.get(), Step::Refresh);
    }
    REQUIRE(CountWrongKeys(reader.get(), 0, 100, 1, 100) == 0);
    MoveOn(reader.get(), Step::Refresh);
    REQUIRE(CountWrongKeys(reader.get(), 0, 100, 1, 100) == 0);
    eloqstore::BatchWriteRequest write;
    write.SetTableId(kTable);
    write.AddWrite(KeyName(0), "x", 9, eloqstore::WriteOp::Upsert);
    reader->ExecSync(&write);
    REQUIRE(write.Error() == KvError::NoPermission);
    REQUIRE(ListCloudFiles(owner_options, owner_options.cloud_store_path) ==
            early_files);

    // It follows what the owner writes.
    RestoreCloud("late");
    const std::vector<std::string> late_files =
        ListCloudFiles(owner_options, owner_options.cloud_store_path);
    MoveOn(reader.get(), Step::Refresh);
    REQUIRE(CountWrongKeys(reader.get(), 0, 100, 2, 100) == 0);
    REQUIRE(reader->DetachShard(0) == KvError::NoError);
    REQUIRE_FALSE(reader->ShardReadOnly(0));
    REQUIRE(reader->AttachShard(0, 1, true) == KvError::ExpiredTerm);
    REQUIRE_FALSE(forwarder.Seen());
    REQUIRE(ListCloudFiles(owner_options, owner_options.cloud_store_path) ==
            late_files);

    // As the owner it writes.
    REQUIRE(reader->AttachShard(0, 3) == KvError::NoError);
    REQUIRE(CountWrongKeys(reader.get(), 0, 100, 2, 100) == 0);
    WriteKeys(reader.get(), 0, 100, 3, 100);
    REQUIRE(forwarder.Seen());
    reader.reset();
    CleanupLocalStore(NodeOptions(Node::Successor));
    reader = StartStore(NodeOptions(Node::Successor), 4);
    REQUIRE(CountWrongKeys(reader.get(), 0, 100, 3, 100) == 0);
    reader.reset();
    CleanAll();
}

TEST_CASE("a reader does not wait when a data file is gone",
          "[cloud][takeover]")
{
    const Layout layout(GENERATE(false, true));
    constexpr size_t kValueSize = 1000;
    const std::chrono::seconds pending_time(10);
    KvOptions owner_options = NodeOptions(Node::Owner);
    KvOptions reader_options = NodeOptions(Node::Successor);
    for (KvOptions *options : {&owner_options, &reader_options})
    {
        // About 15 keys per file.
        options->pages_per_file_shift = 2;
        options->value_pages_per_file_shift = 2;
        options->prewarm_cloud_cache = false;
        options->auto_reopen_pending_time_us =
            std::chrono::microseconds(pending_time).count();
    }

    CleanAll();
    {
        // Stopped before its files are copied, since it cleans up in the
        // background.
        auto owner = StartStore(owner_options, 1);
        WriteKeys(owner.get(), 0, 100, 1, kValueSize);
        owner.reset();
        SaveCloud("early");
        owner = StartStore(owner_options, 2);
        WriteKeys(owner.get(), 0, 100, 2, kValueSize);
        owner.reset();
        SaveCloud("late");
    }
    const std::vector<std::string> early_files =
        SavedFiles("early", layout.ValuesIn());
    REQUIRE(early_files.size() > 3);

    CleanupStore(owner_options);
    RestoreCloud("early");
    auto reader = std::make_unique<EloqStore>(reader_options);
    REQUIRE(reader->StartInstance() == KvError::NoError);
    REQUIRE(reader->AttachShard(0, 2, true) == KvError::NoError);
    // Loads the manifest, and one of the files with values.
    REQUIRE(CountWrongKeys(reader.get(), 0, 1, 1, kValueSize) == 0);

    // The owner replaces all data and deletes the files.
    RestoreCloud("late");
    const ParsedCloudPath cloud =
        ParseCloudPathSpec(owner_options.cloud_store_path);
    S3TestClient client(owner_options);
    for (const std::string &file : early_files)
    {
        REQUIRE(client.DeleteObject(
            cloud.bucket,
            ComposeObjectKey(cloud, kTable.ToString() + "/" + file)));
    }

    // A read that asks for newer data waits for the owner to write it.
    const auto start = std::chrono::steady_clock::now();
    auto newer = std::make_unique<eloqstore::ReadRequest>();
    const std::string newer_key = KeyName(0);
    newer->SetArgs(kTable, newer_key);
    newer->SetReopen(true);
    REQUIRE(reader->ExecAsyn(newer.get()));
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    REQUIRE_FALSE(newer->IsDone());

    // One that misses a file does not, and takes the other one along.
    REQUIRE(CountWrongKeys(reader.get(), 50, 51, 2, kValueSize) == 0);
    newer->Wait();
    REQUIRE(newer->Error() == KvError::NoError);
    REQUIRE(newer->value_ == ValueOf(0, 2, kValueSize));
    REQUIRE(std::chrono::steady_clock::now() - start < pending_time / 2);
    REQUIRE(CountWrongKeys(reader.get(), 0, 100, 2, kValueSize) == 0);

    // The wait that was cut short does not disturb a later one.
    newer = std::make_unique<eloqstore::ReadRequest>();
    newer->SetArgs(kTable, newer_key);
    newer->SetReopen(true);
    REQUIRE(reader->ExecAsyn(newer.get()));
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    REQUIRE_FALSE(newer->IsDone());
    MoveOn(reader.get(), Step::Refresh);
    newer->Wait();
    REQUIRE(newer->Error() == KvError::NoError);
    REQUIRE(std::chrono::steady_clock::now() - start < pending_time);

    reader.reset();
    CleanAll();
}

TEST_CASE("a reader finds the partition while its owner replaces the manifest",
          "[cloud][takeover]")
{
    // Whether the reader loads the partition for the first time or refreshes
    // it.
    const bool loaded = GENERATE(false, true);
    CAPTURE(loaded);
    CleanAll();
    {
        auto owner = StartStore(NodeOptions(Node::Owner), 1);
        WriteKeys(owner.get(), 0, 100, 1, 100);
        SaveCloud("early");
        owner.reset();
        owner = StartStore(NodeOptions(Node::Owner), 2);
        WriteKeys(owner.get(), 0, 100, 2, 100);
    }
    SaveCloud("late");
    const std::string old_manifest =
        eloqstore::BranchManifestFileName(MainBranchName, 1);
    CleanupStore(NodeOptions(Node::Owner));
    RestoreCloud("early");

    // The reader has found only the manifest of term 1 and asks for it, when
    // the owner writes the one of term 2 and deletes the old one.
    CloudForwarder forwarder(
        "GET ",
        old_manifest,
        [&]
        {
            RestoreCloud("late");
            const KvOptions options = NodeOptions(Node::Owner);
            const ParsedCloudPath path =
                ParseCloudPathSpec(options.cloud_store_path);
            S3TestClient client(options);
            REQUIRE(client.DeleteObject(
                path.bucket,
                ComposeObjectKey(path,
                                 kTable.ToString() + "/" + old_manifest)));
        },
        !loaded);
    KvOptions options = NodeOptions(Node::Successor);
    options.cloud_endpoint = forwarder.Endpoint();
    auto reader = std::make_unique<EloqStore>(options);
    REQUIRE(reader->StartInstance() == KvError::NoError);
    REQUIRE(reader->AttachShard(0, 2, true) == KvError::NoError);
    if (loaded)
    {
        REQUIRE(CountWrongKeys(reader.get(), 0, 100, 1, 100) == 0);
        forwarder.Watch();
        MoveOn(reader.get(), Step::Refresh);
    }
    REQUIRE(CountWrongKeys(reader.get(), 0, 100, 2, 100) == 0);
    REQUIRE(forwarder.Seen());
    reader.reset();
    CleanAll();
}

TEST_CASE("a detach does not wait for the refresh of every partition",
          "[cloud][takeover]")
{
    using namespace std::chrono_literals;
    constexpr uint32_t kPartitions = 20;
    // Where the refreshes are when the detach starts: loading the manifest of a
    // partition that is not in memory, loading the newer manifest of one that
    // is, or downloading its last data file again.
    const auto [in_memory, object] =
        GENERATE(table<bool, std::string>({{false, eloqstore::FileNameManifest},
                                           {true, eloqstore::FileNameManifest},
                                           {true, eloqstore::FileNameData}}));
    CAPTURE(in_memory, object);
    CleanAll();
    {
        auto owner = StartStore(NodeOptions(Node::Owner), 1);
        for (uint32_t p = 0; p < kPartitions; ++p)
        {
            WriteKeys(owner.get(), 0, 10, 1, 100, {kTable.tbl_name_, p});
        }
    }

    // One request to the cloud at a time. The first refresh sends its download,
    // the others wait for their turn, and then the detach starts. None of them
    // may send another request.
    std::unique_ptr<EloqStore> successor;
    std::atomic<bool> all_sent{false};
    KvError detach_err = KvError::NotRunning;
    std::thread detach;
    CloudForwarder forwarder(
        "GET ",
        object + eloqstore::FileNameSeparator,
        [&]
        {
            while (!all_sent)
            {
                std::this_thread::sleep_for(1ms);
            }
            std::this_thread::sleep_for(100ms);
            detach =
                std::thread([&] { detach_err = successor->DetachShard(0); });
            while (successor->ShardState(0) !=
                   EloqStore::DsShardState::Detaching)
            {
                std::this_thread::sleep_for(1ms);
            }
        },
        false);
    KvOptions options = NodeOptions(Node::Successor);
    options.cloud_endpoint = forwarder.Endpoint();
    options.num_threads = 1;
    options.max_cloud_concurrency = 1;
    options.max_write_concurrency = 1;
    options.prewarm_cloud_cache = false;
    successor = StartStore(options, 1);
    auto count_wrong_keys = [&]
    {
        int wrong = 0;
        for (uint32_t p = 0; p < kPartitions; ++p)
        {
            wrong += CountWrongKeys(
                successor.get(), 0, 10, 1, 100, {kTable.tbl_name_, p});
        }
        return wrong;
    };
    if (in_memory)
    {
        REQUIRE(count_wrong_keys() == 0);
    }
    forwarder.Watch();
    std::vector<eloqstore::ReopenRequest> refreshes(kPartitions);
    for (uint32_t p = 0; p < kPartitions; ++p)
    {
        refreshes[p].SetArgs({kTable.tbl_name_, p});
        REQUIRE(successor->ExecAsyn(&refreshes[p]));
    }
    all_sent = true;
    uint32_t given_up = 0;
    for (eloqstore::ReopenRequest &refresh : refreshes)
    {
        refresh.Wait();
        given_up += refresh.Error() == KvError::NotRunning ? 1 : 0;
    }
    detach.join();
    REQUIRE(detach_err == KvError::NoError);
    REQUIRE(forwarder.Count() == 1);
    // The data file is the last thing a refresh downloads, so the one that got
    // it is complete.
    REQUIRE(given_up == (object == eloqstore::FileNameData ? kPartitions - 1
                                                           : kPartitions));

    // The refreshes that ended early lost nothing.
    REQUIRE(successor->AttachShard(0, 2) == KvError::NoError);
    REQUIRE(count_wrong_keys() == 0);
    successor.reset();
    CleanAll();
}

TEST_CASE("the next owner keeps the finished data files", "[cloud][takeover]")
{
    const Layout layout(GENERATE(false, true));
    constexpr size_t kValueSize = 10 << 10;
    const Step step = GENERATE(Step::TakeOver, Step::Refresh);
    CleanAll();
    {
        auto owner = StartStore(NodeOptions(Node::Owner), 1);
        WriteKeys(owner.get(), 0, 350, 1, kValueSize);
        SaveCloud("early");
        WriteKeys(owner.get(), 350, 360, 2, kValueSize);
        SaveCloud("late");
    }
    const auto files = SavedFiles("early", layout.ValuesIn());
    REQUIRE(files.size() >= 3);

    RestoreCloud("early");
    const KvOptions options = NodeOptions(Node::Successor);
    auto successor = StartStore(options, 1);
    REQUIRE(CountWrongKeys(successor.get(), 0, 350, 1, kValueSize) == 0);
    const fs::path first_file =
        fs::path(options.store_path[0]) / kTable.ToString() / files.front();
    REQUIRE(fs::exists(first_file));
    const auto cached_at = fs::last_write_time(first_file);

    RestoreCloud("late");
    MoveOn(successor.get(), step);
    REQUIRE(fs::exists(first_file));
    REQUIRE(CountWrongKeys(successor.get(), 0, 350, 1, kValueSize) == 0);
    REQUIRE(CountWrongKeys(successor.get(), 350, 360, 2, kValueSize) == 0);
    // Not downloaded again.
    REQUIRE(fs::last_write_time(first_file) == cached_at);
    successor.reset();
    CleanAll();
}

TEST_CASE("the next owner rereads the last segment file", "[cloud][takeover]")
{
    const Step step = GENERATE(Step::TakeOver, Step::Refresh);
    CleanAll();
    PinnedMemory memory;
    auto write = [&memory](EloqStore *store, int i)
    {
        std::memset(memory.Segment(i), 'a' + i, kSegmentSize);
        eloqstore::BatchWriteRequest req;
        std::vector<eloqstore::WriteDataEntry> entries;
        entries.emplace_back(
            KeyName(i),
            std::string("meta"),
            std::make_pair(static_cast<const char *>(memory.Segment(i)),
                           size_t{kSegmentSize}),
            1,
            eloqstore::WriteOp::Upsert);
        req.SetArgs(kTable, std::move(entries));
        store->ExecSync(&req);
        REQUIRE(req.Error() == KvError::NoError);
    };
    auto reads_well = [&memory](EloqStore *store, int i)
    {
        char *dest = memory.Segment(64 + i);
        std::memset(dest, 0, kSegmentSize);
        eloqstore::ReadRequest req;
        req.SetArgs(kTable, KeyName(i));
        req.large_value_dest_ = std::make_pair(dest, size_t{kSegmentSize});
        store->ExecSync(&req);
        return req.Error() == KvError::NoError &&
               std::all_of(dest,
                           dest + kSegmentSize,
                           [i](char c) { return c == 'a' + i; });
    };
    {
        KvOptions options = NodeOptions(Node::Owner);
        memory.Apply(options);
        auto owner = StartStore(options, 1);
        write(owner.get(), 0);
        SaveCloud("early");
        write(owner.get(), 1);
        write(owner.get(), 2);
        SaveCloud("late");
    }
    REQUIRE(SavedFiles("early", eloqstore::FileNameSegment).size() == 1);
    REQUIRE(SavedFiles("early", eloqstore::FileNameSegment) ==
            SavedFiles("late", eloqstore::FileNameSegment));

    RestoreCloud("early");
    KvOptions options = NodeOptions(Node::Successor);
    memory.Apply(options);
    auto successor = StartStore(options, 1);
    REQUIRE(reads_well(successor.get(), 0));
    RestoreCloud("late");
    MoveOn(successor.get(), step);
    for (int i = 0; i < 3; ++i)
    {
        REQUIRE(reads_well(successor.get(), i));
    }
    successor.reset();
    CleanAll();
}

TEST_CASE("prewarm leaves out the file that can still grow",
          "[cloud][takeover][prewarm]")
{
    const Layout layout(GENERATE(false, true));
    constexpr size_t kValueSize = 10 << 10;
    CleanAll();
    {
        auto owner = StartStore(NodeOptions(Node::Owner), 1);
        WriteKeys(owner.get(), 0, 350, 1, kValueSize);
        SaveCloud("early");
        WriteKeys(owner.get(), 350, 360, 2, kValueSize);
        SaveCloud("late");
    }
    const auto files = SavedFiles("early", layout.ValuesIn());
    REQUIRE(files.size() >= 3);

    RestoreCloud("early");
    KvOptions options = NodeOptions(Node::Successor);
    options.prewarm_cloud_cache = true;
    auto successor = StartStore(options, 1);
    const fs::path directory =
        fs::path(options.store_path[0]) / kTable.ToString();
    auto cached_files = [&]()
    {
        return std::count_if(files.begin(),
                             files.end(),
                             [&](const std::string &file)
                             { return fs::exists(directory / file); });
    };
    const auto finished_files = static_cast<std::ptrdiff_t>(files.size()) - 1;
    for (int i = 0; i < 200 && cached_files() < finished_files; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    REQUIRE(cached_files() == finished_files);
    // Nor a manifest, which would be used instead of a newer one.
    REQUIRE_FALSE(fs::exists(
        directory / eloqstore::BranchManifestFileName(MainBranchName, 1)));

    RestoreCloud("late");
    REQUIRE(CountWrongKeys(successor.get(), 0, 350, 1, kValueSize) == 0);
    REQUIRE(CountWrongKeys(successor.get(), 350, 360, 2, kValueSize) == 0);
    successor.reset();
    CleanAll();
}

TEST_CASE("the largest term of cloud data is found", "[cloud][takeover][term]")
{
    CleanAll();
    const KvOptions options = NodeOptions(Node::Owner);
    EloqStore store(options);
    uint64_t term = 77;
    REQUIRE(store.FindLargestTerm(0, term) == KvError::NotRunning);
    REQUIRE(store.StartInstance() == KvError::NoError);

    // No data. Looking does not create the term file.
    REQUIRE(store.FindLargestTerm(0, term) == KvError::NoError);
    REQUIRE(term == 0);
    REQUIRE(ListCloudFiles(options, options.cloud_store_path).empty());

    REQUIRE(store.AttachShard(0, 5) == KvError::NoError);
    WriteKeys(&store, 0, 10, 1, 100);
    REQUIRE(store.FindLargestTerm(0, term) == KvError::NoError);
    REQUIRE(term == 5);
    REQUIRE(store.DetachShard(0) == KvError::NoError);
    REQUIRE(store.AttachShard(0, 4) == KvError::ExpiredTerm);

    // Without the term file, the names of the data files tell.
    const ParsedCloudPath path = ParseCloudPathSpec(options.cloud_store_path);
    S3TestClient client(options);
    REQUIRE(client.DeleteObject(path.bucket,
                                ComposeObjectKey(path, "CURRENT_TERM_main_0")));
    REQUIRE(store.FindLargestTerm(0, term) == KvError::NoError);
    REQUIRE(term == 5);

    // A new cluster that starts from the answer owns the data.
    REQUIRE(store.AttachShard(0, term + 1) == KvError::NoError);
    REQUIRE(CountWrongKeys(&store, 0, 10, 1, 100) == 0);
    store.Stop();
    CleanAll();
}

TEST_CASE("the largest term of local files is found", "[takeover][term]")
{
    const fs::path root = "/tmp/takeover-local-terms";
    fs::remove_all(root);
    const std::vector<std::string> store_paths = {root / "disk0",
                                                  root / "disk1"};
    uint64_t term = 77;
    REQUIRE(EloqStore::FindLargestLocalTerm(store_paths, term) ==
            KvError::NoError);
    REQUIRE(term == 0);

    fs::create_directories(root / "disk0" / "t.0");
    fs::create_directories(root / "disk1" / "t.1");
    auto create = [&](const fs::path &directory, const std::string &name)
    { std::ofstream(directory / name).put('x'); };
    create(root / "disk0" / "t.0", eloqstore::BranchDataFileName(9, "main", 3));
    create(root / "disk0" / "t.0",
           eloqstore::BranchManifestFileName("main", 4));
    create(root / "disk1" / "t.1", eloqstore::SegmentFileName(1, "main", 6));
    create(root / "disk1" / "t.1", "other_main_99");
    REQUIRE(EloqStore::FindLargestLocalTerm(store_paths, term) ==
            KvError::NoError);
    REQUIRE(term == 6);
    fs::remove_all(root);
}
