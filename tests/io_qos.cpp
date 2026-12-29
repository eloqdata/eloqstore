/**
 * IO QoS (docs/design/io_qos.md) — M4 device rate budget and in-flight
 * command window tests.
 *
 * Rates and windows are set deliberately tiny so the blocking paths are
 * hot, then the tests assert: pacing completes without deadlock (debt
 * admission, refill-driven wakes), classes are charged correctly,
 * borrowing is foreground-only, disabled mechanisms stay zero-cost, and
 * shutdown drains queued waiters cleanly.
 */
#include <gflags/gflags.h>

#include <array>
#include <atomic>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <limits>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "async_io_manager.h"
#include "common.h"
#include "fail_point.h"
#include "storage/shard.h"
#include "test_utils.h"

using test_util::MapVerifier;

namespace eloqstore
{
DECLARE_uint64(max_processing_time_microseconds);
}

namespace
{
eloqstore::IoQosStats ShardStats(const eloqstore::EloqStore *store)
{
    return store->GetIoQosStats(0);
}

/** The key length of a MapVerifier. */
constexpr uint16_t kKeyLen = 7;

/**
 * @brief Options of a local store whose partitions use the separated layout.
 * @return The options, without a rate limit.
 */
eloqstore::KvOptions SeparatedOpts()
{
    eloqstore::KvOptions opts = append_opts;
    opts.kv_separation = true;
    opts.disk_rate_limit_iops = 0;
    return opts;
}

/**
 * @brief Writes keys in several batches, so that neighbouring keys have their
 * values in different parts of the value files.
 * @param verify Writes the keys.
 * @param keys Writes the keys 0 to @p keys - 1.
 * @param batches The number of batches; key k is written by batch
 * k % @p batches.
 */
void WriteScattered(MapVerifier &verify, uint64_t keys, uint64_t batches)
{
    for (uint64_t batch = 0; batch < batches; ++batch)
    {
        std::vector<eloqstore::WriteDataEntry> entries;
        for (uint64_t key = batch; key < keys; key += batches)
        {
            entries.emplace_back(test_util::Key(key, kKeyLen),
                                 test_util::Value(key + 1, 1000),
                                 batch + 1,
                                 eloqstore::WriteOp::Upsert);
        }
        eloqstore::BatchWriteRequest req;
        req.SetArgs(test_tbl_id, std::move(entries));
        verify.ExecWrite(&req);
    }
}

/**
 * @brief Sends a request without waiting for it.
 * @param store The store.
 * @param req The request.
 * @param[out] round The round that ended the request, named by the time when it
 * began (Shard::ts_). Set before @p then runs.
 * @param then Runs on the shard's thread in that round. The requests it sends
 * arrive in the next one.
 */
void SendAndNoteRound(
    eloqstore::EloqStore *store,
    eloqstore::KvRequest *req,
    std::atomic<uint64_t> &round,
    std::function<void()> then = [] {})
{
    const bool sent = store->ExecAsyn(req,
                                      0,
                                      [&round, then](eloqstore::KvRequest *)
                                      {
                                          const uint64_t ended =
                                              eloqstore::shard->ts_;
                                          then();
                                          round = ended;
                                          round.notify_all();
                                      });
    CHECK(sent);
}

/** Reads of one key that are on their way together. */
struct ReadGroup
{
    /**
     * @brief Sends the reads.
     * @param store The store.
     * @param key The key, in the test partition.
     */
    void Send(eloqstore::EloqStore *store, const std::string &key)
    {
        for (size_t i = 0; i < reads_.size(); ++i)
        {
            reads_[i].SetArgs(test_tbl_id, key);
            SendAndNoteRound(store, &reads_[i], rounds_[i]);
        }
    }

    /**
     * @brief Waits for the reads.
     * @return The rounds that ended them, without repetition.
     */
    std::set<uint64_t> Rounds()
    {
        std::set<uint64_t> rounds;
        for (std::atomic<uint64_t> &round : rounds_)
        {
            round.wait(0);
            rounds.insert(round);
        }
        return rounds;
    }

    std::array<eloqstore::ReadRequest, 40> reads_;
    /** For each read, the round that ended it. */
    std::array<std::atomic<uint64_t>, 40> rounds_{};
};
}  // namespace

TEST_CASE("defaults: rate limiting on, unit workload never blocks", "[io_qos]")
{
    // Rate limiting is on by default (275K IOPS per disk / shard here):
    // it must charge a trivial single-threaded workload without ever
    // blocking it, and the io window is off by default.
    eloqstore::EloqStore *store = InitStore(default_opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(200);
    verify.WriteRnd(0, 2000, 0, 25);
    for (int i = 0; i < 100; i++)
    {
        verify.Read(std::rand() % 2000);
    }

    eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(stats.rate_.admitted_ops_ > 0);
    REQUIRE(stats.rate_.blocked_count_ == 0);
    REQUIRE(stats.io_window_blocked_ == 0);
    REQUIRE(stats.io_window_hwm_ == 0);
}

TEST_CASE("rate budget: iops = 0 disables it, stats stay zero", "[io_qos]")
{
    // Rate limiting is ON by default (275K IOPS per disk, a cloud-NVMe
    // starting point); zero must disable it entirely.
    REQUIRE(eloqstore::KvOptions{}.disk_rate_limit_iops == 275'000);
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 0;
    eloqstore::EloqStore *store = InitStore(opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(200);
    verify.WriteRnd(0, 1000, 0, 25);
    for (int i = 0; i < 50; i++)
    {
        verify.Read(std::rand() % 1000);
    }

    eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(stats.rate_.admitted_ops_ == 0);
    REQUIRE(stats.rate_.blocked_count_ == 0);
    REQUIRE(stats.bg_rate_.blocked_count_ == 0);
}

TEST_CASE("rate budget: charges device IO and completes under a tiny rate",
          "[io_qos]")
{
    // A deliberately low rate (well below what the workload wants) must
    // pace the run without deadlock or error: debt admission guarantees
    // progress for costs larger than the bucket, and refill-driven wakes
    // guarantee waiter progress. Blocked counters must move, every op
    // must be accounted, and balances must drain (no in-flight concept —
    // admitted ops are cumulative).
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 2000;  // per "disk"; one path, one shard
    opts.rate_limit_burst_ms = 4;
    eloqstore::EloqStore *store = InitStore(opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(200);
    verify.WriteRnd(0, 500, 0, 25);
    for (int i = 0; i < 50; i++)
    {
        verify.Read(std::rand() % 500);
    }

    eloqstore::IoQosStats stats = ShardStats(store);
    // The budget is partitioned per class: rate_ meters foreground reads,
    // bg_rate_ meters all write-path IO. Both classes did device IO here, so
    // both must show charges.
    REQUIRE(stats.rate_.admitted_ops_ > 0);
    REQUIRE(stats.rate_.admitted_bytes_ > 0);
    REQUIRE(stats.bg_rate_.admitted_ops_ > 0);
    REQUIRE(stats.bg_rate_.admitted_bytes_ > 0);
}

TEST_CASE("rate budget: foreground borrows background's idle surplus",
          "[io_qos]")
{
    // Reads run after all writes complete, so the background class is idle
    // and its share must be lent to foreground. A single 600KB overflow
    // value read issues ~150 page reads concurrently (one ReadPages batch),
    // so foreground demand instantaneously exceeds its whole burst of ops
    // and the surplus must be granted from the idle background bucket —
    // deterministic regardless of device speed (a rate-based sequential
    // read stream is not: it can stay under the foreground share). Every
    // borrowed op is still accounted to the foreground (borrower) class.
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 2000;
    opts.rate_limit_burst_ms = 4;
    opts.overflow_pointers = 128;
    eloqstore::EloqStore *store = InitStore(opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(600 * 1024);
    verify.Upsert(1);
    verify.Upsert(2);
    // Background is idle now; these foreground reads each fan out into a
    // large concurrent page-read batch that outruns the foreground burst.
    verify.Read(1);
    verify.Read(2);

    eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(stats.rate_.admitted_ops_ > 0);
    REQUIRE(stats.rate_.borrowed_ops_ > 0);
    // Borrowed ops are a subset of the class's admitted ops.
    REQUIRE(stats.rate_.borrowed_ops_ <= stats.rate_.admitted_ops_);
    // Borrowing is asymmetric: background must never borrow foreground's
    // share (symmetric borrowing collapsed storm isolation — see
    // RateBudget::CanAdmit).
    REQUIRE(stats.bg_rate_.borrowed_ops_ == 0);
}

TEST_CASE("rate budget: overflow read batch far above one burst of tokens",
          "[io_qos]")
{
    // 600KB values span ~150 overflow pages; GetOverflowValue issues
    // 128-page ReadPages batches. At 2000 units/s with a 4 ms bucket
    // (8 banked tokens) a batch is far above one burst, so per-page
    // acquisition must pace it through debt and refills without deadlock.
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 2000;
    opts.rate_limit_burst_ms = 4;
    opts.overflow_pointers = 128;
    eloqstore::EloqStore *store = InitStore(opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(600 * 1024);
    verify.Upsert(1);
    verify.Upsert(2);
    verify.Read(1);
    verify.Read(2);

    eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(stats.rate_.admitted_ops_ > 0);
    REQUIRE(stats.rate_.blocked_count_ > 0);
}

TEST_CASE("rate budget: shutdown while tasks queue behind the gate", "[io_qos]")
{
    // Several overflow reads contend for a tiny rate, then the store is
    // stopped while they are still queued at the gate. Stop must drain
    // cleanly (refill-driven wakes depend only on the shard loop running)
    // and every request must complete.
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 2000;
    opts.rate_limit_burst_ms = 4;
    opts.overflow_pointers = 128;
    eloqstore::EloqStore *store = InitStore(opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(600 * 1024);
    verify.Upsert(0, 4);

    std::array<eloqstore::ReadRequest, 4> reqs;
    std::array<std::string, 4> keys;
    std::atomic<int> done{0};
    for (uint32_t i = 0; i < reqs.size(); i++)
    {
        keys[i] = test_util::Key(i, 7);  // MapVerifier's key format
        reqs[i].SetArgs(test_tbl_id, keys[i]);
        store->ExecAsyn(&reqs[i],
                        0,
                        [&done](eloqstore::KvRequest *)
                        { done.fetch_add(1, std::memory_order_relaxed); });
    }
    store->Stop();  // blocks until the shard drains

    REQUIRE(done.load() == 4);
    for (auto &req : reqs)
    {
        REQUIRE(req.Error() == eloqstore::KvError::NoError);
    }
}

TEST_CASE("io window: class-blind device-command cap bounds and completes",
          "[io_qos]")
{
    // A tiny window must bound in-flight device commands while everything
    // still completes. 600KB values make GetOverflowValue issue 128-page
    // ReadPages batches — far above a 2-command window — so per-command
    // acquisition must block and make progress. No rate budget: the
    // window must work standalone. (Point writes/reads alone cannot
    // contend a per-shard window: one partition serializes its write
    // task and the verifier reads synchronously.)
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 0;  // window standalone, rate off
    opts.max_inflight_io = 2;
    opts.overflow_pointers = 128;
    eloqstore::EloqStore *store = InitStore(opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(600 * 1024);
    verify.Upsert(1);
    verify.Upsert(2);
    verify.Read(1);
    verify.Read(2);

    eloqstore::IoQosStats stats = ShardStats(store);
    // The window drains to zero once all requests have completed.
    REQUIRE(stats.io_window_inflight_ == 0);
    // A 128-page batch through a 2-command window must have waited.
    REQUIRE(stats.io_window_blocked_ > 0);
    // Page IO respects the cap strictly (cost-1 commands); only a merged
    // write's oversized admission (ceil(1MB/256KB) = 4 > 2, admitted
    // alone) may exceed it.
    REQUIRE(stats.io_window_hwm_ >= 2);
    REQUIRE(stats.io_window_hwm_ <= 4);
}

TEST_CASE("io window: negative KvTaskPageRead CQE releases and recovers",
          "[io_qos]")
{
    // Error-path release symmetry: a failed read CQE must still release
    // its window command, the failure must surface as IoFail, and the
    // store must keep serving afterwards. (Ported from the count-budget
    // negative-CQE tests; the rate budget has no completion-time release
    // by design, so the window carries this invariant now.)
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 0;
    opts.max_inflight_io = 4;
    eloqstore::EloqStore *store = InitStore(opts);
    const eloqstore::TableIdent tbl_id{"qos-read-cqe", 0};
    MapVerifier seed(tbl_id, store, false);
    seed.SetValueSize(200);
    seed.Upsert(0, 100);
    const std::string key = test_util::Key(7, 7);
    const std::string expected = seed.DataSet().at(key).value_;

    eloqstore::ReadRequest failed;
    failed.SetArgs(tbl_id, key);
    eloqstore::FailPoint::GetInstance().ArmOnce("KvTaskPageReadCqe");
    store->ExecSync(&failed);
    eloqstore::FailPoint::GetInstance().Disarm();

    REQUIRE(failed.Error() == eloqstore::KvError::IoFail);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);

    eloqstore::ReadRequest recovery;
    recovery.SetArgs(tbl_id, key);
    store->ExecSync(&recovery);
    REQUIRE(recovery.Error() == eloqstore::KvError::NoError);
    REQUIRE(recovery.value_ == expected);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);
}

TEST_CASE("io window: negative MergedWriteReq CQE releases and recovers",
          "[io_qos]")
{
    // Same invariant for the merged-write cost (ceil(len/256KB) commands):
    // acquire and release must stay symmetric on the error path.
    eloqstore::KvOptions opts = append_opts;
    opts.disk_rate_limit_iops = 0;
    opts.max_inflight_io = 8;
    eloqstore::EloqStore *store = InitStore(opts);
    const eloqstore::TableIdent tbl_id{"qos-merged-cqe", 0};
    const uint64_t ts = utils::UnixTs<std::chrono::milliseconds>();

    eloqstore::BatchWriteRequest failed;
    failed.SetTableId(tbl_id);
    for (uint32_t i = 0; i < 400; ++i)
    {
        failed.AddWrite(test_util::Key(i, 7),
                        std::string(3000, 'm'),
                        ts,
                        eloqstore::WriteOp::Upsert);
    }
    eloqstore::FailPoint::GetInstance().ArmOnce("MergedWriteReqCqe");
    store->ExecSync(&failed);
    eloqstore::FailPoint::GetInstance().Disarm();

    REQUIRE(failed.Error() == eloqstore::KvError::IoFail);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);

    eloqstore::BatchWriteRequest recovery;
    recovery.SetTableId(tbl_id);
    recovery.AddWrite("recovery", "value", ts + 1, eloqstore::WriteOp::Upsert);
    store->ExecSync(&recovery);
    REQUIRE(recovery.Error() == eloqstore::KvError::NoError);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);
}

TEST_CASE("io window: negative fsync CQE releases and recovers", "[io_qos]")
{
    // FdatasyncFiles charges one window command per fsync SQE
    // (BaseReqFsync) so a checkpoint's flush batch cannot bypass
    // max_inflight_io. Acquire and release must stay symmetric on the
    // error path: the failed CQE still releases its command (in Debug the
    // ReleaseIoWindow underflow assert would fire if the acquire were
    // missing), the failure surfaces on the write request, and the store
    // keeps serving afterwards.
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 0;
    opts.max_inflight_io = 2;
    eloqstore::EloqStore *store = InitStore(opts);
    const eloqstore::TableIdent tbl_id{"qos-fsync-cqe", 0};
    const uint64_t ts = utils::UnixTs<std::chrono::milliseconds>();

    eloqstore::BatchWriteRequest failed;
    failed.SetTableId(tbl_id);
    failed.AddWrite("fsync-key", "value", ts, eloqstore::WriteOp::Upsert);
    eloqstore::FailPoint::GetInstance().ArmOnce("BaseReqFsyncCqe");
    store->ExecSync(&failed);
    eloqstore::FailPoint::GetInstance().Disarm();

    REQUIRE(failed.Error() == eloqstore::KvError::IoFail);
    eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(stats.fdatasync_count_ > 0);
    REQUIRE(stats.io_window_inflight_ == 0);

    eloqstore::BatchWriteRequest recovery;
    recovery.SetTableId(tbl_id);
    recovery.AddWrite("recovery", "value", ts + 1, eloqstore::WriteOp::Upsert);
    store->ExecSync(&recovery);
    REQUIRE(recovery.Error() == eloqstore::KvError::NoError);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);
}

TEST_CASE("io qos stats: concurrent sampling", "[io_qos][stats]")
{
    // IoQosStats must be safely sampleable from another thread while the
    // shard runs (observability counters are relaxed atomics; the shard
    // thread is the only writer). Ported from the count-budget suite.
    eloqstore::KvOptions opts = default_opts;
    opts.disk_rate_limit_iops = 20000;
    opts.max_inflight_io = 8;
    eloqstore::EloqStore *store = InitStore(opts);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> samples{0};
    std::atomic<bool> workload_active{false};
    std::atomic<uint64_t> active_samples{0};
    std::thread sampler(
        [&]
        {
            while (!stop.load(std::memory_order_relaxed))
            {
                const eloqstore::IoQosStats stats = store->GetIoQosStats(0);
                (void) stats;
                samples.fetch_add(1, std::memory_order_relaxed);
                if (workload_active.load(std::memory_order_relaxed))
                {
                    active_samples.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(3000);
    workload_active.store(true, std::memory_order_relaxed);
    for (int round = 0; round < 3; ++round)
    {
        verify.WriteRnd(0, 1000, 0, 50);
        for (int i = 0; i < 100; ++i)
        {
            verify.Read(std::rand() % 1000);
        }
    }
    workload_active.store(false, std::memory_order_relaxed);

    stop.store(true, std::memory_order_relaxed);
    sampler.join();
    const eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(samples.load(std::memory_order_relaxed) > 0);
    REQUIRE(active_samples.load(std::memory_order_relaxed) > 0);
    REQUIRE(stats.rate_.admitted_ops_ > 0);
    REQUIRE(stats.io_window_inflight_ == 0);
}

TEST_CASE("rate budget: write ops cost is ceil(bytes / io_unit)", "[io_qos]")
{
    // The write ops charge is the single WriteRateOps formula used by both
    // WritePage and SubmitMergedWrite. At the 4KB default quantum a data
    // page costs 1 op and a 1MB merged write costs 256; a finer 2KB unit
    // doubles both. Locks the currency so the SubmitMergedWrite clamp
    // regression (which floored the unit at data_page_size) cannot return.
    using eloqstore::IouringMgr;
    REQUIRE(IouringMgr::WriteRateOpsFor(4 * 1024, 4 * 1024) == 1);
    REQUIRE(IouringMgr::WriteRateOpsFor(1u << 20, 4 * 1024) == 256);
    REQUIRE(IouringMgr::WriteRateOpsFor(4 * 1024, 2 * 1024) == 2);
    REQUIRE(IouringMgr::WriteRateOpsFor(1u << 20, 2 * 1024) == 512);
    // Partial final unit rounds up.
    REQUIRE(IouringMgr::WriteRateOpsFor(4 * 1024 + 1, 4 * 1024) == 2);
}

TEST_CASE("rate budget: bytes bucket alone paces merged writes", "[io_qos]")
{
    // Only the bytes bucket enabled: append_opts inherits the nonzero
    // default disk_rate_limit_iops, so it must be explicitly zeroed or this
    // would enable both buckets and never exercise the ops-disabled branch
    // of Positive() / the ops-not-debited path in Charge(). The tiny byte
    // budget must actually block background writes.
    eloqstore::KvOptions opts = append_opts;
    opts.disk_rate_limit_iops = 0;
    opts.disk_rate_limit_mbps = 8;
    opts.rate_limit_burst_ms = 4;
    eloqstore::EloqStore *store = InitStore(opts);

    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(1000);
    verify.WriteRnd(0, 1000, 0, 25);
    for (int i = 0; i < 20; i++)
    {
        verify.Read(std::rand() % 1000);
    }

    eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(stats.bg_rate_.admitted_bytes_ > 0);
    // The small byte budget must have paced (blocked) background writes.
    // (Ops are still counted in admitted_ops_ for observability even with
    // the ops dimension disabled; only the ops *balance* is left untouched,
    // which is what the overflow fix guards — not asserted here.)
    REQUIRE(stats.bg_rate_.blocked_count_ > 0);
}

TEST_CASE("rate budget: value files are charged by length and class",
          "[io_qos]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.disk_rate_limit_iops = 275'000;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetValueSize(1000);
    verify.Upsert(0, 1000);
    const eloqstore::IoQosStats written = ShardStats(store);
    // The values alone are 1 MB.
    REQUIRE(written.bg_rate_.admitted_bytes_ > 1'000'000);

    // The first read brings the key page into memory; the second reads one
    // page, the one that holds the value.
    verify.Read(500);
    const eloqstore::IoQosStats before = ShardStats(store);
    verify.Read(500);
    const eloqstore::IoQosStats after = ShardStats(store);
    REQUIRE(after.rate_.admitted_ops_ - before.rate_.admitted_ops_ == 1);
    REQUIRE(after.rate_.admitted_bytes_ - before.rate_.admitted_bytes_ ==
            opts.data_page_size);
    REQUIRE(after.bg_rate_.admitted_ops_ == before.bg_rate_.admitted_ops_);

    // A value of many pages: few requests, charged for every page.
    verify.SetValueSize(600 * 1024);
    verify.Upsert(2000);
    verify.Read(2000);
    const eloqstore::IoQosStats small = ShardStats(store);
    verify.Read(2000);
    const eloqstore::IoQosStats large = ShardStats(store);
    REQUIRE(large.rate_.admitted_ops_ - small.rate_.admitted_ops_ >= 150);
    REQUIRE(large.rate_.admitted_bytes_ - small.rate_.admitted_bytes_ >=
            600 * 1024);
}

TEST_CASE("ready queues: reads and background work do not starve each other",
          "[io_qos]")
{
    // A round runs the reads that are ready and one background task.
    const uint64_t limit = eloqstore::FLAGS_max_processing_time_microseconds;
    eloqstore::FLAGS_max_processing_time_microseconds = 0;
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.value_pages_per_file_shift = 8;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetAutoClean(false);
    verify.SetAutoValidate(false);
    verify.SetValueSize(2000);
    constexpr uint64_t kKeys = 2000;
    verify.Upsert(0, kKeys);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> reads{0};
    std::atomic<uint64_t> failed_reads{0};
    std::vector<std::thread> readers;
    for (uint64_t reader = 0; reader < 8; ++reader)
    {
        readers.emplace_back(
            [&, reader]
            {
                for (uint64_t i = reader; !stop; i += 7)
                {
                    const std::string key = test_util::Key(i % kKeys, kKeyLen);
                    eloqstore::ReadRequest req;
                    req.SetArgs(test_tbl_id, key);
                    store->ExecSync(&req);
                    failed_reads += req.Error() != eloqstore::KvError::NoError;
                    ++reads;
                }
            });
    }

    // Writes and compactions finish although reads are ready all the time, and
    // reads go on meanwhile.
    for (int round = 0; round < 3; ++round)
    {
        const uint64_t before = reads;
        verify.WriteRnd(0, kKeys, 0, 70);
        CHECK(reads > before);
        eloqstore::CompactRequest compact;
        compact.SetTableId(test_tbl_id);
        store->ExecSync(&compact);
        CHECK(compact.Error() == eloqstore::KvError::NoError);
    }
    stop = true;
    for (std::thread &reader : readers)
    {
        reader.join();
    }
    eloqstore::FLAGS_max_processing_time_microseconds = limit;
    REQUIRE(failed_reads == 0);
    verify.Validate();
}

TEST_CASE("ready queues: reads that another read wakes end in its round",
          "[io_qos]")
{
    eloqstore::EloqStore *store = InitStore(SeparatedOpts());
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetAutoClean(false);
    verify.Upsert(0, 2000);
    store->Stop();
    REQUIRE(store->Start(eloqstore::MainBranchName, 0) ==
            eloqstore::KvError::NoError);

    // One of the reads opens the partition and loads the pages, the others wait
    // for it. There is no such key, so that no read has I/O of its own.
    ReadGroup group;
    eloqstore::ReadRequest first;
    first.SetArgs({"t1", 0}, "none");
    std::atomic<uint64_t> first_round{0};
    SendAndNoteRound(
        store,
        &first,
        first_round,
        [&] { group.Send(store, test_util::Key(1000, kKeyLen) + "x"); });
    REQUIRE(group.Rounds().size() == 1);
    for (const eloqstore::ReadRequest &read : group.reads_)
    {
        REQUIRE(read.Error() == eloqstore::KvError::NotFound);
    }
}

TEST_CASE("ready queues: reads that background work wakes end in its round",
          "[io_qos]")
{
    // Two partitions without keys: opening one takes I/O, reading it does not.
    const eloqstore::TableIdent open_partition{"t1", 0};
    eloqstore::EloqStore *store = InitStore(SeparatedOpts());
    for (const eloqstore::TableIdent &partition : {test_tbl_id, open_partition})
    {
        MapVerifier verify(partition, store, false);
        verify.SetAutoClean(false);
        verify.Upsert(0, 10);
        verify.Delete(0, 10);
    }
    store->Stop();
    REQUIRE(store->Start(eloqstore::MainBranchName, 0) ==
            eloqstore::KvError::NoError);

    // The first read opens its partition. The next round starts the clean-up,
    // which opens the other partition, and ends the second read, which sends
    // the reads that find the partition being opened.
    ReadGroup group;
    eloqstore::CleanExpiredRequest clean_up;
    clean_up.SetTableId(test_tbl_id);
    std::array<eloqstore::ReadRequest, 2> before;
    std::array<std::atomic<uint64_t>, 2> before_rounds{};
    std::atomic<uint64_t> clean_up_round{0};
    for (eloqstore::ReadRequest &read : before)
    {
        read.SetArgs(open_partition, "none");
    }
    SendAndNoteRound(store,
                     &before[0],
                     before_rounds[0],
                     [&]
                     {
                         SendAndNoteRound(store, &clean_up, clean_up_round);
                         SendAndNoteRound(store,
                                          &before[1],
                                          before_rounds[1],
                                          [&] { group.Send(store, "none"); });
                     });
    const std::set<uint64_t> rounds = group.Rounds();
    clean_up_round.wait(0);
    REQUIRE(clean_up.Error() == eloqstore::KvError::NoError);
    REQUIRE(before_rounds[1] < clean_up_round);
    REQUIRE(rounds == std::set<uint64_t>{clean_up_round});
}

TEST_CASE("rate budget: background reads have an account of their own",
          "[io_qos]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.disk_rate_limit_iops = 275'000;
    opts.value_pages_per_file_shift = 8;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetAutoClean(false);
    verify.SetValueSize(2000);
    // Every value file ends up about 70 percent garbage, and is collected.
    verify.Upsert(0, 4000);
    verify.WriteRnd(0, 4000, 0, 70);
    const eloqstore::IoQosStats before = ShardStats(store);
    eloqstore::CompactRequest compact;
    compact.SetTableId(test_tbl_id);
    store->ExecSync(&compact);
    REQUIRE(compact.Error() == eloqstore::KvError::NoError);

    // No client has read anything so far.
    const eloqstore::IoQosStats stats = ShardStats(store);
    const uint64_t collected =
        store->GetKvSeparationStats()
            [eloqstore::KvSeparationStats::kValueGcBytesRead];
    REQUIRE(collected > 1'000'000);
    REQUIRE(stats.rate_.admitted_bytes_ == 0);
    REQUIRE(stats.bg_read_rate_.admitted_bytes_ >= collected);
    // What is written counts against the background share, what is read does
    // not: the compaction moves less than half of what it reads.
    REQUIRE(stats.bg_rate_.admitted_bytes_ > 8'000'000);
    REQUIRE(stats.bg_rate_.admitted_bytes_ - before.bg_rate_.admitted_bytes_ <
            collected);
    verify.Validate();
}

namespace
{
/**
 * @brief Limits of one disk, half of them for writes, with buckets that hold
 * 10 ms.
 * @param ops Operations of 4 KB per second.
 * @param by_bytes Whether to set the limit in bytes instead of operations.
 */
eloqstore::RateBudget::Limits HalfForWrites(uint64_t ops, bool by_bytes)
{
    return {.ops_ = by_bytes ? 0 : ops,
            .bytes_ = by_bytes ? ops * 4096 : 0,
            .write_pct_ = 50,
            .burst_ms_ = 10};
}
}  // namespace

TEST_CASE("rate budget: a background read's debt is not the clients'",
          "[io_qos]")
{
    using eloqstore::RateBudget;
    using eloqstore::RateClass;
    // 1000 operations per second for the clients, 1000 for writes; a bucket
    // holds 10 operations.
    const bool by_bytes = GENERATE(false, true);
    INFO("by bytes " << by_bytes);
    constexpr uint64_t kPage = 4096;
    RateBudget budget;
    budget.SetLimits(HalfForWrites(2000, by_bytes));
    auto charge = [&](uint32_t ops, RateClass io_class)
    {
        REQUIRE(budget.CanAdmit(io_class));
        budget.Acquire(ops, ops * kPage, io_class);
    };
    uint64_t now = 1'000'000;
    auto pass = [&](uint64_t ms)
    {
        for (uint64_t i = 0; i < ms; ++i)
        {
            now += 1000;
            budget.RefillAndWake(now);
        }
    };
    // The first bucket goes to the clients but for the guaranteed tenth.
    budget.RefillAndWake(now);
    pass(20);

    // Writes in debt lend nothing: from here on clients have their own share.
    charge(1000, RateClass::Background);
    charge(40, RateClass::BackgroundRead);
    REQUIRE(!budget.CanAdmit(RateClass::BackgroundRead));
    for (int i = 0; i < 10; ++i)
    {
        charge(1, RateClass::Foreground);
    }
    REQUIRE(!budget.CanAdmit(RateClass::Foreground));

    SECTION("clients that use their whole share leave a tenth")
    {
        // 9 operations in 10 ms, all used.
        for (int round = 0; round < 29; ++round)
        {
            pass(10);
            charge(9, RateClass::Foreground);
            REQUIRE(!budget.CanAdmit(RateClass::Foreground));
            REQUIRE(!budget.CanAdmit(RateClass::BackgroundRead));
        }
        // The debt of 30 operations is paid after 300 ms.
        pass(11);
        REQUIRE(budget.CanAdmit(RateClass::BackgroundRead));
    }
    SECTION("idle clients leave everything once their bucket is full")
    {
        // 11 ms fill the clients' bucket, 1 of the 30 operations is paid.
        pass(11);
        REQUIRE(!budget.CanAdmit(RateClass::BackgroundRead));
        pass(27);
        REQUIRE(!budget.CanAdmit(RateClass::BackgroundRead));
        pass(3);
        REQUIRE(budget.CanAdmit(RateClass::BackgroundRead));
    }
    REQUIRE(budget.BgReadStats().admitted_ops_ == 40);
    REQUIRE(budget.BgReadStats().blocked_count_ == 0);
}

TEST_CASE("rate budget: a shard's rates follow its share", "[io_qos]")
{
    using eloqstore::RateBudget;
    using eloqstore::RateClass;
    const bool by_bytes = GENERATE(false, true);
    INFO("by bytes " << by_bytes);
    constexpr uint64_t kPage = 4096;
    RateBudget budget;
    // All shards together: 8000 operations per second, half of them for writes.
    budget.SetShare({1, 4});
    budget.SetLimits(HalfForWrites(8000, by_bytes));
    REQUIRE(budget.Enabled());
    uint64_t now = 1'000'000;
    // Writes one operation at a time for a second.
    auto written_in_a_second = [&]()
    {
        const uint64_t before = budget.BgStats().admitted_ops_;
        for (int ms = 0; ms < 1000; ++ms)
        {
            now += 1000;
            budget.RefillAndWake(now);
            while (budget.CanAdmit(RateClass::Background))
            {
                budget.Acquire(1, kPage, RateClass::Background);
            }
        }
        return budget.BgStats().admitted_ops_ - before;
    };
    // A quarter of 4000, give or take a bucket (10 ms) and one operation.
    uint64_t written = written_in_a_second();
    REQUIRE(written >= 989);
    REQUIRE(written <= 1011);
    // A larger share applies from the next round on, and so does a smaller one.
    budget.SetShare({3, 8});
    written = written_in_a_second();
    REQUIRE(written >= 1484);
    REQUIRE(written <= 1516);
    budget.SetShare({1, 8});
    written = written_in_a_second();
    REQUIRE(written >= 494);
    REQUIRE(written <= 516);
    // The smallest share is still a limit, not the lack of one.
    budget.SetShare({1, UINT32_MAX});
    written = written_in_a_second();
    REQUIRE(budget.Enabled());
    REQUIRE(written <= 2);
}

TEST_CASE("rate budget: shards share the limit by their partitions", "[io_qos]")
{
    // Shard 0 has three times the partitions of shard 1, so it writes three
    // times as fast.
    eloqstore::KvOptions opts = default_opts;
    opts.num_threads = 2;
    opts.disk_rate_limit_iops = 4000;  // 1000 per second for all writes
    eloqstore::EloqStore *store = InitStore(opts);
    REQUIRE(store->SetPartitions({0, 1, 2, 4}));

    double rate[2];
    for (uint32_t shard = 0; shard < 2; ++shard)
    {
        MapVerifier verify({"shares", shard}, store, false);
        verify.SetValueSize(1000);
        // The first batch uses up what the full bucket holds.
        verify.Upsert(0, 100);
        const uint64_t before =
            store->GetIoQosStats(shard).bg_rate_.admitted_ops_;
        const auto start = std::chrono::steady_clock::now();
        verify.Upsert(100, 600);
        verify.Upsert(600, 1100);
        const std::chrono::duration<double> elapsed =
            std::chrono::steady_clock::now() - start;
        rate[shard] =
            (store->GetIoQosStats(shard).bg_rate_.admitted_ops_ - before) /
            elapsed.count();
    }
    INFO("operations per second: " << rate[0] << " and " << rate[1]);
    REQUIRE(rate[0] > 2 * rate[1]);
    REQUIRE(rate[0] < 4 * rate[1]);

    store->Stop();
    REQUIRE(!store->SetPartitions({0, 1, 2, 4}));
}

TEST_CASE("rate budget: each disk has its own limit for writes", "[io_qos]")
{
    using eloqstore::RateBudget;
    using eloqstore::RateClass;
    constexpr uint64_t kPage = 4096;
    constexpr size_t kDisks = 3;
    // For all shards, per disk: 10000 operations per second, writes 800 pages.
    const bool ops_limit = GENERATE(false, true);
    INFO("with a limit on operations " << ops_limit);
    RateBudget budget(kDisks);
    budget.SetLimits({.ops_ = ops_limit ? 10'000u : 0u,
                      .write_bytes_ = 800 * kPage,
                      .burst_ms_ = 10});
    // A quarter of all, but half of disk 0 and nearly nothing of disk 2.
    budget.SetShare({1, 4});
    budget.SetWriteShare(0, {1, 2});
    budget.SetWriteShare(2, {1, 800});
    REQUIRE(budget.Enabled());
    uint64_t now = 1'000'000;
    uint64_t written[kDisks];
    uint64_t reads = 0;
    // Writes to the disks of a mask, 64 pages at a time, and reads as much as
    // it can.
    auto run = [&](uint32_t mask, bool read)
    {
        std::fill(std::begin(written), std::end(written), 0);
        reads = 0;
        for (int ms = 0; ms < 10'000; ++ms)
        {
            now += 1000;
            budget.RefillAndWake(now);
            for (size_t disk = 0; disk < kDisks; ++disk)
            {
                while ((mask >> disk & 1) != 0 &&
                       budget.CanAdmit(RateClass::Background, disk))
                {
                    budget.Acquire(64, 64 * kPage, RateClass::Background, disk);
                    written[disk] += 64;
                }
            }
            while (read && ops_limit && budget.CanAdmit(RateClass::Foreground))
            {
                budget.Acquire(1, kPage, RateClass::Foreground);
                ++reads;
            }
        }
        INFO("pages written " << written[0] << ' ' << written[1] << ' '
                              << written[2] << ", read " << reads);
        // 400, 200 and 1 per second, give or take a write and a bucket.
        const uint64_t expected[kDisks] = {4000, 2000, 10};
        for (size_t disk = 0; disk < kDisks; ++disk)
        {
            if ((mask >> disk & 1) != 0)
            {
                REQUIRE(written[disk] + 70 >= expected[disk]);
                REQUIRE(written[disk] <= expected[disk] + 70);
            }
        }
    };
    // What one disk does not use is not given to another, in either direction.
    run(0b111, false);
    run(0b001, false);
    run(0b010, false);
    if (!ops_limit)
    {
        // Only writes are limited.
        REQUIRE(budget.CanAdmit(RateClass::Foreground));
        return;
    }
    // Reads have a quarter of the 27600 that all writes leave, and what the
    // writes of this shard could use but do not. They never slow writes down.
    run(0b111, true);
    REQUIRE(reads >= 68'900);
    REQUIRE(reads <= 69'200);
    run(0b110, true);
    REQUIRE(reads >= 72'800);
    REQUIRE(reads <= 73'200);
    run(0, true);
    REQUIRE(reads >= 74'800);
    REQUIRE(reads <= 75'300);
}

TEST_CASE("write limit: a slow disk does not hold up another one", "[io_qos]")
{
    // Partitions 0 and 2 are on the first disk, 1 is on the second.
    eloqstore::KvOptions opts = default_opts;
    opts.num_threads = 1;
    opts.store_path = {"/tmp/eloqstore_disk0", "/tmp/eloqstore_disk1"};
    opts.disk_rate_limit_iops = 0;
    opts.disk_write_limit_mbps = 2;
    opts.max_write_tasks_per_disk = GENERATE(0, 1);
    INFO("write tasks per disk " << opts.max_write_tasks_per_disk);
    eloqstore::EloqStore *store = InitStore(opts);
    REQUIRE(store->DiskOf(0) == 0);
    REQUIRE(store->DiskOf(1) == 1);
    REQUIRE(store->DiskOf(2) == 0);

    constexpr uint32_t kPartitions = 3;
    std::array<eloqstore::BatchWriteRequest, kPartitions> reqs;
    std::array<double, kPartitions> took{};
    std::atomic<uint32_t> done{0};
    const auto start = std::chrono::steady_clock::now();
    for (uint32_t p = 0; p < kPartitions; ++p)
    {
        // About 2 MB, one second.
        std::vector<eloqstore::WriteDataEntry> batch;
        for (uint64_t key = 0; key < 2000; ++key)
        {
            batch.emplace_back(test_util::Key(key),
                               std::string(1000, 'a' + p),
                               1,
                               eloqstore::WriteOp::Upsert);
        }
        reqs[p].SetArgs({"disks", p}, std::move(batch));
        REQUIRE(store->ExecAsyn(
            &reqs[p],
            0,
            [&took, &done, start, p](eloqstore::KvRequest *)
            {
                took[p] = std::chrono::duration<double>(
                              std::chrono::steady_clock::now() - start)
                              .count();
                done.fetch_add(1, std::memory_order_release);
            }));
    }
    while (done.load(std::memory_order_acquire) < kPartitions)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (const auto &req : reqs)
    {
        REQUIRE(req.Error() == eloqstore::KvError::NoError);
    }
    INFO("seconds " << took[0] << ' ' << took[1] << ' ' << took[2]);
    // The first disk gets twice as much to write.
    REQUIRE(took[1] > 0.7);
    REQUIRE(took[2] > 1.6 * took[1]);
    if (opts.max_write_tasks_per_disk == 1)
    {
        // The first write had the disk for itself.
        REQUIRE(took[0] < 0.7 * took[2]);
    }
    else
    {
        // Both shared it all the time.
        REQUIRE(took[0] > 0.7 * took[2]);
    }
    store->Stop();
    for (const std::string &path : opts.store_path)
    {
        std::filesystem::remove_all(path);
    }
}

TEST_CASE("rate budget: clients do not wait for garbage collection", "[io_qos]")
{
    // The collection reads whole value files at a rate that makes it wait all
    // the time. A client that reads less than its share must not wait at all.
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.disk_rate_limit_iops = 4000;
    opts.rate_bg_ratio = 50;
    opts.rate_limit_burst_ms = 10;
    opts.value_pages_per_file_shift = 8;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store, false);
    verify.SetAutoClean(false);
    verify.SetValueSize(2000);
    verify.Upsert(0, 2000);
    verify.WriteRnd(0, 2000, 0, 70);
    // Key pages in memory: a read then needs one page of a value file.
    const std::string key = test_util::Key(1000, kKeyLen);
    eloqstore::ReadRequest read;
    read.SetArgs(test_tbl_id, key);
    store->ExecSync(&read);
    const eloqstore::IoQosStats before = ShardStats(store);

    eloqstore::CompactRequest compact;
    compact.SetTableId(test_tbl_id);
    std::atomic<bool> done{false};
    REQUIRE(store->ExecAsyn(
        &compact, 0, [&done](eloqstore::KvRequest *) { done = true; }));
    uint64_t reads = 0;
    while (!done)
    {
        read.SetArgs(test_tbl_id, key);
        store->ExecSync(&read);
        REQUIRE(read.Error() == eloqstore::KvError::NoError);
        ++reads;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const eloqstore::IoQosStats after = ShardStats(store);
    REQUIRE(compact.Error() == eloqstore::KvError::NoError);
    REQUIRE(reads > 10);
    REQUIRE(after.rate_.blocked_count_ == before.rate_.blocked_count_);
    REQUIRE(after.bg_read_rate_.blocked_count_ >
            before.bg_read_rate_.blocked_count_ + 10);
    verify.Validate();
}

TEST_CASE("io window: a scan's value reads need more than the window",
          "[io_qos]")
{
    // One task sends the reads of many entries and then waits for all of
    // them. With a window of one command each read must wait for the one
    // before it, which the same task sent.
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.max_inflight_io = 1;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store, false);
    WriteScattered(verify, 2000, 8);
    const uint64_t blocked = ShardStats(store).io_window_blocked_;
    verify.Scan(0, 2000);
    const eloqstore::IoQosStats stats = ShardStats(store);
    REQUIRE(stats.io_window_blocked_ > blocked);
    REQUIRE(stats.io_window_inflight_ == 0);
}

TEST_CASE("io window: a failed value read releases and recovers", "[io_qos]")
{
    eloqstore::KvOptions opts = SeparatedOpts();
    opts.max_inflight_io = 2;
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify(test_tbl_id, store, false);
    WriteScattered(verify, 400, 8);

    eloqstore::ReadRequest failed_read;
    failed_read.SetArgs(test_tbl_id, test_util::Key(7, kKeyLen));
    eloqstore::FailPoint::GetInstance().ArmOnce("BaseReqRangeReadCqe");
    store->ExecSync(&failed_read);
    eloqstore::FailPoint::GetInstance().Disarm();
    REQUIRE(failed_read.Error() == eloqstore::KvError::IoFail);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);

    eloqstore::ScanRequest failed_scan;
    failed_scan.SetArgs(
        test_tbl_id, test_util::Key(0, kKeyLen), test_util::Key(400, kKeyLen));
    eloqstore::FailPoint::GetInstance().ArmOnce("BaseReqRangeReadCqe");
    store->ExecSync(&failed_scan);
    eloqstore::FailPoint::GetInstance().Disarm();
    REQUIRE(failed_scan.Error() == eloqstore::KvError::IoFail);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);

    verify.Read(7);
    verify.Scan(0, 400);
    REQUIRE(ShardStats(store).io_window_inflight_ == 0);
}

namespace
{
/**
 * @brief A shard that writes what checkpoints and compaction want written, as
 * fast as a WritePace lets it: 1000 operations per second at the full rate.
 */
struct PacedShard
{
    static constexpr uint64_t kRate = 1000;  ///< Operations per second.
    /** Time of one round; steps are not exactly a second apart, as in a store.
     */
    static constexpr uint64_t kTickUs = 10'007;
    /** What the checkpoints are given: 9 of the 10 s to the next one. */
    static constexpr uint64_t kTimeUs = 9'000'000;

    /**
     * @brief Runs a checkpoint and the time until the next one, 10 s in all.
     * @param keys Unsaved keys at the start.
     * @param ops Operations that it takes to save them.
     * @param time_us How long it may take.
     * @return Seconds until all was written; 0 if it was not.
     */
    double Checkpoint(uint64_t keys, double ops, uint64_t time_us = kTimeUs)
    {
        Begin(keys, ops, time_us);
        return Run(10);
    }

    /**
     * @brief Starts a checkpoint.
     * @param keys Unsaved keys, with those that the last one has not saved.
     * @param ops Operations that it takes to save the others.
     * @param time_us How long it may take.
     */
    void Begin(uint64_t keys, double ops, uint64_t time_us)
    {
        const uint64_t saved = planned_ == 0 ? 0 : keys_ - KeysLeft();
        pace_.Begin(++id_, keys, saved, time_us);
        keys_ = keys;
        todo_ += ops;
        planned_ = todo_;
        arriving_ = delay_us_ == 0 ? 0 : ops;
        arrive_us_ = now_us_ + delay_us_;
        highest_ = 0;
    }

    /**
     * @brief Lets time pass.
     * @param seconds How much.
     * @return Seconds until the last checkpoint was written; 0 if it was not.
     */
    double Run(double seconds)
    {
        double ended = 0;
        for (int tick = 0; tick < seconds * 100; ++tick)
        {
            now_us_ += kTickUs;
            if (pace_.Due(now_us_))
            {
                pace_.Update(now_us_, written_, written_ * 4096, kRate, 0);
            }
            highest_ = std::max(highest_, pace_.Pace());
            credit_ += pace_.Pace() * kRate * kTickUs / 1e6;
            if (now_us_ >= arrive_us_)
            {
                arriving_ = 0;
            }
            const double ready = todo_ - arriving_;
            const double now = std::min(credit_, ready + compaction_);
            const double saved = std::min(now, ready);
            todo_ -= saved;
            compaction_ -= now - saved;
            total_ += now;
            written_ = total_;
            // Unused time is lost, as in the rate budget.
            credit_ = std::min(credit_ - now, 1.0);
            if (todo_ < 1e-6 && ended == 0)
            {
                todo_ = 0;
                ended = (tick + 1) / 100.0;
                pace_.End(id_);
            }
        }
        return ended;
    }

    /**
     * @brief The keys of the last checkpoint that do not count as saved yet,
     * since their batch is not done.
     */
    uint64_t KeysLeft() const
    {
        const double left =
            batch_ == 0 ? todo_ : std::ceil(todo_ / batch_) * batch_;
        return planned_ == 0 ? 0 : keys_ * std::min(left / planned_, 1.0);
    }

    eloqstore::WritePace pace_;
    /** Operations after which the keys that they save count as saved; 0: at
     * once. */
    double batch_{0};
    /** Time from the start of a checkpoint to its first write. */
    uint64_t delay_us_{0};
    double arriving_{0};     ///< Operations of todo_ that cannot start yet.
    uint64_t arrive_us_{0};  ///< When they can.
    uint64_t id_{0};
    uint64_t now_us_{5'000'000};
    uint64_t keys_{0};      ///< Unsaved keys when the last one began.
    double planned_{0};     ///< Operations that it took to save them.
    double todo_{0};        ///< Operations left of the checkpoints.
    double compaction_{0};  ///< Operations that compaction wants to write.
    double highest_{0};  ///< The highest pace since the last checkpoint began.
    double credit_{0};
    double total_{0};
    uint64_t written_{0};
};
}  // namespace

TEST_CASE("write pace: a checkpoint takes the time it has", "[io_qos]")
{
    PacedShard shard;
    // Nobody has announced a checkpoint.
    REQUIRE(!shard.pace_.Due(1'000'000'000));
    REQUIRE(shard.pace_.Pace() == 1);
    // Nothing is known about the first one: 3000 operations in 3 s.
    REQUIRE(shard.Checkpoint(1000, 3000) < 3.1);
    for (int i = 0; i < 5; ++i)
    {
        const double took = shard.Checkpoint(1000, 3000);
        REQUIRE(took > 8.5);
        REQUIRE(took < 9.1);
        REQUIRE(shard.pace_.Pace() > 0.32);
        REQUIRE(shard.pace_.Pace() < 0.35);
        // Nor was it higher in between.
        REQUIRE(shard.highest_ < 0.35);
    }

    SECTION("more keys make it faster at once")
    {
        const double took = shard.Checkpoint(2000, 6000);
        REQUIRE(took > 8.5);
        REQUIRE(took < 9.1);
    }
    SECTION("larger values make two checkpoints late")
    {
        // A third more per key: it writes on after its time, faster, but not
        // all of it before the next one starts, which saves the rest too. The
        // estimate comes from two checkpoints, so that one is late as well.
        shard.Checkpoint(1000, 4000);
        REQUIRE(shard.todo_ < 600);
        shard.Checkpoint(1000 + shard.todo_ / 4, 4000);
        REQUIRE(shard.todo_ < 300);
        REQUIRE(shard.Checkpoint(1000 + shard.todo_ / 4, 4000) != 0);
        const double took = shard.Checkpoint(1000, 4000);
        REQUIRE(took > 8.5);
        REQUIRE(took < 9.1);
    }
    SECTION("twice the work per key does not pile up")
    {
        double most = 0;
        double took = 0;
        for (int i = 0; i < 5; ++i)
        {
            took = shard.Checkpoint(1000 + shard.todo_ / 6, 6000);
            most = std::max(most, shard.todo_);
        }
        INFO("left at most: " << most);
        REQUIRE(took != 0);
        REQUIRE(most < 6000);
        // Back to little work: evenly spread again after two checkpoints.
        shard.Checkpoint(1000, 3000);
        shard.Checkpoint(1000, 3000);
        REQUIRE(shard.Checkpoint(1000, 3000) > 8.5);
    }
    SECTION("someone waits for the checkpoint")
    {
        REQUIRE(shard.Checkpoint(1000, 3000, 0) < 3.1);
        shard.Begin(1000, 3000, PacedShard::kTimeUs);
        REQUIRE(shard.Run(2) == 0);
        shard.pace_.Hurry();
        const double left = shard.todo_ / PacedShard::kRate;
        REQUIRE(left > 2);
        REQUIRE(shard.Run(8) < left + 0.1);
        // Only that one was in a hurry.
        REQUIRE(shard.Checkpoint(1000, 3000) > 8.5);
    }
    SECTION("a checkpoint gets less time")
    {
        shard.Begin(1000, 3000, PacedShard::kTimeUs);
        REQUIRE(shard.Run(3) == 0);
        const double left = shard.todo_;
        REQUIRE(left > 1900);
        // More time, or time for another one, changes nothing.
        shard.pace_.SetTime(shard.id_, 20'000'000);
        shard.pace_.SetTime(shard.id_ - 1, 4'000'000);
        REQUIRE(shard.Run(1) == 0);
        REQUIRE(shard.highest_ < 0.35);
        // The rest within 3 s instead of 5.
        shard.pace_.SetTime(shard.id_, 7'000'000);
        const double took = shard.Run(6);
        REQUIRE(took > 2.8);
        REQUIRE(took < 3.1);
        REQUIRE(shard.highest_ > 0.5);
        REQUIRE(shard.highest_ < 0.6);
        // Only that one.
        REQUIRE(shard.Checkpoint(1000, 3000) > 8.5);
        REQUIRE(shard.highest_ < 0.35);
    }
    SECTION("no checkpoint follows")
    {
        shard.Run(10);
        REQUIRE(shard.pace_.Pace() == 1);
    }
}

TEST_CASE("write pace: long checkpoints are written evenly", "[io_qos]")
{
    // One checkpoint per minute; what a key takes varies by a tenth, so half
    // of them are not done when their time is over.
    PacedShard shard;
    auto run = [&](double ops_per_key)
    {
        shard.Begin(6000 + shard.todo_ / 3, 6000 * ops_per_key, 59'000'000);
        shard.Run(60);
    };
    run(3);
    run(3);
    for (int i = 0; i < 10; ++i)
    {
        run(i % 2 == 0 ? 2.8 : 3.1);
        INFO("checkpoint " << i << ", left " << shard.todo_);
        REQUIRE(shard.highest_ > 0.25);
        REQUIRE(shard.highest_ < 0.4);
        REQUIRE(shard.todo_ < 0.1 * 18'000);
    }
}

TEST_CASE("write pace: a checkpoint of a few keys says nothing", "[io_qos]")
{
    // Compaction goes on while hardly any key changes.
    PacedShard shard;
    shard.Checkpoint(1000, 3000);
    shard.Checkpoint(1000, 3000);
    shard.compaction_ = 5000;
    shard.Checkpoint(3, 9);
    shard.Checkpoint(3, 9);
    shard.compaction_ = 0;
    REQUIRE(shard.Checkpoint(1000, 3000) > 8.5);
    REQUIRE(shard.highest_ < 0.4);
}

TEST_CASE("write pace: compaction does not starve", "[io_qos]")
{
    PacedShard shard;
    shard.Checkpoint(1000, 1000);
    shard.Checkpoint(1000, 1000);
    REQUIRE(shard.pace_.Pace() < 0.15);
    // Compaction wants to write 300 operations per second. The checkpoints
    // still end in time, and the pace rises until compaction keeps up.
    double most = 0;
    for (int i = 0; i < 40; ++i)
    {
        shard.compaction_ += 3000;
        REQUIRE(shard.Checkpoint(1000, 1000) != 0);
        most = std::max(most, shard.compaction_);
    }
    REQUIRE(most > 0);
    REQUIRE(shard.compaction_ < 1);
    // The keys no longer change. It goes on.
    shard.compaction_ = 1e6;
    for (int i = 0; i < 40; ++i)
    {
        shard.Checkpoint(0, 0);
    }
    REQUIRE(shard.pace_.Pace() == 1);
}

TEST_CASE("write pace: checkpoints without a gap between them", "[io_qos]")
{
    // The time of each lasts until the next one starts, and its first keys
    // arrive after half a second. A key counts as saved when its batch, a tenth
    // of a checkpoint, is written, so what was written and what was saved do
    // not match while a checkpoint goes on past the start of the next.
    constexpr uint64_t kAllUs = 10'000'000;
    PacedShard shard;
    shard.batch_ = 300;
    shard.delay_us_ = 500'000;
    auto run = [&](double ops)
    { shard.Checkpoint(1000 + shard.KeysLeft(), ops, kAllUs); };
    run(3000);
    run(3000);
    run(3000);

    SECTION("all are written at about the same rate")
    {
        double lowest = 1;
        double highest = 0;
        for (int i = 0; i < 20; ++i)
        {
            run(i % 3 == 0 ? 3060 : 2970);
            INFO("checkpoint " << i << ", pace up to " << shard.highest_);
            lowest = std::min(lowest, shard.highest_);
            highest = std::max(highest, shard.highest_);
            REQUIRE(shard.todo_ < 600);
        }
        INFO("pace from " << lowest << " to " << highest);
        REQUIRE(lowest > 0.29);
        REQUIRE(highest < 0.37);
    }
    SECTION("more work per key does not pile up")
    {
        for (int i = 0; i < 40; ++i)
        {
            run(3000 + 75 * i);
            INFO("checkpoint " << i << ", left " << shard.todo_);
            REQUIRE(shard.todo_ < 1000);
        }
    }
    SECTION("the next one makes up for twice the work per key")
    {
        run(6000);
        REQUIRE(shard.todo_ > 2000);
        run(6000);
        REQUIRE(shard.todo_ == 0);
    }
    SECTION("compaction does not starve")
    {
        double most = 0;
        for (int i = 0; i < 60; ++i)
        {
            shard.compaction_ += 3000;
            run(3000);
            most = std::max(most, shard.compaction_);
        }
        REQUIRE(most > 0);
        REQUIRE(shard.compaction_ < 1);
    }
}

TEST_CASE("rate budget: reads get what the pace takes from writes", "[io_qos]")
{
    using eloqstore::RateBudget;
    using eloqstore::RateClass;
    const bool by_bytes = GENERATE(false, true);
    INFO("by bytes " << by_bytes);
    constexpr uint64_t kPage = 4096;
    RateBudget budget;
    // 2000 operations per second, 1000 of them for writes.
    budget.SetLimits(HalfForWrites(2000, by_bytes));
    uint64_t now = 1'000'000;
    // Both classes do as much as they can for 10 s; writes up to a limit.
    auto run = [&](uint64_t writes)
    {
        const uint64_t reads_before = budget.Stats().admitted_ops_;
        for (int ms = 0; ms < 10'000; ++ms)
        {
            now += 1000;
            budget.RefillAndWake(now);
            for (; writes > 0 && budget.CanAdmit(RateClass::Background);
                 --writes)
            {
                budget.Acquire(1, kPage, RateClass::Background);
            }
            while (budget.CanAdmit(RateClass::Foreground))
            {
                budget.Acquire(1, kPage, RateClass::Foreground);
            }
        }
        return std::pair(writes, budget.Stats().admitted_ops_ - reads_before);
    };
    budget.Pace().Begin(1, 100, 0, 9'000'000);
    REQUIRE(run(3600).first == 0);
    REQUIRE(budget.AppliedPace() == 1);
    budget.Pace().End(1);
    budget.Pace().Begin(2, 100, 100, 9'000'000);
    // 400 writes per second leave 1600 reads per second.
    const auto [left, reads] = run(1'000'000);
    INFO("reads " << reads << ", writes " << 1'000'000 - left);
    REQUIRE(reads + 1'000'000 - left > 19'900);
    REQUIRE(reads + 1'000'000 - left < 20'100);
    REQUIRE(reads > 15'000);
}

TEST_CASE("write pace: the store spreads a checkpoint's writes", "[io_qos]")
{
    eloqstore::KvOptions opts = default_opts;
    opts.num_threads = 2;
    opts.disk_rate_limit_iops = 16'000;  // 4000 per second for all writes
    eloqstore::EloqStore *store = InitStore(opts);
    MapVerifier verify({"paced", 0}, store, false);
    verify.SetValueSize(1000);
    auto save = [&](uint64_t id, uint64_t time_us)
    {
        store->BeginCheckpoint(id, 2000, id == 1 ? 0 : 2000, time_us);
        const auto start = std::chrono::steady_clock::now();
        verify.Upsert(0, 1000);
        verify.Upsert(1000, 2000);
        const std::chrono::duration<double> took =
            std::chrono::steady_clock::now() - start;
        store->EndCheckpoint(id);
        return took.count();
    };
    save(1, 4'000'000);  // Creates the files.
    const double full = save(2, 0);
    const double paced = save(3, 4'000'000);
    INFO("at the full rate " << full << " s, paced " << paced << " s");
    REQUIRE(store->GetIoQosStats(0).write_pace_ < 1);
    REQUIRE(paced > 2 * full);
    REQUIRE(paced < 5);
    // The other shard has nothing to write, but must not think it needs time.
    store->HurryCheckpoint();
    const double hurried = save(4, 0);
    INFO("without time to spread them " << hurried << " s");
    REQUIRE(store->GetIoQosStats(0).write_pace_ == 1);
    REQUIRE(store->GetIoQosStats(1).write_pace_ == 1);
    REQUIRE(hurried < paced);
    verify.Validate();
    store->Stop();
    // No effect, and no crash.
    store->BeginCheckpoint(5, 2000, 2000, 0);
    store->SetCheckpointTime(5, 0);
}
