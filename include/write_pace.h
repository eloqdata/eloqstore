#pragma once

#include <atomic>
#include <cstdint>
#include <mutex>

namespace eloqstore
{
/**
 * @brief Spreads the writes of a checkpoint over the time until the next one.
 *
 * The rate budget caps the writes, but a checkpoint that needs less than the
 * cap writes at the cap until it is done, and then nothing is written until
 * the next one starts. On disks that hold back reads while much is written,
 * such bursts cost more read latency than the same bytes spread out.
 *
 * So each shard writes at a pace: a part of its write rate, from the work that
 * the checkpoint is expected to cause and the time it may take. The work is
 * the number of unsaved keys times what the shard wrote per key saved in the
 * last two checkpoints. All its writes count, those of compaction too.
 *
 * Two, because a checkpoint may still be writing when the next one starts. What
 * it has written of its last batches counts before their keys do, so a key
 * looks expensive in that checkpoint and cheap in the next. Estimates from one
 * would alternate between too fast and too slow.
 *
 * Every doubt is resolved towards the full rate, since unsaved keys pile up in
 * memory otherwise: the pace only rises during a checkpoint, and it is the
 * full rate if no estimate exists or if someone waits for the checkpoint. It
 * is also the full rate as long as no one announces checkpoints.
 *
 * Work is counted as the time that it takes at the full rate, so that it does
 * not matter whether operations or bytes limit the shard.
 */
class WritePace
{
public:
    /**
     * @brief Announces that a checkpoint starts. Can be called from any
     * thread.
     * @param id Number of the checkpoint, larger than that of any before.
     * @param unsaved_keys Keys, of all shards together, that are not in the
     * store yet.
     * @param saved_keys Keys, of all shards together, that were saved since the
     * last call.
     * @param time_us How long the checkpoint may take; 0 for as fast as
     * possible.
     */
    void Begin(uint64_t id,
               uint64_t unsaved_keys,
               uint64_t saved_keys,
               uint64_t time_us);

    /**
     * @brief Gives a checkpoint less time. Can be called from any thread.
     * @param id Number of the checkpoint; without effect if it is not the last
     * one.
     * @param time_us How long it may take, counted from its start.
     */
    void SetTime(uint64_t id, uint64_t time_us);

    /**
     * @brief Announces that all checkpoints up to @p id have ended. Can be
     * called from any thread.
     * @param id Number of a checkpoint.
     */
    void End(uint64_t id);

    /**
     * @brief Lets the shard write at the full rate until the next checkpoint
     * starts. Can be called from any thread.
     */
    void Hurry();

    /**
     * @brief Whether Update() has something to do.
     * @param now_us The time.
     * @return True at the start of a checkpoint, once per kStepUs after the
     * first one, and after SetTime() and Hurry().
     */
    bool Due(uint64_t now_us) const
    {
        return now_us >= next_step_us_ ||
               announced_.load(std::memory_order_acquire) != seen_;
    }

    /**
     * @brief Sets the pace anew. Only for the shard's thread.
     * @param now_us The time.
     * @param written_ops Operations written since the start of the store.
     * @param written_bytes Bytes written since the start of the store.
     * @param ops_rate The full rate in operations per second; 0 for no limit.
     * @param bytes_rate The full rate in bytes per second; 0 for no limit.
     */
    void Update(uint64_t now_us,
                uint64_t written_ops,
                uint64_t written_bytes,
                uint64_t ops_rate,
                uint64_t bytes_rate);

    /**
     * @brief The part of the full rate that the shard may use.
     * @return More than 0, at most 1.
     */
    double Pace() const
    {
        return pace_;
    }

    /** Time between two corrections of the pace, in microseconds. */
    static constexpr uint64_t kStepUs = 1'000'000;
    /**
     * The lowest pace. Compaction goes on with it after the last keys were
     * saved.
     */
    static constexpr double kMinPace = 0.1;
    /**
     * Factor per tenth of the checkpoint's time, but at least per step, for a
     * checkpoint that writes more than expected.
     */
    static constexpr double kLateFactor = 1.5;
    /**
     * Factor per checkpoint while the shard always has something to write
     * although the checkpoint has ended: its compaction has fallen behind.
     * Applies once per 10 s of the checkpoint, at most three times.
     */
    static constexpr double kBusyFactor = 1.1;
    /**
     * What a key took is learned from a checkpoint that saved at least this
     * part of the keys that the last estimate comes from.
     */
    static constexpr double kLearnPart = 0.1;
    /**
     * A checkpoint is late if more than this part of its keys is unsaved when
     * the next one starts. Less can be the batches that are being written.
     */
    static constexpr double kLatePart = 1.0 / 3;
    /** The shard uses its pace fully if it uses at least this part of it. */
    static constexpr double kBusyPart = 0.9;

private:
    /**
     * @brief Takes what has been announced since the last call.
     * @param now_us The time.
     */
    void TakeAnnounced(uint64_t now_us);

    /**
     * @brief Learns from the checkpoint that was the last one until now, and
     * the one before, what a key takes.
     * @param saved_keys The keys that were saved in its time.
     * @param late Whether it is far from done. Then it counts alone if a key
     * took more than before.
     */
    void Learn(uint64_t saved_keys, bool late);

    /**
     * @brief Sets the pace for the checkpoint that starts.
     * @param now_us The time.
     * @param keys The keys that it has to write.
     * @param backlog Whether compaction has fallen behind.
     */
    void Start(uint64_t now_us, double keys, bool backlog);

    /**
     * @brief Raises the pace if the running checkpoint would take too long.
     * @param now_us The time.
     */
    void Correct(uint64_t now_us);

    /** What Begin() was called with. */
    struct Checkpoint
    {
        uint64_t id_{0};
        uint64_t unsaved_keys_{0};
        uint64_t saved_keys_{0};  ///< Since Update() took the one before.
        uint64_t time_us_{0};
    };

    std::mutex mux_;  ///< Guards next_ and hurry_.
    Checkpoint next_;
    bool hurry_{false};
    /** Counts the calls of Begin(), SetTime() and Hurry(). */
    std::atomic<uint64_t> announced_{0};
    /** The largest number End() was called with. */
    std::atomic<uint64_t> ended_{0};

    // The rest belongs to the shard's thread.

    uint64_t seen_{0};                   ///< announced_ at the last Update().
    uint64_t next_step_us_{UINT64_MAX};  ///< Time of the next correction.
    uint64_t last_us_{0};                ///< Time of the last Update().
    uint64_t last_ops_{0};               ///< Its written_ops.
    uint64_t last_bytes_{0};             ///< Its written_bytes.

    Checkpoint current_;
    uint64_t start_us_{0};  ///< When current_ started.
    /** Expected work of current_, in microseconds at the full rate. */
    double expected_us_{0};
    /** Work since current_ started, in microseconds at the full rate. */
    double done_us_{0};
    /**
     * Work per saved key, in microseconds at the full rate; 0 if unknown.
     */
    double us_per_key_{0};
    /**
     * The saved keys that us_per_key_ comes from, halved for every checkpoint
     * since then that saved too few to learn from.
     */
    double learned_keys_{0};
    /** done_us_ of the last checkpoint that us_per_key_ comes from. */
    double before_us_{0};
    uint64_t before_keys_{0};  ///< The keys that were saved in its time.
    /** Whether the shard used its pace fully in the last step. */
    bool busy_{false};
    double pace_{1};
};
}  // namespace eloqstore
