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
 * the number of unsaved keys times what the shard wrote per unsaved key in the
 * checkpoint before. All its writes count, those of compaction too.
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
     * @param time_us How long the checkpoint may take; 0 for as fast as
     * possible.
     */
    void Begin(uint64_t id, uint64_t unsaved_keys, uint64_t time_us);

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
     * first one, and after Hurry().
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
    /** Factor per step for a checkpoint that writes more than expected. */
    static constexpr double kLateFactor = 1.5;
    /**
     * Factor per checkpoint while the shard always has something to write:
     * its compaction has fallen behind.
     */
    static constexpr double kBusyFactor = 1.1;
    /** The shard uses its pace fully if it uses at least this part of it. */
    static constexpr double kBusyPart = 0.9;

private:
    /**
     * @brief Takes what has been announced since the last call.
     * @param now_us The time.
     */
    void TakeAnnounced(uint64_t now_us);

    /**
     * @brief Learns from the checkpoint before and sets the pace for the one
     * that starts.
     * @param now_us The time.
     */
    void Start(uint64_t now_us);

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
        uint64_t time_us_{0};
    };

    std::mutex mux_;  ///< Guards next_ and hurry_.
    Checkpoint next_;
    bool hurry_{false};
    /** Counts the calls of Begin() and Hurry(). */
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
     * Work per unsaved key in the last checkpoint, in microseconds at the full
     * rate; 0 if unknown.
     */
    double us_per_key_{0};
    /** Whether the shard used its pace fully in the last step. */
    bool busy_{false};
    double pace_{1};
};
}  // namespace eloqstore
