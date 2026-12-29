#include "write_pace.h"

#include <algorithm>
#include <cmath>

namespace eloqstore
{
void WritePace::Begin(uint64_t id,
                      uint64_t unsaved_keys,
                      uint64_t saved_keys,
                      uint64_t time_us)
{
    std::lock_guard<std::mutex> lk(mux_);
    next_ = {id, unsaved_keys, next_.saved_keys_ + saved_keys, time_us};
    hurry_ = false;
    announced_.fetch_add(1, std::memory_order_release);
}

void WritePace::SetTime(uint64_t id, uint64_t time_us)
{
    std::lock_guard<std::mutex> lk(mux_);
    if (id == next_.id_ && time_us < next_.time_us_)
    {
        next_.time_us_ = time_us;
        announced_.fetch_add(1, std::memory_order_release);
    }
}

void WritePace::End(uint64_t id)
{
    uint64_t before = ended_.load(std::memory_order_relaxed);
    while (before < id &&
           !ended_.compare_exchange_weak(before, id, std::memory_order_relaxed))
    {
    }
}

void WritePace::Hurry()
{
    std::lock_guard<std::mutex> lk(mux_);
    hurry_ = true;
    announced_.fetch_add(1, std::memory_order_release);
}

void WritePace::Update(uint64_t now_us,
                       uint64_t written_ops,
                       uint64_t written_bytes,
                       uint64_t ops_rate,
                       uint64_t bytes_rate)
{
    auto time_at = [](uint64_t amount, uint64_t rate)
    { return rate == 0 ? 0 : 1e6 * amount / rate; };
    const double work =
        std::max(time_at(written_ops - last_ops_, ops_rate),
                 time_at(written_bytes - last_bytes_, bytes_rate));
    const uint64_t elapsed = now_us - last_us_;
    last_ops_ = written_ops;
    last_bytes_ = written_bytes;
    last_us_ = now_us;
    done_us_ += work;
    // A checkpoint can start right after a step; so short a time says little.
    if (elapsed >= kStepUs / 2)
    {
        busy_ = work >= kBusyPart * pace_ * elapsed;
    }

    if (announced_.load(std::memory_order_acquire) != seen_)
    {
        TakeAnnounced(now_us);
    }
    else
    {
        Correct(now_us);
    }
    next_step_us_ = now_us + kStepUs;
}

void WritePace::TakeAnnounced(uint64_t now_us)
{
    Checkpoint next;
    bool hurry;
    {
        std::lock_guard<std::mutex> lk(mux_);
        next = next_;
        next_.saved_keys_ = 0;
        hurry = hurry_;
        seen_ = announced_.load(std::memory_order_relaxed);
    }
    if (next.id_ != current_.id_)
    {
        const bool ended =
            ended_.load(std::memory_order_relaxed) >= current_.id_;
        const uint64_t left =
            ended ? 0
                  : current_.unsaved_keys_ -
                        std::min(current_.unsaved_keys_, next.saved_keys_);
        const bool late = left > current_.unsaved_keys_ * kLatePart;
        Learn(next.saved_keys_, late);
        double keys = next.unsaved_keys_;
        if (!late)
        {
            // The last batches of the checkpoint before are being written. All
            // their keys still count as unsaved, but on average half of the
            // work is done.
            keys -= std::min(left, next.unsaved_keys_) / 2.0;
        }
        current_ = next;
        Start(now_us, keys, busy_ && ended);
    }
    else
    {
        current_.time_us_ = next.time_us_;
        Correct(now_us);
    }
    if (hurry)
    {
        current_.time_us_ = 0;
        pace_ = 1;
    }
}

void WritePace::Learn(uint64_t saved_keys, bool late)
{
    if (saved_keys == 0 || saved_keys < learned_keys_ * kLearnPart)
    {
        // What was written was compaction for the most part. But the estimate
        // gets old too.
        learned_keys_ /= 2;
        return;
    }
    learned_keys_ = saved_keys;
    us_per_key_ = (done_us_ + before_us_) / (saved_keys + before_keys_);
    if (late)
    {
        us_per_key_ = std::max(us_per_key_, done_us_ / saved_keys);
    }
    before_us_ = done_us_;
    before_keys_ = saved_keys;
}

void WritePace::Start(uint64_t now_us, double keys, bool backlog)
{
    start_us_ = now_us;
    done_us_ = 0;
    if (current_.time_us_ == 0 || us_per_key_ == 0)
    {
        pace_ = 1;
        return;
    }
    expected_us_ = us_per_key_ * keys;
    const double times = std::clamp(current_.time_us_ / 10e6, 1.0, 3.0);
    const double least =
        backlog ? pace_ * std::pow(kBusyFactor, times) : kMinPace;
    pace_ = std::clamp(
        std::max(expected_us_ / current_.time_us_, least), kMinPace, 1.0);
}

void WritePace::Correct(uint64_t now_us)
{
    if (pace_ == 1)
    {
        return;
    }
    const uint64_t elapsed = now_us - start_us_;
    if (elapsed > 2 * current_.time_us_)
    {
        // The next checkpoint is overdue; this pace was not meant for longer.
        pace_ = 1;
        return;
    }
    if (ended_.load(std::memory_order_relaxed) >= current_.id_)
    {
        return;
    }
    if (done_us_ < expected_us_ && elapsed < current_.time_us_)
    {
        // In the last step the rest may take a whole one.
        const uint64_t left = std::max(current_.time_us_ - elapsed, kStepUs);
        pace_ = std::clamp((expected_us_ - done_us_) / left, pace_, 1.0);
    }
    else if (busy_)
    {
        const double tenths = 10.0 * kStepUs / current_.time_us_;
        pace_ =
            std::min(pace_ * std::pow(kLateFactor, std::min(tenths, 1.0)), 1.0);
    }
}
}  // namespace eloqstore
