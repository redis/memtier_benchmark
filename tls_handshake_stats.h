/*
 * Copyright (C) 2011-2026 Redis Labs Ltd.
 *
 * This file is part of memtier_benchmark.
 *
 * memtier_benchmark is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, version 2.
 *
 * memtier_benchmark is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with memtier_benchmark.  If not, see <http://www.gnu.org/licenses/>.
 */

#ifndef MEMTIER_TLS_HANDSHAKE_STATS_H
#define MEMTIER_TLS_HANDSHAKE_STATS_H

#include <algorithm>
#include <atomic>
#include <chrono>
#include <mutex>
#include "latency_histogram.h"

struct tls_handshake_interval
{
    int64_t elapsed_second = -1;
    int64_t max_us = -1, repeat_max_us = -1;
    unsigned long long full = 0, resumed = 0, failed = 0, repeat_attempts = 0;
    hdr_histogram *latency = NULL, *repeat_latency = NULL;

    tls_handshake_interval() = default;
    tls_handshake_interval(const tls_handshake_interval &) = delete;
    tls_handshake_interval &operator=(const tls_handshake_interval &) = delete;
    ~tls_handshake_interval()
    {
        if (latency) hdr_close(latency);
        if (repeat_latency) hdr_close(repeat_latency);
    }

    void reset(int64_t second)
    {
        elapsed_second = second;
        max_us = repeat_max_us = -1;
        full = resumed = failed = repeat_attempts = 0;
        if (latency) hdr_reset(latency);
        if (repeat_latency) hdr_reset(repeat_latency);
    }

    // Allocate on the first successful handshake in this slot, never for idle seconds.
    static bool ensure_histogram(hdr_histogram *&h) { return h || hdr_init(1, 3600000000LL, 2, &h) == 0; }

    bool record(int64_t duration_us, bool repeat)
    {
        max_us = std::max(max_us, duration_us);
        if (repeat) repeat_max_us = std::max(repeat_max_us, duration_us);
        if (!ensure_histogram(latency)) return false;
        memtier_record_latency(latency, duration_us);
        if (!repeat) return true;
        if (!ensure_histogram(repeat_latency)) return false;
        return memtier_record_latency(repeat_latency, duration_us);
    }

    static bool copy_histogram(hdr_histogram *&target, const hdr_histogram *source)
    {
        if (!source || hdr_total_count(source) == 0) return true;
        if (!ensure_histogram(target)) return false;
        return hdr_add(target, source) == 0;
    }
};

struct tls_handshake_stats
{
    enum
    {
        window_seconds = 60
    };
    hdr_histogram *latency = NULL;
    std::atomic<unsigned long long> started{0}, full{0}, resumed{0}, failed{0};
    tls_handshake_interval intervals[window_seconds];
    int64_t latest_second = -1, max_us = -1;
    bool interval_histogram_error = false;
    unsigned long long repeat_attempts = 0, successful_repeats = 0;

    bool init()
    {
        origin = std::chrono::steady_clock::now();
        return hdr_init(1, 3600000000LL, 3, &latency) == 0;
    }
    ~tls_handshake_stats()
    {
        if (latency) hdr_close(latency);
    }

    void record_outcome(bool success, bool reused, bool repeat, int64_t duration_us)
    {
        if (success) {
            memtier_record_latency_atomic(latency, duration_us);
            ++(reused ? resumed : full);
        } else {
            ++failed;
        }
        // Take the bucket timestamp under the lock: once a completed second is
        // sampled by live output, no delayed writer can add another outcome to it.
        std::lock_guard<std::mutex> guard(interval_lock);
        latest_second = elapsed_seconds();
        auto &slot = intervals[latest_second % window_seconds];
        if (slot.elapsed_second != latest_second) slot.reset(latest_second);
        slot.repeat_attempts += repeat;
        repeat_attempts += repeat;
        successful_repeats += repeat && success;
        if (success) {
            max_us = std::max(max_us, duration_us);
            ++(reused ? slot.resumed : slot.full);
            if (!slot.record(duration_us, repeat)) interval_histogram_error = true;
        } else {
            ++slot.failed;
        }
    }

    // The reporter owns its copy. Holding the writer lock during formatting or
    // output would delay benchmark workers.
    void previous_second(tls_handshake_interval &snapshot)
    {
        std::lock_guard<std::mutex> guard(interval_lock);
        const int64_t second = elapsed_seconds() - 1;
        snapshot.reset(second);
        if (second < 0) return;
        const auto &slot = intervals[second % window_seconds];
        if (slot.elapsed_second != second) return;
        if (!snapshot.copy_histogram(snapshot.latency, slot.latency) ||
            !snapshot.copy_histogram(snapshot.repeat_latency, slot.repeat_latency))
            interval_histogram_error = true;
        snapshot.max_us = slot.max_us;
        snapshot.repeat_max_us = slot.repeat_max_us;
        snapshot.full = slot.full;
        snapshot.resumed = slot.resumed;
        snapshot.failed = slot.failed;
        snapshot.repeat_attempts = slot.repeat_attempts;
    }

private:
    std::mutex interval_lock;
    std::chrono::steady_clock::time_point origin;
    int64_t elapsed_seconds() const
    {
        return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - origin).count();
    }
};

#endif
