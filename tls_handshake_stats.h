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

#include <atomic>
#include "latency_histogram.h"

// The histogram is allocated only for TLS connections. Read after the workers join.
struct tls_handshake_stats
{
    hdr_histogram *latency = NULL;
    std::atomic<unsigned long long> started{0}, full{0}, resumed{0}, failed{0};

    bool init() { return hdr_init(1, 3600000000LL, 3, &latency) == 0; }
    ~tls_handshake_stats()
    {
        if (latency) hdr_close(latency);
    }
};

#endif
