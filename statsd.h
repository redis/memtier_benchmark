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

#ifndef _STATSD_H
#define _STATSD_H

#include "platform_compat.h"
#include <event2/util.h>

/**
 * Simple StatsD client for sending metrics over UDP.
 *
 * StatsD protocol format:
 *   <metric_name>:<value>|<type>[|@<sample_rate>]
 *
 * Types:
 *   g = gauge (instantaneous value)
 *   c = counter (increment/decrement)
 *   ms = timing (milliseconds)
 *   h = histogram
 *   s = set
 */
class statsd_client
{
private:
    evutil_socket_t m_socket;
    struct sockaddr_in m_server_addr;
    // "<prefix>.<run_label>." with the prefix up to 255 chars (init()'s
    // sanitized_prefix[256]) and the label up to 127 (m_run_label), plus the NUL.
    char m_prefix[256 + 128 + 1];
    char m_run_label[128];
    char m_graphite_host[256];
    unsigned short m_graphite_port;
    bool m_enabled;
    bool m_initialized;

    // Internal method to send a formatted metric
    void send_metric(const char *name, const char *value, const char *type);

public:
    statsd_client();
    ~statsd_client();

    /**
     * Initialize the StatsD client.
     * @param host StatsD server hostname or IP
     * @param port StatsD server port (default 8125)
     * @param prefix Prefix for all metric names (e.g., "memtier")
     * @param run_label Label for this benchmark run (e.g., "asm_scaling")
     * @return true if initialization successful, false otherwise
     */
    bool init(const char *host, unsigned short port, const char *prefix, const char *run_label);

    /**
     * Set the Graphite HTTP port for event annotations.
     * Default is 8080, matching the host-side port in docker-compose.statsd.yml.
     * Use 80 if running memtier_benchmark inside the same Docker network.
     * @param port Graphite web UI port
     */
    void set_graphite_port(unsigned short port) { m_graphite_port = port; }

    /**
     * Close the UDP socket and cleanup.
     */
    void close();

    /**
     * Check if the client is enabled and ready to send metrics.
     */
    bool is_enabled() const { return m_enabled && m_initialized; }

    /**
     * Send a gauge metric (instantaneous value).
     * @param name Metric name (will be prefixed)
     * @param value Current value
     */
    void gauge(const char *name, double value);

    /**
     * Send a gauge metric with long long value.
     */
    void gauge(const char *name, long long value);

    /**
     * Send a timing metric (in milliseconds).
     * @param name Metric name (will be prefixed)
     * @param value_ms Time in milliseconds
     */
    void timing(const char *name, double value_ms);

    /**
     * Send an event/annotation to Graphite.
     * This sends an HTTP POST to Graphite's events API.
     * @param what Short description of the event
     * @param data Additional event data (optional)
     * @param tags Comma-separated tags (optional)
     */
    void event(const char *what, const char *data = NULL, const char *tags = NULL);
};

#endif // _STATSD_H
