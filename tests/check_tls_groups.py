"""Integration check for an OpenSSL 3.5+ client and TLS-enabled Redis server."""

import base64
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from compare_tls_groups import GROUPS, SUITE, make_certificate, redis_cli, server, topology


BINARY = Path(sys.argv[1] if len(sys.argv) > 1 else "./memtier_benchmark").resolve()


def run(directory, port, group, *extra, success=True, json_output=True, env=None):
    output = directory / "result.json"
    output.unlink(missing_ok=True)
    args = [str(BINARY), "-s", "127.0.0.1", "-p", str(port), "-c", "1", "-t", "1",
            "-n", "12", "--tls", "--cacert", "cert.pem", "--tls-protocols", "TLSv1.3",
            "--connection-timeout", "3"]
    if json_output:
        args += ["--json-out-file", str(output)]
    if group is not None:
        args += ["--tls-groups", group]
    result = subprocess.run(args + list(extra), cwd=directory, capture_output=True,
                            text=True, timeout=15, env=env)
    assert (result.returncode == 0) == success, result.stderr
    return json.loads(output.read_text()) if output.exists() else {}, result.stderr


DEFAULT_TAILS = {"p50": 2, "p99": 100, "p99.9": 1000}


def check_tails(row, tails):
    maximum = row["max_us"]
    if row["observations"]:
        assert type(maximum) is int and maximum >= 0, row
    else:
        assert maximum is None, row
    values = row["percentiles_us"]
    assert list(values) == list(tails), row
    for label, minimum in tails.items():
        value = values[label]
        if row["observations"] >= minimum:
            assert isinstance(value, int) and value > 0, row
        else:
            assert value is None, row
    for label in DEFAULT_TAILS:
        key = label.replace(".", "_") + "_us"
        if label in tails:
            assert row[key] == values[label], row
        else:
            assert key not in row, row


def check_intervals(stats, repeats, tails=DEFAULT_TAILS):
    assert stats["observations"] == stats["full"] + stats["resumed"], stats
    check_tails(stats, tails)
    intervals = stats["intervals"]
    assert intervals["window_seconds"] == 60 and intervals["omitted_outcomes"] == 0, intervals
    rows = intervals["seconds"]
    times = [r["elapsed_second"] for r in rows]
    assert times == sorted(set(times)) and all(t >= 0 for t in times), rows
    for row in rows:
        assert row["observations"] == row["full"] + row["resumed"], row
        assert row["observations"] + row["failed"] > 0, row
        check_tails(row, tails)
        reconnect = row["reconnect_latency"]
        assert reconnect["observations"] <= min(row["repeat_attempts"], row["observations"]), row
        check_tails(reconnect, tails)
        if reconnect["observations"]:
            assert reconnect["max_us"] <= row["max_us"], row
        if reconnect["observations"] == row["observations"]:
            assert reconnect["max_us"] == row["max_us"], row
    maxima = [row["max_us"] for row in rows if row["observations"]]
    assert stats["max_us"] == max(maxima, default=None), stats
    for field in ("observations", "full", "resumed", "failed"):
        assert sum(r[field] for r in rows) == stats[field], (field, stats)
    assert sum(r["repeat_attempts"] for r in rows) == stats["repeat_attempts"] == repeats, rows
    # The controlled repeats in these tests succeed. A seed mismatch or a TCP
    # refusal has no repeat handshake.
    assert sum(r["reconnect_latency"]["observations"] for r in rows) == stats["successful_repeats"] == repeats, rows
    return times


def check_recovery(directory, ports):
    # In a cluster drop an active connection on a discovered primary, leaving
    # the seed up to refresh the slot map and reconnect that primary.
    cluster = len(ports) > 1
    target_port = ports[-1]
    output = directory / "recovery.json"
    args = [str(BINARY), "-s", "127.0.0.1", "-p", str(ports[0]), "--tls", "--cacert", "cert.pem",
            "--tls-groups", GROUPS[0], "--tls-protocols", "TLSv1.3", "-c", "1", "-t", "1",
            "-n", "30", "--rate-limiting=5", "--reconnect-on-error",
            "--retry-on-error", "--realtime-latencies", "--print-percentiles=0,99.99,100",
            "--json-out-file", str(output)]
    args += ["--cluster-mode", "--ratio=0:1", "--key-pattern=S:S"] if cluster else ["--command=PING"]

    def workload_calls():
        prefix = "cmdstat_get:calls=" if cluster else "cmdstat_ping:calls="
        info = redis_cli(directory, "-p", str(target_port), "INFO", "commandstats")
        for line in info.splitlines():
            if line.startswith(prefix):
                return int(line.split("=", 1)[1].split(",", 1)[0])
        return 0

    baseline = workload_calls()
    with subprocess.Popen(args, cwd=directory, stdout=subprocess.DEVNULL,
                          stderr=subprocess.PIPE, text=True) as process:
        try:
            deadline = time.monotonic() + 8
            while workload_calls() == baseline:
                if process.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"TLS client did not start its workload on port {target_port}")
                time.sleep(.05)
            if not cluster:
                # Exercise a whole empty second between the initial and replacement handshakes.
                time.sleep(2.1)
            killed = redis_cli(directory, "-p", str(target_port), "CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes")
            assert killed.strip() == "1", killed
            _, stderr = process.communicate(timeout=20)
            assert process.returncode == 0, stderr
        finally:
            if process.poll() is None:
                process.kill()
    data = json.loads(output.read_text())
    assert data["ALL STATS"]["Totals"]["Count"] == 30, data["ALL STATS"]["Totals"]
    stats = data["TLS"]["handshakes"]
    assert (stats["full"], stats["resumed"], stats["failed"], stats["unfinished"]) == (len(ports) + 1, 0, 0, 0), stats
    times = check_intervals(stats, 1, {"p0": 1, "p99.99": 10000, "p100": 1})
    if cluster:
        return
    assert len(times) == 2 and times[1] - times[0] >= 2, times
    first, replacement = stats["intervals"]["seconds"]
    assert first["reconnect_latency"]["observations"] == 0
    assert replacement["reconnect_latency"]["percentiles_us"] == replacement["percentiles_us"]
    for label in ("TLS handshake (us)", "TLS reconnect (us)"):
        frames = {}
        for line in stderr.splitlines():
            match = re.search(re.escape(label) + r" \[s=(\d+)\] n=(\d+)\s+(.*)", line)
            if match:
                second, count, entries = match.groups()
                frames.setdefault((int(second), int(count)), []).append(entries)
        assert frames, stderr
        by_second = {row["elapsed_second"]: row for row in stats["intervals"]["seconds"]}
        for (second, count), chunks in frames.items():
            row = by_second.get(second)
            if row is not None and label == "TLS reconnect (us)":
                row = row["reconnect_latency"]
            assert count == (row["observations"] if row else 0), (second, count, row)
            maximum = row["max_us"] if count else "N/A"
            entries = " ".join(chunks).split()
            assert ("max", str(maximum)) in zip(entries, entries[1:]), chunks
            assert "p99.99 N/A" in " ".join(chunks), chunks


def check(directory):
    policy = directory / "suite-b.cnf"
    policy.write_text("openssl_conf=init\n[init]\nssl_conf=configs\n[configs]\n"
                      "system_default=policy\n[policy]\nCipherString=SUITEB128\n")
    _, error = run(directory, 1, GROUPS[1], success=False, env={**os.environ, "OPENSSL_CONF": str(policy)})
    assert "Suite B policy overrides --tls-groups" in error, error
    make_certificate(directory)
    for group, other in (GROUPS, GROUPS[::-1]):
        with server(directory, group) as port:
            run(directory, port, group, "--out-file", "summary.txt", json_output=False)
            summary = (directory / "summary.txt").read_text()
            assert "TLS handshakes: 1 full, 0 resumed, 0 failed, 0 unfinished" in summary, summary
            assert "TLS handshake latency (us): p50 " in summary, summary
            assert "(1 observation)" in summary, summary
            assert f"group {group}".upper() in summary.upper(), summary
            if group == GROUPS[0]:
                source = Path(__file__).resolve().with_name("data-import-2-keys.txt")
                for mode, count in (("--data-verify", 2), ("--verify-only", 1)):
                    data, _ = run(directory, port, None, "--data-import", str(source),
                                  "--ratio=1:0", "--key-pattern=P:P", "-n", "2", mode)
                    assert data["TLS"]["handshakes"]["full"] == count, data["TLS"]
                    assert data["TLS"]["openssl_runtime_version"], data["TLS"]
                    check_intervals(data["TLS"]["handshakes"], 0)
                check_recovery(directory, [port])
                # Four observations resolve p75 exactly; p90 and deeper tails
                # remain unresolved. Custom lists must not reintroduce defaults.
                data, _ = run(directory, port, group, "--reconnect-interval=3",
                              "--print-percentiles=0,75,90,99.99,100")
                stats = data["TLS"]["handshakes"]
                assert stats["observations"] == 4, stats
                check_intervals(stats, 3, {"p0": 1, "p75": 4, "p90": 10, "p99.99": 10000, "p100": 1})
                data, _ = run(directory, port, group, "-n", "100", "--reconnect-interval=1")
                stats = data["TLS"]["handshakes"]
                assert stats["observations"] == 100
                check_intervals(stats, 99)
                # Only the first handshake is initial. A second boundary can
                # fall anywhere between it and the subsequent 99 reconnects.
                for i, row in enumerate(stats["intervals"]["seconds"]):
                    expected = row["observations"] - (1 if i == 0 else 0)
                    assert row["reconnect_latency"]["observations"] == expected, row
            for interval, count in [(0, 1), (3, 4)]:
                options = ["--reconnect-interval", str(interval)] if interval else []
                data, _ = run(directory, port, group, "--out-file", "summary.txt", *options)
                tls = data["TLS"]
                stats = tls["handshakes"]
                assert data["configuration"]["tls_groups"] == group
                assert (tls["negotiated_version"], tls["negotiated_cipher"]) == ("TLSv1.3", SUITE)
                assert tls["negotiated_group"].upper() == group.upper(), tls
                assert (stats["full"], stats["resumed"], stats["failed"], stats["unfinished"]) == (count, 0, 0, 0), stats
                assert base64.b64decode(stats["latency_us_hdr"], validate=True)
                check_intervals(stats, count - 1)
                samples = "1 observation" if count == 1 else f"{count} observations"
                rendered = ", ".join(f"{label} {value if value is not None else 'N/A'}"
                                     for label, value in stats["percentiles_us"].items())
                line = f"TLS handshake latency (us): {rendered}, max {stats['max_us']} ({samples})"
                assert line in (directory / "summary.txt").read_text().splitlines()
            data, _ = run(directory, port, other, "--out-file", "summary.txt", success=False)
            stats = data["TLS"]["handshakes"]
            assert stats["failed"] == 1 and stats["full"] == stats["resumed"] == 0, stats
            check_intervals(stats, 0)
            assert "TLS handshake latency (us): p50 N/A, p99 N/A, p99.9 N/A, max N/A (0 observations)" in (directory / "summary.txt").read_text().splitlines()
            data, _ = run(directory, port, f"{other}:{group}")
            assert data["TLS"]["negotiated_group"].upper() == group.upper()
            for invalid in ("X25519:no_such_group", "?X25519", "default", "DEFAULT_SUITE_B", "X25519:Default_Suite_B", "-X25519", "X25519:"):
                _, error = run(directory, port, invalid, success=False)
                assert "invalid or unsupported --tls-groups" in error, error
        data, _ = run(directory, port, group, success=False)
        stats = data["TLS"]["handshakes"]
        assert stats["full"] == stats["resumed"] == stats["failed"] == stats["unfinished"] == 0, stats
        check_intervals(stats, 0)

    with topology(directory, GROUPS[0], 3) as ports:
        check_recovery(directory, ports)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
