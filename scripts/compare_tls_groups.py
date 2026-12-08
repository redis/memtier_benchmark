#!/usr/bin/env python3
"""Compare TLS 1.3 handshakes with standalone PING or Redis Cluster GET workloads."""

import argparse
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time


GROUPS = ("X25519", "X25519MLKEM768")
SUITE = "TLS_AES_128_GCM_SHA256"
CLIENTS = 4


def make_certificate(directory):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", "key.pem", "-out", "cert.pem"], cwd=directory, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)


@contextmanager
def server(directory, group, cluster=False):
    state = Path(tempfile.mkdtemp(dir=directory))
    with socket.socket() as sock, socket.socket() as bus:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        if cluster:
            bus.bind(("127.0.0.1", 0))
            bus_port = str(bus.getsockname()[1])
    # Process-local policy also works with Redis versions predating tls-groups.
    policy = state / "openssl.cnf"
    policy.write_text("openssl_conf=init\n[init]\nssl_conf=configs\n[configs]\n"
                      f"system_default=policy\n[policy]\nGroups={group}\n")
    args = ["redis-server", "--bind", "127.0.0.1", "--port", "0", "--tls-port", str(port),
            "--tls-key-file", str(directory / "key.pem"), "--tls-cert-file", str(directory / "cert.pem"),
            "--tls-ca-cert-file", str(directory / "cert.pem"), "--tls-auth-clients", "no", "--tls-protocols", "TLSv1.3",
            "--tls-ciphersuites", SUITE, "--save", ""]
    if cluster:
        args.extend(["--cluster-enabled", "yes", "--tls-cluster", "yes", "--cluster-port", bus_port,
                     "--cluster-announce-ip", "127.0.0.1", "--cluster-announce-tls-port", str(port),
                     "--cluster-announce-bus-port", bus_port])
    logfile = state / "redis.log"
    with logfile.open("w") as log, subprocess.Popen(
            args, cwd=state, env={**os.environ, "OPENSSL_CONF": str(policy)},
            stdout=log, stderr=subprocess.STDOUT) as process:
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError(f"Redis failed to start for {group}:\n{logfile.read_text()[-2000:]}")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=.2):
                        break
                except OSError:
                    time.sleep(.05)
            else:
                raise RuntimeError(f"Timed out waiting for Redis on port {port}")
            yield port
        finally:
            process.terminate()


def redis_cli(directory, *args):
    return subprocess.run(["redis-cli", "--tls", "--cacert", str(directory / "cert.pem"), "--raw", "-e", *args],
                          capture_output=True, text=True, timeout=60, check=True).stdout


@contextmanager
def topology(directory, group, shards):
    with ExitStack() as stack:
        ports = [stack.enter_context(server(directory, group, bool(shards))) for _ in range(shards or 1)]
        if shards:
            endpoints = [f"127.0.0.1:{port}" for port in ports]
            redis_cli(directory, "--cluster", "create", *endpoints, "--cluster-replicas", "0", "--cluster-yes")
            deadline = time.monotonic() + 30
            while not all("cluster_state:ok" in redis_cli(directory, "-p", str(port), "CLUSTER", "INFO")
                          for port in ports):
                if time.monotonic() > deadline:
                    raise RuntimeError(f"Timed out waiting for all {shards} primaries to serve slots")
                time.sleep(.1)
        yield ports


def get_calls(directory, ports):
    counts = {}
    for port in ports:
        info = redis_cli(directory, "-p", str(port), "INFO", "commandstats")
        line = next((line for line in info.splitlines() if line.startswith("cmdstat_get:calls=")), None)
        counts[port] = int(line.split("=", 1)[1].split(",", 1)[0]) if line else 0
    return counts


def run_case(binary, directory, output, ports, group, workload, requests, percentiles):
    mismatch = workload == "mismatch"
    cluster = len(ports) > 1
    clients = 1 if mismatch else CLIENTS
    path = output / f"{group}-{workload}.json"
    command = [str(binary), "-s", "127.0.0.1", "-p", str(ports[0]), "--tls", "--cacert", "cert.pem",
               "--tls-protocols", "TLSv1.3", "--tls-groups", group, "-t", "1",
               "-c", str(clients), "-n", str(requests), "--pipeline", "1", "--connection-timeout", "5",
               "--request-timeout", "5", "--print-percentiles", percentiles, "--hide-histogram",
               "--json-out-file", str(path)]
    if cluster:
        command.extend(["--cluster-mode", "--ratio=0:1", "--key-pattern=S:S"])
        if not mismatch:
            before = get_calls(directory, ports)
    else:
        command.append("--command=PING")
    if workload == "reconnect-1":
        command.append("--reconnect-interval=1")
    process = subprocess.run(command, cwd=directory, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                             text=True, timeout=max(30, requests * clients))
    if (mismatch and process.returncode != 1) or (not mismatch and process.returncode != 0):
        raise RuntimeError(f"{path.name}: unexpected exit {process.returncode}\n{process.stderr[-2000:]}")
    data = json.loads(path.read_text())
    tls = data["TLS"]
    stats = tls["handshakes"]
    totals = data["ALL STATS"]["Totals"]
    if data["configuration"]["tls_groups"] != group:
        raise RuntimeError(f"{path.name}: requested group was not recorded")
    if mismatch:
        if (stats["full"], stats["resumed"], stats["failed"], stats["unfinished"], totals["Count"]) != (0, 0, 1, 0, 0):
            raise RuntimeError(f"{path.name}: expected a failed TLS handshake before any commands")
        return
    actual = (tls["negotiated_version"], tls["negotiated_cipher"], tls["negotiated_group"].upper())
    if actual != ("TLSv1.3", SUITE, group.upper()):
        raise RuntimeError(f"{path.name}: unexpected negotiated parameters {actual}")
    count = clients * requests
    runtime = data["ALL STATS"]["Runtime"]
    if (totals["Count"] != count or totals["Connection Errors"] or totals.get("Errors", 0)
            or runtime["Unanswered requests"] or runtime["Interrupted"] != "false"):
        raise RuntimeError(f"{path.name}: expected {count} completed commands without errors")
    if cluster:
        after = get_calls(directory, ports)
        deltas = {port: after[port] - before[port] for port in ports}
        (output / f"{group}-primary-get-counts.json").write_text(json.dumps(deltas, indent=2) + "\n")
        if min(deltas.values()) < 1 or sum(deltas.values()) != count:
            raise RuntimeError(f"{path.name}: expected {count} GETs across all primaries, found {deltas}. "
                               "Increase --requests to exercise every primary.")
    expected = count if workload == "reconnect-1" else clients * len(ports)
    if (stats["full"], stats["resumed"], stats["failed"], stats["unfinished"]) != (expected, 0, 0, 0):
        raise RuntimeError(f"{path.name}: expected exactly {expected} full handshakes")
    if stats["observations"] != expected:
        raise RuntimeError(f"{path.name}: expected {expected} recorded handshake timings")
    repeats = expected - clients if workload == "reconnect-1" else 0
    if (stats["repeat_attempts"], stats["successful_repeats"]) != (repeats, repeats):
        raise RuntimeError(f"{path.name}: expected {repeats} repeat handshakes")
    if repeats == 0 and any(row["reconnect_latency"]["observations"] for row in stats["intervals"]["seconds"]):
        raise RuntimeError(f"{path.name}: fresh connections contributed reconnect latency samples")
    percentiles = stats["percentiles_us"]
    command_latency = totals["Percentile Latencies"]["p99.00"] if "p99" in percentiles else totals["Average Latency"]
    return group, workload, totals["Ops/sec"], command_latency, stats["observations"], stats["max_us"], percentiles


def print_rows(rows):
    percentiles = list(rows[0][-1])
    widths = [max(10, len(label) + len("HS  us")) for label in percentiles]
    headings = [f"{'HS ' + label + ' us':>{width}}" for label, width in zip(percentiles, widths)]
    command_label = "Cmd p99 ms" if "p99" in percentiles else "Cmd mean ms"
    print(f"Group            Workload          Ops/sec {command_label:>12}  Samples  HS max us " + " ".join(headings))
    for group, workload, rate, command_latency, count, maximum, values in rows:
        cells = [f"{values[label] if values[label] is not None else 'N/A':>{width}}"
                 for label, width in zip(percentiles, widths)]
        print(f"{group:<16} {workload:<11} {rate:>11.2f} {command_latency:>12.3f} {count:>8d} {maximum:>10d} " + " ".join(cells))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--memtier", type=Path, default=Path("./memtier_benchmark"), help="memtier executable path")
    parser.add_argument("--requests", type=int, default=1000, help=f"commands per client ({CLIENTS} clients)")
    parser.add_argument("--print-percentiles", default="50,99,99.9", help="memtier latency percentile list")
    parser.add_argument("--shards", type=int, help="run a fresh Redis Cluster pool with N primaries (3..16384)")
    parser.add_argument("--output-dir", required=True, type=Path, help="new directory for raw memtier JSON files")
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("--requests must be positive")
    if args.shards is not None:
        if not 3 <= args.shards <= 16384:
            parser.error("--shards must be between 3 and 16384 (one primary per hash slot at most)")
        if args.shards > CLIENTS * args.requests:
            parser.error("increase --requests so at least one GET per primary is possible")
    binary = args.memtier.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        parser.error(f"cannot execute {binary}")
    for tool in (["redis-server", "openssl"] + (["redis-cli"] if args.shards else [])):
        if not shutil.which(tool):
            parser.error(f"{tool} is required on PATH")
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=False)
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        make_certificate(directory)
        for group, other in (GROUPS, GROUPS[::-1]):
            with topology(directory, group, args.shards) as ports:
                run_case(binary, directory, output, ports, other, "mismatch", 1, args.print_percentiles)
                for workload in (("cluster-pool",) if args.shards else ("persistent", "reconnect-1")):
                    rows.append(run_case(binary, directory, output, ports, group, workload,
                                         args.requests, args.print_percentiles))
    scenario = f"GETs/client, {args.shards} primaries" if args.shards else "PINGs/client"
    print(f"TLS 1.3, {SUITE}, {CLIENTS} clients, {args.requests} {scenario}. Both mismatch controls passed.")
    print_rows(rows)
    print(f"Raw JSON: {output}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f"TLS comparison failed: {error}" + (f"\n{error.stderr}" if getattr(error, "stderr", None) else ""))
