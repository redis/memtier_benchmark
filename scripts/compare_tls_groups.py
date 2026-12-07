#!/usr/bin/env python3
"""Compare persistent and reconnect-per-request PING on local, verified TLS 1.3."""

import argparse
from contextlib import contextmanager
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
def server(directory, group):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    # Process-local policy also works with Redis versions predating tls-groups.
    policy = directory / "openssl.cnf"
    policy.write_text("openssl_conf=init\n[init]\nssl_conf=configs\n[configs]\n"
                      f"system_default=policy\n[policy]\nGroups={group}\n")
    args = ["redis-server", "--bind", "127.0.0.1", "--port", "0", "--tls-port", str(port),
            "--tls-key-file", "key.pem", "--tls-cert-file", "cert.pem", "--tls-ca-cert-file",
            "cert.pem", "--tls-auth-clients", "no", "--tls-protocols", "TLSv1.3",
            "--tls-ciphersuites", SUITE, "--save", ""]
    logfile = directory / "redis.log"
    with logfile.open("w") as log, subprocess.Popen(
            args, cwd=directory, env={**os.environ, "OPENSSL_CONF": str(policy)},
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


def run_case(binary, directory, output, port, group, workload, requests):
    mismatch = workload == "mismatch"
    clients = 1 if mismatch else CLIENTS
    path = output / f"{group}-{workload}.json"
    command = [str(binary), "-s", "127.0.0.1", "-p", str(port), "--tls", "--cacert", "cert.pem",
               "--tls-protocols", "TLSv1.3", "--tls-groups", group, "--command=PING", "-t", "1",
               "-c", str(clients), "-n", str(requests), "--pipeline", "1", "--connection-timeout", "5",
               "--request-timeout", "5", "--print-percentiles", "50,99,99.9", "--hide-histogram",
               "--json-out-file", str(path)]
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
    expected = count if workload == "reconnect-1" else clients
    if (stats["full"], stats["resumed"], stats["failed"], stats["unfinished"]) != (expected, 0, 0, 0):
        raise RuntimeError(f"{path.name}: expected exactly {expected} full handshakes")
    p99 = totals["Percentile Latencies"]["p99.00"]
    return (f"{group:<16} {workload:<11} {totals['Ops/sec']:>11.2f} {p99:>12.3f} {stats['full']:>8d}"
            f" {stats['p50_us']:>10d} {stats['p99_us']:>10d} {stats['p99_9_us']:>12d}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--memtier", type=Path, default=Path("./memtier_benchmark"), help="memtier executable path")
    parser.add_argument("--requests", type=int, default=1000, help=f"PINGs per client ({CLIENTS} clients)")
    parser.add_argument("--output-dir", required=True, type=Path, help="new directory for raw memtier JSON files")
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("--requests must be positive")
    binary = args.memtier.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        parser.error(f"cannot execute {binary}")
    for tool in ("redis-server", "openssl"):
        if not shutil.which(tool):
            parser.error(f"{tool} is required on PATH")
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=False)
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        make_certificate(directory)
        for group, other in (GROUPS, GROUPS[::-1]):
            with server(directory, group) as port:
                run_case(binary, directory, output, port, other, "mismatch", 1)
                for workload in ("persistent", "reconnect-1"):
                    rows.append(run_case(binary, directory, output, port, group, workload, args.requests))
    print(f"TLS 1.3, {SUITE}, {CLIENTS} clients, {args.requests} PINGs/client. Both mismatch controls passed.")
    print("Group            Workload          Ops/sec   Cmd p99 ms     Full  HS p50 us  HS p99 us  HS p99.9 us")
    print("\n".join(rows))
    print(f"Raw JSON: {output}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f"TLS comparison failed: {error}" + (f"\n{error.stderr}" if getattr(error, "stderr", None) else ""))
