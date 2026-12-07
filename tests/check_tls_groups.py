"""Integration check for an OpenSSL 3.5+ client and TLS-enabled Redis server."""

import base64
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager


BINARY = Path(sys.argv[1] if len(sys.argv) > 1 else "./memtier_benchmark").resolve()
GROUPS = ("X25519", "X25519MLKEM768")
SUITE = "TLS_AES_128_GCM_SHA256"


@contextmanager
def server(directory, group):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    # Process-local policy also works with Redis versions predating tls-groups.
    policy = directory / "openssl.cnf"
    policy.write_text("openssl_conf=init\n[init]\nssl_conf=configs\n[configs]\n"
                      f"system_default=policy\n[policy]\nGroups={group}\n")
    args = [shutil.which("redis-server"), "--bind", "127.0.0.1", "--port", "0",
            "--tls-port", str(port), "--tls-key-file", "key.pem", "--tls-cert-file",
            "cert.pem", "--tls-ca-cert-file", "cert.pem", "--tls-auth-clients", "no",
            "--tls-protocols", "TLSv1.3", "--tls-ciphersuites", SUITE, "--save", ""]
    with subprocess.Popen(args, cwd=directory, env={**os.environ, "OPENSSL_CONF": str(policy)},
                          stdout=sys.stderr) as process:
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError("Redis exited before accepting connections")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=.2):
                        break
                except OSError:
                    time.sleep(.05)
            else:
                raise RuntimeError("Timed out waiting for Redis")
            yield port
        finally:
            process.terminate()


def run(directory, port, group, *extra, success=True, json_output=True):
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
                            text=True, timeout=15)
    assert (result.returncode == 0) == success, result.stderr
    return json.loads(output.read_text()) if output.exists() else {}, result.stderr


def check(directory):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", "key.pem", "-out", "cert.pem"], cwd=directory, check=True,
                   stderr=subprocess.DEVNULL)
    for group, other in (GROUPS, GROUPS[::-1]):
        with server(directory, group) as port:
            run(directory, port, group, "--out-file", "summary.txt", json_output=False)
            summary = (directory / "summary.txt").read_text()
            assert "TLS handshakes: 1 full, 0 resumed, 0 failed, 0 unfinished" in summary, summary
            assert "TLS handshake latency (us): p50 " in summary, summary
            assert f"group {group}".upper() in summary.upper(), summary
            if group == GROUPS[0]:
                source = Path(__file__).resolve().with_name("data-import-2-keys.txt")
                for mode, count in (("--data-verify", 2), ("--verify-only", 1)):
                    data, _ = run(directory, port, None, "--data-import", str(source),
                                  "--ratio=1:0", "--key-pattern=P:P", "-n", "2", mode)
                    assert data["TLS"]["handshakes"]["full"] == count, data["TLS"]
                    assert data["TLS"]["openssl_runtime_version"], data["TLS"]
            for interval, count in [(0, 1), (3, 4)]:
                options = ["--reconnect-interval", str(interval)] if interval else []
                data, _ = run(directory, port, group, *options)
                tls = data["TLS"]
                stats = tls["handshakes"]
                assert data["configuration"]["tls_groups"] == group
                assert (tls["negotiated_version"], tls["negotiated_cipher"]) == ("TLSv1.3", SUITE)
                assert tls["negotiated_group"].upper() == group.upper(), tls
                assert (stats["full"], stats["resumed"], stats["failed"], stats["unfinished"]) == (count, 0, 0, 0), stats
                assert base64.b64decode(stats["latency_us_hdr"], validate=True)
                assert stats["p50_us"] > 0
            data, _ = run(directory, port, other, success=False)
            stats = data["TLS"]["handshakes"]
            assert stats["failed"] == 1 and stats["full"] == stats["resumed"] == 0, stats
            data, _ = run(directory, port, f"{other}:{group}")
            assert data["TLS"]["negotiated_group"].upper() == group.upper()
            for invalid in ("X25519:no_such_group", "?X25519", "default", "-X25519", "X25519:"):
                _, error = run(directory, port, invalid, success=False)
                assert "invalid or unsupported --tls-groups" in error, error
        data, _ = run(directory, port, group, success=False)
        stats = data["TLS"]["handshakes"]
        assert stats["full"] == stats["resumed"] == stats["failed"] == stats["unfinished"] == 0, stats


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
