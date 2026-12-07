"""Integration check for an OpenSSL 3.5+ client and TLS-enabled Redis server."""

import base64
import json
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from compare_tls_groups import GROUPS, SUITE, make_certificate, server


BINARY = Path(sys.argv[1] if len(sys.argv) > 1 else "./memtier_benchmark").resolve()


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
                assert stats["p50_us"] > 0
                samples = "1 observation" if count == 1 else f"{count} observations"
                line = (f"TLS handshake latency (us): p50 {stats['p50_us']}, p99 {stats['p99_us']}, "
                        f"p99.9 {stats['p99_9_us']} ({samples})")
                assert line in (directory / "summary.txt").read_text().splitlines()
            data, _ = run(directory, port, other, "--out-file", "summary.txt", success=False)
            stats = data["TLS"]["handshakes"]
            assert stats["failed"] == 1 and stats["full"] == stats["resumed"] == 0, stats
            assert not {"p50_us", "p99_us", "p99_9_us"}.intersection(stats), stats
            assert "TLS handshake latency (us): 0 observations" in (directory / "summary.txt").read_text().splitlines()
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
