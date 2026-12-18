#!/usr/bin/env bash
# Build the same TLS-capable test server for the Linux test jobs. Ubuntu 24.04
# ships Redis 7.0, which counts CLIENT SETINFO as an error in INFO errorstats.
set -euo pipefail

version=8.10.5
# https://github.com/redis/redis-hashes/blob/master/README
sha256=d121690b2d54a3b04fe4f90a39be74408e1ea8b2e9b2dba47ea0fbda86a87962
: "${RUNNER_TEMP:?}"
work=$(mktemp -d "$RUNNER_TEMP/redis-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
curl --fail --silent --show-error --location --proto '=https' --retry 3 \
    "https://download.redis.io/releases/redis-$version.tar.gz" -o redis.tar.gz
echo "$sha256  redis.tar.gz" | sha256sum --check -
tar -xzf redis.tar.gz
cd "redis-$version"
make -s -C src -j"$(nproc)" BUILD_TLS=yes MALLOC=libc OPTIMIZATION=-O1 redis-server redis-cli
bin="$RUNNER_TEMP/redis-test-tools"
mkdir "$bin"
install -m 755 src/redis-server src/redis-cli "$bin/"
"$bin/redis-server" --version
"$bin/redis-cli" --version
