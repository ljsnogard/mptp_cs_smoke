# mptp_cs_smoke 的配方：编译、测试，以及跑一次 compio + UDS 的 echo 往返。
#
# 超时纪律：单元测试 60 秒；check / clippy 给 120 秒余量。
set shell := ["bash", "-uc"]

repo := justfile_directory()
# 离线时：`MPTP_CARGO_OFFLINE=--offline just test`
offline := env('MPTP_CARGO_OFFLINE', '')

# 默认：编译
default: check

# 编译库、二进制与测试
check:
    timeout 120 cargo check --manifest-path {{repo}}/Cargo.toml {{offline}} --all-targets

# 单元测试 + 集成测试（60 秒上限）
test:
    timeout 60 cargo test --manifest-path {{repo}}/Cargo.toml {{offline}}

# 静态检查
clippy:
    timeout 120 cargo clippy --manifest-path {{repo}}/Cargo.toml {{offline}} --all-targets -- -D warnings

# 单独启动服务端：`just server /tmp/mptp_cs_smoke.sock`
server socket:
    cargo run --manifest-path {{repo}}/Cargo.toml {{offline}} -- server {{socket}}

# 单独运行客户端：`just client /tmp/mptp_cs_smoke.sock`
client socket:
    cargo run --manifest-path {{repo}}/Cargo.toml {{offline}} -- client {{socket}}

# 生成宏展开快照（可选）：优先 cargo expand，缺失时回退到 rustc -Zunpretty
expand:
    python3 {{repo}}/scripts/expand.py

# 一条命令跑完：起服务端、等 socket、跑客户端、收尾
demo:
    #!/usr/bin/env bash
    set -euo pipefail
    sock="$(mktemp -u "${TMPDIR:-/tmp}/mptp_cs_smoke_XXXXXX.sock")"
    cargo run --manifest-path {{repo}}/Cargo.toml {{offline}} -- server "$sock" &
    pid=$!
    trap 'kill $pid 2>/dev/null || true; wait $pid 2>/dev/null || true; rm -f "$sock"' EXIT
    for _ in $(seq 1 50); do
        [ -S "$sock" ] && break
        sleep 0.1
    done
    cargo run --manifest-path {{repo}}/Cargo.toml {{offline}} -- client "$sock"

# 列出配方
list:
    @just --list --justfile {{repo}}/justfile
