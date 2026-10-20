# mptp_cs_smoke 的配方：用宏重建 rpc_demo 的 workspace / session services，并观察展开。
#
# 超时纪律：单元测试 60 秒；check / clippy 给 120 秒余量。
set shell := ["bash", "-uc"]

repo := justfile_directory()
# 离线时：`MPTP_CARGO_OFFLINE=--offline just test`
offline := env('MPTP_CARGO_OFFLINE', '')

# 默认：编译 + 测试
default: check

# 编译库与测试
check:
    timeout 120 cargo check --manifest-path {{repo}}/Cargo.toml {{offline}} --all-targets

# 单元测试 + 集成测试（60 秒上限）
test:
    timeout 60 cargo test --manifest-path {{repo}}/Cargo.toml {{offline}}

# 静态检查
clippy:
    timeout 120 cargo clippy --manifest-path {{repo}}/Cargo.toml {{offline}} --all-targets -- -D warnings

# 生成宏展开快照：优先 cargo expand，缺失时回退到 rustc -Zunpretty=expanded
#
# 输出：.tmp/expanded_rpc_services.rs（git 忽略）
expand:
    python3 {{repo}}/scripts/expand.py

# 列出配方
list:
    @just --list --justfile {{repo}}/justfile
