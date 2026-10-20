#!/usr/bin/env python3
"""生成 `rpc_svc_macro` 的宏展开快照。

优先使用 `cargo expand`；如果它没装，就回退到 nightly 自带的
`cargo rustc -- -Zunpretty=expanded`。两者展开的是同一份宏，回退只是为了不把
「装工具」变成跑演示的前置条件。

输出固定写到 `mptp_cs_smoke/.tmp/expanded_rpc_services.rs`（`.tmp` 已被 git 忽略）。
脚本最后会检查几个关键标记，防止宏悄悄停止生成某一块。
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
MANIFEST = REPO / "Cargo.toml"
OUT_DIR = REPO / ".tmp"
OUT_FILE = OUT_DIR / "expanded_rpc_services.rs"

# 只检查「宏确实生成了这些块」；不比对完整 token，避免 rustfmt / 版本差异造成噪音。
REQUIRED_MARKERS = (
    "SERVICE_PATH",
    "__rpc_service_WorkspaceService",
    "__rpc_service_SessionService",
    '"workspace"',
    '"session"',
    "ClientProxy",
)


def _cargo_offline() -> list[str]:
    value = os.environ.get("MPTP_CARGO_OFFLINE", "").strip()
    return [value] if value else []


def _run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    print("+", " ".join(cmd), flush=True)
    return subprocess.run(
        cmd,
        cwd=REPO,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )


def _expand_command() -> tuple[list[str], str]:
    """返回 (命令, 使用的工具名)。"""
    if shutil.which("cargo-expand") is not None:
        return (
            [
                "cargo",
                "expand",
                "--lib",
                "--manifest-path",
                str(MANIFEST),
                *_cargo_offline(),
            ],
            "cargo expand",
        )

    print(
        "提示：未找到 cargo-expand，回退到 `cargo rustc -- -Zunpretty=expanded`。\n"
        "      想要 cargo expand 的输出格式可执行：cargo install cargo-expand --locked",
        flush=True,
    )
    return (
        [
            "cargo",
            "rustc",
            "--lib",
            "--manifest-path",
            str(MANIFEST),
            *_cargo_offline(),
            "--",
            "-Zunpretty=expanded",
        ],
        "cargo rustc -Zunpretty=expanded",
    )


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    cmd, tool = _expand_command()
    proc = _run(cmd)
    if proc.returncode != 0:
        print(f"\n{tool} 失败（退出码 {proc.returncode}）：", file=sys.stderr)
        print(proc.stderr, file=sys.stderr)
        return proc.returncode

    OUT_FILE.write_text(proc.stdout)

    # `cargo expand` 自己会过 rustfmt；回退路径不过。这里统一格式化一次，方便人工阅读。
    if shutil.which("rustfmt") is not None:
        fmt = subprocess.run(
            ["rustfmt", "--edition", "2024", str(OUT_FILE)],
            cwd=REPO,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        if fmt.returncode != 0:
            print(f"提示：rustfmt 格式化失败，保留原始展开结果。\n{fmt.stderr}", flush=True)

    text = OUT_FILE.read_text()
    missing = [marker for marker in REQUIRED_MARKERS if marker not in text]
    if missing:
        print(
            f"\n展开结果缺少标记：{', '.join(missing)}\n文件：{OUT_FILE}",
            file=sys.stderr,
        )
        return 1

    lines = text.count("\n") + 1
    print(f"\n展开完成（{tool}）：{OUT_FILE}")
    print(f"行数：{lines}")
    print("关键标记：", ", ".join(REQUIRED_MARKERS))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
