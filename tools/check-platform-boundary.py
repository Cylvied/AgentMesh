#!/usr/bin/env python3
"""Static platform-boundary gate for AgentMesh.

Enforces that OS-specific branching (`cfg!(...)`, `#[cfg(...)]`, including
arbitrary nested/multiline expressions such as `cfg!(all(not(test), windows))`)
and OS-specific crate/module references (`libc`, `windows_sys`, `objc2`,
`os::macos`, `os::windows`, `os::unix`) stay strictly inside:
  - crates/mesh-platform/src/os/
  - crates/mesh-app/src/tray_loop/
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ALLOWED_PREFIXES = (
    "crates/mesh-platform/src/os/",
    "crates/mesh-app/src/tray_loop/",
)

OS_KEY_RE = re.compile(r"\b(target_os|unix|windows)\b")
DIRECT_OS_REF_RE = re.compile(r"\b(windows_sys|objc2|libc|os::macos|os::windows|os::unix)\b")
CFG_MACRO_START_RE = re.compile(r"\bcfg!\s*\(")
CFG_ATTR_START_RE = re.compile(r"#\s*\[\s*cfg\s*\(")

ALLOWED_CARGO_TARGET = {
    "crates/mesh-platform/Cargo.toml",
    "crates/mesh-app/Cargo.toml",
}


def strip_rust_comments(text: str) -> str:
    """Replaces Rust // and /* ... */ comments with spaces while preserving line numbers."""
    out: list[str] = []
    i = 0
    n = len(text)
    in_str = False
    block_depth = 0
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if block_depth > 0:
            if ch == "/" and nxt == "*":
                block_depth += 1
                out.append("  ")
                i += 2
            elif ch == "*" and nxt == "/":
                block_depth -= 1
                out.append("  ")
                i += 2
            elif ch == "\n":
                out.append("\n")
                i += 1
            else:
                out.append(" ")
                i += 1
        elif in_str:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(text[i + 1])
                i += 2
            else:
                if ch == '"':
                    in_str = False
                i += 1
        else:
            if ch == "/" and nxt == "/":
                while i < n and text[i] != "\n":
                    out.append(" ")
                    i += 1
            elif ch == "/" and nxt == "*":
                block_depth = 1
                out.append("  ")
                i += 2
            else:
                if ch == '"':
                    in_str = True
                out.append(ch)
                i += 1
    return "".join(out)


def extract_balanced_parens(text: str, open_paren_idx: int) -> str:
    """Extracts substring from `open_paren_idx` (`(`) through its matching balanced `)`."""
    depth = 0
    in_str = False
    i = open_paren_idx
    n = len(text)
    while i < n:
        ch = text[i]
        if in_str:
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return text[open_paren_idx : i + 1]
        i += 1
    return text[open_paren_idx:]


def scan_rust_source(rel: str, text: str) -> list[str]:
    cleaned = strip_rust_comments(text)
    found: list[str] = []

    for m in CFG_MACRO_START_RE.finditer(cleaned):
        body = extract_balanced_parens(cleaned, m.end() - 1)
        if OS_KEY_RE.search(body):
            lineno = cleaned.count("\n", 0, m.start()) + 1
            snippet = " ".join((cleaned[m.start() : m.end() - 1] + body).split())
            found.append(f"{rel}:{lineno}: forbidden cfg! OS branch: {snippet}")

    for m in CFG_ATTR_START_RE.finditer(cleaned):
        body = extract_balanced_parens(cleaned, m.end() - 1)
        if OS_KEY_RE.search(body):
            lineno = cleaned.count("\n", 0, m.start()) + 1
            snippet = " ".join((cleaned[m.start() : m.end() - 1] + body).split())
            found.append(f"{rel}:{lineno}: forbidden #[cfg(...)] OS attribute: {snippet}")

    for m in DIRECT_OS_REF_RE.finditer(cleaned):
        lineno = cleaned.count("\n", 0, m.start()) + 1
        found.append(f"{rel}:{lineno}: forbidden direct OS crate/module ref: {m.group(0)}")

    return found


def run_self_test() -> None:
    multiline_attr = "#[\n    cfg(\n        all(\n            not(test),\n            target_os = \"macos\"\n        )\n    )\n]\nfn x() {}\n"
    nested_macro = "fn y() { let _ = cfg!(all(\n    not(test),\n    windows\n)); }\n"
    allowed_test_cfg = "#[cfg(test)]\nmod tests {}\n"
    comment_only = "// #[cfg(target_os = \"macos\")]\n/* cfg!(all(not(test), windows)) */\nfn ok() {}\n"
    assert scan_rust_source("test.rs", multiline_attr), "failed to catch nested multiline #[cfg]"
    assert scan_rust_source("test.rs", nested_macro), "failed to catch nested multiline cfg!"
    assert not scan_rust_source("test.rs", allowed_test_cfg), "false positive on #[cfg(test)]"
    assert not scan_rust_source("test.rs", comment_only), "false positive on comments"


def main() -> int:
    run_self_test()
    violations: list[str] = []

    for rs in sorted((ROOT / "crates").rglob("*.rs")):
        rel = rs.relative_to(ROOT).as_posix()
        if any(rel.startswith(p) for p in ALLOWED_PREFIXES):
            continue
        violations.extend(scan_rust_source(rel, rs.read_text(encoding="utf-8")))

    for toml in sorted((ROOT / "crates").rglob("Cargo.toml")):
        rel = toml.relative_to(ROOT).as_posix()
        if rel in ALLOWED_CARGO_TARGET:
            continue
        for lineno, raw_line in enumerate(toml.read_text(encoding="utf-8").splitlines(), 1):
            stripped = raw_line.strip()
            if stripped.startswith("#"):
                continue
            if re.search(r"\[target\.'cfg\([^']*(target_os|unix|windows)", stripped):
                violations.append(
                    f"{rel}:{lineno}: forbidden platform target dependency outside OS crate: {stripped}"
                )

    if violations:
        print("Platform boundary check FAILED:", file=sys.stderr)
        for v in violations:
            print("  -", v, file=sys.stderr)
        return 1

    print("Platform boundary check PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
