#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET="${TARGET:-x86_64-unknown-linux-gnu.2.17}"
RUST_TARGET="${TARGET%%.[0-9]*}"
PACKAGE_DIR="$ROOT_DIR/dist/myproxyapi"

command -v zig >/dev/null 2>&1 || {
  echo "缺少 zig，请先安装 Zig。" >&2
  exit 1
}
command -v pnpm >/dev/null 2>&1 || {
  echo "缺少 pnpm。" >&2
  exit 1
}
command -v cargo-zigbuild >/dev/null 2>&1 || {
  echo "缺少 cargo-zigbuild，请运行: cargo install cargo-zigbuild --locked" >&2
  exit 1
}

pnpm --dir "$ROOT_DIR/web" install --frozen-lockfile
pnpm --dir "$ROOT_DIR/web" build
cargo zigbuild --manifest-path "$ROOT_DIR/Cargo.toml" --release --target "$TARGET"

rm -rf "$PACKAGE_DIR"
mkdir -p "$PACKAGE_DIR/web/dist"
cp "$ROOT_DIR/target/$RUST_TARGET/release/myproxyapi" "$PACKAGE_DIR/myproxyapi"
cp -R "$ROOT_DIR/web/dist/." "$PACKAGE_DIR/web/dist/"
cp "$ROOT_DIR/config.example.yml" "$PACKAGE_DIR/config.yml"
cp "$ROOT_DIR/README.md" "$PACKAGE_DIR/README.md"
cp "$ROOT_DIR/LICENSE" "$PACKAGE_DIR/LICENSE"
cp "$ROOT_DIR/THIRD_PARTY_NOTICES.md" "$PACKAGE_DIR/THIRD_PARTY_NOTICES.md"

echo "构建完成: $PACKAGE_DIR"
echo "目标: $TARGET"
