#!/usr/bin/env bash
# Build CrossMessage Linux x86_64 release binaries and a deployable tarball.
#
# Run on Linux or inside WSL. Building from /mnt/f on WSL works, but a target
# directory on the Linux filesystem is much faster.
set -euo pipefail

case "$(uname -s)" in
  Linux) ;;
  *)
    echo "error: run this script on Linux or inside WSL" >&2
    exit 1
    ;;
esac

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
target_dir="${CARGO_TARGET_DIR:-$HOME/.cache/crossmessage-target}"
out_dir="${OUT_DIR:-$repo_root/dist/linux-x86_64}"
version_suffix="${VERSION_SUFFIX:-}"

echo "repo:   $repo_root"
echo "target: $target_dir"
echo "output: $out_dir"

mkdir -p "$target_dir" "$out_dir/bin"
export CARGO_TARGET_DIR="$target_dir"

cargo build --release --manifest-path "$repo_root/Hub/Cargo.toml"
cargo build --release --manifest-path "$repo_root/Cli/Cargo.toml"
cargo build --release --manifest-path "$repo_root/Agent/proxy/Cargo.toml"

for name in cm-hub cmctl cm-proxy; do
  install -m 0755 "$target_dir/release/$name" "$out_dir/bin/$name"
done

if command -v strip >/dev/null 2>&1; then
  strip "$out_dir/bin/cm-hub" "$out_dir/bin/cmctl" "$out_dir/bin/cm-proxy"
fi

install -m 0644 "$repo_root/deploy/linux/hub.toml.example" "$out_dir/"
install -m 0644 "$repo_root/deploy/linux/cm-proxy.toml.example" "$out_dir/"
install -m 0644 "$repo_root/deploy/linux/cm-hub.service" "$out_dir/"
install -m 0644 "$repo_root/deploy/linux/cm-proxy.service" "$out_dir/"
install -m 0644 "$repo_root/deploy/linux/crossmessage.sysusers" "$out_dir/"
install -m 0644 "$repo_root/deploy/README.md" "$out_dir/DEPLOY.md"

(
  cd "$out_dir"
  sha256sum bin/cm-hub bin/cmctl bin/cm-proxy > SHA256SUMS
)

archive="${ARCHIVE:-$(dirname "$out_dir")/crossmessage-linux-x86_64${version_suffix}.tar.gz}"
rm -f "$archive"
tar -C "$(dirname "$out_dir")" -czf "$archive" "$(basename "$out_dir")"

echo
echo "built:"
"$out_dir/bin/cm-hub" --version
"$out_dir/bin/cmctl" --version
"$out_dir/bin/cm-proxy" --version
echo "glibc: $(ldd --version | head -1)"
echo "archive: $archive"
