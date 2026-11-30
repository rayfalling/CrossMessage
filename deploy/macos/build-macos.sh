#!/usr/bin/env bash
# Build CrossMessage macOS release binaries and a deployable tarball.
#
# Run on macOS with the Xcode command line tools installed. This script does
# not cross-compile and does not sign or notarize the binaries.
set -euo pipefail

case "$(uname -s)" in
  Darwin) ;;
  *)
    echo "error: run this script on macOS" >&2
    exit 1
    ;;
esac

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
arch="$(uname -m)"
target_dir="${CARGO_TARGET_DIR:-$HOME/.cache/crossmessage-target}"
out_dir="${OUT_DIR:-$repo_root/dist/macos-$arch}"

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

install -m 0644 "$repo_root/deploy/macos/hub.toml.example" "$out_dir/"
install -m 0644 "$repo_root/deploy/macos/cm-proxy.toml.example" "$out_dir/"
install -m 0644 "$repo_root/deploy/macos/com.crossmessage.hub.plist" "$out_dir/"
install -m 0644 "$repo_root/deploy/macos/com.crossmessage.proxy.plist" "$out_dir/"
install -m 0644 "$repo_root/deploy/macos/README.md" "$out_dir/DEPLOY.md"

(
  cd "$out_dir"
  shasum -a 256 bin/cm-hub bin/cmctl bin/cm-proxy > SHA256SUMS
)

archive="${ARCHIVE:-$(dirname "$out_dir")/crossmessage-macos-$arch.tar.gz}"
rm -f "$archive"
tar -C "$(dirname "$out_dir")" -czf "$archive" "$(basename "$out_dir")"

echo
echo "built:"
"$out_dir/bin/cm-hub" --version
"$out_dir/bin/cmctl" --version
"$out_dir/bin/cm-proxy" --version
echo "archive: $archive"
