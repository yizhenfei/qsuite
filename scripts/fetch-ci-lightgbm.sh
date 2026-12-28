#!/usr/bin/env bash
# Fetch the same amd64 CPU runtime as the Bookworm images, without replacing
# the runner's system OpenMP or adding libraries to its linker search path.
set -euo pipefail
dest="${1:?expected a private output directory}"
mkdir -p "$dest"
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT
fetch() {
  curl --fail --silent --show-error --location --retry 3 "$1" -o "$2"
  echo "$3  $2" | sha256sum --check -
}
fetch 'https://github.com/lightgbm-org/LightGBM/releases/download/v4.6.0/lib_lightgbm.so' \
  "$dest/lib_lightgbm.so" 237f15e1362a5abab4be0fae14aebba7bb278763f3412a82c50ab9d1fc0dc8bd
fetch 'https://deb.debian.org/debian/pool/main/g/gcc-12/libgomp1_12.2.0-14+deb12u1_amd64.deb' \
  "$work/libgomp.deb" 48fec46bda7f5b1638b9e959889bfbc20491247d402d120bb152687eb48143d7
dpkg-deb -x "$work/libgomp.deb" "$work/pkg"
cp -L "$work/pkg/usr/lib/x86_64-linux-gnu/libgomp.so.1" "$dest/libgomp.so.1"
echo "f9a9ad78a8dc39c0e90a265ffa551fae6c92a40f360889b44a7e141f9a2adfb1  $dest/libgomp.so.1" | sha256sum --check -
