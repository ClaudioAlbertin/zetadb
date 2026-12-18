#!/usr/bin/env bash
# Print a directory in memory for tests' temporary files, creating it if
# needed, so functional tests spare the disk. macOS: a 4 GiB RAM disk at
# /Volumes/zeta-ram (it lasts until it is ejected or the machine
# restarts). Linux: /dev/shm. Elsewhere: nothing, and tests use the
# usual temporary directory.
set -euo pipefail
if [[ "$(uname)" == Darwin ]]; then
  vol=/Volumes/zeta-ram
  if [[ ! -d "$vol" ]]; then
    dev=$(hdiutil attach -nomount ram://$((4 * 2048 * 1024)) | awk '{print $1}')
    diskutil erasevolume APFS zeta-ram "$dev" >/dev/null
  fi
  dir="$vol/tmp"
elif [[ -d /dev/shm ]]; then
  dir=/dev/shm/zeta-tmp
else
  exit 0
fi
mkdir -p "$dir"
# What earlier runs left behind.
find "$dir" -mindepth 1 -maxdepth 1 -name 'zeta-*' -exec rm -rf {} + 2>/dev/null || true
echo "$dir"
