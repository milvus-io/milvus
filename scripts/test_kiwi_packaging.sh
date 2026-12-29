#!/usr/bin/env bash

# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Exercise the real install recipe without compiling Milvus or downloading code.
repo=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
unset MAKEFLAGS MFLAGS WITH_COMPILER WITH_SSL USE_TSAN USE_ASAN MILVUS_FIPS_ENABLED MILVUS_KIWI_ARCHIVES_DIR
export CARGO_NET_OFFLINE=true
mkdir -p "$scratch"/{scripts,lib/kiwi,cache}
cp "$repo/scripts/select_compiler.sh" "$scratch/scripts/"
touch "$scratch/scripts/install_milvus.sh" "$scratch/lib/kiwi/old"
cat > "$scratch/scripts/prepare_kiwi.sh" <<'SH'
set -eu
[[ $# == 2 && $1 == --library-only && ! -e $2 ]]
mkdir -p "$2/licenses"
echo fixture > "$2/libkiwi.so.0.26.0"
echo notice > "$2/licenses/NOTICE"
SH

install_fixture() {
    make -C "$repo" -o milvus -o build-pyudf-runtime-wheel install OS=Linux \
        PWD="$scratch" LIBRARY_PATH="$scratch/lib" GOPATH="$scratch/go"
}
install_fixture
test ! -e "$scratch/lib/kiwi/old"
test -s "$scratch/lib/kiwi/licenses/NOTICE"
test -s "$scratch/lib/kiwi/libkiwi.so.0.26.0"

# A failed rebuild must keep the last complete package and remove staging files.
cp "$repo/scripts/prepare_kiwi.sh" "$scratch/scripts/"
expect_failure() {
    if install_fixture > "$scratch/log" 2>&1; then
        echo "Kiwi install unexpectedly succeeded" >&2
        exit 1
    fi
    grep -Fq "$1" "$scratch/log" || { cat "$scratch/log"; exit 1; }
    test -s "$scratch/lib/kiwi/libkiwi.so.0.26.0"
    ! compgen -G "$scratch/lib/.kiwi.*" > /dev/null
}
expect_failure "Offline Kiwi builds require"
export MILVUS_KIWI_ARCHIVES_DIR="$scratch/cache"
expect_failure "Missing Kiwi archive"
echo corrupted > "$scratch/cache/kiwi.tar.gz"
expect_failure "Kiwi SHA-256 mismatch"
echo "Kiwi offline packaging tests passed."
