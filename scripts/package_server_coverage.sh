#!/usr/bin/env bash
# Package metadata and matching decoders from a completed server coverage build.
set -euo pipefail

source_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
output=${1:?usage: package_server_coverage.sh OUTPUT_DIRECTORY}
mkdir -p "$output"
output=$(cd -P "$output" && pwd -P)
cd "$source_root"

if ! go version -m bin/milvus | grep -F -- '-cover=true' >/dev/null; then
    echo 'The server must be built with USE_SERVER_COVERAGE=ON' >&2
    exit 1
fi
if ! go version -m bin/milvus | grep -E 'build[[:space:]]+-tags=([^[:space:]]*,)?servercoverage(,|$)' >/dev/null; then
    echo 'The server coverage build tag is missing' >&2
    exit 1
fi
core_lib=""
for candidate in lib/libmilvus_core.so internal/core/output/lib/libmilvus_core.so; do
    if [[ -f "$candidate" ]]; then
        core_lib="$candidate"
        break
    fi
done
if [[ -z "$core_lib" ]]; then
    echo 'libmilvus_core.so was not found; build Milvus with USE_SERVER_COVERAGE=ON first' >&2
    exit 1
fi
if ! nm -D "$core_lib" | grep -F 'MilvusDumpCoverage' >/dev/null; then
    echo "$core_lib does not contain the server coverage hook" >&2
    exit 1
fi
if [[ -e "$output/coverage" ]]; then
    echo 'Coverage metadata destination already exists; use a fresh output directory' >&2
    exit 1
fi
gcno_list=$(mktemp)
trap 'rm -f "$gcno_list"' EXIT
find "$source_root/cmake_build" -type f -name '*.gcno' -print0 > "$gcno_list"
mkdir -p "$output/coverage/gcno" "$output/bin"
count=0
while IFS= read -r -d '' file; do
    destination="$output/coverage/gcno$file"
    mkdir -p "$(dirname "$destination")"
    cp "$file" "$destination"
    count=$((count + 1))
done < "$gcno_list"
if [[ "$count" == 0 ]]; then
    echo 'The C++ build contains no coverage metadata (.gcno files)' >&2
    exit 1
fi
if [[ ! -f cmake_build/CMakeCache.txt ]]; then
    echo 'cmake_build/CMakeCache.txt is missing; run the C++ coverage build first' >&2
    exit 1
fi
compiler=$(sed -n 's/^CMAKE_CXX_COMPILER:[^=]*=//p' cmake_build/CMakeCache.txt)
if [[ -z "$compiler" ]]; then
    echo 'Cannot determine the C++ compiler from CMakeCache.txt' >&2
    exit 1
fi
gcov_tool=$("$compiler" -print-prog-name=gcov)
gcov_tool=$(command -v "$gcov_tool")
if ! "$gcov_tool" --version | grep -F "$("$compiler" -dumpfullversion)" >/dev/null; then
    echo 'gcov must match the C++ compiler version' >&2
    exit 1
fi
cp "$gcov_tool" "$output/bin/coverage-gcov"
# Go 1.25+ builds some tools on demand. Use the selected server toolchain.
GOFLAGS= CGO_ENABLED=0 go build -o "$output/bin/coverage-covdata" cmd/covdata
cp scripts/export_server_coverage.sh "$output/bin/coverage-export"
chmod +x "$output/bin/coverage-export"
if command -v sha256sum >/dev/null 2>&1; then
    binary_sha256=$(sha256sum bin/milvus | awk '{print $1}')
else
    binary_sha256=$(shasum -a 256 bin/milvus | awk '{print $1}')
fi
{
    printf 'commit=%s\n' "${GIT_COMMIT:-$(git rev-parse HEAD)}"
    printf 'binary_sha256=%s\n' "$binary_sha256"
    printf 'source_root=%s\n' "$source_root"
    printf 'gcno_files=%s\n' "$count"
    printf 'working_tree_dirty=%s\n' "$(test -z "$(git status --porcelain)" && echo false || echo true)"
    go version
    "$compiler" --version
} > "$output/coverage/build-info.txt"
echo "Coverage metadata and tools written to $output" >&2
