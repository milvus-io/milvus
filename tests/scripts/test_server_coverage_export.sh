#!/usr/bin/env bash
# Exercise exporter protocol failures without requiring a Milvus build.
set -euo pipefail
source_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/metadata/gcno/build"
cp "$source_root/scripts/export_server_coverage.sh" "$work/bin/coverage-export"
binary_sha256=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
other_binary_sha256=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
printf 'commit=test\nbinary_sha256=%s\ngcno_files=1\n' "$binary_sha256" > "$work/metadata/build-info.txt"
touch "$work/metadata/gcno/build/core.gcno"
# Place a stray .gcda inside metadata to ensure decoding copies only .gcno files
# and never overwrites freshly captured runtime counters.
printf 'stale counters\n' > "$work/metadata/gcno/build/core.gcda"
cat > "$work/bin/coverage-covdata" <<'TOOL'
#!/usr/bin/env bash
set -eu
if [[ -n "${FAIL_COVDATA:-}" ]]; then exit 1; fi
echo 'covdata diagnostic noise on stdout'
for arg in "$@"; do
    case "$arg" in -o=*) printf 'mode: atomic\n' > "${arg#-o=}" ;; esac
done
TOOL
cat > "$work/bin/coverage-gcov" <<'TOOL'
#!/usr/bin/env bash
set -eu
printf 'gcov fixture\n' > core.gcov.json.gz
TOOL
chmod +x "$work/bin/"*

new_process() {
    export MILVUS_COVERAGE_DIR="$work/$1"
    mkdir -p "$MILVUS_COVERAGE_DIR/requests" "$MILVUS_COVERAGE_DIR/runs"
    printf '%s' "$$" > "$MILVUS_COVERAGE_DIR/ready"
}

respond() {
    local id=$1
    local mode=$2
    local run="$MILVUS_COVERAGE_DIR/runs/$id"
    for ((i=0; i<200; i++)); do
        if [[ -f "$MILVUS_COVERAGE_DIR/requests/$id" ]]; then
            mkdir -p "$run/go" "$run/cpp/build"
            if [[ "$mode" == error ]]; then
                printf 'native dump failed\n' > "$run/error"
            else
                case "$mode" in
                    empty_go)
                        ;;
                    missing_go_counters)
                        printf 'meta\n' > "$run/go/covmeta.0123456789abcdef0123456789abcdef"
                        ;;
                    empty_go_counters)
                        printf 'meta\n' > "$run/go/covmeta.0123456789abcdef0123456789abcdef"
                        : > "$run/go/covcounters.0123456789abcdef0123456789abcdef.1.1"
                        ;;
                    mismatched_go_counters)
                        printf 'meta\n' > "$run/go/covmeta.0123456789abcdef0123456789abcdef"
                        printf 'counters\n' > "$run/go/covcounters.fedcba9876543210fedcba9876543210.1.1"
                        ;;
                    *)
                        printf 'meta\n' > "$run/go/covmeta.0123456789abcdef0123456789abcdef"
                        printf 'counters\n' > "$run/go/covcounters.0123456789abcdef0123456789abcdef.1.1"
                        ;;
                esac
                if [[ "$mode" == empty_gcda ]]; then
                    : > "$run/cpp/build/core.gcda"
                else
                    printf 'counters\n' > "$run/cpp/build/core.gcda"
                fi
                case "$mode" in
                    gcda_count_mismatch)
                        printf '{"binary_sha256":"%s","gcda_files":2}\n' "$binary_sha256" > "$run/done.json"
                        ;;
                    binary_mismatch)
                        printf '{"binary_sha256":"%s","gcda_files":1}\n' "$other_binary_sha256" > "$run/done.json"
                        ;;
                    missing_binary_sha)
                        printf '{"gcda_files":1}\n' > "$run/done.json"
                        ;;
                    *)
                        printf '{"binary_sha256":"%s","gcda_files":1}\n' "$binary_sha256" > "$run/done.json"
                        ;;
                esac
            fi
            return
        fi
        sleep 0.02
    done
    echo 'Exporter did not issue a snapshot request' >&2
    return 1
}

id=0123456789abcdef0123456789abcdef
new_process success
respond "$id" success & responder=$!
"$work/bin/coverage-export" "$id" "$work/metadata" > "$work/success.tar.gz"
wait "$responder"
mkdir "$work/unpacked"
tar -xzf "$work/success.tar.gz" -C "$work/unpacked"
test -f "$work/unpacked/go.out"
test -f "$work/unpacked/cpp/build/core.gcda"
test "$(cat "$work/unpacked/cpp/build/core.gcda")" = "counters"
test -f "$work/unpacked/cpp/build/core.gcov.json.gz"
test -f "$MILVUS_COVERAGE_DIR/runs/$id/done.json"
if "$work/bin/coverage-export" "$id" "$work/metadata" > "$work/duplicate.out" 2> "$work/stderr.log"; then
    echo 'Accepted a reused snapshot ID' >&2; exit 1
fi
# Verify persistent claim file blocks ID reuse even if requests/$id and runs/$id are absent.
new_process claimed_reuse
: > "$MILVUS_COVERAGE_DIR/runs/.claim-$id"
if "$work/bin/coverage-export" "$id" "$work/metadata" > "$work/claimed.out" 2> "$work/stderr.log"; then
    echo 'Accepted a snapshot ID whose claim marker already exists' >&2; exit 1
fi
test ! -s "$work/claimed.out"
test ! -e "$MILVUS_COVERAGE_DIR/requests/$id"

for scenario in error missing_metadata decoder_failure; do
    new_process "$scenario"
    metadata="$work/metadata"
    if [[ "$scenario" == missing_metadata ]]; then
        metadata="$work/wrong-metadata"
        mkdir -p "$metadata/gcno"
        printf 'commit=wrong\nbinary_sha256=%s\ngcno_files=1\n' "$binary_sha256" > "$metadata/build-info.txt"
        touch "$metadata/gcno/other.gcno"
    fi
    export FAIL_COVDATA=
    if [[ "$scenario" == decoder_failure ]]; then export FAIL_COVDATA=1; fi
    respond "$id" "$scenario" & responder=$!
    if "$work/bin/coverage-export" "$id" "$metadata" > "$work/$scenario.out" 2> "$work/stderr.log"; then
        echo "Accepted $scenario" >&2; exit 1
    fi
    wait "$responder"
    test ! -s "$work/$scenario.out"
    test -d "$MILVUS_COVERAGE_DIR/runs/$id"
done

if "$work/bin/coverage-export" ../escape "$work/metadata" > "$work/invalid.out" 2> "$work/stderr.log"; then
    echo 'Accepted an invalid snapshot ID' >&2; exit 1
fi
test ! -s "$work/invalid.out"

new_process preflight
if "$work/bin/coverage-export" "$id" "$work/nonexistent-metadata" > "$work/preflight.out" 2> "$work/stderr.log"; then
    echo 'Accepted missing metadata directory' >&2; exit 1
fi
test ! -s "$work/preflight.out"
test ! -e "$MILVUS_COVERAGE_DIR/requests/$id"
test ! -e "$MILVUS_COVERAGE_DIR/runs/$id"

new_process exited_server
(
    for ((i=0; i<200; i++)); do
        [[ ! -f "$MILVUS_COVERAGE_DIR/requests/$id" ]] || exit 0
        sleep 0.02
    done
) &
server_pid=$!
printf '%s' "$server_pid" > "$MILVUS_COVERAGE_DIR/ready"
if "$work/bin/coverage-export" "$id" "$work/metadata" > "$work/exited.out" 2> "$work/stderr.log"; then
    echo 'Accepted a server process that exited mid-snapshot' >&2; exit 1
fi
wait "$server_pid" || true
test ! -s "$work/exited.out"
grep -F 'exited before completing' "$work/stderr.log" >/dev/null

mkdir -p "$work/raw-only-bin"
cp "$source_root/scripts/export_server_coverage.sh" "$work/raw-only-bin/coverage-export"
chmod +x "$work/raw-only-bin/coverage-export"
new_process raw_only
respond "$id" success & responder=$!
"$work/raw-only-bin/coverage-export" --raw-only "$id" > "$work/raw-only.tar.gz"
wait "$responder"
mkdir "$work/unpacked-raw"
tar -xzf "$work/raw-only.tar.gz" -C "$work/unpacked-raw"
test -f "$work/unpacked-raw/done.json"
test -f "$work/unpacked-raw/cpp/build/core.gcda"
test ! -e "$work/unpacked-raw/go.out"
test ! -e "$work/unpacked-raw/build-info.txt"
test ! -e "$work/unpacked-raw/cpp/build/core.gcno"
test ! -e "$work/unpacked-raw/cpp/build/core.gcov.json.gz"

new_process raw_only_extra_arg
if "$work/raw-only-bin/coverage-export" --raw-only "$id" "$work/metadata" > "$work/raw-extra.out" 2> "$work/stderr.log"; then
    echo 'Accepted metadata argument with --raw-only' >&2; exit 1
fi
test ! -s "$work/raw-extra.out"
test ! -e "$MILVUS_COVERAGE_DIR/requests/$id"

if "$work/raw-only-bin/coverage-export" --unknown "$id" > "$work/unknown-opt.out" 2> "$work/stderr.log"; then
    echo 'Accepted an unknown option' >&2; exit 1
fi
test ! -s "$work/unknown-opt.out"

# Verify Go/C++ coverage file validation and done.json gcda_files count in both modes.
for mode in empty_go missing_go_counters empty_go_counters mismatched_go_counters empty_gcda gcda_count_mismatch; do
    new_process "decoded_$mode"
    respond "$id" "$mode" & responder=$!
    if "$work/bin/coverage-export" "$id" "$work/metadata" > "$work/decoded_$mode.out" 2> "$work/stderr.log"; then
        echo "Accepted decoded $mode" >&2; exit 1
    fi
    wait "$responder"
    test ! -s "$work/decoded_$mode.out"

    new_process "raw_$mode"
    respond "$id" "$mode" & responder=$!
    if "$work/raw-only-bin/coverage-export" --raw-only "$id" > "$work/raw_$mode.out" 2> "$work/stderr.log"; then
        echo "Accepted raw-only $mode" >&2; exit 1
    fi
    wait "$responder"
    test ! -s "$work/raw_$mode.out"
done

# Verify decoded mode rejects missing or mismatched binary_sha256 between server and metadata.
for mode in binary_mismatch missing_binary_sha; do
    new_process "decoded_$mode"
    respond "$id" "$mode" & responder=$!
    if "$work/bin/coverage-export" "$id" "$work/metadata" > "$work/decoded_$mode.out" 2> "$work/stderr.log"; then
        echo "Accepted decoded $mode" >&2; exit 1
    fi
    wait "$responder"
    test ! -s "$work/decoded_$mode.out"
done

# Verify build-info.txt missing binary_sha256 or mismatched gcno_files is rejected before issuing a request.
mkdir -p "$work/no-sha-metadata/gcno/build"
printf 'commit=test\ngcno_files=1\n' > "$work/no-sha-metadata/build-info.txt"
touch "$work/no-sha-metadata/gcno/build/core.gcno"
new_process missing_build_sha
if "$work/bin/coverage-export" "$id" "$work/no-sha-metadata" > "$work/missing_build_sha.out" 2> "$work/stderr.log"; then
    echo 'Accepted metadata without binary_sha256' >&2; exit 1
fi
test ! -s "$work/missing_build_sha.out"
test ! -e "$MILVUS_COVERAGE_DIR/requests/$id"

mkdir -p "$work/incomplete-metadata/gcno/build"
printf 'commit=test\nbinary_sha256=%s\ngcno_files=2\n' "$binary_sha256" > "$work/incomplete-metadata/build-info.txt"
touch "$work/incomplete-metadata/gcno/build/core.gcno"
new_process gcno_mismatch
if "$work/bin/coverage-export" "$id" "$work/incomplete-metadata" > "$work/gcno_mismatch.out" 2> "$work/stderr.log"; then
    echo 'Accepted metadata with fewer .gcno files than build-info.txt declares' >&2; exit 1
fi
test ! -s "$work/gcno_mismatch.out"
test ! -e "$MILVUS_COVERAGE_DIR/requests/$id"

# Verify Makefile preserves servercoverage tag even with command-line MILVUS_GO_BUILD_TAGS
# and regardless of inherited parent make/environment flags.
make_cmd=$(env -u MAKEFLAGS -u WITH_GPU -u USE_TSAN -u USE_ASAN -u MILVUS_FIPS_ENABLED \
    make -s -n -C "$source_root" build-go OS=Linux WITH_GPU=OFF USE_TSAN=OFF MILVUS_FIPS_ENABLED=OFF USE_SERVER_COVERAGE=ON MILVUS_GO_BUILD_TAGS=dynamic,custom)
printf '%s\n' "$make_cmd" | grep -F -- '-cover -covermode=atomic' >/dev/null
printf '%s\n' "$make_cmd" | grep -E -- '-tags "([^"]*,)?servercoverage(,|")' >/dev/null
printf '%s\n' "$make_cmd" | grep -F -- 'dynamic,custom,servercoverage' >/dev/null

make_fips_cmd=$(env -u MAKEFLAGS -u WITH_GPU -u USE_TSAN -u USE_ASAN -u MILVUS_FIPS_ENABLED \
    make -s -n -C "$source_root" build-go OS=Linux WITH_GPU=OFF USE_TSAN=OFF USE_SERVER_COVERAGE=ON MILVUS_FIPS_ENABLED=ON MILVUS_GO_BUILD_TAGS=dynamic,custom)
printf '%s\n' "$make_fips_cmd" | grep -F -- '-cover -covermode=atomic' >/dev/null
printf '%s\n' "$make_fips_cmd" | grep -E -- '-tags "([^"]*,)?servercoverage(,|")' >/dev/null
printf '%s\n' "$make_fips_cmd" | grep -E -- '-tags "([^"]*,)?milvus_fips(,|")' >/dev/null

make_off_cmd=$(env -u MAKEFLAGS -u WITH_GPU -u USE_TSAN -u USE_ASAN -u MILVUS_FIPS_ENABLED \
    make -s -n -C "$source_root" build-go OS=Linux WITH_GPU=OFF USE_TSAN=OFF MILVUS_FIPS_ENABLED=OFF USE_SERVER_COVERAGE=OFF MILVUS_GO_BUILD_TAGS=dynamic,custom)
if printf '%s\n' "$make_off_cmd" | grep -F -- 'servercoverage' >/dev/null; then
    echo 'Included servercoverage tag when USE_SERVER_COVERAGE=OFF' >&2; exit 1
fi

echo 'Server coverage exporter protocol tests passed'
