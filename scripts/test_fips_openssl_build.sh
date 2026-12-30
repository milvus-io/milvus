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

# Check the bundled FIPS provider, or pass a config that points to a
# staged module and its integrity file. Use the target OpenSSL 3 CLI on PATH.
if (( $# )); then
    if [[ "$1" != --installed-ciphers || $# -gt 2 ]]; then
        echo "Usage: $0 [--installed-ciphers [openssl.cnf]]" >&2
        exit 2
    fi
    export OPENSSL_CONF=${2:-/milvus/configs/ssl/openssl-fips.cnf}
    providers=$(openssl list -providers)
    if ! awk '
        /^  [^[:space:]]/ { fips = ($1 == "fips"); version_ok = 0 }
        fips && $1 == "version:" { version_ok = ($2 == "3.1.2") }
        fips && version_ok && $1 == "status:" && $2 == "active" { found = 1 }
        END { exit !found }
    ' <<<"$providers"; then
        echo "Expected active OpenSSL FIPS provider 3.1.2, got: $providers" >&2
        exit 1
    fi

    # Supply no cipher override: this is the TLS 1.2 policy a new SSL_CTX gets.
    actual=$(openssl ciphers -s -tls1_2 | tr ':' '\n' | LC_ALL=C sort)
    expected=$(printf '%s\n' ECDHE-{RSA,ECDSA}-AES128-GCM-SHA256 \
        ECDHE-{RSA,ECDSA}-AES256-GCM-SHA384 | LC_ALL=C sort)
    diff -u <(echo "$expected") <(echo "$actual")
    exit 0
fi

repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
unset GOFIPS140 MILVUS_FIPS_ENABLED MAKEFLAGS MFLAGS USE_ASAN USE_TSAN WITH_GPU WITH_SSL

# Inspect the tags actually passed to the Go compiler with caller-supplied tags.
plan=$(make -n build-go MILVUS_FIPS_ENABLED=ON 'MILVUS_GO_BUILD_TAGS=dynamic custom')
tags=$(sed -n 's/.*-tags "\([^"]*\)".*/\1/p' <<<"$plan")
if [[ "$tags" != dynamic,custom,milvus_fips ]]; then
    echo "Unexpected FIPS build tags '$tags'" >&2
    exit 1
fi

if result=$(make -n rpm MILVUS_FIPS_ENABLED=ON 2>&1); then
    echo "FIPS RPM unexpectedly accepted" >&2
    exit 1
fi
[[ "$result" == *"not supported by make rpm"* ]]

plan=$(make -n install MILVUS_FIPS_ENABLED=ON)
[[ "$plan" == *"/scripts/build_fips_provider.sh"* ]]
[[ "$plan" == *"scripts/check_fips_s2n.py"* ]]
plan=$(make -n install OS=Linux WITH_SSL=system MILVUS_FIPS_ENABLED=ON)
[[ "$plan" == *"scripts/check_fips_s2n.py"* ]]
[[ "$plan" != *"/scripts/build_fips_provider.sh"* && "$plan" == *milvus_fips* ]]
for ssl in "" system; do
    plan=$(make -n install OS=Linux WITH_SSL="$ssl")
    [[ "$plan" != *"scripts/check_fips_s2n.py"* ]]
    [[ "$plan" != *"/scripts/build_fips_provider.sh"* && "$plan" != *milvus_fips* ]]
done

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd "$scratch"
conan=internal/core/output/lib/ossl-modules
provider=cmake_build/fips_provider/artifacts
module_config=fipsmodule-validated.cnf
wheels=cmake_build/runtime/pyudf/wheels
pyudf=internal/util/function/pyudf/python
mkdir -p bin configs/ssl fake-bin "$conan" "$provider" "$wheels" "$pyudf"
touch bin/milvus "$wheels/milvus_pyudf_runtime-fixture.whl" "$pyudf/requirements.lock"
printf '%s\n' conan >"$conan/fips.so"
printf '%s\n' legacy >"$conan/legacy.so"
printf '%s\n' validated >"$provider/fips.so"
printf '%s\n' pedantic >"$provider/$module_config"
touch "$conan/../libssl.so.3" "$conan/../libcrypto.so.3"
cat >fake-bin/ldd <<'SH'
#!/bin/sh
echo "libssl.so.3 => /lib/libssl.so.3"
echo "libcrypto.so.3 => /lib/libcrypto.so.3"
echo "libs2n.so.1 => ${MOCK_S2N_PATH:-$PWD/lib/libs2n.so.1} (0x1234)"
echo "$MOCK_OPENSSL_ERROR"
SH
printf '#!/bin/sh\necho "$1" >> "$OPENSSL_TEST_LOG"\n[ "$1" != info ] || echo "/usr/lib/ossl-modules"\n' >fake-bin/openssl
cat >bin/bundled-openssl <<'SH'
#!/bin/sh
echo "$1 $2" >> "$OPENSSL_TEST_LOG"
SH
chmod +x fake-bin/{ldd,openssl} bin/bundled-openssl
export PATH="$scratch/fake-bin:$PATH" OPENSSL_TEST_LOG="$scratch/openssl.log"
export GOPATH="$scratch/gopath" LIBRARY_PATH="$scratch/lib"

test_image_install() {
    local expected_status=${2:-0} image command status expected root="$scratch/"
    for image in ubuntu22.04 gpu/ubuntu22.04 amazonlinux2023 rockylinux9; do
        expected=$1
        if [[ "$1" == fipsinstall && ( "$image" == amazonlinux2023 || "$image" == rockylinux9 ) ]]; then
            expected=$'fipsinstall -out\nfipsinstall -verify'
        fi
        # Execute the actual Docker RUN command against the staged fixture.
        command=$(awk '/^RUN / {
            cmd=substr($0, 5)
            sub(/^--mount=[^ ]+ /, "", cmd)
            while (sub(/\\$/, "", cmd) && getline) cmd=cmd $0
            if (index(cmd, "openssl fipsinstall")) print cmd
        }' "$repo/build/docker/milvus/$image/Dockerfile")
        [[ -n "$command" ]] || { echo "Missing provider install in $image" >&2; exit 1; }
        [[ ! -L lib/ossl-modules ]] || rm lib/ossl-modules
        : >"$OPENSSL_TEST_LOG"
        status=0
        sh -ec "${command//\/milvus\//$root}" || status=$?
        [[ "$status" == "$expected_status" ]] || { echo "Unexpected fipsinstall status $status in $image" >&2; exit 1; }
        [[ "$(cat "$OPENSSL_TEST_LOG")" == "$expected" ]] || { echo "Unexpected fipsinstall in $image" >&2; exit 1; }
    done
}

# Reuse one directory to catch stale provider files when switching modes.
bash "$repo/scripts/install_milvus.sh"
for artifact in fips.so "$module_config"; do
    mv "$provider/$artifact" "$provider/$artifact.saved"
    if MILVUS_FIPS_ENABLED=ON bash "$repo/scripts/install_milvus.sh" >/dev/null 2>&1; then
        echo "FIPS install accepted a missing $artifact" >&2
        exit 1
    fi
    cmp "$conan/fips.so" lib/ossl-modules/fips.so
    mv "$provider/$artifact.saved" "$provider/$artifact"
done
MILVUS_FIPS_ENABLED=ON bash "$repo/scripts/install_milvus.sh"
cmp "$provider/fips.so" lib/ossl-modules/fips.so
cmp "$provider/$module_config" "configs/ssl/$module_config"
test ! -e lib/ossl-modules/legacy.so
test_image_install ""
mv lib/ossl-modules/fips.so lib/ossl-modules/fips.so.saved
test_image_install "" 1
mv lib/ossl-modules/fips.so.saved lib/ossl-modules/fips.so

MILVUS_FIPS_ENABLED=OFF bash "$repo/scripts/install_milvus.sh"
cmp "$conan/fips.so" lib/ossl-modules/fips.so
cmp "$conan/legacy.so" lib/ossl-modules/legacy.so
test ! -e "configs/ssl/$module_config"
test_image_install fipsinstall

# A system FIPS image supplies its own module and integrity configuration.
MILVUS_FIPS_ENABLED=ON bash "$repo/scripts/install_milvus.sh"
mv "$provider" "$provider.saved"
mkdir -p cmake_build/lib internal/core/output/lib64
echo prebuilt >cmake_build/lib/libs2n.so.1
cp cmake_build/lib/libs2n.so.1 "$conan/../libs2n.so.1"
echo stale >internal/core/output/lib64/libs2n.so.1
if WITH_SSL=system MILVUS_FIPS_ENABLED=ON bash "$repo/scripts/install_milvus.sh" >install.log 2>&1; then
    echo "System FIPS install accepted a stale s2n library" >&2
    exit 1
fi
grep -q "Staged libs2n.so.1 differs" install.log
rm internal/core/output/lib64/libs2n.so.1
WITH_SSL=system MILVUS_FIPS_ENABLED=ON bash "$repo/scripts/install_milvus.sh"
cmp cmake_build/lib/libs2n.so.1 lib/libs2n.so.1
[[ ! -e lib/libssl.so.3 && ! -e lib/libcrypto.so.3 && ! -e lib/ossl-modules ]]
test ! -e "configs/ssl/$module_config"
test -f lib/milvus-system-fips
MOCK_S2N_PATH="not found" test_image_install "" 1
MOCK_S2N_PATH=/usr/lib/libs2n.so.1 test_image_install "" 1
test_image_install info
[[ $(readlink lib/ossl-modules) == /usr/lib/ossl-modules ]]
mv "$provider.saved" "$provider"
for lib in libssl libcrypto; do
    touch "lib/$lib.so.3"
    test_image_install "" 1
    rm "lib/$lib.so.3"
done
touch lib/libssl.so.3 lib/libcrypto.so.3
test_image_install "" 1
WITH_SSL=system bash "$repo/scripts/install_milvus.sh"
test ! -e lib/milvus-system-fips
[[ ! -e lib/libssl.so.3 && ! -e lib/libcrypto.so.3 && ! -e lib/ossl-modules ]]
test_image_install info
[[ $(readlink lib/ossl-modules) == /usr/lib/ossl-modules ]]
MOCK_OPENSSL_ERROR="libssl.so.3: version 'OPENSSL_3.2.0' not found" test_image_install "" 1

MILVUS_FIPS_ENABLED=ON bash "$repo/scripts/install_milvus.sh"
rm -rf -- "$conan"
MILVUS_FIPS_ENABLED=OFF bash "$repo/scripts/install_milvus.sh"
test ! -e lib/ossl-modules/fips.so
test ! -e "configs/ssl/$module_config"
