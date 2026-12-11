#!/bin/sh

# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eu

root=${1:?missing Milvus installation directory}
modules="$root/lib/ossl-modules"
integrity="$root/configs/ssl/fipsmodule-validated.cnf"

# Check the executable and its dependencies against the runtime image's ABI.
LC_ALL=C ldd "$root/bin/milvus" 2>&1 | awk '
    $1 == "libssl.so.3" && $3 ~ /^\// { ssl = 1 }
    $1 == "libcrypto.so.3" && $3 ~ /^\// { crypto = 1 }
    /OPENSSL_.*not found/ { print; mismatch = 1 }
    END { exit !(ssl && crypto && !mismatch) }
' || { echo "Milvus requires compatible system libssl.so.3 and libcrypto.so.3" >&2; exit 1; }

if [ -e "$integrity" ]; then
    test -s "$integrity" && test -s "$modules/fips.so"
else
    test ! -e "$modules" && ln -s "$(openssl info -modulesdir)" "$modules"
fi
