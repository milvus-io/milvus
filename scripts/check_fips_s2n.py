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

"""Check the staged Linux CRT backend, including installs using cached native libraries."""

import ctypes
import os
import re
import subprocess
import sys
from pathlib import Path

# Public enum values from s2n.h in the pinned s2n release.
S2N_FIPS_MODE_ENABLED = 1
S2N_CLIENT = 1


def dependencies(library):
    dynamic = subprocess.check_output(["readelf", "-d", library], text=True)
    return re.findall(r"\(NEEDED\).*?\[([^\]]+)\]", dynamic)


def check(directory):
    # Check the SONAME used by CRT, even if the build tree has a newer copy.
    io = directory / "libaws-c-io.so"
    s2n = directory / "libs2n.so.1"
    if not io.is_file() or s2n.name not in dependencies(io):
        sys.exit(f"Expected {io} to load {s2n.name}")
    # Only the source build pins the module version. System builds use the
    # image builder's prebuilt s2n and still have to pass the client probe.
    marker = (
        b"AWS-LC FIPS "
        if os.getenv("WITH_SSL") == "system"
        else b"AWS-LC FIPS 4.0.0\x00"
    )
    if not s2n.is_file() or marker not in s2n.read_bytes():
        sys.exit(
            f"Expected {s2n} with AWS-LC FIPS. Rebuild native dependencies with MILVUS_FIPS_ENABLED=ON"
        )
    if any(
        name.startswith(("libcrypto.so", "libssl.so")) for name in dependencies(s2n)
    ):
        sys.exit(f"{s2n} must use a private AWS-LC FIPS archive")
    symbols = subprocess.check_output(["nm", "-D", "--defined-only", s2n], text=True)
    if re.search(r"\b(awslc_|EVP_|OPENSSL_|CRYPTO_|FIPS_mode)", symbols):
        sys.exit(f"{s2n} exports libcrypto symbols")

    # The old OpenSSL backend could report FIPS mode but fail to allocate
    # the handshake hashes before the first TLS handshake.
    lib = ctypes.CDLL(str(s2n))
    mode = ctypes.c_int()
    if (
        lib.s2n_init()
        or lib.s2n_get_fips_mode(ctypes.byref(mode))
        or mode.value != S2N_FIPS_MODE_ENABLED
    ):
        sys.exit(f"FIPS mode is not active in {s2n}")
    lib.s2n_connection_new.restype = ctypes.c_void_p
    client = lib.s2n_connection_new(S2N_CLIENT)
    if not client:
        sys.exit(f"{s2n} failed to create a TLS client")
    lib.s2n_connection_free(ctypes.c_void_p(client))
    lib.s2n_cleanup_final()


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve())
