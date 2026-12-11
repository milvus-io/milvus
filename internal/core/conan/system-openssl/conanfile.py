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

import os
import subprocess
from functools import cached_property
from pathlib import Path

from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
from conan.tools.build import cross_building
from conan.tools.files import copy


class SystemOpenSSL(ConanFile):
    name = "openssl"
    settings = "os", "arch"
    options = {"shared": [True], "no_apps": [True], "no_des": [True, False]}
    default_options = {"shared": True, "no_apps": True, "no_des": False}
    exports_sources = "openssl-variables.cmake"

    @cached_property
    def _system_dirs(self):
        # Use the native package database even inside a Conan build environment.
        env = os.environ.copy()
        for key in ("PKG_CONFIG_PATH", "PKG_CONFIG_LIBDIR", "PKG_CONFIG_SYSROOT_DIR"):
            env.pop(key, None)

        def query(flag, package):
            return subprocess.check_output(
                ["pkg-config", flag, package], env=env, text=True
            ).strip()

        dirs = set()
        for library in ("libssl", "libcrypto"):
            if query("--modversion", library) != str(self.version):
                raise ConanInvalidConfiguration(
                    f"{library}.pc must match system OpenSSL {self.version}"
                )
            includedir = Path(query("--variable=includedir", library))
            libdir = Path(query("--variable=libdir", library))
            link = libdir / f"{library}.so"
            abi = libdir / f"{library}.so.3"
            if not link.is_file() or not abi.is_file() or not link.samefile(abi):
                raise ConanInvalidConfiguration(f"{link} must resolve to {abi}")
            dirs.add((includedir, libdir))
        if len(dirs) != 1:
            raise ConanInvalidConfiguration(
                "System libssl and libcrypto must use the same installation"
            )
        includedir, libdir = dirs.pop()
        if not (includedir / "openssl" / "ssl.h").is_file():
            raise ConanInvalidConfiguration(
                f"Missing system OpenSSL headers under {includedir}"
            )
        return includedir, libdir

    def configure(self):
        if self.settings.os != "Linux" or cross_building(self):
            raise ConanInvalidConfiguration(
                "WITH_SSL=system requires a native Linux build"
            )
        if not str(self.version).startswith("3."):
            raise ConanInvalidConfiguration("WITH_SSL=system requires OpenSSL 3")
        # libcurl checks this option when enabling NTLM. Read the distro's
        # actual configuration, including the compiler's multiarch headers.
        includedir, _ = self._system_dirs
        macros = subprocess.check_output(
            ["cc", f"-I{includedir}", "-dM", "-E", "-x", "c", "-"],
            input="#include <openssl/ssl.h>\n",
            text=True,
        ).splitlines()
        if f'#define OPENSSL_VERSION_STR "{self.version}"' not in macros:
            raise ConanInvalidConfiguration(
                f"OpenSSL headers must match system OpenSSL {self.version}"
            )
        self.options.no_des = any(
            line.startswith("#define OPENSSL_NO_DES ") for line in macros
        )

    def package_id(self):
        # Cached links must point into this distribution's install layout.
        includedir, libdir = self._system_dirs
        self.info.conf.define("user.milvus:system_openssl_includedir", str(includedir))
        self.info.conf.define("user.milvus:system_openssl_libdir", str(libdir))

    def package(self):
        # Arrow and libcurl pass package_folder as OPENSSL_ROOT_DIR and
        # --with-openssl. Give them a prefix containing only the shared pair.
        prefix = Path(self.package_folder)
        includedir, libdir = self._system_dirs
        (prefix / "include").mkdir()
        (prefix / "include" / "openssl").symlink_to(includedir / "openssl")
        (prefix / "lib").mkdir()
        for name in ("libssl.so", "libcrypto.so"):
            (prefix / "lib" / name).symlink_to(libdir / name)
        copy(
            self,
            "openssl-variables.cmake",
            src=self.source_folder,
            dst=self.package_folder,
        )

    def package_info(self):
        self.cpp_info.set_property("cmake_file_name", "OpenSSL")
        self.cpp_info.set_property("cmake_find_mode", "both")
        self.cpp_info.set_property("cmake_build_modules", ["openssl-variables.cmake"])
        self.cpp_info.set_property("pkg_config_name", "openssl")
        for name, target in (("ssl", "SSL"), ("crypto", "Crypto")):
            component = self.cpp_info.components[name]
            component.set_property("cmake_target_name", f"OpenSSL::{target}")
            component.set_property("pkg_config_name", f"lib{name}")
            component.libs = [name]
        self.cpp_info.components["ssl"].requires = ["crypto"]
