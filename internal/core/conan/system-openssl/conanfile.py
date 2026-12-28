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
from conan.tools.files import save


class SystemOpenSSL(ConanFile):
    name = "openssl"
    settings = "os", "arch"
    options = {"shared": [True], "no_apps": [True], "no_des": [True, False]}
    default_options = {"shared": True, "no_apps": True, "no_des": False}

    @cached_property
    def _system_dirs(self):
        # The distro's openssl.pc names the common prefix for both libraries.
        env = {k: v for k, v in os.environ.items() if not k.startswith("PKG_CONFIG_")}

        def pkg_config(*args):
            return subprocess.check_output(
                ["pkg-config", *args], env=env, text=True
            ).strip()

        pkg_config(
            "--exists", f"libssl = {self.version}", f"libcrypto = {self.version}"
        )
        includedir = Path(pkg_config("--variable=includedir", "openssl"))
        libdir = Path(pkg_config("--variable=libdir", "openssl"))
        for lib in ("libssl.so.3", "libcrypto.so.3"):
            if not (libdir / lib).is_file():
                raise ConanInvalidConfiguration(f"Missing {libdir / lib}")
        return includedir, libdir

    def configure(self):
        if (
            self.settings.os != "Linux"
            or cross_building(self)
            or not str(self.version).startswith("3.")
        ):
            raise ConanInvalidConfiguration(
                "WITH_SSL=system requires a native Linux OpenSSL 3 installation"
            )
        includedir, _ = self._system_dirs
        # libcurl reads no_des when enabling NTLM.
        macros = subprocess.check_output(
            ["cc", f"-I{includedir}", "-dM", "-E", "-x", "c", "-"],
            input="#include <openssl/ssl.h>\n",
            text=True,
        ).splitlines()
        if f'#define OPENSSL_VERSION_STR "{self.version}"' not in macros:
            raise ConanInvalidConfiguration(
                f"Expected system OpenSSL {self.version} headers"
            )
        self.options.no_des = any(
            line.startswith("#define OPENSSL_NO_DES ") for line in macros
        )

    def package_id(self):
        # The cached package contains links to this distribution's install layout.
        self.info.conf.define(
            "user.milvus:system_openssl_dirs", [str(p) for p in self._system_dirs]
        )

    def package(self):
        # Arrow and curl require a prefix. Link only the requested major ABI.
        prefix = Path(self.package_folder)
        includedir, libdir = self._system_dirs
        (prefix / "include").mkdir()
        (prefix / "include" / "openssl").symlink_to(includedir / "openssl")
        (prefix / "lib").mkdir()
        for lib in ("libssl", "libcrypto"):
            (prefix / "lib" / f"{lib}.so").symlink_to(libdir / f"{lib}.so.3")
        # Folly requests CONFIG mode but also consumes FindOpenSSL's legacy variables.
        save(
            self,
            prefix / "FindSystemOpenSSL.cmake",
            'set(OPENSSL_ROOT_DIR "${CMAKE_CURRENT_LIST_DIR}")\n'
            'include("${CMAKE_ROOT}/Modules/FindOpenSSL.cmake")\n',
        )

    def package_info(self):
        self.cpp_info.set_property("cmake_file_name", "OpenSSL")
        self.cpp_info.set_property("cmake_find_mode", "both")
        self.cpp_info.set_property("cmake_build_modules", ["FindSystemOpenSSL.cmake"])
        for name, target in (("ssl", "SSL"), ("crypto", "Crypto")):
            component = self.cpp_info.components[name]
            component.set_property("cmake_target_name", f"OpenSSL::{target}")
            component.set_property("pkg_config_name", f"lib{name}")
            component.libs = [name]
        self.cpp_info.components["ssl"].requires = ["crypto"]
