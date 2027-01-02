import json
import os
import tempfile

from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
from conan.tools.cmake import CMakeDeps, CMakeToolchain
from conan.tools.files import copy
from milvus_tsan import MANIFEST, dependency_manifest

required_conan_version = ">=2.0"


class MilvusConan(ConanFile):
    settings = "os", "compiler", "build_type", "arch"
    requires = (
        # c0f76d7b forces <cstdint> for gcc-16 (milvus-io/conanfiles#265).
        "rocksdb/6.29.5@milvus/dev#c0f76d7bafd329c33af244b7df40ecb9",
        "onetbb/2021.9.0#f9d7a3aa294ac4a594a93f9b4c7f272d",
        "zstd/1.5.5#70dc5eb8ea16708fc946fbac884c507e",
        # 468ab7fc is the current @milvus/dev revision: compiler fixes for
        # gcc-14/15/16 + clang-17/21/22/23 (milvus-io/conanfiles#272/#273/#274),
        # requires thrift from @milvus/dev (#285), and backports GH-35692
        # nullable FixedSizeList parquet reads (#316).
        "arrow/17.0.0@milvus/dev#468ab7fc880f40c4a57ad7d5dad80729",
        "libevent/2.1.12#95065aaefcd58d3956d6dfbfc5631d97",
        "googleapis/cci.20221108#4553d68a2429cc0fff7d2bab4e5b3ea9",
        "gtest/1.13.0#2cf98fac7337eb73fc4ee839dbcd4468",
        # 1.7.0/1.8.3 fail on macOS clang-22/23; 1.9.5 passes the full matrix.
        "benchmark/1.9.5@milvus/dev#91c246a70f4a452b7f1fce9842b966d8",
        # 19954250 adds the missing <cstdint> include for gcc-16
        # (milvus-io/conanfiles#264).
        "yaml-cpp/0.7.0@milvus/dev#19954250291a97161a696565d8c4a34d",
        "marisa/0.2.6#a1352b20c0c6c48fee4968584ffef631",
        "metis/5.2.1#85cfe7ee0dfc0cba7c0334e92efcbbc6",
        "glog/0.7.1#a306e61d7b8311db8cb148ad62c48030",
        "gflags/2.2.2#7671803f1dc19354cc90bd32874dcfda",
        "double-conversion/3.3.0#640e35791a4bac95b0545e2f54b7aceb",
        # 162fb54a carries the armcrypto pragma fix for clang-17 arm64
        # (milvus-io/conanfiles#276/#281); folly/2026 requires libsodium from
        # @milvus/dev, so the direct requirement shares the channel/revision.
        "libsodium/1.0.19@milvus/dev#162fb54a6fe40b309e6f0028a40ad197",
        "xsimd/9.0.1#51df19a2d512f70597105ee2a2d21916",
        "xz_utils/5.4.5#fc4e36861e0a47ecd4a40a00e6d29ac8",
        "prometheus-cpp/1.2.4#0918d66c13f97acb7809759f9de49b3f",
        "google-cloud-cpp/2.28.0@milvus/dev#468918b43cec43624531a0340398cf43",
        # 130f7c74 reverts the conanfiles#232 STL_VERSION propagation
        # (milvus-io/conanfiles#307), restoring the prior compile behavior.
        "opentelemetry-cpp/1.23.0@milvus/dev#130f7c74648bcd0cf6a3a141387e5539",
        # 6c379d3b requires cyrus-sasl from the @milvus/dev channel carrying
        # the clang-22+ pointer-type fixes (milvus-io/conanfiles#283/#280); it
        # also carries the sasl_cyrus option (#230) used by FIPS builds.
        "librdkafka/2.6.1@milvus/dev#6c379d3b319098735c5860c7b85470e5",
        "roaring/3.0.0#25a703f80eda0764a31ef939229e202d",
        # Current recipe revision from the BUILD_MATRIX pin table.
        "crc32c/1.1.2#e907741ef3bbd6b14d75133d23cf9ce2",
        "simde/0.8.2#5e1edfd5cba92f25d79bf6ef4616b972",
        "xxhash/0.8.3#caa6d0af1b951c247922e38fbcebdbe6",
        "unordered_dense/4.4.0#6a855c992618cc4c63019109a2e47298",
        # 10ae1fba carries the macOS clang-23 fix (milvus-io/conanfiles#260) and
        # reentrant C API thread-safety fixes (milvus-io/conanfiles#329, #331).
        "geos/3.12.0@milvus/dev#10ae1fba79103c482a517da0504b32f1",
        "icu/74.2#cd1937b9561b8950a2ae6311284c5813",
        # ce1f01c7 carries the macOS clang-23 fix (milvus-io/conanfiles#263).
        "libavrocpp/1.12.1.1@milvus/dev#ce1f01c75fd37e4d265227499d2b2677",
    )

    default_options = {
        # SDK initialization must reach the same CRT state in every shared
        # library and executable. Static AWS archives create private copies.
        "aws-sdk-cpp/*:shared": True,
        "aws-crt-cpp/*:shared": True,
        "aws-c-*/*:shared": True,
        "aws-checksums/*:shared": True,
        "s2n/*:shared": True,
        "openssl/*:shared": True,
        "openssl/*:no_apps": True,
        "libevent/*:shared": True,
        "double-conversion/*:shared": True,
        "folly/*:shared": True,
        "librdkafka/*:shared": True,
        "librdkafka/*:zstd": True,
        "librdkafka/*:ssl": True,
        "librdkafka/*:sasl": True,
        "rocksdb/*:shared": True,
        "rocksdb/*:with_zstd": True,
        "arrow/*:filesystem_layer": True,
        "arrow/*:parquet": True,
        "arrow/*:compute": True,
        "arrow/*:with_re2": True,
        "arrow/*:with_zstd": True,
        "arrow/*:with_snappy": True,
        "arrow/*:with_lz4": True,
        "arrow/*:with_boost": True,
        "arrow/*:with_thrift": True,
        "arrow/*:with_jemalloc": False,
        "arrow/*:with_openssl": True,
        "arrow/*:shared": False,
        "arrow/*:with_azure": True,
        "arrow/*:with_s3": True,
        "arrow/*:encryption": True,
        "protobuf/*:shared": True,
        "grpc/*:shared": True,
        "grpc/*:secure": True,
        "aws-sdk-cpp/*:config": True,
        "aws-sdk-cpp/*:text-to-speech": False,
        "aws-sdk-cpp/*:transfer": False,
        "aws-sdk-cpp/*:s3-crt": True,
        "gtest/*:build_gmock": True,
        "boost/*:without_locale": False,
        "boost/*:without_test": True,
        "glog/*:with_gflags": True,
        "glog/*:shared": True,
        "prometheus-cpp/*:with_pull": False,
        "fmt/*:header_only": False,
        "openblas/*:dynamic_arch": True,
        "openblas/*:shared": False,
        "metis/*:with_64bit_types": True,
        "onetbb/*:tbbmalloc": False,
        "onetbb/*:tbbproxy": False,
        "gflags/*:shared": True,
        "gdal/*:shared": False,
        "gdal/*:fPIC": True,
        "icu/*:shared": False,
        "icu/*:data_packaging": "library",
        "xz_utils/*:shared": True,
        "openblas/*:use_openmp": True,
        "opentelemetry-cpp/*:with_stl": True,
    }

    def configure(self):
        if self.settings.arch not in ("x86_64", "x86"):
            try:
                del self.options["folly"].use_sse4_2
            except Exception:
                pass
        if self.settings.os == "Macos":
            # abseil static linking on macOS (previously shared for X86 compat)
            self.options["arrow"].with_jemalloc = False
            # Use OpenSSL for libcurl on macOS
            self.options["libcurl"].with_ssl = "openssl"
        self.options["arrow"].with_azure = True

    @property
    def _system_openssl_ref(self):
        version = self.conf.get("user.milvus:system_openssl_version")
        # Conan's default shared-library package IDs discard the patch number.
        # Keep it in the channel so a consumer cannot reuse newer ELF symbols.
        return f"openssl/{version}@milvus/system-{version}" if version else None

    def requirements(self):
        if self.settings.os == "Linux":
            self.requires("liburing/2.15#2c9d8dc5161de877c6542b1e1327cee9", force=True)
        # Public necessary-literal API; Arrow and gRPC must use the same RE2.
        self.requires(
            "re2/20230301-milvus-regex1@milvus/dev#836c4df4da0690eb2122225b136b04b2",
            force=True,
        )
        # force=True: override transitive dependency versions (same behavior as Conan 1)
        # In Conan 1.x, the consumer's requires implicitly override transitive versions.
        # In Conan 2.x, force=True must be explicit.
        # b28dcffa carries the boost::json emplace UB fix for gcc-15/16
        # (milvus-io/conanfiles#270), published on the @milvus/dev channel.
        self.requires("boost/1.83.0@milvus/dev#b28dcffaf033d2578693838cde973f64", force=True)
        self.requires(
            self._system_openssl_ref
            or "openssl/3.5.10#da9860195189fb3a5812dc3243ec7869",
            force=True,
        )
        self.requires(
            "protobuf/5.27.0@milvus/dev#42f031a96d21c230a6e05bcac4bdd633", force=True
        )
        self.requires(
            "grpc/1.67.1@milvus/dev#efeaa484b59bffaa579004d5e82ec4fd", force=True
        )
        self.requires("zlib/1.3.1#8045430172a5f8d56ba001b14561b4ea", force=True)
        self.requires("libcurl/8.24.0#75336af317af632be595d8700886c823", force=True)
        self.requires(
            "nlohmann_json/3.11.3#ffb9e9236619f1c883e36662f944345d", force=True
        )
        self.requires("abseil/20250127.0#481edcc75deb0efb16500f511f0f0a1c", force=True)
        # 9e6db8ce carries the macOS clang-23 fix (milvus-io/conanfiles#224/#251).
        self.requires("fmt/11.2.0@milvus/dev#9e6db8ce0c09fbec6b24e461cf520c53", force=True)
        # 7af84eb7 is the current @milvus/dev revision (conanfiles BUILD_MATRIX):
        # carries the clang-23 libc++ include fixes (milvus-io/conanfiles#252/#253)
        # and requires libsodium from @milvus/dev (#281), picking up the armcrypto
        # pragma fix for clang-17. The folly async exception hooks stay out of
        # libfolly, as before.
        self.requires(
            "folly/2026.04.20.00@milvus/dev#7af84eb7ee82c6db7a4d659999b8f586",
            force=True,
        )
        # libbson only (BSON C library) for JSON stats — NOT the full mongo-c-driver.
        # Drops libmongoc/mongocxx/utf8proc; see src/common/bson_shim.h.
        # 09af4e47 declares the clang/macOS build boundaries
        # (milvus-io/conanfiles#245).
        self.requires("libbson/1.30.6@milvus/dev#09af4e47c4546ffddb249ae723690221")
        # azure-sdk-for-cpp is a transitive dep of Arrow, but must be declared
        # as a direct dep so CMakeDeps generates standalone cmake config files.
        # Without this, find_package(Azure) can't find include directories.
        self.requires(
            "azure-sdk-for-cpp/1.16.4@milvus/dev#f59f3561b92b3ca583202d6d93faa932",
            force=True,
        )
        self.requires(
            "aws-sdk-cpp/1.11.921@milvus/dev#1cae1f8e6ea5904a8f6fdb39a1d2b958",
            force=True,
        )
        # Tests call CRT APIs directly. A direct requirement exposes its link
        # libraries even when the shared SDK hides transitive libraries.
        # Keep this version in sync with the SDK recipe; do not force it, so
        # an incompatible SDK upgrade produces a Conan dependency conflict.
        self.requires("aws-crt-cpp/0.44.3#43f6408847655d35224320f4774bfcb9")
        # milvus-storage uses native CRT APIs directly. Shared SDK libraries
        # do not expose their transitive link dependencies to consumers.
        self.requires("aws-c-auth/1.0.2#f587952f127cc579b90265a0f35056df")
        self.requires("aws-c-io/1.1.1#2dd777871cf93ce4f35ba714a1ba87ef")
        self.requires("aws-c-http/1.1.1#4ebd9cad4c949ed136f95419ce0ceee3")
        self.requires("aws-c-s3/1.5.1#41f018ea69dd13668a2ffe76d0731742")
        # milvus-io/conanfiles#330 keeps AWS-LC private to CRT's s2n backend.
        if self.conf.get("user.milvus:fips", default=False, check_type=bool):
            self.requires("s2n/1.7.13@milvus/fips#fb426dd35c384b7e5a8779ec314b3c35", override=True)
        else:
            self.requires("s2n/1.7.13@milvus/dev#a2e265cdf6cf858bcf836fabc4f86d9a", override=True)
        # Force snappy/lz4 versions to override Arrow's older transitive deps
        # (arrow/*:with_snappy and arrow/*:with_lz4 are enabled for Parquet decoding)
        self.requires("snappy/1.2.1#b940695c64ccbff63c1aabd4b1eee3f3", force=True)
        # Current recipe revision from the BUILD_MATRIX pin table.
        self.requires("lz4/1.10.0#f4836e8d9bc5064ae6577f9c44b34e14", force=True)
        # Pin rapidjson to the newest cci snapshot. Arrow 17 pulls an older
        # rapidjson transitively, which fails to compile under clang 19 (libc++ 19).
        # force=True overrides Arrow's transitive version.
        self.requires(
            "rapidjson/cci.20230929#0a3982e5f4fa453a9b9cd0dd5b1dcb3a", force=True
        )
        if self.settings.os == "Linux":
            self.requires("openblas/0.3.30")
        if self.settings.os != "Macos":
            self.requires("libunwind/1.8.1#748a981ace010b80163a08867b732e71")
        # libiconv 1.17 from conan-center declares `extern size_t mbrtowc();`
        # (no prototype) in loop_wchar.h, which collides with glibc's wchar.h
        # under gcc-15 (`conflicting types for 'mbrtowc'`). 30f40c5 drops that
        # declaration (milvus-io/conanfiles#184). force=True overrides the
        # transitive version pulled in via boost locale / gdal / arrow.
        self.requires(
            "libiconv/1.17@milvus/dev#30f40c59641012651660178cbf7fbe23",
            force=True,
        )

    def validate(self):
        # Profiles and command-line options can override default_options.
        # Reject a partially static runtime before generating linker inputs.
        system_openssl = self._system_openssl_ref
        ref = self.dependencies["openssl"].ref
        if system_openssl and str(ref) != system_openssl:
            raise ConanInvalidConfiguration(
                f"WITH_SSL=system requires {system_openssl}, got {ref}"
            )
        for dep in self.dependencies.host.values():
            if dep.ref.name.startswith("aws-") and not dep.options.get_safe("shared"):
                raise ConanInvalidConfiguration(
                    f"{dep.ref.name} must use shared=True: Milvus requires a single AWS runtime"
                )

    def generate(self):
        manifest = None
        if self.conf.get("user.milvus:tsan_runtime_dependencies", default=False):
            manifest = dependency_manifest(self.dependencies.host.values())
        deps = CMakeDeps(self)
        # Set cmake file names to match what downstream projects expect
        deps.set_property("libavrocpp", "cmake_file_name", "libavrocpp")
        deps.set_property("libavrocpp", "cmake_target_name", "libavrocpp::libavrocpp")
        deps.generate()
        tc = CMakeToolchain(self)
        openssl = self.dependencies["openssl"]
        system_openssl = self._system_openssl_ref
        if system_openssl:
            # cgo uses this same prefix for its compiler and linker flags.
            with tempfile.TemporaryDirectory(dir=self.generators_folder) as tmp:
                link = os.path.join(tmp, "system-openssl")
                os.symlink(openssl.package_folder, link)
                os.replace(link, os.path.join(self.generators_folder, "system-openssl"))
        tc.variables["MILVUS_CONAN_SANITIZER"] = self.conf.get(
            "user.milvus:sanitizer", default="none"
        )
        tc.generate()
        # Copy shared libraries (replaces imports() from Conan 1)
        # In Conan 1, imports() dst="lib" was relative to the build dir (cmake_build/).
        # In Conan 2, we use generators_folder (cmake_build/conan/) parent to get cmake_build/lib.
        build_dir = os.path.join(self.generators_folder, "..")
        for dep in self.dependencies.values():
            if system_openssl and dep.ref.name == "openssl":
                # The runtime image supplies these libraries.
                continue
            if dep.package_folder:
                copy(
                    self,
                    "*.so*",
                    src=os.path.join(dep.package_folder, "lib"),
                    dst=os.path.join(build_dir, "lib"),
                )
                copy(
                    self,
                    "*.dylib",
                    src=os.path.join(dep.package_folder, "lib"),
                    dst=os.path.join(build_dir, "lib"),
                )
                copy(
                    self,
                    "*.dll",
                    src=os.path.join(dep.package_folder, "lib"),
                    dst=os.path.join(build_dir, "lib"),
                )
                copy(
                    self,
                    "*",
                    src=os.path.join(dep.package_folder, "bin"),
                    dst=os.path.join(build_dir, "bin"),
                )
                copy(
                    self,
                    "*.proto",
                    src=os.path.join(dep.package_folder, "include"),
                    dst=os.path.join(build_dir, "include"),
                )
        if manifest is not None:
            with open(os.path.join(build_dir, "lib", MANIFEST), "w") as output:
                json.dump(manifest, output, indent=2)
