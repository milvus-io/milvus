#!/usr/bin/env bash
# Build Kiwi 0.26.0 and install the verified CoNGram base dictionary.
# Usage: scripts/prepare_kiwi.sh DICT_ROOT LIB_DIR [LOCAL_ARCHIVES_DIR]
#        scripts/prepare_kiwi.sh --library-only NEW_PACKAGE_DIR [LOCAL_ARCHIVES_DIR]
# Destinations must be operator-owned and separate from uploaded resources.
# Requires Python 3, tar, CMake, a C++17 compiler and curl (online only).
# Offline builds take MILVUS_KIWI_ARCHIVES_DIR or a final directory argument.
# Library-only packaging needs the five pinned source archives, never model.tgz.
set -euo pipefail
python3 - "$@" <<'PY'
import ctypes
import hashlib
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile

if len(sys.argv) not in (3, 4) or not all(sys.argv[1:]):
    sys.exit("usage: scripts/prepare_kiwi.sh (DICT_ROOT LIB_DIR | --library-only NEW_PACKAGE_DIR) [LOCAL_ARCHIVES_DIR]")

version = "0.26.0"
library_only = sys.argv[1] == "--library-only"
lib_dir = Path(sys.argv[2]).absolute()
model = None if library_only else Path(sys.argv[1]).resolve() / "kiwi" / version
archives = sys.argv[3] if len(sys.argv) == 4 else os.environ.get("MILVUS_KIWI_ARCHIVES_DIR")
cache = Path(archives) if archives else None
if not cache and os.environ.get("CARGO_NET_OFFLINE", "").lower() in ("1", "on", "true"):
    sys.exit("Offline Kiwi builds require MILVUS_KIWI_ARCHIVES_DIR or LOCAL_ARCHIVES_DIR")
if sys.platform == "darwin":
    lib_name = f"libkiwi.{version}.dylib"
elif sys.platform.startswith("linux"):
    lib_name = f"libkiwi.so.{version}"
else:
    sys.exit("Kiwi installation supports macOS and Linux")
library = lib_dir / lib_name
for target in ((lib_dir,) if library_only else (model, library)):
    if target.exists() or target.is_symlink():
        sys.exit(f"Refusing to overwrite {target}")

# The source archives correspond to the v0.26.0 tag and its submodule SHAs.
# https://github.com/bab2min/Kiwi/tree/v0.26.0/third_party
sources = {
    "kiwi.tar.gz": (
        "https://codeload.github.com/bab2min/Kiwi/tar.gz/refs/tags/v0.26.0",
        "8b80aef1e4c4d1861c0cbcbfd53335c48318041a0d48e2a84631c532c7ae3254"),
    "cpp-btree.tar.gz": (
        "https://codeload.github.com/bab2min/cpp-btree/tar.gz/226ce3aed24702bef1b03dba4b3cb55bc0bf31dd",
        "ff3e69bee305055e344312989a88aff4605855efc3596abc1fda2353b40de0ac"),
    "eigen.tar.gz": (
        "https://gitlab.com/libeigen/eigen/-/archive/3147391d946bb4b6c68edd901f2add6ac1f31f8c/eigen-3147391d946bb4b6c68edd901f2add6ac1f31f8c.tar.gz",
        "0c8c490764f9c2a793133491adca0cd073b73e0bde965c68cbe58d91b5ed4261"),
    "json.tar.gz": (
        "https://codeload.github.com/nlohmann/json/tar.gz/55f93686c01528224f448c19128836e7df245f72",
        "67f4cdd9ca930c9c1e130af4a437c7fc98fab77a2846fc2d2a14b4943831f8ef"),
    "streamvbyte.tar.gz": (
        "https://codeload.github.com/fast-pack/streamvbyte/tar.gz/862c2e7a4c39717b5a6e590c8a784bcd7924b20b",
        "848c7a65c1fabd7ac29ed0bb1816e257f2e90bfbbd590b1fa4c1d81c9cf1692f"),
    "model.tgz": (
        "https://github.com/bab2min/Kiwi/releases/download/v0.26.0/kiwi_model_v0.26.0_base.tgz",
        "544210d3570ab29d7de1bc9b0f386a7bc1858c795a7ae0db7b0000671aabe198"),
}

if library_only:
    del sources["model.tgz"]

with tempfile.TemporaryDirectory() as scratch:
    scratch = Path(scratch)
    src, build, data = scratch / "src", scratch / "build", scratch / "data"
    for name, (url, expected) in sources.items():
        archive = scratch / name
        if cache is not None:
            if not (cache / name).is_file():
                sys.exit(f"Missing Kiwi archive: {cache / name}")
            shutil.copyfile(cache / name, archive)
        else:
            subprocess.run(["curl", "--fail", "--silent", "--show-error", "--location",
                            "--retry", "3", "--proto", "=https", "-o", archive, url], check=True)
        digest = hashlib.sha256()
        with archive.open("rb") as f:
            for block in iter(lambda: f.read(1024 * 1024), b""):
                digest.update(block)
        if digest.hexdigest() != expected:
            sys.exit(f"Kiwi SHA-256 mismatch for {name}")
        dest = {"kiwi.tar.gz": src, "model.tgz": data}.get(name, src / "third_party" / name.split(".")[0])
        dest.mkdir(parents=True, exist_ok=True)
        depth = 3 if dest == data else 1
        subprocess.run(["tar", "-xzf", archive, f"--strip-components={depth}", "-C", dest], check=True)

    subprocess.run(["cmake", "-S", src, "-B", build, "-DCMAKE_BUILD_TYPE=Release",
                    "-DCMAKE_POLICY_VERSION_MINIMUM=3.5", "-DKIWI_BUILD_DYNAMIC=ON",
                    "-DKIWI_USE_CPUINFO=OFF", "-DKIWI_USE_MIMALLOC=OFF", "-DKIWI_BUILD_CLI=OFF",
                    "-DKIWI_BUILD_EVALUATOR=OFF", "-DKIWI_BUILD_TEST=OFF",
                    "-DKIWI_BUILD_MODEL_BUILDER=OFF"], check=True)
    subprocess.run(["cmake", "--build", build, "--target", "kiwi", "--parallel",
                    os.environ.get("CMAKE_BUILD_PARALLEL_LEVEL", "4")], check=True)
    # Check the native ABI in the builder, before publishing any files.
    native = ctypes.CDLL(str(build / lib_name))
    native.kiwi_version.restype = ctypes.c_char_p
    if native.kiwi_version() != version.encode():
        sys.exit("Unexpected Kiwi library version")
    data.mkdir(exist_ok=True)
    for notice in ("LICENSE", "NOTICE", "third_party/json/LICENSE.MIT", "third_party/eigen/COPYING.MPL2"):
        shutil.copyfile(src / notice, data / Path(notice).name)

    if library_only:
        for dependency in ("cpp-btree", "streamvbyte"):
            shutil.copyfile(src / "third_party" / dependency / "LICENSE", data / f"LICENSE.{dependency}")
        # Keep the exact source locations with the packaged third-party notices.
        (data / "SOURCES").write_text("".join(f"{url}  sha256:{sha}\n" for url, sha in sources.values()))
        lib_dir.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=lib_dir.parent) as stage:
            ready = Path(stage) / "kiwi"
            ready.mkdir()
            shutil.copytree(data, ready / "licenses")
            shutil.copy(build / lib_name, ready / lib_name)
            ready.rename(lib_dir)
        print(f"Installed Kiwi {version} library and notices in {lib_dir}")
        sys.exit(0)

    # Each artifact is staged on its destination filesystem. Publish the
    # model as a directory so a running process cannot see partial files.
    lib_dir.mkdir(parents=True, exist_ok=True)
    model.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=lib_dir) as libs, tempfile.TemporaryDirectory(dir=model.parent) as stage:
        tmp = Path(libs) / lib_name
        shutil.copy(build / lib_name, tmp)
        ready = Path(stage) / version
        shutil.copytree(data, ready)
        os.link(tmp, library)  # exclusive creation, including concurrent runs
        try:
            if model.exists() or model.is_symlink():
                sys.exit(f"Refusing to overwrite {model}")
            ready.rename(model)
        except BaseException:
            if library.exists() and tmp.samefile(library):
                library.unlink()
            raise

print(f"Installed Kiwi {version} model in {model}")
print("export MILVUS_KIWI_LIBRARY=" + shlex.quote(str(library)))
PY
