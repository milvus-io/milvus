"""Generate real Paimon tables and snapshot-pinned reader ground truth for this test run."""

import argparse
import fcntl
import hashlib
import importlib.metadata
import json
import os
import platform
import re
import shutil
import subprocess
import tarfile
import tempfile
import time
import urllib.request
import zipfile
from pathlib import Path

MAVEN_REQUIREMENTS = Path(__file__).resolve().parents[2] / "requirements-maven.json"


def load_artifacts(path):
    """Read pinned Maven paths in classpath order. The cache is flat."""

    entries = json.loads(path.read_text(encoding="utf8"))
    if not isinstance(entries, list) or not entries:
        raise ValueError(f"Expected a nonempty Maven artifact list in {path}")

    artifacts = {}
    filenames = set()
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"path", "sha256"}:
            raise ValueError("Each Maven artifact must specify path and sha256")
        relative, digest = entry["path"], entry["sha256"]
        if (
            not isinstance(relative, str)
            or "/" not in relative
            or not relative.endswith(".jar")
            or any(not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.+-]*", part) for part in relative.split("/"))
        ):
            raise ValueError(f"Invalid Maven JAR path: {relative}")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"Invalid SHA256 for Maven artifact: {relative}")
        name = Path(relative).name
        if name in filenames:
            raise ValueError(f"Duplicate Maven cache filename: {name}")
        filenames.add(name)
        artifacts[relative] = digest
    return artifacts


ARTIFACTS = load_artifacts(MAVEN_REQUIREMENTS)
SCENARIOS = {
    "smoke": ("append", 100, 1),
    "append": ("append", 4096, 1),
    "mor": ("mor", 4096, 1),
    "dv": ("dv", 4096, 1),
    "mixed": ("mixed", 4096, 1),
    "multi_bucket": ("mor", 4096, 4),
    "partitioned": ("partitioned", 100, 1),
    "wide": ("wide", 128, 1),
    "one": ("append", 1, 1),
    "bitmap64": ("bitmap64", 100, 1),
}
CORE_FIELDS = ["id", "label", "value", "embedding", "score", "new_embedding", "doc", "group_id"]


def sha256(data):
    return hashlib.sha256(data).hexdigest()


FORMAT_PACKAGES = {"pyarrow": "26.0.1", "vortex-data": "0.56.0", "fastavro": "1.13.1", "backports.zstd": "1.8.0"}
JDK_VERSION = "17.0.21.0.11"
JDK_SHA256 = {
    "x86_64": ("x64", "8f9a2ddb131ec5317419f2b0769240fe22ce27f8a0ae43f5346d53e1c8aec6a0"),
    "aarch64": ("aarch64", "33412bba53b912b21528150df7cf60c161d10fc3b7dae89cd5383d8f3c0362c0"),
}


def dependency(url, digest, target):
    if not target.exists():
        with (
            urllib.request.urlopen(url, timeout=120) as response,
            tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as output,
        ):
            temporary = Path(output.name)
            try:
                size = 0
                while chunk := response.read(1024 * 1024):
                    size += len(chunk)
                    if size > 512 * 1024 * 1024:
                        raise ValueError("dependency download exceeds size bound")
                    output.write(chunk)
                output.flush()
                with temporary.open("rb") as stream:
                    actual = hashlib.file_digest(stream, "sha256").hexdigest()
                if actual != digest:
                    raise ValueError(f"dependency digest mismatch: {target.name}")
                temporary.replace(target)
            finally:
                temporary.unlink(missing_ok=True)
    with target.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
            raise ValueError(f"cached dependency digest mismatch: {target}")


def jdk17(home):
    try:
        result = subprocess.run([str(home / "bin/javac"), "-version"], capture_output=True, text=True, timeout=15)
        return result.returncode == 0 and re.search(r"javac 17(?:\.|\s)", result.stdout + result.stderr) is not None
    except (OSError, subprocess.TimeoutExpired):
        return False


def check_format_packages():
    actual = {name: importlib.metadata.version(name) for name in FORMAT_PACKAGES}
    if actual != FORMAT_PACKAGES:
        raise RuntimeError(
            f"Paimon generation needs pinned format packages {FORMAT_PACKAGES}; installed {actual}. Install tests/python_client/requirements.txt"
        )


def dependencies(cache, requested_home=None):
    cache.mkdir(parents=True, exist_ok=True)
    with (cache / ".dependencies.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if requested_home:
            home = Path(requested_home)
            if not jdk17(home):
                raise RuntimeError(f"JDK17 with javac is required at {home}")
        else:
            compiler = shutil.which("javac")
            home = Path(compiler).resolve().parent.parent if compiler else Path("/nonexistent-jdk")
            if not jdk17(home):
                machine = platform.machine().lower()
                if platform.system() != "Linux" or machine not in JDK_SHA256:
                    raise RuntimeError(
                        "Install JDK17 or set PAIMON_JAVA_HOME; automatic dependency provisioning supports Linux x86_64/aarch64"
                    )
                arch, digest = JDK_SHA256[machine]
                home = cache / f"corretto-{JDK_VERSION}-{arch}"
                if not home.exists():
                    archive = cache / f"corretto-{JDK_VERSION}-{arch}.tar.gz"
                    dependency(
                        f"https://corretto.aws/downloads/resources/{JDK_VERSION}/amazon-corretto-{JDK_VERSION}-linux-{arch}.tar.gz",
                        digest,
                        archive,
                    )
                    with tempfile.TemporaryDirectory(dir=cache, prefix=".jdk-") as temporary:
                        with tarfile.open(archive) as tar:
                            tar.extractall(temporary, filter="data")
                        candidates = list(Path(temporary).glob("*/bin/javac"))
                        if len(candidates) != 1 or not jdk17(candidates[0].parent.parent):
                            raise RuntimeError("Downloaded JDK does not contain a working JDK17")
                        candidates[0].parent.parent.replace(home)
                if not jdk17(home):
                    raise RuntimeError(f"Cached JDK17 is invalid: {home}")
        repository = os.environ.get("PAIMON_MAVEN_REPOSITORY", "https://repo.maven.apache.org/maven2").rstrip("/")
        for relative, expected in ARTIFACTS.items():
            dependency(f"{repository}/{relative}", expected, cache / relative.rsplit("/", 1)[1])
    return home


def bundle(root, output):
    blobs = {}
    provenance = json.loads((root / "provenance.json").read_bytes())
    if provenance.get("artifacts") != ARTIFACTS or provenance.get("classpath") != list(ARTIFACTS):
        raise ValueError("generated fixture provenance has different Java artifacts")
    manifest = {
        "version": 1,
        "producer": "PaimonFixtures.java",
        "artifacts": ARTIFACTS,
        "generator_sha256": provenance["generator_sha256"],
        "provenance": provenance,
        "fixtures": {},
    }

    def put(data):
        digest = sha256(data)
        blobs[digest] = data
        return digest

    for scenario in sorted(root.iterdir()):
        if not scenario.is_dir():
            continue
        versions = {}
        fields = None
        for stage in sorted(scenario.iterdir()):
            if not (stage / "oracle.json").is_file():
                continue
            raw = (stage / "oracle.json").read_bytes()
            oracle = json.loads(raw)
            if oracle.get("generator_sha256") != provenance["generator_sha256"]:
                raise ValueError(f"oracle generator provenance mismatch: {stage}")
            current_fields = list(oracle["rows"][0]) if oracle["rows"] else fields or CORE_FIELDS
            fields = list(dict.fromkeys((fields or []) + current_fields))
            files = {}
            for path in sorted((stage / "table").rglob("*")):
                if not path.is_file():
                    continue
                data = path.read_bytes()
                # Table references must be relative; never rewrite binary metadata blindly.
                if str(root).encode() in data or b"file:/" in data:
                    raise ValueError(f"non-relocatable fixture file: {path}")
                files[path.relative_to(stage / "table").as_posix()] = put(data)
            # Deduplicate independently read row sets across writers/table layouts.
            # No row is regenerated from a formula or from Milvus output.
            oracle["rows_blob"] = put(json.dumps(oracle.pop("rows"), separators=(",", ":")).encode())
            versions[stage.name] = {
                "snapshot_id": oracle["snapshot_id"],
                "files": files,
                "oracle": put(json.dumps(oracle, separators=(",", ":")).encode()),
            }
        if versions:
            manifest["fixtures"][scenario.name] = {"dimension": 128, "fields": fields, "versions": versions}
    output.parent.mkdir(parents=True, exist_ok=True)
    # Compress this run-owned intermediate bundle; all rows came from the pinned reader.
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_LZMA) as archive:
        archive.writestr("manifest.json", json.dumps(manifest, sort_keys=True, separators=(",", ":")))
        for digest, data in sorted(blobs.items()):
            entry = zipfile.ZipInfo(f"blobs/{digest}", date_time=(2026, 1, 1, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_LZMA
            archive.writestr(entry, data)
    print(
        f"Wrote {output}: {len(manifest['fixtures'])} fixtures, "
        f"{len(blobs)} verified blobs, {output.stat().st_size} bytes"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-home", type=Path, default=os.environ.get("PAIMON_JAVA_HOME"))
    parser.add_argument(
        "--cache",
        type=Path,
        default=Path(os.environ.get("PAIMON_DEPENDENCY_CACHE", "~/.cache/milvus-paimon-dependencies")).expanduser(),
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--output", type=Path)
    action.add_argument(
        "--dependencies-only", action="store_true", help="Prepare JDK17 and Maven JARs without generating tables"
    )
    args = parser.parse_args()
    started = time.monotonic()
    if not args.dependencies_only:
        check_format_packages()
    home = dependencies(args.cache, args.java_home)
    if args.dependencies_only:
        return
    dependency_seconds = time.monotonic() - started
    java, javac = str(home / "bin/java"), str(home / "bin/javac")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    source = Path(__file__).with_name("PaimonFixtures.java")
    with tempfile.TemporaryDirectory(dir=args.output.parent, prefix=".generation-") as temporary:
        work = Path(temporary)
        classes = work / "classes"
        classes.mkdir()
        jars = list(ARTIFACTS)
        classpath = os.pathsep.join(str(args.cache / Path(relative).name) for relative in jars)
        subprocess.run([javac, "-cp", classpath, "-d", str(classes), str(source)], check=True, timeout=120)
        generated = work / "generated"
        generated.mkdir()
        provenance = {
            "generator_sha256": sha256(source.read_bytes()),
            "packager_sha256": sha256(Path(__file__).read_bytes()),
            "converter_sha256": sha256(Path(__file__).with_name("vortex_fixture.py").read_bytes()),
            "artifacts": ARTIFACTS,
            "classpath": jars,
            "python_packages": {
                name: importlib.metadata.version(name)
                for name in ["pyarrow", "vortex-data", "fastavro", "backports.zstd"]
            },
        }
        (generated / "provenance.json").write_text(json.dumps(provenance, sort_keys=True), encoding="utf8")
        for name, (mode, rows, buckets) in SCENARIOS.items():
            command = [
                java,
                "-Xmx1g",
                "-Dorg.slf4j.simpleLogger.defaultLogLevel=error",
                "-Dpaimon.fixture.generator.sha256=" + provenance["generator_sha256"],
                "-cp",
                classpath + os.pathsep + str(classes),
                "PaimonFixtures",
                str(generated / name),
                mode,
                str(rows),
                str(buckets),
            ]
            subprocess.run(command, check=True, timeout=300)
        from vortex_fixture import convert_append_fixture

        convert_append_fixture(generated / "append", generated / "vortex")
        bundle(generated, args.output)
    print(
        json.dumps({"dependency_seconds": dependency_seconds, "total_seconds": time.monotonic() - started}), flush=True
    )


if __name__ == "__main__":
    main()
