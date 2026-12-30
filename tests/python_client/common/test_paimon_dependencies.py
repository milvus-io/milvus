"""Offline tests for preparing the Paimon fixture generator's Maven cache."""

import json
import os
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from common.common_type import CaseLabel
from common.paimon_fixture import FixtureBundle
from scripts.paimon import build_fixtures

pytestmark = pytest.mark.tags(CaseLabel.L1)


@pytest.mark.parametrize(
    "manifest",
    [
        {},
        [],
        [{"path": "org/example.jar"}],
        [{"path": "../outside.jar", "sha256": "a" * 64}],
        [{"path": "org/example.jar", "sha256": "not-a-digest"}],
        [{"path": "org/example.jar", "sha256": "a" * 64}, {"path": "other/example.jar", "sha256": "b" * 64}],
    ],
)
def test_invalid_maven_requirements(tmp_path, manifest):
    path = tmp_path / "requirements-maven.json"
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="Maven"):
        build_fixtures.load_artifacts(path)


@pytest.fixture
def maven_repository(tmp_path, monkeypatch):
    repository = tmp_path / "repository"
    cache = tmp_path / "cache"
    jars = [repository / "org/z.jar", repository / "org/a.jar"]
    jars[0].parent.mkdir(parents=True)
    entries = []
    for jar in jars:
        jar.write_bytes(jar.name.encode())
        entries.append(
            {"path": jar.relative_to(repository).as_posix(), "sha256": build_fixtures.sha256(jar.read_bytes())}
        )
    manifest = tmp_path / "requirements-maven.json"
    manifest.write_text(json.dumps(entries))
    artifacts = build_fixtures.load_artifacts(manifest)
    assert list(artifacts) == ["org/z.jar", "org/a.jar"]
    monkeypatch.setattr(build_fixtures, "ARTIFACTS", artifacts)
    monkeypatch.setattr(build_fixtures, "jdk17", lambda home: True)
    monkeypatch.setenv("PAIMON_MAVEN_REPOSITORY", repository.as_uri())
    monkeypatch.setenv("PAIMON_DEPENDENCY_CACHE", str(cache))
    return cache, jars


def test_prepare_and_reuse_maven_cache(maven_repository, monkeypatch):
    cache, jars = maven_repository
    monkeypatch.setattr(build_fixtures, "check_format_packages", lambda: pytest.fail("unexpected format check"))
    monkeypatch.setattr(sys, "argv", ["build_fixtures.py", "--dependencies-only"])

    build_fixtures.main()
    for jar in jars:
        assert (cache / jar.name).read_bytes() == jar.read_bytes()
        jar.unlink()

    build_fixtures.dependencies(cache)
    (cache / jars[1].name).write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="cached dependency digest mismatch"):
        build_fixtures.dependencies(cache)


def test_output_preserves_manifest_classpath_order(maven_repository, tmp_path, monkeypatch):
    cache, jars = maven_repository
    expected = [str(cache / jar.name) for jar in jars]
    run = Mock()
    monkeypatch.setattr(build_fixtures.subprocess, "run", run)
    monkeypatch.setattr(build_fixtures.importlib.metadata, "version", build_fixtures.FORMAT_PACKAGES.__getitem__)
    monkeypatch.setitem(sys.modules, "vortex_fixture", Mock())
    monkeypatch.setattr(sys, "argv", ["build_fixtures.py", "--output", str(tmp_path / "bundle.zip")])

    build_fixtures.main()

    javac, *java_calls = [call.args[0] for call in run.call_args_list]
    assert Path(javac[0]).name == "javac"
    assert javac[javac.index("-cp") + 1].split(os.pathsep) == expected
    classes = javac[javac.index("-d") + 1]
    assert len(java_calls) == len(build_fixtures.SCENARIOS)
    for java in java_calls:
        assert Path(java[0]).name == "java"
        assert java[java.index("-cp") + 1].split(os.pathsep) == [*expected, classes]


def test_bad_download_is_not_published(tmp_path):
    source = tmp_path / "source.jar"
    target = tmp_path / "cached.jar"
    expected = build_fixtures.sha256(b"complete")
    source.write_bytes(b"partial")
    with pytest.raises(ValueError, match="dependency digest mismatch: cached.jar"):
        build_fixtures.dependency(source.as_uri(), expected, target)
    assert list(tmp_path.iterdir()) == [source]

    source.write_bytes(b"complete")
    build_fixtures.dependency(source.as_uri(), expected, target)
    assert target.read_bytes() == b"complete"


def test_bundle_checks_reader_and_writer_against_pinned_jar(tmp_path, monkeypatch):
    artifacts = {
        "org/apache/paimon/paimon-bundle/9.0/paimon-bundle-9.0.jar": "a" * 64,
        "org/example/helper.jar": "c" * 64,
    }
    monkeypatch.setattr(build_fixtures, "ARTIFACTS", artifacts)
    root = tmp_path / "generated"
    stage = root / "append/s1"
    snapshot = stage / "table/snapshot/snapshot-1"
    snapshot.parent.mkdir(parents=True)
    snapshot.write_text(json.dumps({"id": 1}))
    provenance = {"generator_sha256": "b" * 64, "artifacts": artifacts, "classpath": list(artifacts)}
    (root / "provenance.json").write_text(json.dumps(provenance))
    oracle = {
        "generator_sha256": provenance["generator_sha256"],
        "snapshot_id": 1,
        "writer": "org.apache.paimon:paimon-bundle:9.0",
        "reader": "Paimon Java 9.0 pinned batch reader",
        "rows": [],
    }
    output = tmp_path / "bundle.zip"

    def package(metadata):
        (stage / "oracle.json").write_text(json.dumps(metadata))
        build_fixtures.bundle(root, output)
        return FixtureBundle(output)

    assert package(oracle).metadata("append", "s1")["snapshot_id"] == 1
    for key in ("writer", "reader"):
        with pytest.raises(ValueError, match="does not match pinned Paimon"):
            package({**oracle, key: oracle[key].replace("9.0", "8.0")})

    provenance["classpath"].reverse()
    (root / "provenance.json").write_text(json.dumps(provenance))
    with pytest.raises(ValueError, match="different Java artifacts"):
        build_fixtures.bundle(root, output)
