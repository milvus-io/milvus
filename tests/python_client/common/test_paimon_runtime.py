"""Regression tests for diagnostics shared by Paimon fixture consumers."""

import subprocess
from unittest.mock import Mock

import pytest
from common import paimon_runtime


@pytest.mark.parametrize("log_mode", ["local", "ci", "invalid-ci-path"])
def test_generator_failure_preserves_output_for_later_workers(tmp_path, monkeypatch, log_mode):
    run_dir = tmp_path / "paimon-run"
    ci_logs = tmp_path / "ci-logs"
    expected_log = run_dir / "generation.log"
    if log_mode == "local":
        monkeypatch.delenv("CI_LOG_PATH", raising=False)
    else:
        monkeypatch.setenv("CI_LOG_PATH", str(ci_logs))
        if log_mode == "invalid-ci-path":
            ci_logs.touch()  # An existing file cannot serve as a log directory.
        else:
            expected_log = ci_logs / f"{run_dir.name}-generation.log"

    cause = "fixture generator failed to resolve a dependency"
    output = "starting fixture generator\n" + "progress\n" * 1000 + cause + "\n"

    def fail(_candidate, log):
        log.write(output)
        raise subprocess.CalledProcessError(1, ["fixture-generator"])

    generate = Mock(side_effect=fail)
    monkeypatch.setattr(paimon_runtime, "_generate", generate)

    for _ in range(2):
        with pytest.raises(RuntimeError, match=cause) as failure:
            paimon_runtime.generate_fixture_bundle(run_dir)
        assert str(expected_log) in str(failure.value)
        assert "starting fixture generator" not in str(failure.value)

    generate.assert_called_once()
    assert expected_log.read_text(encoding="utf8") == output
