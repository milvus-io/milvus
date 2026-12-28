import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from chaos import test_chaos_apply_multi_replicas as periodic


@pytest.fixture
def schedule(monkeypatch, tmp_path):
    now = 0
    starts = []

    def sleep(seconds):
        nonlocal now
        now += seconds

    resource = Mock()
    resource.create.side_effect = lambda config: starts.append(now)
    resource.list_all.return_value = {"items": []}
    runner = periodic.TestChaosApplyMultiReplicas()
    runner.chaos_configs = []
    runner.release_name = "test"
    runner.milvus_ns = "test"
    summary = tmp_path / "chaos_info.json"
    monkeypatch.setattr(periodic.constants, "CHAOS_INFO_SAVE_PATH", summary)
    monkeypatch.setattr(periodic, "time", SimpleNamespace(time=lambda: now))
    monkeypatch.setattr(periodic, "sleep", sleep)
    monkeypatch.setattr(periodic, "CusResource", lambda **kwargs: resource)
    monkeypatch.setattr(periodic.connections, "get_connection_addr", lambda alias: {})
    monkeypatch.setattr(runner, "_wait_recovery", lambda: ("ready", 0))

    def run(*, ready_at, workload="10m", fault="2m", components="querynode,streamingnode", template=None):
        def ready(**kwargs):
            sleep(ready_at)
            return {"deadline_ts": periodic.parse_duration(workload)}

        monkeypatch.setattr(periodic, "wait_signal_to_apply_chaos", ready)
        runner.test_chaos_apply_periodic(
            chaos_type="pod-failure",
            target_rgs="rg",
            chaos_duration=fault,
            chaos_interval="10m",
            request_duration=workload,
            chaos_mode="one",
            target_components=components,
            chaos_template=template,
            wait_signal=True,
            wait_signal_timeout=None,
            signal_file=None,
        )

    return SimpleNamespace(run=run, summary=summary, starts=starts, sleep=sleep, resource=resource)


@pytest.mark.parametrize(
    "ready_at,fault,components",
    [(4 * 60, "7m", "querynode"), (8 * 60, "2m", "querynode,streamingnode")],
)
def test_no_round_fits(schedule, ready_at, fault, components):
    with pytest.raises(AssertionError, match="No chaos injections completed"):
        schedule.run(ready_at=ready_at, fault=fault, components=components)
    assert schedule.starts == []
    summary = json.loads(schedule.summary.read_text())
    assert summary["total_rounds"] == summary["completed_injections"] == 0


def test_default_twelve_hour_schedule(schedule):
    ready_at = (4 * 60 + 48) * 60
    deadline = 12 * 3600
    schedule.run(ready_at=ready_at, workload="12h")
    expected = []
    for start in range(ready_at, deadline, 10 * 60):
        if start + 4 * 60 <= deadline:
            expected.extend([start, start + 2 * 60])
    assert schedule.starts == expected
    assert json.loads(schedule.summary.read_text())["completed_injections"] == len(expected)


def test_cleanup_consumes_next_components_budget(schedule):
    schedule.resource.delete.side_effect = lambda name: schedule.sleep(1)
    schedule.run(ready_at=6 * 60)
    assert schedule.starts == [6 * 60]
    summary = json.loads(schedule.summary.read_text())
    assert summary["completed_injections"] == len(summary["records"][0]["steps"]) == 1


@pytest.mark.parametrize("use_template", [False, True])
def test_single_injection_fits_exactly(schedule, tmp_path, use_template):
    if use_template:
        template = tmp_path / "chaos.yaml"
        template.write_text('{"kind":"PodChaos","metadata":{"name":"custom"},"spec":{}}')
        schedule.run(ready_at=8 * 60, template=template)
    else:
        schedule.run(ready_at=8 * 60, components="")
    assert schedule.starts == [8 * 60]


@pytest.mark.parametrize("first_succeeds", [False, True])
def test_failed_round_records_completed_steps(schedule, first_succeeds):
    error = RuntimeError("creation failed")
    schedule.resource.create.side_effect = [None, error] if first_succeeds else [error]
    if first_succeeds:
        schedule.run(ready_at=6 * 60)
    else:
        with pytest.raises(AssertionError, match="No chaos injections completed"):
            schedule.run(ready_at=6 * 60)
    summary = json.loads(schedule.summary.read_text())
    assert summary["total_rounds"] == 1
    assert summary["records"][0]["error"] == str(error)
    assert summary["completed_injections"] == len(summary["records"][0]["steps"]) == int(first_succeeds)
