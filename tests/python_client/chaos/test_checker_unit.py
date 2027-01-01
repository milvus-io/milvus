import fcntl
import os
import threading
import time
from collections import Counter
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from chaos import checker as checker_mod
from chaos import recovery_continuation as rc_mod


def _make_stub_checker(monkeypatch, rows, text_fields=None, collection_name="test_coll", scale=100000):
    c = object.__new__(checker_mod.Checker)
    c.c_name = collection_name
    c.p_name = "_default"
    c.int64_field_name = "int64"
    c.scale = scale
    c.text_match_field_name_list = list(text_fields or [])
    c.word_freq = Counter()
    inserted = []
    describe_calls = []

    def fake_describe(name, timeout=None):
        describe_calls.append((name, timeout))
        return {"collection_name": name}

    def fake_insert(**kwargs):
        inserted.append(kwargs["data"])
        return {"insert_count": len(kwargs["data"])}

    c.milvus_client = SimpleNamespace(
        describe_collection=fake_describe,
        insert=fake_insert,
    )
    monkeypatch.setattr(
        checker_mod.cf,
        "gen_row_data_by_schema",
        lambda nb, schema: [dict(r) for r in rows[:nb]],
    )
    return c, inserted, describe_calls


def _make_stub_delete_checker(milvus_client):
    dc = object.__new__(checker_mod.DeleteChecker)
    dc.c_name = "del_coll"
    dc.p_name = "_default"
    dc.int64_field_name = "int64"
    dc.scale = 100000
    dc.text_match_field_name_list = []
    dc.word_freq = Counter()
    dc.query_expr = "int64 > 0"
    dc._keep_running = True
    dc._succ = 0
    dc._fail = 0
    dc.rsp_times = []
    dc.average_time = 0
    dc.fail_records = []
    dc.error_messages = set()
    dc.error_message_samples = {}
    dc._stats_lock = threading.Lock()
    dc._stats_epoch = 0
    dc._run_generation = 0
    dc.milvus_client = milvus_client
    return dc


def test_insert_data_monotonic_pks_without_sleep(monkeypatch):
    monkeypatch.setattr(checker_mod, "_last_insert_pk_by_scale", {})
    rows = [{"int64": 0, "text": f"doc {i}"} for i in range(5)]
    c, inserted, describe_calls = _make_stub_checker(monkeypatch, rows, text_fields=["text"])

    def fail_sleep(_seconds):
        raise AssertionError("insert_data should not call time.sleep")

    monkeypatch.setattr(checker_mod.time, "sleep", fail_sleep)
    monkeypatch.setattr(checker_mod.time, "time", lambda: 1700000000.0)
    monkeypatch.setattr(
        checker_mod.cf,
        "analyze_documents",
        lambda texts: Counter(word for t in texts for word in t.split()),
    )

    _, ok1 = c.insert_data(nb=3)
    _, ok2 = c.insert_data(nb=3)
    assert ok1 is True and ok2 is True

    pks1 = [r["int64"] for r in inserted[0]]
    pks2 = [r["int64"] for r in inserted[1]]
    assert pks1 == sorted(pks1) and len(set(pks1)) == 3
    assert pks2 == sorted(pks2) and len(set(pks2)) == 3
    assert pks2[0] > pks1[-1]
    assert c.word_freq["doc"] == 6
    assert describe_calls == [("test_coll", checker_mod.timeout), ("test_coll", checker_mod.timeout)]


def test_insert_data_disjoint_pks_across_shared_collection_checkers(monkeypatch):
    monkeypatch.setattr(checker_mod, "_last_insert_pk_by_scale", {})
    rows = [{"int64": 0} for _ in range(3000)]
    c1, inserted1, _ = _make_stub_checker(monkeypatch, rows, collection_name="shared_coll")
    c2, inserted2, _ = _make_stub_checker(monkeypatch, rows, collection_name="shared_coll")

    # 3000 rows at scale=100_000 spans 30ms; starting c2 only 10ms later must still yield disjoint PKs.
    now = [1700000000.000]
    monkeypatch.setattr(checker_mod.time, "time", lambda: now[0])

    _, ok1 = c1.insert_data(nb=3000)
    now[0] = 1700000000.010
    _, ok2 = c2.insert_data(nb=3000)
    assert ok1 is True and ok2 is True

    pks1 = [r["int64"] for r in inserted1[0]]
    pks2 = [r["int64"] for r in inserted2[0]]
    assert len(pks1) == 3000 and len(pks2) == 3000
    assert set(pks1).isdisjoint(pks2)
    assert pks2[0] > pks1[-1]


def test_insert_data_separates_watermarks_across_init_and_runtime_scales(monkeypatch):
    monkeypatch.setattr(checker_mod, "_last_insert_pk_by_scale", {})
    rows = [{"int64": 0} for _ in range(3)]
    # Checker.__init__ seeds at scale=1_000_000 and then switches to scale=100_000 for runtime inserts.
    c, inserted, _ = _make_stub_checker(monkeypatch, rows, scale=10**6)
    monkeypatch.setattr(checker_mod.time, "time", lambda: 1700000000.0)

    _, ok_seed = c.insert_data(nb=3)
    c.scale = 100000
    _, ok_runtime = c.insert_data(nb=3)
    assert ok_seed is True and ok_runtime is True

    seed_pks = [r["int64"] for r in inserted[0]]
    runtime_pks = [r["int64"] for r in inserted[1]]
    assert seed_pks == [1700000000000000, 1700000000000001, 1700000000000002]
    assert runtime_pks == [170000000000000, 170000000000001, 170000000000002]


def test_insert_data_preserves_schema_lookup_exception_for_setup_callers(monkeypatch):
    rows = [{"int64": 0}]
    c, _, _ = _make_stub_checker(monkeypatch, rows)

    def fail_describe(name, timeout=None):
        raise TimeoutError("describe_collection timed out during init")

    c.milvus_client.describe_collection = fail_describe
    with pytest.raises(TimeoutError, match="describe_collection timed out during init"):
        c.insert_data(nb=1)


def test_delete_checker_refill_stops_promptly_when_terminated(monkeypatch):
    monkeypatch.setattr(checker_mod, "timeout", 120)
    monkeypatch.setattr(checker_mod, "query_timeout", 5)

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(return_value=[]),
            delete=Mock(),
        )
    )
    refill_batches = []

    def fake_insert_data(nb=0, partition_name=None, **kwargs):
        refill_batches.append(nb)
        # Simulate stop signal arriving after the first chunk
        dc._keep_running = False
        return {"insert_count": nb}, True

    dc.insert_data = fake_insert_data
    res, ok = dc.run_task()
    assert res is None and ok is True
    assert refill_batches == [2000]
    dc.milvus_client.delete.assert_not_called()
    assert dc.milvus_client.query.call_count == 1
    assert dc.milvus_client.query.call_args.kwargs["timeout"] == 5


def test_delete_checker_uses_query_timeout_for_both_queries(monkeypatch):
    monkeypatch.setattr(checker_mod, "timeout", 120)
    monkeypatch.setattr(checker_mod, "query_timeout", 7)

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(side_effect=[[], [{"int64": 1}, {"int64": 2}]]),
            delete=Mock(),
        )
    )
    dc.insert_data = Mock(return_value=({"insert_count": 2000}, True))

    prep_err, prep_ok = dc.update_delete_expr()
    assert prep_err is None and prep_ok is True
    assert dc.milvus_client.query.call_count == 2
    assert [call.kwargs["timeout"] for call in dc.milvus_client.query.call_args_list] == [7, 7]
    assert dc.delete_expr == "int64 in [1, 2]"


def test_delete_checker_refill_stops_on_chunk_failure_and_records_statistics(monkeypatch):
    monkeypatch.setattr(checker_mod, "query_timeout", 5)
    recorded_requests = []
    monkeypatch.setattr(
        checker_mod.request_records,
        "insert",
        lambda op, coll, start, cost, result: recorded_requests.append((op, coll, result)),
    )

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(side_effect=[[{"int64": i} for i in range(1, 150)], []]),
            delete=Mock(return_value={"delete_count": 149}),
        )
    )
    refill_batches = []

    def failing_insert_data(nb=0, partition_name=None, **kwargs):
        refill_batches.append(nb)
        if len(refill_batches) == 2:
            return RuntimeError("insert rpc timeout"), False
        return {"insert_count": nb}, True

    dc.insert_data = failing_insert_data

    # First iteration succeeds, second iteration fails on refill chunk 2.
    _, ok1 = dc.run_task()
    res2, ok2 = dc.run_task()

    assert ok1 is True
    assert ok2 is False
    assert "insert rpc timeout" in str(res2)
    assert refill_batches == [2000, 2000]
    assert dc.milvus_client.query.call_count == 2
    assert dc.milvus_client.delete.call_count == 1
    assert dc._succ == 1
    assert dc._fail == 1
    assert dc.succ_rate() == 0.5
    assert len(dc.fail_records) == 1
    assert dc.fail_records[0][0] == "failure"
    assert recorded_requests == [
        ("delete_entities", "del_coll", "True"),
        ("delete_entities", "del_coll", "False"),
    ]


def test_delete_checker_query_timeout_counts_failure_with_start_timestamp(monkeypatch):
    monkeypatch.setattr(checker_mod, "query_timeout", 5)
    recorded_requests = []
    monkeypatch.setattr(
        checker_mod.request_records,
        "insert",
        lambda op, coll, start, cost, result: recorded_requests.append((op, coll, start, cost, result)),
    )

    now = [1700000100.0]
    perf = [10.0]
    monkeypatch.setattr(checker_mod.time, "time", lambda: now[0])
    monkeypatch.setattr(checker_mod.time, "perf_counter", lambda: perf[0])

    def query_side_effect(**kwargs):
        if len(recorded_requests) == 0:
            return [{"int64": i} for i in range(1, 150)]
        # Simulate query hanging for 5s before timing out.
        now[0] += 5.0
        perf[0] += 5.0
        raise TimeoutError("query deadline exceeded")

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(side_effect=query_side_effect),
            delete=Mock(return_value={"delete_count": 149}),
        )
    )

    _, ok1 = dc.run_task()
    res2, ok2 = dc.run_task()

    assert ok1 is True
    assert ok2 is False
    assert "query deadline exceeded" in str(res2)
    assert dc._succ == 1
    assert dc._fail == 1
    assert dc.succ_rate() == 0.5
    assert dc.milvus_client.delete.call_count == 1
    expected_start = datetime.fromtimestamp(1700000100.0).strftime("%Y-%m-%d %H:%M:%S.%f")
    assert recorded_requests[1] == ("delete_entities", "del_coll", expected_start, 5.0, "False")
    assert dc.fail_records[0][2] == expected_start
    assert dc.fail_records[0][3] == 1700000100.0


def test_delete_checker_skips_refill_insert_when_stopped_during_text_analysis(monkeypatch):
    monkeypatch.setattr(checker_mod, "timeout", 120)
    monkeypatch.setattr(checker_mod, "query_timeout", 5)
    monkeypatch.setattr(checker_mod.request_records, "insert", lambda *args, **kwargs: None)

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(return_value=[]),
            describe_collection=lambda name, timeout=None: {"collection_name": name},
            insert=Mock(),
            delete=Mock(),
        )
    )
    dc.text_match_field_name_list = ["text"]
    monkeypatch.setattr(
        checker_mod.cf,
        "gen_row_data_by_schema",
        lambda nb, schema: [{"int64": 0, "text": f"doc {i}"} for i in range(nb)],
    )

    def analyze_and_stop(texts):
        dc._keep_running = False
        return Counter({"doc": len(texts)})

    monkeypatch.setattr(checker_mod.cf, "analyze_documents", analyze_and_stop)

    res, ok = dc.run_task()
    assert res is None and ok is True
    dc.milvus_client.insert.assert_not_called()
    dc.milvus_client.delete.assert_not_called()
    assert dc._fail == 0


def test_delete_checker_shutdown_with_stalled_schema_lookup_timeout(monkeypatch):
    monkeypatch.setattr(checker_mod, "timeout", 0.15)
    monkeypatch.setattr(checker_mod, "query_timeout", 5)
    monkeypatch.setattr(checker_mod.request_records, "insert", lambda *args, **kwargs: None)

    lookup_started = threading.Event()
    describe_timeouts = []

    def stalled_describe(name, timeout=None):
        describe_timeouts.append(timeout)
        lookup_started.set()
        if timeout is None:
            raise AssertionError("describe_collection must receive a finite timeout")
        time.sleep(timeout)
        raise TimeoutError("describe_collection deadline exceeded")

    query_results = [[], [{"int64": i} for i in range(1, 150)]]
    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(side_effect=query_results),
            describe_collection=stalled_describe,
            insert=Mock(),
            delete=Mock(),
        )
    )

    def delete_once_and_stop(**kwargs):
        dc._keep_running = False
        return {"delete_count": 2}

    dc.milvus_client.delete.side_effect = delete_once_and_stop

    worker = threading.Thread(target=dc.keep_running, daemon=True)
    worker.start()
    try:
        assert lookup_started.wait(timeout=2.0)
    finally:
        dc.terminate()
        worker.join(timeout=2.0)

    assert not worker.is_alive()
    assert describe_timeouts == [0.15]
    dc.milvus_client.insert.assert_not_called()
    dc.milvus_client.delete.assert_not_called()
    assert dc.milvus_client.query.call_count == 1
    assert dc._fail == 0

    # Restarting the same checker after terminate() must start with clean stats (1/1 = 100%).
    dc._keep_running = True
    restarted_worker = threading.Thread(target=dc.keep_running, daemon=True)
    restarted_worker.start()
    restarted_worker.join(timeout=2.0)

    assert not restarted_worker.is_alive()
    assert dc.milvus_client.delete.call_count == 1
    assert dc._succ == 1
    assert dc._fail == 0
    assert dc.succ_rate() == 1.0
    assert dc.fail_records == []


def test_delete_checker_late_query_timeout_after_terminate_does_not_pollute_next_run(monkeypatch):
    monkeypatch.setattr(checker_mod, "timeout", 5)
    monkeypatch.setattr(checker_mod, "query_timeout", 5)
    monkeypatch.setattr(checker_mod.request_records, "insert", lambda *args, **kwargs: None)

    query_started = threading.Event()
    release_old_query = threading.Event()
    query_calls = 0

    def query_side_effect(**kwargs):
        nonlocal query_calls
        query_calls += 1
        if query_calls == 1:
            query_started.set()
            assert release_old_query.wait(timeout=2.0)
            raise TimeoutError("old query timed out after terminate")
        return [{"int64": i} for i in range(1, 150)]

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(side_effect=query_side_effect),
            insert=Mock(),
            delete=Mock(),
        )
    )

    def delete_once_and_stop(**kwargs):
        dc._keep_running = False
        return {"delete_count": 2}

    dc.milvus_client.delete.side_effect = delete_once_and_stop

    worker1 = threading.Thread(target=dc.keep_running, daemon=True)
    worker1.start()
    try:
        assert query_started.wait(timeout=2.0)
        dc.terminate()
        # Start the next run before the old blocked query even finishes timing out.
        dc._keep_running = True
        worker2 = threading.Thread(target=dc.keep_running, daemon=True)
        worker2.start()
        worker2.join(timeout=2.0)
        release_old_query.set()
        worker1.join(timeout=2.0)
    finally:
        dc._keep_running = False
        release_old_query.set()
        worker1.join(timeout=2.0)

    assert not worker1.is_alive()
    assert not worker2.is_alive()
    assert query_calls == 2
    assert dc.milvus_client.delete.call_count == 1
    assert dc._succ == 1
    assert dc._fail == 0
    assert dc.succ_rate() == 1.0
    assert dc.fail_records == []


def test_delete_checker_skips_refill_insert_when_terminated_during_schema_lookup(monkeypatch):
    monkeypatch.setattr(checker_mod, "timeout", 120)
    monkeypatch.setattr(checker_mod, "query_timeout", 5)
    monkeypatch.setattr(checker_mod.request_records, "insert", lambda *args, **kwargs: None)

    lookup_started = threading.Event()
    release_lookup = threading.Event()
    gen_rows = Mock(return_value=[{"int64": 0}])
    monkeypatch.setattr(checker_mod.cf, "gen_row_data_by_schema", gen_rows)

    def blocking_describe(name, timeout=None):
        lookup_started.set()
        assert release_lookup.wait(timeout=2.0)
        return {"collection_name": name}

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(return_value=[]),
            describe_collection=blocking_describe,
            insert=Mock(),
            delete=Mock(),
        )
    )

    worker = threading.Thread(target=dc.keep_running, daemon=True)
    worker.start()
    try:
        assert lookup_started.wait(timeout=2.0)
        dc.terminate()
        release_lookup.set()
    finally:
        dc.terminate()
        release_lookup.set()
        worker.join(timeout=2.0)

    assert not worker.is_alive()
    gen_rows.assert_not_called()
    dc.milvus_client.insert.assert_not_called()
    dc.milvus_client.delete.assert_not_called()
    assert dc.milvus_client.query.call_count == 1
    assert dc._fail == 0


def test_delete_checker_keep_running_exits_without_full_wait(monkeypatch):
    dc = object.__new__(checker_mod.DeleteChecker)
    dc._keep_running = True
    sleep_calls = []

    def fake_sleep(seconds):
        sleep_calls.append(seconds)

    monkeypatch.setattr(checker_mod, "sleep", fake_sleep)

    def stop_on_first_task():
        dc._keep_running = False
        return None, True

    dc.run_task = stop_on_first_task
    dc.keep_running()
    assert sleep_calls == []


def test_upsert_checker_skips_rpc_and_wait_when_terminated(monkeypatch):
    uc = object.__new__(checker_mod.UpsertChecker)
    uc.c_name = "upsert_coll"
    uc.int64_field_name = "int64"
    uc._keep_running = True
    uc.data = [{"int64": 1}, {"int64": 2}]
    uc.milvus_client = SimpleNamespace(describe_collection=lambda name, timeout=None: {"collection_name": name})
    uc.upsert_entities = Mock(return_value=("ok", True))

    def gen_and_stop(nb, schema):
        uc._keep_running = False
        return [{"int64": 10 + i} for i in range(nb)]

    monkeypatch.setattr(checker_mod.cf, "gen_row_data_by_schema", gen_and_stop)
    sleep_calls = []
    monkeypatch.setattr(checker_mod, "sleep", lambda s: sleep_calls.append(s))

    uc.keep_running()
    uc.upsert_entities.assert_not_called()
    assert sleep_calls == []


def test_upsert_checker_skips_row_generation_when_stopped_during_schema_lookup(monkeypatch):
    uc = object.__new__(checker_mod.UpsertChecker)
    uc.c_name = "upsert_coll"
    uc.int64_field_name = "int64"
    uc._keep_running = True
    uc.data = [{"int64": 1}, {"int64": 2}]

    def describe_and_stop(name, timeout=None):
        uc._keep_running = False
        return {"collection_name": name}

    uc.milvus_client = SimpleNamespace(describe_collection=describe_and_stop)
    uc.upsert_entities = Mock(return_value=("ok", True))
    gen_rows = Mock()
    monkeypatch.setattr(checker_mod.cf, "gen_row_data_by_schema", gen_rows)
    sleep_calls = []
    monkeypatch.setattr(checker_mod, "sleep", lambda s: sleep_calls.append(s))

    uc.keep_running()
    gen_rows.assert_not_called()
    uc.upsert_entities.assert_not_called()
    assert sleep_calls == []


def test_recovery_continuation_unlinks_empty_journal_on_fresh_init_failure(monkeypatch, tmp_path):
    monkeypatch.setattr(rc_mod, "DEFAULT_ARTIFACT_DIR", tmp_path)

    def fail_super_init(self, *args, **kwargs):
        raise RuntimeError("mixcoord unavailable")

    monkeypatch.setattr(rc_mod.Checker, "__init__", fail_super_init)

    name = f"{rc_mod.COLLECTION_PREFIX}FreshFail01"
    journal_path = tmp_path / f"{name}.jsonl"
    with pytest.raises(RuntimeError, match="mixcoord unavailable"):
        rc_mod.RecoveryContinuationChecker(collection_name=name, resume=False)
    assert not journal_path.exists()


def test_recovery_continuation_unlink_keeps_lock_until_removed(monkeypatch, tmp_path):
    monkeypatch.setattr(rc_mod, "DEFAULT_ARTIFACT_DIR", tmp_path)

    def fail_super_init(self, *args, **kwargs):
        raise RuntimeError("mixcoord unavailable")

    monkeypatch.setattr(rc_mod.Checker, "__init__", fail_super_init)

    name = f"{rc_mod.COLLECTION_PREFIX}LockOrder01"
    journal_path = tmp_path / f"{name}.jsonl"
    contended_during_unlink = False
    orig_unlink = rc_mod.Path.unlink

    def spy_unlink(path_self, *args, **kwargs):
        nonlocal contended_during_unlink
        if path_self == journal_path:
            # While the failed init is removing the empty journal, both new openers
            # (sidecar lock) and legacy writers (JSONL lock) must still be blocked.
            with pytest.raises(BlockingIOError):
                rc_mod.RecoveryJournal(journal_path)
            with journal_path.open("a+", encoding="utf-8") as legacy_file:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(legacy_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            contended_during_unlink = True
        return orig_unlink(path_self, *args, **kwargs)

    monkeypatch.setattr(rc_mod.Path, "unlink", spy_unlink)

    with pytest.raises(RuntimeError, match="mixcoord unavailable"):
        rc_mod.RecoveryContinuationChecker(collection_name=name, resume=False)

    assert contended_during_unlink is True
    assert not journal_path.exists()
    # Once cleanup releases the lock, another owner can open and write to a live path.
    reopened = rc_mod.RecoveryJournal(journal_path)
    try:
        reopened.append("header", version=1, collection_id=1, batch_size=1, phase_batches=1)
        assert journal_path.exists()
    finally:
        reopened.close()


def test_recovery_continuation_preserves_existing_journal_on_resume_failure(monkeypatch, tmp_path):
    monkeypatch.setattr(rc_mod, "DEFAULT_ARTIFACT_DIR", tmp_path)

    name = f"{rc_mod.COLLECTION_PREFIX}ResumeFail01"
    journal_path = tmp_path / f"{name}.jsonl"
    journal_path.write_text(
        '{"kind": "header", "version": 1, "collection_id": 1, "batch_size": 1, "phase_batches": 1}\n'
    )

    def fail_super_init(self, *args, **kwargs):
        raise RuntimeError("transient resume error")

    monkeypatch.setattr(rc_mod.Checker, "__init__", fail_super_init)

    with pytest.raises(RuntimeError, match="transient resume error"):
        rc_mod.RecoveryContinuationChecker(collection_name=name, resume=True)
    assert journal_path.exists()


def test_recovery_continuation_malformed_existing_journal_preserves_error_and_releases_lock(monkeypatch, tmp_path):
    monkeypatch.setattr(rc_mod, "DEFAULT_ARTIFACT_DIR", tmp_path)

    name = f"{rc_mod.COLLECTION_PREFIX}Malformed01"
    journal_path = tmp_path / f"{name}.jsonl"
    journal_path.write_text("{}\n")

    def fail_super_init(self, *args, **kwargs):
        raise RuntimeError("checker init failed")

    monkeypatch.setattr(rc_mod.Checker, "__init__", fail_super_init)

    with pytest.raises(RuntimeError, match="checker init failed"):
        rc_mod.RecoveryContinuationChecker(collection_name=name, resume=False)

    assert journal_path.exists()
    # Immediate reopen must succeed (no leaked flock).
    reopened = rc_mod.RecoveryJournal(journal_path)
    reopened.close()


def test_recovery_journal_blocks_when_legacy_owner_locks_jsonl_file(tmp_path):
    journal_path = tmp_path / f"{rc_mod.COLLECTION_PREFIX}LegacyLock01.jsonl"
    with journal_path.open("a+", encoding="utf-8") as legacy_file:
        fcntl.flock(legacy_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            rc_mod.RecoveryJournal(journal_path)
    # After the legacy owner releases the .jsonl lock, opening succeeds normally.
    reopened = rc_mod.RecoveryJournal(journal_path)
    reopened.close()


def test_recovery_journal_failed_lock_preserves_legacy_writer_created_before_open(monkeypatch, tmp_path):
    journal_path = tmp_path / f"{rc_mod.COLLECTION_PREFIX}LegacyRaceBeforeOpen01.jsonl"
    legacy_payload = (
        '{"kind":"header","version":1,"collection_id":1,"batch_size":1,"phase_batches":1}\n'
        '{"kind":"attempt","batch":0,"rows":[]}\n'
    )
    orig_open = rc_mod.os.open
    legacy_holder = []

    def racing_open(path, flags, mode=0o777):
        if path == journal_path and (flags & os.O_EXCL) and not legacy_holder:
            # Simulate a legacy writer creating, locking, and writing right before O_CREAT|O_EXCL.
            legacy_file = journal_path.open("a+", encoding="utf-8")
            fcntl.flock(legacy_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            legacy_file.write(legacy_payload)
            legacy_file.flush()
            legacy_holder.append(legacy_file)
        return orig_open(path, flags, mode)

    monkeypatch.setattr(rc_mod.os, "open", racing_open)
    try:
        with pytest.raises(BlockingIOError):
            rc_mod.RecoveryJournal(journal_path)
        assert journal_path.exists()
        assert journal_path.read_text(encoding="utf-8") == legacy_payload
    finally:
        for handle in legacy_holder:
            handle.close()


def test_recovery_journal_failed_lock_after_exclusive_create_preserves_legacy_writer(monkeypatch, tmp_path):
    journal_path = tmp_path / f"{rc_mod.COLLECTION_PREFIX}LegacyRaceAfterCreate01.jsonl"
    legacy_payload = (
        '{"kind":"header","version":1,"collection_id":1,"batch_size":1,"phase_batches":1}\n'
        '{"kind":"attempt","batch":0,"rows":[]}\n'
    )
    orig_flock = rc_mod.fcntl.flock
    legacy_holder = []

    def racing_flock(file_obj, operation):
        if (
            not legacy_holder
            and journal_path.exists()
            and os.fstat(file_obj.fileno()).st_ino == journal_path.stat().st_ino
        ):
            # Simulate a legacy writer locking and writing to the newly created JSONL file before our flock.
            legacy_file = journal_path.open("a+", encoding="utf-8")
            orig_flock(legacy_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            legacy_file.write(legacy_payload)
            legacy_file.flush()
            legacy_holder.append(legacy_file)
        return orig_flock(file_obj, operation)

    monkeypatch.setattr(rc_mod.fcntl, "flock", racing_flock)
    try:
        with pytest.raises(BlockingIOError):
            rc_mod.RecoveryJournal(journal_path)
        assert journal_path.exists()
        assert journal_path.read_text(encoding="utf-8") == legacy_payload
    finally:
        for handle in legacy_holder:
            handle.close()


def test_recovery_journal_close_unlink_skips_replaced_inode(tmp_path):
    journal_path = tmp_path / f"{rc_mod.COLLECTION_PREFIX}ReplacedInode01.jsonl"
    replacement_payload = '{"kind":"header","version":1,"collection_id":99,"batch_size":1,"phase_batches":1}\n'
    journal = rc_mod.RecoveryJournal(journal_path)
    try:
        # Externally swap journal_path to a new inode while journal still holds the original fd.
        journal_path.unlink()
        journal_path.write_text(replacement_payload, encoding="utf-8")
    finally:
        journal.close(unlink=True)

    assert journal_path.exists()
    assert journal_path.read_text(encoding="utf-8") == replacement_payload


def test_recovery_continuation_schema_error_leaves_no_empty_journal(monkeypatch, tmp_path):
    monkeypatch.setattr(rc_mod, "DEFAULT_ARTIFACT_DIR", tmp_path)

    def fail_collection_schema(*args, **kwargs):
        raise ValueError("invalid schema")

    monkeypatch.setattr(rc_mod, "CollectionSchema", fail_collection_schema)

    name = f"{rc_mod.COLLECTION_PREFIX}SchemaFail01"
    journal_path = tmp_path / f"{name}.jsonl"
    lock_path = tmp_path / f"{name}.jsonl.lock"
    with pytest.raises(ValueError, match="invalid schema"):
        rc_mod.RecoveryContinuationChecker(collection_name=name, resume=False)

    assert not journal_path.exists()
    assert not lock_path.exists()


@pytest.fixture
def struct_text_client(monkeypatch):
    client = Mock()
    client.has_collection.return_value = False
    client.list_indexes.return_value = []
    client.get_collection_stats.return_value = {"row_count": 0}
    client.describe_collection.return_value = {
        "fields": [
            {
                "name": "reviews",
                "struct_fields": [{"name": "body", "params": {"__array_text_match__": "true"}}],
            }
        ]
    }
    # Keep the real schema builders and Checker setup, replacing only the RPC client.
    factory = Mock(wraps=checker_mod.MilvusClient, return_value=client)
    monkeypatch.setattr(checker_mod, "MilvusClient", factory)
    monkeypatch.setattr(checker_mod, "request_records", Mock())
    return client


@pytest.mark.parametrize("workload", ["single_request", "concurrent"])
def test_struct_array_text_match_registration_and_operations(monkeypatch, struct_text_client, workload):
    from chaos.testcases import test_concurrent_operation, test_single_request_operation

    module = test_single_request_operation if workload == "single_request" else test_concurrent_operation
    for name in vars(module):
        if name.endswith("Checker") and name != "StructArrayTextMatchChecker":
            monkeypatch.setattr(module, name, Mock())
    suite = module.TestOperations()
    suite.enable_import = False
    suite.init_health_checkers()
    checker = suite.health_checkers[checker_mod.Op.struct_array_text_match]
    assert checker.supported
    client = struct_text_client
    client.drop_collection.assert_not_called()
    assert len(client.insert.call_args.kwargs["data"]) == 6
    client.flush.assert_called_once()
    client.query.side_effect = [
        [{"pk": 1}, {"pk": 2}, {"pk": 3}],
        [{"pk": 1}],
        [{"pk": 1}, {"pk": 3}],
        [{"pk": 4}],
        [{"pk": 3, "offset": 1}, {"pk": 1, "offset": 0}],
    ]
    client.search.return_value = [[{"entity": {"pk": 1}}, {"entity": {"pk": 3}}]]
    for _ in range(6):
        result, ok = checker.run_task()
        assert ok, result
    assert len({call.kwargs["filter"] for call in client.query.call_args_list}) == 5
    client.search.assert_called_once()
    assert checker._succ == 6 and checker._fail == 0


@pytest.mark.parametrize("version", ["v2.6.11", "3.0.7"])
def test_struct_array_text_match_legacy_missing_marker(struct_text_client, version):
    struct_text_client.describe_collection.return_value["fields"][0]["struct_fields"][0]["params"].clear()
    struct_text_client.get_server_version.return_value = version
    checker = checker_mod.StructArrayTextMatchChecker()
    assert not checker.supported
    struct_text_client.drop_collection.assert_called_once()
    struct_text_client.insert.assert_not_called()


@pytest.mark.parametrize("version", ["3.0.8", "3.0.0-beta", "3.1.0", "2.6.11-dev", ""])
def test_struct_array_text_match_missing_marker_fails_closed(struct_text_client, version):
    struct_text_client.describe_collection.return_value["fields"][0]["struct_fields"][0]["params"].clear()
    struct_text_client.get_server_version.return_value = version
    with pytest.raises(RuntimeError, match="__array_text_match__ absent"):
        checker_mod.StructArrayTextMatchChecker()


def test_struct_array_text_match_setup_error_propagates(struct_text_client):
    struct_text_client.get_server_version.return_value = "2.6.11"
    struct_text_client.create_collection.side_effect = RuntimeError("enable_match: service not supported")
    with pytest.raises(RuntimeError, match="enable_match: service not supported"):
        checker_mod.StructArrayTextMatchChecker()


@pytest.mark.parametrize("extra", [[{"pk": 3, "offset": 0}], [{"pk": 3}], [{"pk": 3, "offset": 1}] * 2])
def test_struct_array_text_match_bad_element_hits_fail(struct_text_client, extra):
    checker = checker_mod.StructArrayTextMatchChecker()
    checker._op_idx = 4
    struct_text_client.query.return_value = [{"pk": 1, "offset": 0}, *extra]
    _, ok = checker.run_task()
    assert not ok
    assert checker._fail == 1


def _make_existing_collection_client(monkeypatch, fields, load_side_effect, create_index_side_effect=None):
    client = Mock()
    client.has_collection.return_value = True
    client.describe_collection.return_value = {
        "collection_name": "Checker__zNJ4Zme1",
        "fields": fields,
        "enable_dynamic_field": True,
    }
    client.list_indexes.return_value = ["float_vector"]
    client.describe_index.return_value = {"field_name": "float_vector"}
    client.load_collection.side_effect = load_side_effect
    if create_index_side_effect is not None:
        client.create_index.side_effect = create_index_side_effect
    client.get_collection_stats.return_value = {"row_count": 3000}
    monkeypatch.setattr(checker_mod, "MilvusClient", Mock(return_value=client))
    return client


def _existing_collection_fields():
    return [
        {"name": "int64", "type": checker_mod.DataType.INT64, "is_primary": True, "params": {}},
        {"name": "float_vector", "type": checker_mod.DataType.FLOAT_VECTOR, "params": {"dim": 128}},
        {
            "name": "new_vec__wSwYALQm",
            "type": checker_mod.DataType.FLOAT_VECTOR,
            "nullable": True,
            "params": {"dim": 128},
        },
    ]


def test_checker_init_indexes_unindexed_dynamic_vector_field_and_retries_load(monkeypatch):
    load_err = RuntimeError(
        "code=1100, message=there is no vector index on field: [new_vec__wSwYALQm], please create index firstly"
    )
    client = _make_existing_collection_client(
        monkeypatch,
        _existing_collection_fields(),
        load_side_effect=[load_err, None],
    )

    checker = checker_mod.Checker(collection_name="Checker__zNJ4Zme1", insert_data=False)

    assert checker.c_name == "Checker__zNJ4Zme1"
    assert client.load_collection.call_count == 2
    client.create_index.assert_called_once()
    created_params = client.create_index.call_args.kwargs["index_params"]
    created_param = list(created_params)[0].to_dict()
    assert created_param["field_name"] == "new_vec__wSwYALQm"
    assert created_param["index_type"] == "FLAT"
    assert created_param["metric_type"] == "COSINE"


def test_checker_init_ignores_already_exists_race_for_dynamic_vector_index(monkeypatch):
    load_err = RuntimeError("there is no vector index on field: [new_vec__wSwYALQm], please create index firstly")
    client = _make_existing_collection_client(
        monkeypatch,
        _existing_collection_fields(),
        load_side_effect=[load_err, None],
        create_index_side_effect=RuntimeError("index already exist"),
    )

    checker_mod.Checker(collection_name="Checker__zNJ4Zme1", insert_data=False)

    assert client.create_index.call_count == 1
    assert client.load_collection.call_count == 2


@pytest.mark.parametrize(
    "error_message",
    [
        "there is no vector index on field: [float_vector], please create index firstly",
        "there is no vector index on field: [float_vector new_vec__wSwYALQm], please create index firstly",
    ],
)
def test_checker_init_fails_loudly_when_non_dynamic_vector_field_unindexed(monkeypatch, error_message):
    client = _make_existing_collection_client(
        monkeypatch,
        _existing_collection_fields(),
        load_side_effect=RuntimeError(error_message),
    )

    with pytest.raises(RuntimeError, match="Failed to load collection Checker__zNJ4Zme1"):
        checker_mod.Checker(collection_name="Checker__zNJ4Zme1", insert_data=False)

    client.create_index.assert_not_called()
    assert client.load_collection.call_count == 1
