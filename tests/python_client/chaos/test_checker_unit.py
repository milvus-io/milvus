import fcntl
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
    dc.reset = Mock()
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

    dc = _make_stub_delete_checker(
        SimpleNamespace(
            query=Mock(return_value=[]),
            describe_collection=stalled_describe,
            insert=Mock(),
            delete=Mock(),
        )
    )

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
    assert dc._fail == 1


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
            # While the failed init is removing the empty journal, a second opener must still be blocked.
            with pytest.raises(BlockingIOError):
                rc_mod.RecoveryJournal(journal_path)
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
