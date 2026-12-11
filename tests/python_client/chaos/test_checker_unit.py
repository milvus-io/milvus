from collections import Counter
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from chaos import checker as checker_mod
from chaos import recovery_continuation as rc_mod


def _make_stub_checker(monkeypatch, rows, text_fields=None):
    c = object.__new__(checker_mod.Checker)
    c.c_name = "test_coll"
    c.p_name = "_default"
    c.int64_field_name = "int64"
    c.scale = 100000
    c.text_match_field_name_list = list(text_fields or [])
    c.word_freq = Counter()
    inserted = []

    def fake_insert(**kwargs):
        inserted.append(kwargs["data"])
        return {"insert_count": len(kwargs["data"])}

    c.milvus_client = SimpleNamespace(
        describe_collection=lambda name: {"collection_name": name},
        insert=fake_insert,
    )
    monkeypatch.setattr(
        checker_mod.cf,
        "gen_row_data_by_schema",
        lambda nb, schema: [dict(r) for r in rows[:nb]],
    )
    return c, inserted


def test_insert_data_monotonic_pks_without_sleep(monkeypatch):
    rows = [{"int64": 0, "text": f"doc {i}"} for i in range(5)]
    c, inserted = _make_stub_checker(monkeypatch, rows, text_fields=["text"])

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


def test_delete_checker_refill_stops_promptly_when_terminated():
    dc = object.__new__(checker_mod.DeleteChecker)
    dc.c_name = "del_coll"
    dc.p_name = "_default"
    dc.int64_field_name = "int64"
    dc.query_expr = "int64 > 0"
    dc._keep_running = True
    dc.milvus_client = SimpleNamespace(
        query=Mock(return_value=[]),
        delete=Mock(),
    )

    refill_batches = []

    def fake_insert_data(nb=0, partition_name=None):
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
    assert dc.milvus_client.query.call_args.kwargs["timeout"] == checker_mod.timeout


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
    uc.milvus_client = SimpleNamespace(describe_collection=lambda name: {"collection_name": name})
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
