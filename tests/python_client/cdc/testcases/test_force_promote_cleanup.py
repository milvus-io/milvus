import base64
import importlib
import importlib.util
import sys
import types

import pytest

if importlib.util.find_spec("yaml") is None:
    yaml = types.ModuleType("yaml")
    yaml.safe_dump = lambda *args, **kwargs: None
    sys.modules.setdefault("yaml", yaml)

if importlib.util.find_spec("pymilvus") is None:
    from collections import namedtuple

    _StubEnum = namedtuple("_StubEnum", ["name", "value"])

    class _StubDataType:
        def __getattr__(self, name):
            return _StubEnum(name=name, value=name)

    pymilvus = types.ModuleType("pymilvus")
    pymilvus.DataType = _StubDataType()
    pymilvus.MilvusClient = object
    sys.modules.setdefault("pymilvus", pymilvus)

_fp_mod = importlib.import_module("cdc.testcases.test_force_promote")
_TestCDCForcePromote = _fp_mod.TestCDCForcePromote


def _encode_varint(value: int) -> bytes:
    out = bytearray()
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            return bytes(out)


def _pb_varint(field_num: int, value: int) -> bytes:
    return _encode_varint((field_num << 3) | 0) + _encode_varint(value)


def _pb_bytes(field_num: int, data: bytes) -> bytes:
    return _encode_varint((field_num << 3) | 2) + _encode_varint(len(data)) + data


def _pb_str(field_num: int, text: str) -> bytes:
    return _pb_bytes(field_num, text.encode("utf-8"))


class FakeClient:
    def __init__(self):
        self.collections = {"downstream_only"}
        self.dropped = []

    def has_collection(self, collection_name):
        return collection_name in self.collections

    def drop_collection(self, collection_name):
        self.dropped.append(collection_name)
        self.collections.discard(collection_name)


def test_cleanup_downstream_only_collection_before_topology_restore():
    test = _TestCDCForcePromote()
    test.resources_to_cleanup = [
        ("collection", "normal_collection"),
        ("collection", "downstream_only"),
    ]
    test._downstream_client = FakeClient()

    test.cleanup_downstream_only_collection("downstream_only")

    assert test._downstream_client.dropped == ["downstream_only"]
    assert ("collection", "downstream_only") not in test.resources_to_cleanup
    assert ("collection", "normal_collection") in test.resources_to_cleanup


def test_parse_cchannel_and_pchannel_meta():
    cchannel_raw = _pb_str(1, "mce-u-1-rootcoord-dml_0")
    assert _fp_mod._parse_cchannel_pchannel(cchannel_raw) == "mce-u-1-rootcoord-dml_0"

    pchannel_info = _pb_str(1, "mce-u-1-rootcoord-dml_3") + _pb_varint(2, 7)
    node_info = _pb_varint(1, 42) + _pb_str(2, "10.104.18.224:22222")
    pchannel_meta = _pb_bytes(1, pchannel_info) + _pb_bytes(2, node_info) + _pb_varint(3, 3)

    assert _fp_mod._parse_pchannel_meta(pchannel_meta) == (
        "mce-u-1-rootcoord-dml_3",
        "10.104.18.224",
        3,
    )


def test_select_non_control_streamingnode_from_state():
    pods = [
        {
            "metadata": {"name": "mce-u-1-milvus-streamingnode-a"},
            "status": {
                "podIP": "10.0.0.1",
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        },
        {
            "metadata": {"name": "mce-u-1-milvus-streamingnode-b"},
            "status": {
                "podIP": "10.0.0.2",
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        },
    ]
    mapped = [f"mce-u-1-rootcoord-dml_{i}" for i in range(4)]
    owners = {
        "mce-u-1-rootcoord-dml_0": "10.0.0.1",
        "mce-u-1-rootcoord-dml_1": "10.0.0.1",
        "mce-u-1-rootcoord-dml_2": "10.0.0.2",
        "mce-u-1-rootcoord-dml_3": "10.0.0.2",
    }

    pod_name, withheld = _fp_mod._select_non_control_streamingnode_from_state(
        pods, "mce-u-1-rootcoord-dml_0", owners, mapped
    )
    assert pod_name == "mce-u-1-milvus-streamingnode-b"
    assert withheld == ["mce-u-1-rootcoord-dml_2", "mce-u-1-rootcoord-dml_3"]

    with pytest.raises(ValueError, match="at least 2 Ready streamingnode pods"):
        _fp_mod._select_non_control_streamingnode_from_state(pods[:1], "mce-u-1-rootcoord-dml_0", owners, mapped)


def test_parse_broadcast_task_and_partial_detection():
    vchannels = [
        "mce-d-1-rootcoord-dml_0_vcchan",
        "mce-d-1-rootcoord-dml_1",
        "mce-d-1-rootcoord-dml_2",
    ]
    bh_raw = _pb_varint(1, 99) + b"".join(_pb_str(2, vc) for vc in vchannels)
    bh_b64 = base64.b64encode(bh_raw).decode("ascii")

    props = [
        _pb_str(1, "_t") + _pb_str(2, "800"),
        _pb_str(1, "_bh") + _pb_str(2, bh_b64),
    ]
    msg_raw = b"".join(_pb_bytes(2, entry) for entry in props)

    # Control channel (idx 0) and idx 1 ACKed, idx 2 still unacked.
    partial_raw = _pb_bytes(1, msg_raw) + _pb_varint(2, 4) + _pb_bytes(3, bytes([1, 1, 0]))
    partial_task = _fp_mod._parse_broadcast_task(partial_raw)
    assert partial_task["state"] == 4
    assert partial_task["message_type"] == "800"
    assert partial_task["control_channel_acked"] is True
    assert partial_task["acked_vchannels"] == ["mce-d-1-rootcoord-dml_0_vcchan", "mce-d-1-rootcoord-dml_1"]
    assert partial_task["unacked_vchannels"] == ["mce-d-1-rootcoord-dml_2"]
    assert _fp_mod._is_partial_replicated_alter_replicate_task(partial_task) is True

    # Fully ACKed task is NOT partial, but is still incomplete while state is REPLICATED.
    full_raw = _pb_bytes(1, msg_raw) + _pb_varint(2, 4) + _pb_bytes(3, bytes([1, 1, 1]))
    full_task = _fp_mod._parse_broadcast_task(full_raw)
    assert _fp_mod._is_partial_replicated_alter_replicate_task(full_task) is False
    assert _fp_mod._is_incomplete_alter_replicate_task(full_task) is True
    assert _fp_mod._is_incomplete_alter_replicate_task(partial_task) is True

    # DONE (2) and TOMBSTONE (5) AlterReplicateConfig tasks are complete.
    done_raw = _pb_bytes(1, msg_raw) + _pb_varint(2, 2) + _pb_bytes(3, bytes([1, 1, 1]))
    tombstone_raw = _pb_bytes(1, msg_raw) + _pb_varint(2, 5) + _pb_bytes(3, bytes([1, 1, 1]))
    assert _fp_mod._is_incomplete_alter_replicate_task(_fp_mod._parse_broadcast_task(done_raw)) is False
    assert _fp_mod._is_incomplete_alter_replicate_task(_fp_mod._parse_broadcast_task(tombstone_raw)) is False

    # Non-AlterReplicateConfig tasks are ignored.
    other_msg = _pb_bytes(2, _pb_str(1, "_t") + _pb_str(2, "201"))
    other_raw = _pb_bytes(1, other_msg) + _pb_varint(2, 4) + _pb_bytes(3, bytes([1, 0]))
    assert _fp_mod._is_incomplete_alter_replicate_task(_fp_mod._parse_broadcast_task(other_raw)) is False

    # Unacked control channel is NOT in the parked-callback partial state.
    no_cchannel_raw = _pb_bytes(1, msg_raw) + _pb_varint(2, 4) + _pb_bytes(3, bytes([0, 1, 1]))
    assert _fp_mod._is_partial_replicated_alter_replicate_task(_fp_mod._parse_broadcast_task(no_cchannel_raw)) is False


def test_parse_replicate_configuration_meta_and_reverse_cdc_filter():
    cluster_b = _pb_str(1, "mce-d-1")
    cluster_a = _pb_str(1, "mce-u-1")
    edge_ba = _pb_str(1, "mce-d-1") + _pb_str(2, "mce-u-1")

    standalone_meta = _pb_bytes(1, _pb_bytes(1, cluster_b))
    assert _fp_mod._parse_replicate_configuration_meta(standalone_meta) == (["mce-d-1"], [])

    switched_meta = _pb_bytes(1, _pb_bytes(1, cluster_b) + _pb_bytes(1, cluster_a) + _pb_bytes(2, edge_ba))
    assert _fp_mod._parse_replicate_configuration_meta(switched_meta) == (
        ["mce-d-1", "mce-u-1"],
        [("mce-d-1", "mce-u-1")],
    )

    keys = [
        "mce-d-1/meta/streamingcoord-meta/replicating-pchannel/mce-u-1-mce-d-1-rootcoord-dml_0",
        "mce-d-1/meta/streamingcoord-meta/replicating-pchannel/other-mce-d-1-rootcoord-dml_0",
    ]
    assert _fp_mod._filter_reverse_cdc_task_keys(keys, "mce-u-1") == [keys[0]]


def test_build_pod_partition_manifest():
    manifest = _fp_mod._build_pod_partition_manifest(
        "cdc-ps-test-1",
        ["mce-u-1-milvus-cdc-abc"],
        ["mce-u-1-milvus-streamingnode-b"],
        "chaos-testing",
    )
    assert manifest["kind"] == "NetworkChaos"
    assert manifest["metadata"] == {"name": "cdc-ps-test-1", "namespace": "chaos-testing"}
    assert manifest["spec"]["action"] == "partition"
    assert manifest["spec"]["direction"] == "both"
    assert manifest["spec"]["selector"] == {"pods": {"chaos-testing": ["mce-u-1-milvus-cdc-abc"]}}
    assert manifest["spec"]["target"]["selector"] == {"pods": {"chaos-testing": ["mce-u-1-milvus-streamingnode-b"]}}


def _make_partial_switchover_fixture(
    monkeypatch,
    *,
    fail_force_promote=False,
    flip_b_to_ba_on_chaos_delete=False,
    cdc_pods=None,
    streamingnode_pods=None,
    keep_pending_alter_task_after_promote=False,
    fail_chaos_create=False,
    fail_chaos_delete_attempts=(),
    chaos_still_present_on_get_attempts=(),
    reverse_cdc_clear_after_polls=0,
    fail_switchover_restore=False,
):
    """Wire deterministic fakes for test_force_promote_during_partial_switchover."""
    events = []
    warnings = []
    chaos_state = {
        "active": False,
        "created": [],
        "deleted": [],
        "delete_attempts": 0,
    }
    dn_topology = {"clusters": ["src-a", "dst-b"], "edges": [("src-a", "dst-b")]}
    dn_cdc_keys = []
    reverse_detach_state = {"detached": False, "polls_since_detach": 0}

    class DummyIndexParams:
        def add_index(self, **kwargs):
            pass

    class DummyClient:
        def __init__(self, label):
            self.label = label
            self.collections = {}

        def create_schema(self, **kwargs):
            return types.SimpleNamespace(add_field=lambda *a, **k: None)

        def prepare_index_params(self):
            return DummyIndexParams()

        def has_collection(self, name):
            return name in self.collections

        def create_collection(self, collection_name, schema=None):
            events.append((f"{self.label}:create_collection", collection_name, chaos_state["active"]))
            self.collections[collection_name] = 0

        def drop_collection(self, collection_name):
            events.append((f"{self.label}:drop_collection", collection_name))
            self.collections.pop(collection_name, None)

        def create_index(self, name, params):
            pass

        def load_collection(self, name):
            pass

        def insert(self, name, data):
            self.collections[name] = self.collections.get(name, 0) + len(data)
            events.append((f"{self.label}:insert", name, len(data), chaos_state["active"]))

        def flush(self, name):
            pass

        def query(self, collection_name, filter="", output_fields=None):
            return [{"count(*)": self.collections.get(collection_name, 0)}]

    up_client = DummyClient("up")
    dn_client = DummyClient("dn")

    # Mirror initial collection + rows to dn during baseline sync.
    orig_up_create = up_client.create_collection
    orig_up_insert = up_client.insert
    orig_up_drop = up_client.drop_collection

    def up_create(collection_name, schema=None):
        orig_up_create(collection_name, schema=schema)
        dn_client.collections[collection_name] = 0

    def up_insert(name, data):
        orig_up_insert(name, data)
        dn_client.collections[name] = dn_client.collections.get(name, 0) + len(data)

    def up_drop(collection_name):
        orig_up_drop(collection_name)
        dn_client.collections.pop(collection_name, None)

    up_client.create_collection = up_create
    up_client.insert = up_insert
    up_client.drop_collection = up_drop

    test = _TestCDCForcePromote()
    test.setup_method()

    monkeypatch.setattr(_fp_mod.time, "sleep", lambda _s: None)
    monkeypatch.setattr(_fp_mod.logger, "warning", lambda msg, *a, **k: warnings.append(str(msg)))
    monkeypatch.setattr(_fp_mod.logger, "error", lambda msg, *a, **k: events.append(("log_error", str(msg))))

    def fake_get_component_pods(instance_label, component, milvus_ns):
        if component == "cdc":
            if cdc_pods is not None:
                return cdc_pods
            return [
                {
                    "metadata": {"name": f"{instance_label}-milvus-cdc-0"},
                    "status": {"conditions": [{"type": "Ready", "status": "True"}]},
                }
            ]
        if streamingnode_pods is not None:
            return streamingnode_pods
        return [
            {
                "metadata": {"name": f"{instance_label}-milvus-streamingnode-c"},
                "status": {"podIP": "10.0.0.1", "conditions": [{"type": "Ready", "status": "True"}]},
            },
            {
                "metadata": {"name": f"{instance_label}-milvus-streamingnode-x"},
                "status": {"podIP": "10.0.0.2", "conditions": [{"type": "Ready", "status": "True"}]},
            },
        ]

    vchannels = ["dst-b-rootcoord-dml_0_vcchan", "dst-b-rootcoord-dml_1"]
    bh_raw = _pb_varint(1, 77) + b"".join(_pb_str(2, vc) for vc in vchannels)
    msg_raw = _pb_bytes(2, _pb_str(1, "_t") + _pb_str(2, "800")) + _pb_bytes(
        2, _pb_str(1, "_bh") + _pb_str(2, base64.b64encode(bh_raw).decode("ascii"))
    )
    partial_task_raw = _pb_bytes(1, msg_raw) + _pb_varint(2, 4) + _pb_bytes(3, bytes([1, 0]))
    tombstone_task_raw = _pb_bytes(1, msg_raw) + _pb_varint(2, 5) + _pb_bytes(3, bytes([1, 1]))
    dn_broadcast_tasks = [("77", partial_task_raw)]

    def fake_etcd_get(etcd_pod, milvus_ns, key, prefix=False, keys_only=False):
        if key.endswith("/streamingcoord-meta/cchannel"):
            return [(key, _pb_str(1, "src-a-rootcoord-dml_0"))]
        if key.endswith("/streamingcoord-meta/pchannel/"):
            p0 = (
                _pb_bytes(1, _pb_str(1, "src-a-rootcoord-dml_0"))
                + _pb_bytes(2, _pb_str(2, "10.0.0.1:22222"))
                + _pb_varint(3, 3)
            )
            p1 = (
                _pb_bytes(1, _pb_str(1, "src-a-rootcoord-dml_1"))
                + _pb_bytes(2, _pb_str(2, "10.0.0.2:22222"))
                + _pb_varint(3, 3)
            )
            return [(key + "0", p0), (key + "1", p1)]
        if key.endswith("/streamingcoord-meta/broadcast-task/"):
            return [(key + task_id, raw) for task_id, raw in dn_broadcast_tasks]
        if key.endswith("/streamingcoord-meta/replicating-pchannel/"):
            if reverse_detach_state["detached"] and reverse_cdc_clear_after_polls > 0:
                reverse_detach_state["polls_since_detach"] += 1
                if reverse_detach_state["polls_since_detach"] >= reverse_cdc_clear_after_polls:
                    dn_cdc_keys[:] = []
            events.append(("list_dn_cdc_keys", list(dn_cdc_keys)))
            return [(k, b"") for k in dn_cdc_keys]
        return []

    def fake_subprocess_run(cmd, **kwargs):
        if cmd[:3] == ["kubectl", "create", "-f"]:
            if fail_chaos_create:
                chaos_state["active"] = True
                events.append(("chaos:create_failed",))
                return types.SimpleNamespace(returncode=1, stdout="", stderr="simulated create timeout")
            chaos_state["active"] = True
            chaos_state["created"].append(kwargs.get("input", ""))
            events.append(("chaos:create",))
        elif cmd[:3] == ["kubectl", "delete", "networkchaos"]:
            chaos_state["delete_attempts"] += 1
            attempt = chaos_state["delete_attempts"]
            if attempt in fail_chaos_delete_attempts:
                events.append(("chaos:delete_failed", attempt))
                return types.SimpleNamespace(returncode=1, stdout="", stderr=f"simulated delete failure #{attempt}")
            if attempt in chaos_still_present_on_get_attempts:
                events.append(("chaos:delete_unverified", attempt))
                return types.SimpleNamespace(returncode=0, stdout="", stderr="")
            chaos_state["active"] = False
            chaos_state["deleted"].append(cmd[3])
            events.append(("chaos:delete",))
            if flip_b_to_ba_on_chaos_delete:
                dn_topology["clusters"] = ["dst-b", "src-a"]
                dn_topology["edges"] = [("dst-b", "src-a")]
                dn_broadcast_tasks[:] = [("77", tombstone_task_raw)]
                dn_cdc_keys[:] = ["dst-b/meta/streamingcoord-meta/replicating-pchannel/src-a-dst-b-rootcoord-dml_0"]
        elif cmd[:3] == ["kubectl", "get", "networkchaos"]:
            events.append(("chaos:verify_get", chaos_state["active"]))
            if chaos_state["active"]:
                return types.SimpleNamespace(
                    returncode=0,
                    stdout=f"networkchaos.chaos-mesh.org/{cmd[3]}\n",
                    stderr="",
                )
        return types.SimpleNamespace(returncode=0, stdout="", stderr="")

    def fake_apply_config(uri, token, config, force_promote=False, timeout=60):
        edges = [(e["source_cluster_id"], e["target_cluster_id"]) for e in config["cross_cluster_topology"]]
        events.append(("apply_config", uri, force_promote, edges, chaos_state["active"]))
        if uri == "http://dn:19530":
            if force_promote:
                if fail_force_promote:
                    raise TimeoutError("simulated unpatched #57125 deadlock timeout")
                dn_topology["clusters"] = ["dst-b"]
                dn_topology["edges"] = []
                if not keep_pending_alter_task_after_promote:
                    dn_broadcast_tasks[:] = [("77", tombstone_task_raw)]
            elif edges == []:
                dn_topology["clusters"] = ["dst-b"]
                dn_topology["edges"] = []
                reverse_detach_state["detached"] = True
                if reverse_cdc_clear_after_polls == 0:
                    dn_cdc_keys[:] = []

    def fake_promote_until_writable(client, cluster_id, uri, token, pchannel_num, timeout=180):
        events.append(("promote_until_writable", cluster_id))
        if cluster_id == "dst-b":
            dn_topology["clusters"] = ["dst-b"]
            dn_topology["edges"] = []
            dn_broadcast_tasks[:] = [("77", tombstone_task_raw)]

    def fake_restart_component(instance_label, component, milvus_ns, timeout=180):
        events.append(("restart_component", instance_label, component))

    def fake_switchover(new_src, new_dst):
        events.append(("switchover_helper", new_src, new_dst, chaos_state["active"]))
        if fail_switchover_restore:
            raise RuntimeError("simulated switchover restore failure")

    orig_wait_for_sync = test.wait_for_sync

    def tracked_wait_for_sync(check_func, timeout=120, operation_name="operation"):
        events.append(("wait_for_sync", operation_name, timeout))
        return orig_wait_for_sync(check_func, timeout, operation_name)

    monkeypatch.setattr(test, "wait_for_sync", tracked_wait_for_sync)
    monkeypatch.setattr(
        test,
        "log_test_end",
        lambda name, passed, duration: events.append(("log_test_end", name, passed)),
    )

    monkeypatch.setattr(test, "_get_component_pods", fake_get_component_pods)
    monkeypatch.setattr(test, "_find_etcd_pod", lambda inst, ns: f"{inst}-etcd-0")
    monkeypatch.setattr(test, "_discover_meta_root", lambda pod, inst, ns: f"{inst}/meta")
    monkeypatch.setattr(test, "_etcd_get", fake_etcd_get)
    monkeypatch.setattr(
        test, "_wait_for_network_chaos_injected", lambda name, ns, timeout=60: events.append(("chaos:injected",))
    )
    monkeypatch.setattr(test, "_apply_config_on_primary", fake_apply_config)
    monkeypatch.setattr(test, "promote_call_until_writable", fake_promote_until_writable)
    monkeypatch.setattr(test, "_restart_component_containers", fake_restart_component)
    monkeypatch.setattr(
        test,
        "_get_replicate_topology",
        lambda client, etcd_pod, meta_root, ns: (list(dn_topology["clusters"]), list(dn_topology["edges"])),
    )
    monkeypatch.setattr(_fp_mod.subprocess, "run", fake_subprocess_run)

    return test, up_client, dn_client, fake_switchover, events, chaos_state, warnings


def test_partial_switchover_orchestration_and_teardown(monkeypatch):
    test, up_client, dn_client, fake_switchover, events, chaos_state, _warnings = _make_partial_switchover_fixture(
        monkeypatch
    )

    test.test_force_promote_during_partial_switchover(
        upstream_client=up_client,
        downstream_client=dn_client,
        sync_timeout=10,
        switchover_helper=fake_switchover,
        milvus_ns="chaos-testing",
        source_cluster_id="src-a",
        target_cluster_id="dst-b",
        upstream_uri="http://up:19530",
        upstream_token="root:Milvus",
        downstream_uri="http://dn:19530",
        downstream_token="root:Milvus",
        pchannel_num=2,
    )

    assert chaos_state["active"] is False
    # Planned switchover sent ONLY to primary A while chaos is active.
    assert ("apply_config", "http://up:19530", False, [("dst-b", "src-a")], True) in events
    # Force-promote sent to B WHILE chaos is still active.
    assert ("apply_config", "http://dn:19530", True, [], True) in events

    # B is already standalone [dst-b] with only a tombstone AlterReplicateConfig task:
    # teardown must skip re-promoting or detaching B and go straight to promoting A.
    assert ("promote_until_writable", "dst-b") not in events
    assert ("apply_config", "http://dn:19530", False, [], False) not in events

    # Verify teardown order: drop downstream-only c_after -> force-promote A ->
    # write fresh A->B on A -> restart A's cdc -> switchover_helper(A, B).
    drop_after_idx = next(
        idx for idx, ev in enumerate(events) if ev[0] == "dn:drop_collection" and ev[1].endswith("_after")
    )
    promote_a_idx = events.index(("promote_until_writable", "src-a"))
    refresh_a_idx = events.index(("apply_config", "http://up:19530", False, [("src-a", "dst-b")], False))
    restart_cdc_idx = events.index(("restart_component", "src-a", "cdc"))
    restore_sw_idx = events.index(("switchover_helper", "src-a", "dst-b", False))
    assert drop_after_idx < promote_a_idx < refresh_a_idx < restart_cdc_idx < restore_sw_idx


def test_partial_switchover_teardown_runs_on_force_promote_timeout(monkeypatch):
    test, up_client, dn_client, fake_switchover, events, chaos_state, _warnings = _make_partial_switchover_fixture(
        monkeypatch, fail_force_promote=True
    )

    with pytest.raises(TimeoutError, match="#57125"):
        test.test_force_promote_during_partial_switchover(
            upstream_client=up_client,
            downstream_client=dn_client,
            sync_timeout=10,
            switchover_helper=fake_switchover,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )

    assert chaos_state["active"] is False
    # B remained un-promoted (A -> B with a parked partial AlterReplicateConfig task):
    # teardown must force-promote B first before promoting A and restoring A -> B.
    assert ("apply_config", "http://dn:19530", False, [], False) not in events
    chaos_delete_idx = events.index(("chaos:delete",))
    promote_b_idx = events.index(("promote_until_writable", "dst-b"))
    promote_a_idx = events.index(("promote_until_writable", "src-a"))
    refresh_a_idx = events.index(("apply_config", "http://up:19530", False, [("src-a", "dst-b")], False))
    restart_cdc_idx = events.index(("restart_component", "src-a", "cdc"))
    restore_sw_idx = events.index(("switchover_helper", "src-a", "dst-b", False))
    assert chaos_delete_idx < promote_b_idx < promote_a_idx < refresh_a_idx < restart_cdc_idx < restore_sw_idx


def test_partial_switchover_teardown_detaches_b_when_flipped_to_ba(monkeypatch):
    test, up_client, dn_client, fake_switchover, events, chaos_state, warnings = _make_partial_switchover_fixture(
        monkeypatch, fail_force_promote=True, flip_b_to_ba_on_chaos_delete=True
    )

    with pytest.raises(TimeoutError, match="#57125"):
        test.test_force_promote_during_partial_switchover(
            upstream_client=up_client,
            downstream_client=dn_client,
            sync_timeout=10,
            switchover_helper=fake_switchover,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )

    assert chaos_state["active"] is False
    # Delayed switchover already flipped B to primary B -> A: teardown must detach B
    # with force_promote=False (NOT force_promote=True) before promoting A.
    assert ("promote_until_writable", "dst-b") not in events
    chaos_delete_idx = events.index(("chaos:delete",))
    detach_b_idx = events.index(("apply_config", "http://dn:19530", False, [], False))
    promote_a_idx = events.index(("promote_until_writable", "src-a"))
    refresh_a_idx = events.index(("apply_config", "http://up:19530", False, [("src-a", "dst-b")], False))
    restart_cdc_idx = events.index(("restart_component", "src-a", "cdc"))
    restore_sw_idx = events.index(("switchover_helper", "src-a", "dst-b", False))
    assert chaos_delete_idx < detach_b_idx < promote_a_idx < refresh_a_idx < restart_cdc_idx < restore_sw_idx
    assert any("residual reverse CDC keys" in w for w in warnings)


def test_partial_switchover_teardown_promotes_b_when_pending_alter_task_remains(monkeypatch):
    test, up_client, dn_client, fake_switchover, events, chaos_state, _warnings = _make_partial_switchover_fixture(
        monkeypatch, keep_pending_alter_task_after_promote=True
    )

    test.test_force_promote_during_partial_switchover(
        upstream_client=up_client,
        downstream_client=dn_client,
        sync_timeout=10,
        switchover_helper=fake_switchover,
        milvus_ns="chaos-testing",
        source_cluster_id="src-a",
        target_cluster_id="dst-b",
        upstream_uri="http://up:19530",
        upstream_token="root:Milvus",
        downstream_uri="http://dn:19530",
        downstream_token="root:Milvus",
        pchannel_num=2,
    )

    assert chaos_state["active"] is False
    # Even when topology reports standalone [dst-b], a non-tombstone AlterReplicateConfig task
    # must cause teardown to run promote_call_until_writable on B before promoting A.
    promote_b_idx = events.index(("promote_until_writable", "dst-b"))
    promote_a_idx = events.index(("promote_until_writable", "src-a"))
    assert promote_b_idx < promote_a_idx


def test_partial_switchover_fails_without_ready_upstream_cdc_pod(monkeypatch):
    test, up_client, dn_client, fake_switchover, _events, _chaos_state, _warnings = _make_partial_switchover_fixture(
        monkeypatch, cdc_pods=[]
    )

    with pytest.raises(AssertionError, match="no Ready upstream CDC pod found for src-a"):
        test.test_force_promote_during_partial_switchover(
            upstream_client=up_client,
            downstream_client=dn_client,
            sync_timeout=10,
            switchover_helper=fake_switchover,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )


def test_partial_switchover_logs_warning_before_topology_skips(monkeypatch):
    # Case 1: pchannel_num < 2
    test1, up1, dn1, sw1, _e1, _c1, warnings1 = _make_partial_switchover_fixture(monkeypatch)
    with pytest.raises(pytest.skip.Exception, match="pchannel_num >= 2"):
        test1.test_force_promote_during_partial_switchover(
            upstream_client=up1,
            downstream_client=dn1,
            sync_timeout=10,
            switchover_helper=sw1,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=1,
        )
    assert any("[PARTIAL_SW][SKIP]" in w and "pchannel_num >= 2" in w for w in warnings1)

    # Case 2: < 2 Ready streamingnode pods
    single_sn = [
        {
            "metadata": {"name": "src-a-milvus-streamingnode-c"},
            "status": {"podIP": "10.0.0.1", "conditions": [{"type": "Ready", "status": "True"}]},
        }
    ]
    test2, up2, dn2, sw2, _e2, _c2, warnings2 = _make_partial_switchover_fixture(
        monkeypatch, streamingnode_pods=single_sn
    )
    with pytest.raises(pytest.skip.Exception, match="cluster layout cannot withhold a non-control streamingnode"):
        test2.test_force_promote_during_partial_switchover(
            upstream_client=up2,
            downstream_client=dn2,
            sync_timeout=10,
            switchover_helper=sw2,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )
    assert any("[PARTIAL_SW][SKIP]" in w and "at least 2 Ready streamingnode pods" in w for w in warnings2)


def test_get_replicate_topology_falls_back_to_etcd_on_rpc_error(monkeypatch):
    test = _TestCDCForcePromote()

    class FailingRpcClient:
        def get_replicate_configuration(self, timeout=30):
            raise RuntimeError("transient RPC error")

    standalone_meta = _pb_bytes(1, _pb_bytes(1, _pb_str(1, "mce-d-1")))
    monkeypatch.setattr(
        test,
        "_etcd_get",
        lambda pod, ns, key, **kwargs: [(key, standalone_meta)],
    )

    assert test._get_replicate_topology(FailingRpcClient(), "mce-d-1-etcd-0", "mce-d-1/meta", "chaos-testing") == (
        ["mce-d-1"],
        [],
    )


def test_find_etcd_pod_uses_operator_label_before_namespace_scan(monkeypatch):
    test = _TestCDCForcePromote()
    seen_cmds = []

    def fake_run(cmd, **kwargs):
        seen_cmds.append(cmd)
        if any("app.kubernetes.io/name=etcd" in arg for arg in cmd):
            return types.SimpleNamespace(
                returncode=0,
                stdout='{"items":[{"metadata":{"name":"mce-d-1-etcd-0"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}',
                stderr="",
            )
        return types.SimpleNamespace(returncode=0, stdout='{"items":[]}', stderr="")

    monkeypatch.setattr(_fp_mod.subprocess, "run", fake_run)

    assert test._find_etcd_pod("mce-d-1", "chaos-testing") == "mce-d-1-etcd-0"
    assert len(seen_cmds) == 2
    assert "app.kubernetes.io/instance=mce-d-1-etcd" in seen_cmds[0]
    assert "app.kubernetes.io/instance=mce-d-1,app.kubernetes.io/name=etcd" in seen_cmds[1]


def test_delete_network_chaos_checks_delete_and_verifies_removal(monkeypatch):
    test = _TestCDCForcePromote()

    # Case 1: delete succeeds and get confirms removal.
    seen_cmds = []

    def fake_ok(cmd, **kwargs):
        seen_cmds.append(cmd)
        return types.SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(_fp_mod.subprocess, "run", fake_ok)
    test._delete_network_chaos("cdc-ps-1", "chaos-testing", timeout=45)
    assert seen_cmds == [
        [
            "kubectl",
            "delete",
            "networkchaos",
            "cdc-ps-1",
            "-n",
            "chaos-testing",
            "--ignore-not-found",
            "--wait=true",
            "--timeout=45s",
        ],
        [
            "kubectl",
            "get",
            "networkchaos",
            "cdc-ps-1",
            "-n",
            "chaos-testing",
            "--ignore-not-found",
            "-o",
            "name",
        ],
    ]

    # Case 2: kubectl delete exits non-zero -> raises without running get.
    seen_cmds.clear()

    def fake_delete_fail(cmd, **kwargs):
        seen_cmds.append(cmd)
        return types.SimpleNamespace(returncode=1, stdout="", stderr="timed out waiting for delete")

    monkeypatch.setattr(_fp_mod.subprocess, "run", fake_delete_fail)
    with pytest.raises(RuntimeError, match="failed to delete NetworkChaos cdc-ps-1 \\(rc=1\\)"):
        test._delete_network_chaos("cdc-ps-1", "chaos-testing")
    assert len(seen_cmds) == 1

    # Case 3: kubectl delete returns 0, but kubectl get still sees the object.
    def fake_still_present(cmd, **kwargs):
        if cmd[:2] == ["kubectl", "delete"]:
            return types.SimpleNamespace(returncode=0, stdout="", stderr="")
        return types.SimpleNamespace(
            returncode=0,
            stdout="networkchaos.chaos-mesh.org/cdc-ps-1\n",
            stderr="",
        )

    monkeypatch.setattr(_fp_mod.subprocess, "run", fake_still_present)
    with pytest.raises(RuntimeError, match="NetworkChaos cdc-ps-1 still present or verification failed"):
        test._delete_network_chaos("cdc-ps-1", "chaos-testing")

    # Case 4: kubectl get returns non-zero.
    def fake_get_error(cmd, **kwargs):
        if cmd[:2] == ["kubectl", "delete"]:
            return types.SimpleNamespace(returncode=0, stdout="", stderr="")
        return types.SimpleNamespace(returncode=1, stdout="", stderr="apiserver unavailable")

    monkeypatch.setattr(_fp_mod.subprocess, "run", fake_get_error)
    with pytest.raises(RuntimeError, match="NetworkChaos cdc-ps-1 still present or verification failed \\(rc=1\\)"):
        test._delete_network_chaos("cdc-ps-1", "chaos-testing")


def test_partial_switchover_step7_chaos_delete_failure_skips_post_unblock_assertions(monkeypatch):
    # Fail Step 7 deletion on attempt 1 (kubectl delete rc=1); finally's retry succeeds.
    test, up_client, dn_client, fake_switchover, events, chaos_state, _warnings = _make_partial_switchover_fixture(
        monkeypatch, fail_chaos_delete_attempts={1}
    )

    with pytest.raises(RuntimeError, match="failed to delete NetworkChaos"):
        test.test_force_promote_during_partial_switchover(
            upstream_client=up_client,
            downstream_client=dn_client,
            sync_timeout=10,
            switchover_helper=fake_switchover,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )

    # Post-unblock insert (50 rows) must NOT have run after Step 7 delete failed.
    assert not any(ev[0] == "dn:insert" and ev[2] == 50 for ev in events)
    # Step 6 insert (100 rows) ran while chaos was active.
    assert any(ev[0] == "dn:insert" and ev[2] == 100 and ev[3] is True for ev in events)
    # finally attempted cleanup again and succeeded.
    assert chaos_state["delete_attempts"] == 2
    assert chaos_state["active"] is False
    assert ("chaos:delete_failed", 1) in events
    assert ("chaos:delete",) in events
    assert ("switchover_helper", "src-a", "dst-b", False) in events

    # Also verify Step 7 fails when kubectl delete returns 0 but kubectl get still sees the object.
    test2, up2, dn2, sw2, events2, chaos_state2, _w2 = _make_partial_switchover_fixture(
        monkeypatch, chaos_still_present_on_get_attempts={1}
    )
    with pytest.raises(RuntimeError, match="still present or verification failed"):
        test2.test_force_promote_during_partial_switchover(
            upstream_client=up2,
            downstream_client=dn2,
            sync_timeout=10,
            switchover_helper=sw2,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )
    assert not any(ev[0] == "dn:insert" and ev[2] == 50 for ev in events2)
    assert chaos_state2["delete_attempts"] == 2
    assert chaos_state2["active"] is False


def test_partial_switchover_finally_chaos_delete_failure_and_restore_error_semantics(monkeypatch):
    # Case 1: Body fails (force_promote timeout) AND finally chaos deletion fails ->
    # must record restore_error (skipping drop sync wait), still run best-effort topology restore,
    # and NOT mask the original TimeoutError.
    test, up_client, dn_client, fake_switchover, events, chaos_state, _warnings = _make_partial_switchover_fixture(
        monkeypatch, fail_force_promote=True, fail_chaos_delete_attempts={1}
    )

    with pytest.raises(TimeoutError, match="#57125"):
        test.test_force_promote_during_partial_switchover(
            upstream_client=up_client,
            downstream_client=dn_client,
            sync_timeout=10,
            switchover_helper=fake_switchover,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )

    assert chaos_state["active"] is True
    assert any(ev[0] == "log_error" and "failed to delete NetworkChaos" in ev[1] for ev in events)
    assert ("switchover_helper", "src-a", "dst-b", True) in events
    assert not any(ev[0] == "wait_for_sync" and ev[1].startswith("cleanup drop collection") for ev in events)
    assert ("log_test_end", "test_force_promote_during_partial_switchover", False) in events

    # Case 2: Body fails AND BOTH chaos deletion and topology restore fail -> still does not mask body error.
    test2, up2, dn2, sw2, events2, _cs2, _w2 = _make_partial_switchover_fixture(
        monkeypatch,
        fail_force_promote=True,
        fail_chaos_delete_attempts={1},
        fail_switchover_restore=True,
    )
    with pytest.raises(TimeoutError, match="#57125"):
        test2.test_force_promote_during_partial_switchover(
            upstream_client=up2,
            downstream_client=dn2,
            sync_timeout=10,
            switchover_helper=sw2,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )
    assert any(ev[0] == "log_error" and "failed to delete NetworkChaos" in ev[1] for ev in events2)
    assert any(ev[0] == "log_error" and "partial switchover topology restore failed" in ev[1] for ev in events2)

    # Case 3: Body passes AND teardown fails -> restore_error MUST be surfaced.
    test3, up3, dn3, sw3, events3, _cs3, _w3 = _make_partial_switchover_fixture(
        monkeypatch, fail_switchover_restore=True
    )
    with pytest.raises(RuntimeError, match="simulated switchover restore failure"):
        test3.test_force_promote_during_partial_switchover(
            upstream_client=up3,
            downstream_client=dn3,
            sync_timeout=10,
            switchover_helper=sw3,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )
    assert ("log_test_end", "test_force_promote_during_partial_switchover", False) in events3

    # Case 4: Partial/failed kubectl create in Step 2 -> chaos_active was set BEFORE create,
    # so finally still attempts NetworkChaos cleanup.
    test4, up4, dn4, sw4, events4, chaos_state4, _w4 = _make_partial_switchover_fixture(
        monkeypatch, fail_chaos_create=True
    )
    with pytest.raises(AssertionError, match="failed to create NetworkChaos"):
        test4.test_force_promote_during_partial_switchover(
            upstream_client=up4,
            downstream_client=dn4,
            sync_timeout=10,
            switchover_helper=sw4,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )
    assert chaos_state4["delete_attempts"] == 1
    assert chaos_state4["active"] is False
    assert ("chaos:create_failed",) in events4
    assert ("chaos:delete",) in events4


def test_partial_switchover_teardown_waits_for_b_reverse_cdc_keys_before_promoting_a(monkeypatch):
    # Case 1: Reverse CDC keys remain on B for one poll after force_promote=False detach,
    # then clear on the second poll -> promote_call_until_writable(A) runs strictly AFTER clearing.
    test, up_client, dn_client, fake_switchover, events, chaos_state, warnings = _make_partial_switchover_fixture(
        monkeypatch,
        fail_force_promote=True,
        flip_b_to_ba_on_chaos_delete=True,
        reverse_cdc_clear_after_polls=2,
    )

    with pytest.raises(TimeoutError, match="#57125"):
        test.test_force_promote_during_partial_switchover(
            upstream_client=up_client,
            downstream_client=dn_client,
            sync_timeout=120,
            switchover_helper=fake_switchover,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )

    assert chaos_state["active"] is False
    detach_b_idx = events.index(("apply_config", "http://dn:19530", False, [], False))
    wait_reverse_idx = events.index(("wait_for_sync", "reverse CDC keys cleared on dst-b", 60))
    promote_a_idx = events.index(("promote_until_writable", "src-a"))
    # Polls after detach_b: first still sees reverse key, second sees empty list.
    post_detach_polls = [
        (idx, ev[1]) for idx, ev in enumerate(events) if idx > detach_b_idx and ev[0] == "list_dn_cdc_keys"
    ]
    assert len(post_detach_polls) == 2
    assert post_detach_polls[0][1] == [
        "dst-b/meta/streamingcoord-meta/replicating-pchannel/src-a-dst-b-rootcoord-dml_0"
    ]
    assert post_detach_polls[1][1] == []
    assert detach_b_idx < wait_reverse_idx < post_detach_polls[0][0] < post_detach_polls[1][0] < promote_a_idx
    assert not any("did not clear" in w for w in warnings)

    # Case 2: Reverse CDC keys never clear within bounded wait -> warn and continue topology restore.
    test2, up2, dn2, sw2, events2, _cs2, warnings2 = _make_partial_switchover_fixture(
        monkeypatch,
        fail_force_promote=True,
        flip_b_to_ba_on_chaos_delete=True,
        reverse_cdc_clear_after_polls=-1,
    )
    orig_wait = test2.wait_for_sync

    def bounded_timeout_wait(check_func, timeout=120, operation_name="operation"):
        if operation_name == "reverse CDC keys cleared on dst-b":
            events2.append(("wait_for_sync", operation_name, timeout))
            assert check_func() is False
            return False
        return orig_wait(check_func, timeout, operation_name)

    monkeypatch.setattr(test2, "wait_for_sync", bounded_timeout_wait)

    with pytest.raises(TimeoutError, match="#57125"):
        test2.test_force_promote_during_partial_switchover(
            upstream_client=up2,
            downstream_client=dn2,
            sync_timeout=120,
            switchover_helper=sw2,
            milvus_ns="chaos-testing",
            source_cluster_id="src-a",
            target_cluster_id="dst-b",
            upstream_uri="http://up:19530",
            upstream_token="root:Milvus",
            downstream_uri="http://dn:19530",
            downstream_token="root:Milvus",
            pchannel_num=2,
        )

    detach_b_idx2 = events2.index(("apply_config", "http://dn:19530", False, [], False))
    wait_reverse_idx2 = events2.index(("wait_for_sync", "reverse CDC keys cleared on dst-b", 60))
    promote_a_idx2 = events2.index(("promote_until_writable", "src-a"))
    restore_sw_idx2 = events2.index(("switchover_helper", "src-a", "dst-b", False))
    assert detach_b_idx2 < wait_reverse_idx2 < promote_a_idx2 < restore_sw_idx2
    assert any("did not clear within 60s; continuing topology restore" in w for w in warnings2)
