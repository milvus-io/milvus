"""
CDC force-promote failover scenario tests.

Each test exercises a path through the streamingnode replicate interceptor's
SwitchReplicateMode + force-promote ack-callback flow:
- basic           — kill source, promote secondary, verify writable
- target_restart  — restart secondary mid-promote
- source_restart  — restart primary mid-promote
- incomplete_ddl  — release on primary then immediately promote (Ignore=true path)
- network_partition — partition source↔target, then promote
- partial_switchover — withhold non-control channels of a planned switchover, then force-promote (#57125)
- endurance (skipif) — repeated promote/restore loop for ENDURANCE_DURATION_MINUTES

Every test's `finally` restores the A→B topology via switchover_helper so
subsequent tests start from a known state.
"""

import base64
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time

import pytest
import yaml
from common.common_type import CaseLabel
from pymilvus import MilvusClient

from .base import TestCDCSyncBase, logger

FAILOVER_TIMEOUT = int(os.getenv("FAILOVER_TIMEOUT", "180"))
FORCE_PROMOTE_RPC_TIMEOUT = int(os.getenv("FORCE_PROMOTE_RPC_TIMEOUT", "60"))
PROMOTE_RETRY_INTERVAL = 5
DEFAULT_INSERT_COUNT = 200

# Internal streamingcoord protobuf constants (see pkg/proto/streaming.proto and
# pkg/proto/messages.proto). Decoded via wire format so tests need no Go-only
# streamingpb Python bindings.
BROADCAST_TASK_STATE_DONE = 2
BROADCAST_TASK_STATE_REPLICATED = 4
BROADCAST_TASK_STATE_TOMBSTONE = 5
MESSAGE_TYPE_ALTER_REPLICATE_CONFIG = "800"
CONTROL_CHANNEL_SUFFIX = "_vcchan"
PCHANNEL_META_STATE_ASSIGNED = 3


def _read_varint(data: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        if pos >= len(data):
            raise ValueError("truncated protobuf varint")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, pos
        shift += 7
        if shift > 63:
            raise ValueError("protobuf varint overflow")


def _decode_protobuf_fields(data: bytes) -> dict[int, list]:
    """Decode raw protobuf wire bytes into {field_number: [values]}."""
    fields: dict[int, list] = {}
    pos = 0
    end = len(data)
    while pos < end:
        tag, pos = _read_varint(data, pos)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if wire_type == 0:
            value, pos = _read_varint(data, pos)
        elif wire_type == 1:
            if pos + 8 > end:
                raise ValueError("truncated protobuf 64-bit field")
            value = data[pos : pos + 8]
            pos += 8
        elif wire_type == 2:
            length, pos = _read_varint(data, pos)
            if pos + length > end:
                raise ValueError("truncated protobuf length-delimited field")
            value = data[pos : pos + length]
            pos += length
        elif wire_type == 5:
            if pos + 4 > end:
                raise ValueError("truncated protobuf 32-bit field")
            value = data[pos : pos + 4]
            pos += 4
        else:
            raise ValueError(f"unsupported protobuf wire type: {wire_type}")
        fields.setdefault(field_num, []).append(value)
    return fields


def _extract_host_ip(address: str) -> str:
    address = (address or "").strip()
    if not address:
        return ""
    if address.startswith("["):
        return address[1:].split("]", 1)[0]
    if ":" in address:
        return address.rsplit(":", 1)[0]
    return address


def _parse_cchannel_pchannel(raw: bytes) -> str:
    """Parse streamingpb.CChannelMeta (field 1: string pchannel)."""
    fields = _decode_protobuf_fields(raw)
    vals = fields.get(1, [])
    return vals[0].decode("utf-8") if vals else ""


def _parse_pchannel_meta(raw: bytes) -> tuple[str, str, int]:
    """Parse streamingpb.PChannelMeta -> (pchannel_name, node_ip, state)."""
    fields = _decode_protobuf_fields(raw)
    name = ""
    if 1 in fields:
        ch_fields = _decode_protobuf_fields(fields[1][0])
        if 1 in ch_fields:
            name = ch_fields[1][0].decode("utf-8")
    node_ip = ""
    if 2 in fields:
        node_fields = _decode_protobuf_fields(fields[2][0])
        if 2 in node_fields:
            node_ip = _extract_host_ip(node_fields[2][0].decode("utf-8"))
    state = fields[3][0] if 3 in fields else 0
    return name, node_ip, state


def _parse_broadcast_task(raw: bytes) -> dict:
    """Parse streamingpb.BroadcastTask wire bytes for ACK progress checks."""
    fields = _decode_protobuf_fields(raw)
    state = fields[2][0] if 2 in fields else 0
    bitmap = list(fields[3][0]) if 3 in fields else []

    properties: dict[str, str] = {}
    if 1 in fields:
        msg_fields = _decode_protobuf_fields(fields[1][0])
        for entry_bytes in msg_fields.get(2, []):
            entry = _decode_protobuf_fields(entry_bytes)
            key = entry[1][0].decode("utf-8") if 1 in entry else ""
            val = entry[2][0].decode("utf-8") if 2 in entry else ""
            if key:
                properties[key] = val

    vchannels: list[str] = []
    bh_b64 = properties.get("_bh", "")
    if bh_b64:
        bh_fields = _decode_protobuf_fields(base64.b64decode(bh_b64))
        vchannels = [vc.decode("utf-8") for vc in bh_fields.get(2, [])]

    acked_vchannels = [vc for idx, vc in enumerate(vchannels) if idx < len(bitmap) and bitmap[idx] != 0]
    unacked_vchannels = [vc for idx, vc in enumerate(vchannels) if idx >= len(bitmap) or bitmap[idx] == 0]
    return {
        "state": state,
        "message_type": properties.get("_t", ""),
        "vchannels": vchannels,
        "acked_bitmap": bitmap,
        "acked_vchannels": acked_vchannels,
        "unacked_vchannels": unacked_vchannels,
        "control_channel_acked": any(vc.endswith(CONTROL_CHANNEL_SUFFIX) for vc in acked_vchannels),
    }


def _is_partial_replicated_alter_replicate_task(task: dict) -> bool:
    """Return True when a REPLICATED AlterReplicateConfig task has ACKed its
    control channel while at least one non-control channel remains unacked."""
    return (
        task.get("state") == BROADCAST_TASK_STATE_REPLICATED
        and task.get("message_type") == MESSAGE_TYPE_ALTER_REPLICATE_CONFIG
        and bool(task.get("control_channel_acked"))
        and len(task.get("unacked_vchannels", [])) >= 1
    )


def _is_incomplete_alter_replicate_task(task: dict) -> bool:
    """Return True when an AlterReplicateConfig broadcast task is still active
    (neither DONE nor TOMBSTONE) — e.g. a parked partial REPLICATED task or an
    in-flight PENDING/WAIT_ACK task."""
    return task.get("message_type") == MESSAGE_TYPE_ALTER_REPLICATE_CONFIG and task.get("state") not in (
        BROADCAST_TASK_STATE_DONE,
        BROADCAST_TASK_STATE_TOMBSTONE,
    )


def _parse_replicate_configuration_meta(raw: bytes) -> tuple[list[str], list[tuple[str, str]]]:
    """Parse streamingpb.ReplicateConfigurationMeta -> (sorted cluster IDs, sorted edges)."""
    meta_fields = _decode_protobuf_fields(raw)
    if 1 not in meta_fields:
        return [], []
    cfg_fields = _decode_protobuf_fields(meta_fields[1][0])
    clusters = []
    for cluster_bytes in cfg_fields.get(1, []):
        c_fields = _decode_protobuf_fields(cluster_bytes)
        if 1 in c_fields:
            clusters.append(c_fields[1][0].decode("utf-8"))
    edges = []
    for edge_bytes in cfg_fields.get(2, []):
        e_fields = _decode_protobuf_fields(edge_bytes)
        src = e_fields[1][0].decode("utf-8") if 1 in e_fields else ""
        dst = e_fields[2][0].decode("utf-8") if 2 in e_fields else ""
        edges.append((src, dst))
    return sorted(clusters), sorted(edges)


def _is_pod_ready(pod: dict) -> bool:
    if pod.get("metadata", {}).get("deletionTimestamp"):
        return False
    for cond in pod.get("status", {}).get("conditions", []):
        if cond.get("type") == "Ready" and cond.get("status") == "True":
            return True
    return False


def _select_non_control_streamingnode_from_state(
    streamingnode_pods: list[dict],
    control_pchannel: str,
    pchannel_owners: dict[str, str],
    mapped_pchannels: list[str],
) -> tuple[str, list[str]]:
    """Select a Ready streamingnode pod that does NOT own control_pchannel and
    owns at least one mapped non-control pchannel.

    Returns (pod_name, sorted_withheld_pchannels).
    Raises ValueError when cluster topology cannot support partial withholding.
    """
    ready_pods = [p for p in streamingnode_pods if _is_pod_ready(p)]
    if len(ready_pods) < 2:
        raise ValueError(f"need at least 2 Ready streamingnode pods, found {len(ready_pods)}")
    control_ip = pchannel_owners.get(control_pchannel, "")
    if not control_ip:
        raise ValueError(f"control pchannel {control_pchannel!r} has no assigned streamingnode IP")

    candidates = []
    for pod in ready_pods:
        pod_ip = pod.get("status", {}).get("podIP", "")
        pod_name = pod.get("metadata", {}).get("name", "")
        if not pod_ip or pod_ip == control_ip:
            continue
        owned = sorted(ch for ch in mapped_pchannels if ch != control_pchannel and pchannel_owners.get(ch) == pod_ip)
        if owned:
            candidates.append((pod_name, owned))
    if not candidates:
        raise ValueError(f"no Ready non-control streamingnode pod owns any mapped pchannel (control_ip={control_ip})")
    # Pick the candidate with the smallest non-empty withheld channel set
    # (tie-broken by pod name) for deterministic behavior.
    candidates.sort(key=lambda item: (len(item[1]), item[0]))
    return candidates[0]


def _build_pod_partition_manifest(
    chaos_name: str,
    source_pods: list[str],
    target_pods: list[str],
    milvus_ns: str,
) -> dict:
    """Return a Chaos Mesh NetworkChaos manifest bidirectionally partitioning
    explicit source_pods from explicit target_pods."""
    return {
        "apiVersion": "chaos-mesh.org/v1alpha1",
        "kind": "NetworkChaos",
        "metadata": {
            "name": chaos_name,
            "namespace": milvus_ns,
        },
        "spec": {
            "action": "partition",
            "mode": "all",
            "selector": {"pods": {milvus_ns: sorted(source_pods)}},
            "direction": "both",
            "target": {
                "mode": "all",
                "selector": {"pods": {milvus_ns: sorted(target_pods)}},
            },
        },
    }


def _filter_reverse_cdc_task_keys(keys: list[str], source_cluster_id: str) -> list[str]:
    """Return etcd keys under streamingcoord-meta/replicating-pchannel/ that
    target source_cluster_id."""
    marker = f"/streamingcoord-meta/replicating-pchannel/{source_cluster_id}-"
    return sorted(k for k in keys if marker in k)


@pytest.mark.tags(CaseLabel.CDC)
class TestCDCForcePromote(TestCDCSyncBase):
    """Force-promote failover scenarios."""

    def setup_method(self):
        self.resources_to_cleanup = []
        self._upstream_client = None
        self._downstream_client = None

    def teardown_method(self):
        """Safety-net cleanup: iterates resources_to_cleanup if a test raised
        before its own finally could run. Normal cleanup happens in each test's
        finally block."""
        for resource_type, resource_name in getattr(self, "resources_to_cleanup", []):
            if resource_type != "collection":
                continue
            for client in (
                getattr(self, "_upstream_client", None),
                getattr(self, "_downstream_client", None),
            ):
                if client is None:
                    continue
                try:
                    self.cleanup_collection(client, resource_name)
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _build_standalone_config(self, cluster_id, uri, token, pchannel_num):
        return {
            "clusters": [
                {
                    "cluster_id": cluster_id,
                    "connection_param": {"uri": uri, "token": token},
                    "pchannels": [f"{cluster_id}-rootcoord-dml_{i}" for i in range(pchannel_num)],
                }
            ],
            "cross_cluster_topology": [],
        }

    def do_force_promote(
        self,
        downstream_client,
        target_cluster_id,
        downstream_uri,
        downstream_token,
        pchannel_num,
        timeout=FORCE_PROMOTE_RPC_TIMEOUT,
    ):
        """Call force_promote on downstream with a standalone-primary config."""
        config = self._build_standalone_config(target_cluster_id, downstream_uri, downstream_token, pchannel_num)
        downstream_client.update_replicate_configuration(
            timeout=timeout,
            force_promote=True,
            **config,
        )
        logger.info(f"[FORCE_PROMOTE] called on {target_cluster_id} (standalone primary config)")

    def is_already_primary_error(self, err):
        return "force promote can only be used on secondary clusters" in str(
            err
        ) and "current cluster is primary" in str(err)

    def promote_call_until_writable(
        self,
        downstream_client,
        target_cluster_id,
        downstream_uri,
        downstream_token,
        pchannel_num,
        timeout=FAILOVER_TIMEOUT,
    ):
        """Retry force_promote + probe write until success or timeout.

        A probe write creates+drops a throwaway collection. This proves
        downstream is in standalone-primary mode and accepts DDL.
        """
        deadline = time.time() + timeout
        last_err = None
        while time.time() < deadline:
            try:
                try:
                    remaining = max(1, int(deadline - time.time()))
                    self.do_force_promote(
                        downstream_client,
                        target_cluster_id,
                        downstream_uri,
                        downstream_token,
                        pchannel_num,
                        timeout=min(FORCE_PROMOTE_RPC_TIMEOUT, remaining),
                    )
                except Exception as e:
                    if not self.is_already_primary_error(e):
                        raise
                    logger.info("[FORCE_PROMOTE] target is already primary; probing writable state")
                probe = self.gen_unique_name("promote_probe", max_length=40)
                schema = self.create_default_schema(downstream_client)
                downstream_client.create_collection(probe, schema=schema)
                downstream_client.drop_collection(probe)
                logger.info("[FORCE_PROMOTE] probe write succeeded — cluster writable")
                return
            except Exception as e:
                last_err = e
                logger.warning(f"[FORCE_PROMOTE_RETRY] failed: {e}")
                sleep_seconds = min(PROMOTE_RETRY_INTERVAL, max(0, deadline - time.time()))
                if sleep_seconds:
                    time.sleep(sleep_seconds)
        raise TimeoutError(f"force_promote did not become writable within {timeout}s; last error: {last_err}")

    def cleanup_resources(self):
        """Drop any collections registered in resources_to_cleanup."""
        for resource_type, resource_name in self.resources_to_cleanup:
            if resource_type != "collection":
                continue
            for client_label, client in (
                ("upstream", self._upstream_client),
                ("downstream", self._downstream_client),
            ):
                if client is None:
                    continue
                try:
                    self.cleanup_collection(client, resource_name)
                    logger.info(f"[CLEANUP] dropped {resource_name} on {client_label}")
                except Exception as e:
                    logger.warning(f"[CLEANUP] failed to drop {resource_name} on {client_label}: {e}")
        self.resources_to_cleanup = []

    def cleanup_downstream_only_collection(self, collection_name):
        """Drop a collection created while downstream is force-promoted primary."""
        client = self._downstream_client
        if client is None:
            return
        try:
            if client.has_collection(collection_name):
                logger.info(f"[CLEANUP] Cleaning up downstream-only collection: {collection_name}")
                client.drop_collection(collection_name)
                logger.info(f"[SUCCESS] Downstream-only collection {collection_name} cleaned up successfully")
        except Exception as e:
            logger.warning(f"[FAILED] Failed to cleanup downstream-only collection {collection_name}: {e}")
        finally:
            self.resources_to_cleanup = [
                resource for resource in self.resources_to_cleanup if resource != ("collection", collection_name)
            ]

    # ------------------------------------------------------------------
    # Tests
    # ------------------------------------------------------------------

    def test_force_promote_basic(
        self,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        kubectl_helper,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """Insert N → kill source → force_promote(downstream) → verify writable."""
        start_time = time.time()
        c_name = self.gen_unique_name("test_fp_basic", max_length=50)
        c_after = f"{c_name}_after"

        self.log_test_start("test_force_promote_basic", "FORCE_PROMOTE_BASIC", c_name)
        self._upstream_client = upstream_client
        self._downstream_client = downstream_client
        self.resources_to_cleanup.append(("collection", c_name))
        self.resources_to_cleanup.append(("collection", c_after))

        try:
            self.cleanup_collection(upstream_client, c_name)
            schema = self.create_manual_id_schema(upstream_client)
            upstream_client.create_collection(collection_name=c_name, schema=schema)
            index_params = upstream_client.prepare_index_params()
            index_params.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            upstream_client.create_index(c_name, index_params)
            upstream_client.load_collection(c_name)

            assert self.wait_for_sync(
                lambda: downstream_client.has_collection(c_name),
                sync_timeout,
                f"create collection {c_name}",
            )

            data = self.generate_test_data_with_id(DEFAULT_INSERT_COUNT, start_id=0)
            upstream_client.insert(c_name, data)
            upstream_client.flush(c_name)

            def check_synced():
                try:
                    res = downstream_client.query(collection_name=c_name, filter="", output_fields=["count(*)"])
                    cnt = res[0]["count(*)"] if res else 0
                    logger.info(f"[SYNC_PROGRESS] downstream count: {cnt}/{DEFAULT_INSERT_COUNT}")
                    return cnt >= DEFAULT_INSERT_COUNT
                except Exception as e:
                    logger.warning(f"sync check failed: {e}")
                    return False

            assert self.wait_for_sync(check_synced, sync_timeout, f"initial sync {c_name}")

            # Kill source containers while preserving Pod objects.
            logger.info(f"[FAILOVER] Killing source containers (instance={source_cluster_id})...")
            kubectl_helper.kill_containers(source_cluster_id)

            # Promote downstream — retry until writable
            self.promote_call_until_writable(
                downstream_client,
                target_cluster_id,
                downstream_uri,
                downstream_token,
                pchannel_num,
            )

            # On downstream (now standalone primary), create a new collection + insert
            schema_after = self.create_manual_id_schema(downstream_client)
            downstream_client.create_collection(collection_name=c_after, schema=schema_after)
            idx_after = downstream_client.prepare_index_params()
            idx_after.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            downstream_client.create_index(c_after, idx_after)
            downstream_client.load_collection(c_after)
            data_after = self.generate_test_data_with_id(100, start_id=0)
            downstream_client.insert(c_after, data_after)
            downstream_client.flush(c_after)

            res = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
            assert res and res[0]["count(*)"] >= 100, f"downstream not writable after force_promote: count={res}"
        finally:
            body_failed = sys.exc_info()[0] is not None
            logger.info("[TEARDOWN] Waiting for source pods before topology restore...")
            try:
                kubectl_helper.wait_for_pods_ready(source_cluster_id, timeout=300)
            except Exception as e:
                logger.error(f"pods not ready before restore, attempting restore anyway: {e}")
            self.cleanup_downstream_only_collection(c_after)
            logger.info("[TEARDOWN] Restoring A→B topology...")
            restore_error = None
            try:
                switchover_helper(source_cluster_id, target_cluster_id)
            except Exception as e:
                logger.error(f"switchover restore failed: {e}")
                restore_error = e
            self.cleanup_resources()
            self.log_test_end(
                "test_force_promote_basic", restore_error is None and not body_failed, time.time() - start_time
            )
            if restore_error is not None and not body_failed:
                raise restore_error

    def test_force_promote_during_target_restart(
        self,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        kubectl_helper,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """Promote downstream while downstream containers are restarting.

        Mirrors snippets test_restart_b_during_force_promote.py: promote runs
        async, restart happens in main thread mid-promote.
        """
        start_time = time.time()
        c_name = self.gen_unique_name("test_fp_target_restart", max_length=50)
        c_after = f"{c_name}_after"

        self.log_test_start(
            "test_force_promote_during_target_restart",
            "FORCE_PROMOTE_TARGET_RESTART",
            c_name,
        )
        self._upstream_client = upstream_client
        self._downstream_client = downstream_client
        self.resources_to_cleanup.append(("collection", c_name))
        self.resources_to_cleanup.append(("collection", c_after))

        try:
            self.cleanup_collection(upstream_client, c_name)
            schema = self.create_manual_id_schema(upstream_client)
            upstream_client.create_collection(collection_name=c_name, schema=schema)
            index_params = upstream_client.prepare_index_params()
            index_params.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            upstream_client.create_index(c_name, index_params)
            upstream_client.load_collection(c_name)
            assert self.wait_for_sync(
                lambda: downstream_client.has_collection(c_name),
                sync_timeout,
                f"create collection {c_name}",
            )

            data = self.generate_test_data_with_id(DEFAULT_INSERT_COUNT, start_id=0)
            upstream_client.insert(c_name, data)
            upstream_client.flush(c_name)

            def check_synced():
                try:
                    res = downstream_client.query(collection_name=c_name, filter="", output_fields=["count(*)"])
                    return (res[0]["count(*)"] if res else 0) >= DEFAULT_INSERT_COUNT
                except Exception:
                    return False

            assert self.wait_for_sync(check_synced, sync_timeout, f"sync {c_name}")

            # Promote async — first call almost certainly fails because target dies
            promote_err = []

            def promote_thread():
                try:
                    self.do_force_promote(
                        downstream_client,
                        target_cluster_id,
                        downstream_uri,
                        downstream_token,
                        pchannel_num,
                    )
                except Exception as e:
                    promote_err.append(e)

            th = threading.Thread(target=promote_thread, daemon=True)
            th.start()

            # Mid-promote: kill target containers, wait for them to come back.
            time.sleep(2)
            logger.info("[FAILOVER] Killing target containers mid-promote...")
            kubectl_helper.kill_containers(target_cluster_id)
            time.sleep(2)
            kubectl_helper.wait_for_pods_ready(target_cluster_id, timeout=300)

            th.join(timeout=FAILOVER_TIMEOUT)
            assert not th.is_alive(), "Background force_promote thread did not finish in time"
            if promote_err:
                logger.info(f"[EXPECTED] async promote raised: {promote_err[0]}")

            # Retry until writable
            self.promote_call_until_writable(
                downstream_client,
                target_cluster_id,
                downstream_uri,
                downstream_token,
                pchannel_num,
            )

            schema_after = self.create_manual_id_schema(downstream_client)
            downstream_client.create_collection(collection_name=c_after, schema=schema_after)
            idx_after = downstream_client.prepare_index_params()
            idx_after.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            downstream_client.create_index(c_after, idx_after)
            downstream_client.load_collection(c_after)
            data_after = self.generate_test_data_with_id(100, start_id=0)
            downstream_client.insert(c_after, data_after)
            downstream_client.flush(c_after)
            res = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
            assert res and res[0]["count(*)"] >= 100, f"downstream not writable after target restart: {res}"
        finally:
            body_failed = sys.exc_info()[0] is not None
            logger.info("[TEARDOWN] Waiting for target pods before topology restore...")
            try:
                kubectl_helper.wait_for_pods_ready(target_cluster_id, timeout=300)
            except Exception as e:
                logger.error(f"pods not ready before restore, attempting restore anyway: {e}")
            self.cleanup_downstream_only_collection(c_after)
            logger.info("[TEARDOWN] Restoring A→B topology...")
            restore_error = None
            try:
                switchover_helper(source_cluster_id, target_cluster_id)
            except Exception as e:
                logger.error(f"switchover restore failed: {e}")
                restore_error = e
            self.cleanup_resources()
            self.log_test_end(
                "test_force_promote_during_target_restart",
                restore_error is None and not body_failed,
                time.time() - start_time,
            )
            if restore_error is not None and not body_failed:
                raise restore_error

    def test_force_promote_during_source_restart(
        self,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        kubectl_helper,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """Promote downstream while upstream containers are restarting.

        Mirrors snippets test_restart_a_during_force_promote.py.
        """
        start_time = time.time()
        c_name = self.gen_unique_name("test_fp_source_restart", max_length=50)
        c_after = f"{c_name}_after"

        self.log_test_start(
            "test_force_promote_during_source_restart",
            "FORCE_PROMOTE_SOURCE_RESTART",
            c_name,
        )
        self._upstream_client = upstream_client
        self._downstream_client = downstream_client
        self.resources_to_cleanup.append(("collection", c_name))
        self.resources_to_cleanup.append(("collection", c_after))

        try:
            self.cleanup_collection(upstream_client, c_name)
            schema = self.create_manual_id_schema(upstream_client)
            upstream_client.create_collection(collection_name=c_name, schema=schema)
            index_params = upstream_client.prepare_index_params()
            index_params.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            upstream_client.create_index(c_name, index_params)
            upstream_client.load_collection(c_name)
            assert self.wait_for_sync(
                lambda: downstream_client.has_collection(c_name),
                sync_timeout,
                f"create collection {c_name}",
            )

            data = self.generate_test_data_with_id(DEFAULT_INSERT_COUNT, start_id=0)
            upstream_client.insert(c_name, data)
            upstream_client.flush(c_name)

            def check_synced():
                try:
                    res = downstream_client.query(collection_name=c_name, filter="", output_fields=["count(*)"])
                    return (res[0]["count(*)"] if res else 0) >= DEFAULT_INSERT_COUNT
                except Exception:
                    return False

            assert self.wait_for_sync(check_synced, sync_timeout, f"sync {c_name}")

            promote_err = []

            def promote_thread():
                try:
                    self.do_force_promote(
                        downstream_client,
                        target_cluster_id,
                        downstream_uri,
                        downstream_token,
                        pchannel_num,
                    )
                except Exception as e:
                    promote_err.append(e)

            th = threading.Thread(target=promote_thread, daemon=True)
            th.start()

            time.sleep(2)
            logger.info("[FAILOVER] Killing source containers mid-promote...")
            kubectl_helper.kill_containers(source_cluster_id)
            # Don't wait-ready here — promotion should succeed independently
            # of whether the old primary is back.

            th.join(timeout=FAILOVER_TIMEOUT)
            assert not th.is_alive(), "Background force_promote thread did not finish in time"
            if promote_err:
                logger.info(f"[INFO] async promote raised (may be expected): {promote_err[0]}")

            self.promote_call_until_writable(
                downstream_client,
                target_cluster_id,
                downstream_uri,
                downstream_token,
                pchannel_num,
            )

            schema_after = self.create_manual_id_schema(downstream_client)
            downstream_client.create_collection(collection_name=c_after, schema=schema_after)
            idx_after = downstream_client.prepare_index_params()
            idx_after.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            downstream_client.create_index(c_after, idx_after)
            downstream_client.load_collection(c_after)
            data_after = self.generate_test_data_with_id(100, start_id=0)
            downstream_client.insert(c_after, data_after)
            downstream_client.flush(c_after)
            res = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
            assert res and res[0]["count(*)"] >= 100, f"downstream not writable after source restart: {res}"
        finally:
            body_failed = sys.exc_info()[0] is not None
            logger.info("[TEARDOWN] Waiting for source pods before topology restore...")
            try:
                kubectl_helper.wait_for_pods_ready(source_cluster_id, timeout=300)
            except Exception as e:
                logger.error(f"pods not ready before restore, attempting restore anyway: {e}")
            self.cleanup_downstream_only_collection(c_after)
            logger.info("[TEARDOWN] Restoring A→B topology...")
            restore_error = None
            try:
                switchover_helper(source_cluster_id, target_cluster_id)
            except Exception as e:
                logger.error(f"switchover restore failed: {e}")
                restore_error = e
            self.cleanup_resources()
            self.log_test_end(
                "test_force_promote_during_source_restart",
                restore_error is None and not body_failed,
                time.time() - start_time,
            )
            if restore_error is not None and not body_failed:
                raise restore_error

    def test_force_promote_with_incomplete_ddl(
        self,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """release_collection on upstream then immediately force_promote.

        Exercises the Ignore=true path in
        ackCallbackScheduler.fixIncompleteBroadcastsForForcePromote — DDL that
        was mid-broadcast when the operator promoted gets marked Ignore=true
        and resubmitted with replicate header cleared.

        Mirrors snippets test_incomplete_broadcast_ddl.py.
        """
        start_time = time.time()
        c_name = self.gen_unique_name("test_fp_inc_ddl", max_length=50)
        c_after = f"{c_name}_after"

        self.log_test_start(
            "test_force_promote_with_incomplete_ddl",
            "FORCE_PROMOTE_INCOMPLETE_DDL",
            c_name,
        )
        self._upstream_client = upstream_client
        self._downstream_client = downstream_client
        self.resources_to_cleanup.append(("collection", c_name))
        self.resources_to_cleanup.append(("collection", c_after))

        try:
            self.cleanup_collection(upstream_client, c_name)
            schema = self.create_manual_id_schema(upstream_client)
            upstream_client.create_collection(collection_name=c_name, schema=schema)
            index_params = upstream_client.prepare_index_params()
            index_params.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            upstream_client.create_index(c_name, index_params)
            upstream_client.load_collection(c_name)
            assert self.wait_for_sync(
                lambda: downstream_client.has_collection(c_name),
                sync_timeout,
                f"create collection {c_name}",
            )

            data = self.generate_test_data_with_id(DEFAULT_INSERT_COUNT, start_id=0)
            upstream_client.insert(c_name, data)
            upstream_client.flush(c_name)

            def check_synced():
                try:
                    res = downstream_client.query(collection_name=c_name, filter="", output_fields=["count(*)"])
                    return (res[0]["count(*)"] if res else 0) >= DEFAULT_INSERT_COUNT
                except Exception:
                    return False

            assert self.wait_for_sync(check_synced, sync_timeout, f"sync {c_name}")

            # In-flight DDL on upstream — may not finish replicating before promote
            upstream_client.release_collection(c_name)
            logger.info(f"[INCOMPLETE_DDL] release_collection sent on {c_name}")

            # Immediately promote downstream (no sleep)
            self.promote_call_until_writable(
                downstream_client,
                target_cluster_id,
                downstream_uri,
                downstream_token,
                pchannel_num,
            )

            # On downstream (now primary), create new collection + insert
            schema_after = self.create_manual_id_schema(downstream_client)
            downstream_client.create_collection(collection_name=c_after, schema=schema_after)
            idx_after = downstream_client.prepare_index_params()
            idx_after.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            downstream_client.create_index(c_after, idx_after)
            downstream_client.load_collection(c_after)
            data_after = self.generate_test_data_with_id(100, start_id=0)
            downstream_client.insert(c_after, data_after)
            downstream_client.flush(c_after)
            res = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
            assert res and res[0]["count(*)"] >= 100, f"downstream not writable after incomplete DDL: {res}"
        finally:
            body_failed = sys.exc_info()[0] is not None
            self.cleanup_downstream_only_collection(c_after)
            logger.info("[TEARDOWN] Restoring A→B topology...")
            restore_error = None
            try:
                switchover_helper(source_cluster_id, target_cluster_id)
            except Exception as e:
                logger.error(f"switchover restore failed: {e}")
                restore_error = e
            self.cleanup_resources()
            self.log_test_end(
                "test_force_promote_with_incomplete_ddl",
                restore_error is None and not body_failed,
                time.time() - start_time,
            )
            if restore_error is not None and not body_failed:
                raise restore_error

    def _build_partition_manifest(self, source_cluster_id, target_cluster_id, milvus_ns):
        """Return a NetworkChaos dict that bidirectionally partitions source ↔ target."""
        return {
            "apiVersion": "chaos-mesh.org/v1alpha1",
            "kind": "NetworkChaos",
            "metadata": {
                "name": f"{source_cluster_id}-failover-partition",
                "namespace": milvus_ns,
            },
            "spec": {
                "action": "partition",
                "mode": "all",
                "selector": {
                    "namespaces": [milvus_ns],
                    "labelSelectors": {"app.kubernetes.io/instance": source_cluster_id},
                },
                "direction": "both",
                "target": {
                    "mode": "all",
                    "selector": {
                        "namespaces": [milvus_ns],
                        "labelSelectors": {"app.kubernetes.io/instance": target_cluster_id},
                    },
                },
            },
        }

    def test_force_promote_with_network_partition(
        self,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        milvus_ns,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """Apply NetworkChaos partition between source/target, then force_promote.

        K8s-native scenario that the snippets tests can't reproduce. Simulates
        the realistic emergency that motivates force_promote: secondary cannot
        reach primary, operator force-promotes secondary.
        """
        start_time = time.time()
        c_name = self.gen_unique_name("test_fp_partition", max_length=50)
        c_after = f"{c_name}_after"
        chaos_name = f"{source_cluster_id}-failover-partition"

        self.log_test_start(
            "test_force_promote_with_network_partition",
            "FORCE_PROMOTE_PARTITION",
            c_name,
        )
        self._upstream_client = upstream_client
        self._downstream_client = downstream_client
        self.resources_to_cleanup.append(("collection", c_name))
        self.resources_to_cleanup.append(("collection", c_after))

        chaos_path = None
        try:
            self.cleanup_collection(upstream_client, c_name)
            schema = self.create_manual_id_schema(upstream_client)
            upstream_client.create_collection(collection_name=c_name, schema=schema)
            index_params = upstream_client.prepare_index_params()
            index_params.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            upstream_client.create_index(c_name, index_params)
            upstream_client.load_collection(c_name)
            assert self.wait_for_sync(
                lambda: downstream_client.has_collection(c_name),
                sync_timeout,
                f"create collection {c_name}",
            )

            data = self.generate_test_data_with_id(DEFAULT_INSERT_COUNT, start_id=0)
            upstream_client.insert(c_name, data)
            upstream_client.flush(c_name)

            def check_synced():
                try:
                    res = downstream_client.query(collection_name=c_name, filter="", output_fields=["count(*)"])
                    return (res[0]["count(*)"] if res else 0) >= DEFAULT_INSERT_COUNT
                except Exception:
                    return False

            assert self.wait_for_sync(check_synced, sync_timeout, f"sync {c_name}")

            # Apply NetworkChaos
            manifest = self._build_partition_manifest(source_cluster_id, target_cluster_id, milvus_ns)
            with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
                yaml.safe_dump(manifest, f)
                chaos_path = f.name
            logger.info(f"[CHAOS] applying NetworkChaos partition: {chaos_path}")
            apply_result = subprocess.run(
                ["kubectl", "apply", "-f", chaos_path],
                capture_output=True,
                text=True,
                check=False,
            )
            assert apply_result.returncode == 0, f"kubectl apply failed: {apply_result.stderr}"

            # Let the partition propagate
            time.sleep(10)

            # Force promote downstream — it can't reach upstream
            self.promote_call_until_writable(
                downstream_client,
                target_cluster_id,
                downstream_uri,
                downstream_token,
                pchannel_num,
            )

            # Verify writable
            schema_after = self.create_manual_id_schema(downstream_client)
            downstream_client.create_collection(collection_name=c_after, schema=schema_after)
            idx_after = downstream_client.prepare_index_params()
            idx_after.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            downstream_client.create_index(c_after, idx_after)
            downstream_client.load_collection(c_after)
            data_after = self.generate_test_data_with_id(100, start_id=0)
            downstream_client.insert(c_after, data_after)
            downstream_client.flush(c_after)
            res = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
            assert res and res[0]["count(*)"] >= 100, f"downstream not writable after partition+promote: {res}"
        finally:
            body_failed = sys.exc_info()[0] is not None
            # Remove the partition first so switchover can fan-out across clusters
            logger.info(f"[CHAOS] cleaning up NetworkChaos {chaos_name}")
            subprocess.run(
                ["kubectl", "delete", "networkchaos", chaos_name, "-n", milvus_ns],
                capture_output=True,
                text=True,
                check=False,
            )
            if chaos_path and os.path.exists(chaos_path):
                os.unlink(chaos_path)
            # Allow partition to clear before switchover
            time.sleep(10)
            self.cleanup_downstream_only_collection(c_after)
            logger.info("[TEARDOWN] Restoring A→B topology...")
            restore_error = None
            try:
                switchover_helper(source_cluster_id, target_cluster_id)
            except Exception as e:
                logger.error(f"switchover restore failed: {e}")
                restore_error = e
            self.cleanup_resources()
            self.log_test_end(
                "test_force_promote_with_network_partition",
                restore_error is None and not body_failed,
                time.time() - start_time,
            )
            if restore_error is not None and not body_failed:
                raise restore_error

    # ------------------------------------------------------------------
    # Partial-switchover helpers (issue #57125)
    # ------------------------------------------------------------------

    def _get_component_pods(self, instance_label, component, milvus_ns):
        result = subprocess.run(
            [
                "kubectl",
                "get",
                "pods",
                "-n",
                milvus_ns,
                "-l",
                f"app.kubernetes.io/instance={instance_label},app.kubernetes.io/component={component}",
                "-o",
                "json",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"failed to list {component} pods for {instance_label}: "
                f"stdout={result.stdout!r}, stderr={result.stderr!r}"
            )
        return json.loads(result.stdout).get("items", [])

    def _find_etcd_pod(self, instance_label, milvus_ns):
        for cmd in (
            [
                "kubectl",
                "get",
                "pods",
                "-n",
                milvus_ns,
                "-l",
                f"app.kubernetes.io/instance={instance_label}-etcd",
                "-o",
                "json",
            ],
            [
                "kubectl",
                "get",
                "pods",
                "-n",
                milvus_ns,
                "-l",
                f"app.kubernetes.io/instance={instance_label},app.kubernetes.io/name=etcd",
                "-o",
                "json",
            ],
            ["kubectl", "get", "pods", "-n", milvus_ns, "-o", "json"],
        ):
            result = subprocess.run(cmd, capture_output=True, text=True, check=False)
            if result.returncode != 0:
                continue
            pods = [
                p
                for p in json.loads(result.stdout).get("items", [])
                if p.get("metadata", {}).get("name", "").startswith(f"{instance_label}-etcd-") and _is_pod_ready(p)
            ]
            if pods:
                pods.sort(key=lambda p: p["metadata"]["name"])
                return pods[0]["metadata"]["name"]
        raise RuntimeError(f"no Ready etcd pod found for instance {instance_label} in namespace {milvus_ns}")

    def _etcd_get(self, etcd_pod, milvus_ns, key, prefix=False, keys_only=False):
        cmd = [
            "kubectl",
            "exec",
            "-n",
            milvus_ns,
            etcd_pod,
            "--",
            "env",
            "ETCDCTL_API=3",
            "etcdctl",
            "--endpoints=http://127.0.0.1:2379",
            "get",
            key,
            "--write-out=json",
        ]
        if prefix:
            cmd.append("--prefix")
        if keys_only:
            cmd.append("--keys-only")
        result = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if result.returncode != 0:
            raise RuntimeError(
                f"etcdctl get {key!r} on {etcd_pod} failed: stdout={result.stdout!r}, stderr={result.stderr!r}"
            )
        payload = json.loads(result.stdout or "{}")
        kvs = []
        for item in payload.get("kvs") or []:
            k = base64.b64decode(item["key"]).decode("utf-8")
            v = base64.b64decode(item.get("value", "")) if item.get("value") else b""
            kvs.append((k, v))
        return kvs

    def _discover_meta_root(self, etcd_pod, instance_label, milvus_ns):
        suffix = "/streamingcoord-meta/cchannel"
        for candidate in (f"{instance_label}/meta", "by-dev/meta"):
            kvs = self._etcd_get(etcd_pod, milvus_ns, f"{candidate}{suffix}")
            if kvs:
                return candidate
        kvs = self._etcd_get(etcd_pod, milvus_ns, "", prefix=True, keys_only=True)
        for key, _ in kvs:
            if key.endswith(suffix):
                return key[: -len(suffix)]
        raise RuntimeError(f"could not locate {suffix} in etcd pod {etcd_pod}")

    def _wait_for_network_chaos_injected(self, chaos_name, milvus_ns, timeout=60):
        deadline = time.time() + timeout
        last_status = None
        while time.time() < deadline:
            result = subprocess.run(
                ["kubectl", "get", "networkchaos", chaos_name, "-n", milvus_ns, "-o", "json"],
                capture_output=True,
                text=True,
                check=False,
            )
            if result.returncode == 0 and result.stdout.strip():
                obj = json.loads(result.stdout)
                conditions = obj.get("status", {}).get("conditions", [])
                last_status = conditions
                if any(c.get("type") == "AllInjected" and c.get("status") == "True" for c in conditions):
                    logger.info(f"[CHAOS] NetworkChaos {chaos_name} is AllInjected")
                    time.sleep(2)
                    return
            time.sleep(1)
        raise TimeoutError(
            f"NetworkChaos {chaos_name} did not reach AllInjected within {timeout}s; conditions={last_status}"
        )

    def _delete_network_chaos(self, chaos_name, milvus_ns, timeout=30):
        delete_res = subprocess.run(
            [
                "kubectl",
                "delete",
                "networkchaos",
                chaos_name,
                "-n",
                milvus_ns,
                "--ignore-not-found",
                "--wait=true",
                f"--timeout={timeout}s",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if delete_res.returncode != 0:
            raise RuntimeError(
                f"failed to delete NetworkChaos {chaos_name} (rc={delete_res.returncode}): "
                f"stdout={delete_res.stdout!r}, stderr={delete_res.stderr!r}"
            )
        verify_res = subprocess.run(
            [
                "kubectl",
                "get",
                "networkchaos",
                chaos_name,
                "-n",
                milvus_ns,
                "--ignore-not-found",
                "-o",
                "name",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if verify_res.returncode != 0 or verify_res.stdout.strip():
            raise RuntimeError(
                f"NetworkChaos {chaos_name} still present or verification failed "
                f"(rc={verify_res.returncode}): stdout={verify_res.stdout!r}, stderr={verify_res.stderr!r}"
            )

    def _restart_component_containers(self, instance_label, component, milvus_ns, timeout=180):
        """Restart containers of a single Milvus component (e.g. upstream CDC)
        via Chaos Mesh container-kill while preserving Pod UIDs."""
        pods = [p for p in self._get_component_pods(instance_label, component, milvus_ns) if _is_pod_ready(p)]
        if not pods:
            logger.warning(f"[CDC_RESTART] no Ready {component} pods found for {instance_label}; skipping")
            return
        baseline = {}
        pods_by_containers = {}
        for pod in pods:
            pod_name = pod["metadata"]["name"]
            statuses = {s["name"]: s for s in pod.get("status", {}).get("containerStatuses", [])}
            containers = {
                c["name"]: statuses.get(c["name"], {}).get("restartCount", -1)
                for c in pod.get("spec", {}).get("containers", [])
            }
            baseline[pod_name] = {"uid": pod["metadata"]["uid"], "containers": containers}
            pods_by_containers.setdefault(tuple(sorted(containers)), []).append(pod_name)

        safe_instance = re.sub(r"[^a-z0-9-]", "-", instance_label.lower()).strip("-")[:18]
        run_id = str(time.time_ns())[-10:]
        chaos_names = []
        try:
            for idx, (container_names, pod_names) in enumerate(pods_by_containers.items(), start=1):
                chaos_name = f"cdc-rc-{safe_instance}-{run_id}-{idx}"
                chaos = {
                    "apiVersion": "chaos-mesh.org/v1alpha1",
                    "kind": "PodChaos",
                    "metadata": {"name": chaos_name, "namespace": milvus_ns},
                    "spec": {
                        "selector": {"pods": {milvus_ns: sorted(pod_names)}},
                        "mode": "all",
                        "action": "container-kill",
                        "containerNames": list(container_names),
                    },
                }
                res = subprocess.run(
                    ["kubectl", "create", "-f", "-"],
                    input=json.dumps(chaos),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if res.returncode != 0:
                    raise RuntimeError(
                        f"failed to create PodChaos {chaos_name}: stdout={res.stdout!r}, stderr={res.stderr!r}"
                    )
                chaos_names.append(chaos_name)

            deadline = time.time() + timeout
            while time.time() < deadline:
                current_pods = {
                    p["metadata"]["name"]: p for p in self._get_component_pods(instance_label, component, milvus_ns)
                }
                pending = []
                for pod_name, orig in baseline.items():
                    obs = current_pods.get(pod_name)
                    if obs is None:
                        pending.append(f"{pod_name}(missing)")
                        continue
                    statuses = {s["name"]: s for s in obs.get("status", {}).get("containerStatuses", [])}
                    for cname, count in orig["containers"].items():
                        obs_count = statuses.get(cname, {}).get("restartCount", -1)
                        if obs_count <= count:
                            pending.append(f"{pod_name}/{cname}({count}->{obs_count})")
                if not pending:
                    break
                time.sleep(1)
            else:
                raise TimeoutError(f"{component} container-kill not observed for {instance_label} within {timeout}s")
        finally:
            for chaos_name in chaos_names:
                subprocess.run(
                    [
                        "kubectl",
                        "delete",
                        "podchaos",
                        chaos_name,
                        "-n",
                        milvus_ns,
                        "--ignore-not-found",
                        "--wait=false",
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )

        wait_res = subprocess.run(
            [
                "kubectl",
                "wait",
                "--for=condition=Ready",
                "pods",
                "-l",
                f"app.kubernetes.io/instance={instance_label},app.kubernetes.io/component={component}",
                "-n",
                milvus_ns,
                f"--timeout={timeout}s",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if wait_res.returncode != 0:
            raise TimeoutError(
                f"{component} pods for {instance_label} did not become Ready: stderr={wait_res.stderr!r}"
            )
        logger.info(f"[CDC_RESTART] {instance_label}/{component} restarted and Ready")

    def _get_replicate_topology(self, client, etcd_pod, meta_root, milvus_ns):
        """Return (sorted_cluster_ids, sorted_edges) from GetReplicateConfiguration
        RPC when available, falling back to etcd replicate-configuration meta."""
        cfg = None
        try:
            if hasattr(client, "get_replicate_configuration"):
                cfg = client.get_replicate_configuration(timeout=30)
            else:
                from pymilvus.client.utils import check_status
                from pymilvus.grpc_gen import milvus_pb2

                if hasattr(milvus_pb2, "GetReplicateConfigurationRequest"):
                    resp = client._get_connection()._stub.GetReplicateConfiguration(
                        milvus_pb2.GetReplicateConfigurationRequest(),
                        timeout=30,
                    )
                    check_status(resp.status)
                    cfg = resp.configuration
        except Exception as e:
            logger.warning(f"[TOPOLOGY] GetReplicateConfiguration RPC unavailable, reading etcd: {e}")

        if cfg is not None:
            clusters = sorted(c.cluster_id for c in cfg.clusters)
            edges = sorted((e.source_cluster_id, e.target_cluster_id) for e in cfg.cross_cluster_topology)
            return clusters, edges

        kvs = self._etcd_get(etcd_pod, milvus_ns, f"{meta_root}/streamingcoord-meta/replicate-configuration")
        if not kvs:
            return [], []
        return _parse_replicate_configuration_meta(kvs[0][1])

    def _list_replicating_pchannel_keys(self, etcd_pod, meta_root, milvus_ns):
        prefix = f"{meta_root}/streamingcoord-meta/replicating-pchannel/"
        kvs = self._etcd_get(etcd_pod, milvus_ns, prefix, prefix=True, keys_only=True)
        return sorted(k for k, _ in kvs)

    def _build_two_cluster_config(
        self,
        new_source_id,
        new_target_id,
        original_source_id,
        original_target_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        cluster_map = {
            original_source_id: {"uri": upstream_uri, "token": upstream_token},
            original_target_id: {"uri": downstream_uri, "token": downstream_token},
        }
        return {
            "clusters": [
                {
                    "cluster_id": new_source_id,
                    "connection_param": cluster_map[new_source_id],
                    "pchannels": [f"{new_source_id}-rootcoord-dml_{i}" for i in range(pchannel_num)],
                },
                {
                    "cluster_id": new_target_id,
                    "connection_param": cluster_map[new_target_id],
                    "pchannels": [f"{new_target_id}-rootcoord-dml_{i}" for i in range(pchannel_num)],
                },
            ],
            "cross_cluster_topology": [{"source_cluster_id": new_source_id, "target_cluster_id": new_target_id}],
        }

    def _apply_config_on_primary(self, uri, token, config, force_promote=False, timeout=FORCE_PROMOTE_RPC_TIMEOUT):
        """Send update_replicate_configuration on a dedicated short-lived client.

        Only call this when targeting either the current primary cluster or
        force_promote=True on a secondary; never call a secondary sequentially
        without force_promote (that parks in waitUntilPrimaryChangeOrConfigurationSame).
        """
        tmp = MilvusClient(uri=uri, token=token)
        try:
            kwargs = {"timeout": timeout, **config}
            if force_promote:
                kwargs["force_promote"] = True
            tmp.update_replicate_configuration(**kwargs)
        finally:
            tmp.close()

    def test_force_promote_during_partial_switchover(
        self,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        milvus_ns,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """Force-promote secondary B while a planned switchover (B -> A) is only
        partially replicated from A to B (regression test for issue #57125).

        Mechanism:
        - Partition ONLY upstream's CDC pod from ONE upstream non-control
          streamingnode pod. Upstream mixcoord stays connected to every upstream
          streamingnode, and downstream B has zero chaos.
        - Trigger planned switchover (B -> A) on primary A only. A broadcasts
          AlterReplicateConfig(B -> A) locally to all 16 pchannels and returns.
        - Upstream CDC delivers the control channel (and co-located channels) to
          B while the partitioned streamingnode's non-control channels are
          withheld.
        - Wait deterministically until B's etcd shows a REPLICATED
          AlterReplicateConfig BroadcastTask with its control channel ACKed and
          >=1 non-control channel unacked.
        - Send force_promote=True to B while the partition is still active:
          - Unpatched 3.0 misclassifies proto.Clone-materialized empty
            AckedCheckpoints as ACKed, skips the incomplete switchover task, and
            deadlocks waiting for ExclusiveCluster until timeout.
          - Patched 3.0 marks the incomplete switchover Ignore=true, supplements
            the missing channels locally, completes force_promote within a
            bounded timeout, leaves zero reverse CDC tasks targeting A, and
            keeps B as an independent primary even after the partition clears.
        """
        if pchannel_num < 2:
            skip_msg = f"partial switchover requires pchannel_num >= 2, got {pchannel_num}"
            logger.warning(f"[PARTIAL_SW][SKIP] {skip_msg}")
            pytest.skip(skip_msg)

        upstream_cdc_pods = [
            p for p in self._get_component_pods(source_cluster_id, "cdc", milvus_ns) if _is_pod_ready(p)
        ]
        assert upstream_cdc_pods, f"no Ready upstream CDC pod found for {source_cluster_id}"
        upstream_cdc_pod_names = sorted(p["metadata"]["name"] for p in upstream_cdc_pods)

        upstream_sn_pods = self._get_component_pods(source_cluster_id, "streamingnode", milvus_ns)
        upstream_etcd_pod = self._find_etcd_pod(source_cluster_id, milvus_ns)
        upstream_meta_root = self._discover_meta_root(upstream_etcd_pod, source_cluster_id, milvus_ns)
        cchannel_kvs = self._etcd_get(
            upstream_etcd_pod, milvus_ns, f"{upstream_meta_root}/streamingcoord-meta/cchannel"
        )
        assert cchannel_kvs, f"missing cchannel meta in {upstream_etcd_pod}"
        control_pchannel = _parse_cchannel_pchannel(cchannel_kvs[0][1])

        pchannel_kvs = self._etcd_get(
            upstream_etcd_pod, milvus_ns, f"{upstream_meta_root}/streamingcoord-meta/pchannel/", prefix=True
        )
        pchannel_owners = {}
        for _, raw_val in pchannel_kvs:
            ch_name, node_ip, state = _parse_pchannel_meta(raw_val)
            if ch_name and node_ip and state == PCHANNEL_META_STATE_ASSIGNED:
                pchannel_owners[ch_name] = node_ip

        mapped_pchannels = [f"{source_cluster_id}-rootcoord-dml_{i}" for i in range(pchannel_num)]
        try:
            withheld_sn_pod, withheld_pchannels = _select_non_control_streamingnode_from_state(
                upstream_sn_pods, control_pchannel, pchannel_owners, mapped_pchannels
            )
        except ValueError as e:
            skip_msg = f"cluster layout cannot withhold a non-control streamingnode: {e}"
            logger.warning(f"[PARTIAL_SW][SKIP] {skip_msg}")
            pytest.skip(skip_msg)

        downstream_etcd_pod = self._find_etcd_pod(target_cluster_id, milvus_ns)
        downstream_meta_root = self._discover_meta_root(downstream_etcd_pod, target_cluster_id, milvus_ns)
        standalone_b_config = self._build_standalone_config(
            target_cluster_id, downstream_uri, downstream_token, pchannel_num
        )

        start_time = time.time()
        c_name = self.gen_unique_name("test_fp_partial_sw", max_length=50)
        c_after = f"{c_name}_after"
        safe_src = re.sub(r"[^a-z0-9-]", "-", source_cluster_id.lower()).strip("-")[:18]
        chaos_name = f"cdc-ps-{safe_src}-{str(time.time_ns())[-10:]}"
        chaos_active = False
        switchover_sent = False

        self.log_test_start(
            "test_force_promote_during_partial_switchover",
            "FORCE_PROMOTE_PARTIAL_SWITCHOVER",
            c_name,
        )
        logger.info(
            f"[PARTIAL_SW] upstream_cdc={upstream_cdc_pod_names}, control_pchannel={control_pchannel}, "
            f"withheld_sn={withheld_sn_pod}, withheld_pchannels={withheld_pchannels}"
        )
        self._upstream_client = upstream_client
        self._downstream_client = downstream_client
        self.resources_to_cleanup.append(("collection", c_name))
        self.resources_to_cleanup.append(("collection", c_after))

        try:
            # 1. Establish synced baseline collection so all 16 CDC replicators are active.
            self.cleanup_collection(upstream_client, c_name)
            schema = self.create_manual_id_schema(upstream_client)
            upstream_client.create_collection(collection_name=c_name, schema=schema)
            index_params = upstream_client.prepare_index_params()
            index_params.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            upstream_client.create_index(c_name, index_params)
            upstream_client.load_collection(c_name)
            assert self.wait_for_sync(
                lambda: downstream_client.has_collection(c_name),
                sync_timeout,
                f"create collection {c_name}",
            )

            data = self.generate_test_data_with_id(DEFAULT_INSERT_COUNT, start_id=0)
            upstream_client.insert(c_name, data)
            upstream_client.flush(c_name)

            def check_synced():
                try:
                    res = downstream_client.query(collection_name=c_name, filter="", output_fields=["count(*)"])
                    return (res[0]["count(*)"] if res else 0) >= DEFAULT_INSERT_COUNT
                except Exception:
                    return False

            assert self.wait_for_sync(check_synced, sync_timeout, f"initial sync {c_name}")

            # 2. Partition ONLY upstream CDC <-> one upstream non-control streamingnode.
            manifest = _build_pod_partition_manifest(chaos_name, upstream_cdc_pod_names, [withheld_sn_pod], milvus_ns)
            chaos_active = True
            apply_res = subprocess.run(
                ["kubectl", "create", "-f", "-"],
                input=json.dumps(manifest),
                capture_output=True,
                text=True,
                check=False,
            )
            assert apply_res.returncode == 0, f"failed to create NetworkChaos {chaos_name}: {apply_res.stderr}"
            self._wait_for_network_chaos_injected(chaos_name, milvus_ns, timeout=60)

            # 3. Trigger planned switchover (B -> A) on primary A ONLY.
            # Do NOT call B here: B is intentionally receiving only the non-partitioned channels.
            reverse_config = self._build_two_cluster_config(
                new_source_id=target_cluster_id,
                new_target_id=source_cluster_id,
                original_source_id=source_cluster_id,
                original_target_id=target_cluster_id,
                upstream_uri=upstream_uri,
                upstream_token=upstream_token,
                downstream_uri=downstream_uri,
                downstream_token=downstream_token,
                pchannel_num=pchannel_num,
            )
            switchover_sent = True
            logger.info(
                f"[PARTIAL_SW] sending planned switchover ({target_cluster_id} -> {source_cluster_id}) to primary {source_cluster_id}"
            )
            self._apply_config_on_primary(
                upstream_uri, upstream_token, reverse_config, force_promote=False, timeout=FORCE_PROMOTE_RPC_TIMEOUT
            )

            # 4. Wait until downstream B has ACKed the control channel of the replicated
            # AlterReplicateConfig broadcast while at least one non-control channel stays unacked.
            observed_partial = {}

            def check_partial_switchover_on_downstream():
                task_kvs = self._etcd_get(
                    downstream_etcd_pod,
                    milvus_ns,
                    f"{downstream_meta_root}/streamingcoord-meta/broadcast-task/",
                    prefix=True,
                )
                for key, raw_val in task_kvs:
                    task = _parse_broadcast_task(raw_val)
                    if _is_partial_replicated_alter_replicate_task(task):
                        observed_partial["key"] = key
                        observed_partial["task"] = task
                        return True
                return False

            assert self.wait_for_sync(
                check_partial_switchover_on_downstream,
                sync_timeout,
                "partial replicated AlterReplicateConfig on downstream",
            ), "Downstream did not reach partially ACKed switchover state before force_promote"
            logger.info(
                f"[PARTIAL_SW] observed partial switchover task {observed_partial['key']}: "
                f"acked={len(observed_partial['task']['acked_vchannels'])}, "
                f"unacked={len(observed_partial['task']['unacked_vchannels'])}"
            )
            # Allow ackCallbackScheduler to acquire ExclusiveCluster and park at BlockUntilAllAck.
            time.sleep(2)

            pre_clusters, pre_edges = self._get_replicate_topology(
                downstream_client, downstream_etcd_pod, downstream_meta_root, milvus_ns
            )
            assert (target_cluster_id, source_cluster_id) not in pre_edges, (
                f"Downstream unexpectedly completed B -> A switchover before force_promote: "
                f"clusters={pre_clusters}, edges={pre_edges}"
            )

            # 5. Send force_promote=True to B WHILE the non-control channels remain withheld.
            promote_start = time.time()
            self._apply_config_on_primary(
                downstream_uri,
                downstream_token,
                standalone_b_config,
                force_promote=True,
                timeout=FORCE_PROMOTE_RPC_TIMEOUT,
            )
            logger.info(
                f"[PARTIAL_SW] force_promote on {target_cluster_id} completed in "
                f"{time.time() - promote_start:.2f}s while non-control channels were still withheld"
            )

            # 6. Verify B is an independent writable primary with zero reverse CDC tasks while chaos is still active.
            clusters, edges = self._get_replicate_topology(
                downstream_client, downstream_etcd_pod, downstream_meta_root, milvus_ns
            )
            assert clusters == [target_cluster_id] and edges == [], (
                f"Expected standalone primary [{target_cluster_id}] with no edges after force_promote, "
                f"got clusters={clusters}, edges={edges}"
            )

            all_dn_cdc_keys = self._list_replicating_pchannel_keys(downstream_etcd_pod, downstream_meta_root, milvus_ns)
            reverse_keys = _filter_reverse_cdc_task_keys(all_dn_cdc_keys, source_cluster_id)
            assert not reverse_keys and not all_dn_cdc_keys, (
                f"Unexpected CDC task metadata on force-promoted {target_cluster_id}: "
                f"reverse={reverse_keys}, all={all_dn_cdc_keys}"
            )

            schema_after = self.create_manual_id_schema(downstream_client)
            downstream_client.create_collection(collection_name=c_after, schema=schema_after)
            idx_after = downstream_client.prepare_index_params()
            idx_after.add_index(
                field_name="vector",
                index_type="HNSW",
                metric_type="L2",
                params={"M": 16, "efConstruction": 200},
            )
            downstream_client.create_index(c_after, idx_after)
            downstream_client.load_collection(c_after)
            data_after = self.generate_test_data_with_id(100, start_id=0)
            downstream_client.insert(c_after, data_after)
            downstream_client.flush(c_after)
            res = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
            assert res and res[0]["count(*)"] >= 100, f"downstream not writable after force_promote: {res}"

            # 7. Release the partition so delayed switchover messages are delivered/rejected,
            # and verify B remains an independent primary with no reverse CDC tasks.
            logger.info(f"[PARTIAL_SW] deleting NetworkChaos {chaos_name} to release withheld channels")
            self._delete_network_chaos(chaos_name, milvus_ns)
            chaos_active = False
            time.sleep(15)

            post_clusters, post_edges = self._get_replicate_topology(
                downstream_client, downstream_etcd_pod, downstream_meta_root, milvus_ns
            )
            assert post_clusters == [target_cluster_id] and post_edges == [], (
                f"Delayed switchover mutated topology after unblocking: clusters={post_clusters}, edges={post_edges}"
            )
            post_dn_cdc_keys = self._list_replicating_pchannel_keys(
                downstream_etcd_pod, downstream_meta_root, milvus_ns
            )
            post_reverse_keys = _filter_reverse_cdc_task_keys(post_dn_cdc_keys, source_cluster_id)
            assert not post_reverse_keys and not post_dn_cdc_keys, (
                f"Reverse CDC tasks appeared after unblocking withheld channels: "
                f"reverse={post_reverse_keys}, all={post_dn_cdc_keys}"
            )

            data_post = self.generate_test_data_with_id(50, start_id=100)
            downstream_client.insert(c_after, data_post)
            downstream_client.flush(c_after)
            res_post = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
            assert res_post and res_post[0]["count(*)"] >= 150, (
                f"downstream not writable after releasing fault: {res_post}"
            )
        finally:
            body_failed = sys.exc_info()[0] is not None
            restore_error = None
            if chaos_active:
                logger.info(f"[TEARDOWN] cleaning up NetworkChaos {chaos_name}")
                try:
                    self._delete_network_chaos(chaos_name, milvus_ns)
                except Exception as e:
                    logger.error(f"failed to delete NetworkChaos {chaos_name} during teardown: {e}")
                    restore_error = e
                else:
                    chaos_active = False
                    # Give the unblocked partition time to settle before restoring topology.
                    time.sleep(10)

            try:
                if switchover_sent:
                    # Inspect downstream B's actual state before promoting A:
                    # - Already standalone [B] with no active AlterReplicateConfig task:
                    #   B is ready, go straight to promoting A.
                    # - Already flipped to primary B -> A (e.g. delayed channels landed
                    #   during the settle window): detach B to standalone [B] via
                    #   force_promote=False (force_promote=True would fail with
                    #   "current cluster is primary").
                    # - Otherwise B is still secondary / holding a parked partial
                    #   AlterReplicateConfig task: force-promote B to standalone [B] first
                    #   so the parked task is cleared before promoting A.
                    dn_clusters, dn_edges = self._get_replicate_topology(
                        downstream_client, downstream_etcd_pod, downstream_meta_root, milvus_ns
                    )
                    dn_task_kvs = self._etcd_get(
                        downstream_etcd_pod,
                        milvus_ns,
                        f"{downstream_meta_root}/streamingcoord-meta/broadcast-task/",
                        prefix=True,
                    )
                    pending_alter_tasks = [
                        key
                        for key, raw_val in dn_task_kvs
                        if _is_incomplete_alter_replicate_task(_parse_broadcast_task(raw_val))
                    ]
                    dn_cdc_keys = self._list_replicating_pchannel_keys(
                        downstream_etcd_pod, downstream_meta_root, milvus_ns
                    )
                    dn_reverse_keys = _filter_reverse_cdc_task_keys(dn_cdc_keys, source_cluster_id)
                    if dn_reverse_keys:
                        logger.warning(
                            f"[TEARDOWN] residual reverse CDC keys on {target_cluster_id} "
                            f"targeting {source_cluster_id}: {dn_reverse_keys}"
                        )
                    logger.info(
                        f"[TEARDOWN] {target_cluster_id} state before restoring {source_cluster_id}: "
                        f"clusters={dn_clusters}, edges={dn_edges}, "
                        f"pending_alter_tasks={pending_alter_tasks}, cdc_keys={len(dn_cdc_keys)}"
                    )

                    if dn_clusters == [target_cluster_id] and dn_edges == [] and not pending_alter_tasks:
                        logger.info(
                            f"[TEARDOWN] {target_cluster_id} is already standalone primary with no pending "
                            f"AlterReplicateConfig task; proceeding to promote {source_cluster_id}"
                        )
                    elif (target_cluster_id, source_cluster_id) in dn_edges:
                        logger.info(
                            f"[TEARDOWN] {target_cluster_id} already flipped to primary "
                            f"{target_cluster_id} -> {source_cluster_id}; detaching to standalone primary "
                            f"via force_promote=False before promoting {source_cluster_id}..."
                        )
                        self._apply_config_on_primary(
                            downstream_uri,
                            downstream_token,
                            standalone_b_config,
                            force_promote=False,
                            timeout=FORCE_PROMOTE_RPC_TIMEOUT,
                        )
                        reverse_clear_timeout = min(sync_timeout, 60)

                        def _reverse_cdc_keys_cleared():
                            remaining = _filter_reverse_cdc_task_keys(
                                self._list_replicating_pchannel_keys(
                                    downstream_etcd_pod, downstream_meta_root, milvus_ns
                                ),
                                source_cluster_id,
                            )
                            return not remaining

                        if not self.wait_for_sync(
                            _reverse_cdc_keys_cleared,
                            reverse_clear_timeout,
                            f"reverse CDC keys cleared on {target_cluster_id}",
                        ):
                            logger.warning(
                                f"[TEARDOWN] reverse CDC keys on {target_cluster_id} targeting "
                                f"{source_cluster_id} did not clear within {reverse_clear_timeout}s; "
                                f"continuing topology restore"
                            )
                    else:
                        logger.info(
                            f"[TEARDOWN] {target_cluster_id} is not yet standalone primary "
                            f"(clusters={dn_clusters}, edges={dn_edges}, "
                            f"pending_alter_tasks={pending_alter_tasks}); "
                            f"force-promoting {target_cluster_id} to standalone primary first..."
                        )
                        self.promote_call_until_writable(
                            downstream_client,
                            target_cluster_id,
                            downstream_uri,
                            downstream_token,
                            pchannel_num,
                        )

                self.cleanup_downstream_only_collection(c_after)

                if switchover_sent:
                    # A was flipped to secondary (B -> A) while B is now standalone primary.
                    # Calling switchover_helper(A, B) directly would park A in
                    # waitUntilPrimaryChangeOrConfigurationSame for 600s because B has no
                    # CDC stream to A. Force-promote A to standalone primary first, refresh
                    # A's A -> B CDC tasks while B is still primary, and restart A's CDC pod
                    # to purge any stale pre-switchover replicators before making B secondary.
                    logger.info(f"[TEARDOWN] force-promoting {source_cluster_id} back to standalone primary...")
                    self.promote_call_until_writable(
                        upstream_client,
                        source_cluster_id,
                        upstream_uri,
                        upstream_token,
                        pchannel_num,
                    )
                    forward_config = self._build_two_cluster_config(
                        new_source_id=source_cluster_id,
                        new_target_id=target_cluster_id,
                        original_source_id=source_cluster_id,
                        original_target_id=target_cluster_id,
                        upstream_uri=upstream_uri,
                        upstream_token=upstream_token,
                        downstream_uri=downstream_uri,
                        downstream_token=downstream_token,
                        pchannel_num=pchannel_num,
                    )
                    logger.info(
                        f"[TEARDOWN] writing fresh {source_cluster_id} -> {target_cluster_id} tasks on primary {source_cluster_id}..."
                    )
                    self._apply_config_on_primary(
                        upstream_uri,
                        upstream_token,
                        forward_config,
                        force_promote=False,
                        timeout=FORCE_PROMOTE_RPC_TIMEOUT,
                    )
                    self._restart_component_containers(source_cluster_id, "cdc", milvus_ns)

                logger.info("[TEARDOWN] Restoring A→B topology...")
                switchover_helper(source_cluster_id, target_cluster_id)
            except Exception as e:
                logger.error(f"partial switchover topology restore failed: {e}")
                if restore_error is None:
                    restore_error = e
                else:
                    restore_error = RuntimeError(
                        f"teardown failed: chaos cleanup error: {restore_error}; topology restore error: {e}"
                    )

            self.cleanup_resources()
            if restore_error is None:
                self.wait_for_sync(
                    lambda: not downstream_client.has_collection(c_name),
                    sync_timeout,
                    f"cleanup drop collection {c_name}",
                )
            self.log_test_end(
                "test_force_promote_during_partial_switchover",
                restore_error is None and not body_failed,
                time.time() - start_time,
            )
            if restore_error is not None and not body_failed:
                raise restore_error

    def _do_one_endurance_iteration(
        self,
        iteration,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """One endurance iteration: DDL + insert + force_promote + DDL on new primary."""
        c_before = f"endurance_before_{iteration}"
        c_after = f"endurance_after_{iteration}"

        # Reset to A→B topology (in case prior iteration left state behind)
        try:
            switchover_helper(source_cluster_id, target_cluster_id)
        except Exception as e:
            raise RuntimeError(f"[iter {iteration}] pre-iter switchover failed") from e

        # DDL before failover on upstream
        self.cleanup_collection(upstream_client, c_before)
        schema = self.create_manual_id_schema(upstream_client)
        upstream_client.create_collection(collection_name=c_before, schema=schema)
        idx = upstream_client.prepare_index_params()
        idx.add_index(
            field_name="vector",
            index_type="HNSW",
            metric_type="L2",
            params={"M": 16, "efConstruction": 200},
        )
        upstream_client.create_index(c_before, idx)
        upstream_client.load_collection(c_before)
        assert self.wait_for_sync(
            lambda: downstream_client.has_collection(c_before),
            sync_timeout,
            f"[iter {iteration}] create {c_before}",
        )
        data = self.generate_test_data_with_id(100, start_id=0)
        upstream_client.insert(c_before, data)
        upstream_client.flush(c_before)

        def check_synced():
            try:
                res = downstream_client.query(collection_name=c_before, filter="", output_fields=["count(*)"])
                return (res[0]["count(*)"] if res else 0) >= 100
            except Exception:
                return False

        assert self.wait_for_sync(check_synced, sync_timeout, f"[iter {iteration}] sync {c_before}")

        # In-flight DDL
        upstream_client.release_collection(c_before)

        # Force promote
        self.promote_call_until_writable(
            downstream_client,
            target_cluster_id,
            downstream_uri,
            downstream_token,
            pchannel_num,
        )

        # DDL after failover on downstream
        schema_after = self.create_manual_id_schema(downstream_client)
        downstream_client.create_collection(collection_name=c_after, schema=schema_after)
        idx_after = downstream_client.prepare_index_params()
        idx_after.add_index(
            field_name="vector",
            index_type="HNSW",
            metric_type="L2",
            params={"M": 16, "efConstruction": 200},
        )
        downstream_client.create_index(c_after, idx_after)
        downstream_client.load_collection(c_after)
        data_after = self.generate_test_data_with_id(100, start_id=0)
        downstream_client.insert(c_after, data_after)
        downstream_client.flush(c_after)
        res = downstream_client.query(collection_name=c_after, filter="", output_fields=["count(*)"])
        assert res and res[0]["count(*)"] >= 100, f"[iter {iteration}] downstream count check failed: {res}"

        # Cleanup both
        try:
            downstream_client.drop_collection(c_after)
        except Exception as e:
            logger.warning(f"[iter {iteration}] drop {c_after} on downstream: {e}")
        try:
            downstream_client.drop_collection(c_before)
        except Exception as e:
            logger.warning(f"[iter {iteration}] drop {c_before} on downstream: {e}")

    @pytest.mark.skipif(
        not os.getenv("RUN_ENDURANCE"),
        reason="Endurance test only runs when RUN_ENDURANCE is set",
    )
    def test_endurance_force_promote(
        self,
        upstream_client,
        downstream_client,
        sync_timeout,
        switchover_helper,
        source_cluster_id,
        target_cluster_id,
        upstream_uri,
        upstream_token,
        downstream_uri,
        downstream_token,
        pchannel_num,
    ):
        """Endurance loop: repeated force_promote + DDL for ENDURANCE_DURATION_MINUTES."""
        duration_minutes = int(os.getenv("ENDURANCE_DURATION_MINUTES", "30"))
        deadline = time.time() + duration_minutes * 60
        iteration = 0
        start_time = time.time()
        self.log_test_start("test_endurance_force_promote", "ENDURANCE_FORCE_PROMOTE", "")
        self._upstream_client = upstream_client
        self._downstream_client = downstream_client

        try:
            while time.time() < deadline:
                iteration += 1
                logger.info(f"=== Endurance iteration {iteration} ===")
                self._do_one_endurance_iteration(
                    iteration,
                    upstream_client,
                    downstream_client,
                    sync_timeout,
                    switchover_helper,
                    source_cluster_id,
                    target_cluster_id,
                    upstream_uri,
                    upstream_token,
                    downstream_uri,
                    downstream_token,
                    pchannel_num,
                )
            logger.info(f"PASSED endurance: {iteration} iterations in {duration_minutes}m")
        finally:
            body_failed = sys.exc_info()[0] is not None
            logger.info("[TEARDOWN] Restoring A→B topology after endurance...")
            restore_error = None
            try:
                switchover_helper(source_cluster_id, target_cluster_id)
            except Exception as e:
                logger.error(f"switchover restore failed: {e}")
                restore_error = e
            self.log_test_end(
                "test_endurance_force_promote", restore_error is None and not body_failed, time.time() - start_time
            )
            if restore_error is not None and not body_failed:
                raise restore_error
