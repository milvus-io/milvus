import json
import math
import random
import time
from datetime import datetime
from time import sleep

import constants
import pytest
import yaml
from common.cus_resource_opts import CustomResourceOperations as CusResource
from common.milvus_sys import MilvusSys
from pymilvus import connections
from utils.util_common import format_duration_seconds, parse_duration_seconds, wait_signal_to_apply_chaos
from utils.util_k8s import get_milvus_deploy_tool, get_milvus_instance_name, wait_pods_ready
from utils.util_log import test_log as log


def parse_duration(duration_str):
    """Parse duration string like '24h', '10m', '30s' to seconds."""
    seconds = parse_duration_seconds(duration_str)
    return int(seconds) if seconds.is_integer() else seconds


# All available chaos actions, keyed by selectable name.
# "mixed" selects all of them.
ALL_CHAOS_ACTIONS = {
    "container-kill": {"kind": "PodChaos", "action": "container-kill", "grace_period": 0},
    "pod-failure": {"kind": "PodChaos", "action": "pod-failure", "grace_period": 0},
    "pod-kill": {"kind": "PodChaos", "action": "pod-kill", "grace_period": 0},
    "pod-kill-graceful": {"kind": "PodChaos", "action": "pod-kill", "grace_period": 180},
    "network-delay": {
        "kind": "NetworkChaos",
        "action": "delay",
        "params": {"latency": "200ms", "jitter": "100ms", "correlation": "50"},
    },
    "network-loss": {
        "kind": "NetworkChaos",
        "action": "loss",
        "params": {"loss": "30", "correlation": "50"},
    },
}


def build_chaos_action_pool(chaos_type_str):
    """Build a list of chaos actions from a comma-separated chaos_type string.

    Supports individual types (e.g. "pod-kill,network-delay") or "mixed" for all.
    Single legacy values like "pod-failure" also work as a pool of one.
    """
    types = [t.strip() for t in chaos_type_str.split(",") if t.strip()]
    if "mixed" in types:
        return list(ALL_CHAOS_ACTIONS.values())

    pool = []
    for t in types:
        if t in ALL_CHAOS_ACTIONS:
            pool.append(ALL_CHAOS_ACTIONS[t])
        else:
            return None
    return pool if pool else None


def pick_mixed_chaos_action(pool):
    """Randomly pick one chaos action from the given pool."""
    return random.choice(pool)


def build_rg_chaos_config(
    chaos_type, release_name, namespace, target_rgs, component=None, mode="one", duration="2m", grace_period=0
):
    """Build a chaos config that targets pods in target RGs.

    Args:
        chaos_type: pod-failure, pod-kill, or container-kill
        release_name: milvus helm release name
        namespace: k8s namespace
        target_rgs: list of RG names to target
        component: optional component filter (e.g. 'querynode', 'streamingnode').
                   If None, targets all pods in the RG.
        mode: 'one' (random single pod) or 'all' (all matching pods)
        duration: chaos duration string (e.g. '2m')
        grace_period: grace period in seconds for pod-kill (0 = force kill)
    """
    action = chaos_type
    component_suffix = f"-{component}" if component else ""

    label_selectors = {
        "app.kubernetes.io/instance": release_name,
    }
    if component:
        label_selectors["component"] = component

    config = {
        "apiVersion": constants.CHAOS_API_VERSION,
        "kind": "PodChaos",
        "metadata": {
            "name": f"test-multi-rg{component_suffix}-{int(time.time())}",
            "namespace": namespace,
        },
        "spec": {
            "selector": {
                "namespaces": [namespace],
                "labelSelectors": label_selectors,
                "expressionSelectors": [
                    {
                        "key": "milvus.io/resource-group",
                        "operator": "In",
                        "values": list(target_rgs),
                    }
                ],
            },
            "mode": mode,
            "action": action,
            "gracePeriod": grace_period,
        },
    }

    if action == "pod-failure":
        config["spec"]["duration"] = duration
    elif action == "container-kill":
        # Container name matches the component name (e.g. querynode, streamingnode)
        if component:
            config["spec"]["containerNames"] = [component]

    return config


def build_rg_network_chaos_config(
    action, release_name, namespace, target_rgs, component=None, mode="one", duration="2m", params=None
):
    """Build a NetworkChaos config that targets pods in target RGs.

    Args:
        action: delay, loss, duplicate, corrupt, partition, or bandwidth
        release_name: milvus helm release name
        namespace: k8s namespace
        target_rgs: list of RG names to target
        component: optional component filter (e.g. 'querynode', 'streamingnode')
        mode: 'one' (random single pod) or 'all' (all matching pods)
        duration: chaos duration string (e.g. '2m')
        params: dict of action-specific parameters (e.g. {"latency": "200ms"})
    """
    component_suffix = f"-{component}" if component else ""
    label_selectors = {
        "app.kubernetes.io/instance": release_name,
    }
    if component:
        label_selectors["component"] = component

    config = {
        "apiVersion": constants.CHAOS_API_VERSION,
        "kind": "NetworkChaos",
        "metadata": {
            "name": f"test-multi-rg-net{component_suffix}-{int(time.time())}",
            "namespace": namespace,
        },
        "spec": {
            "selector": {
                "namespaces": [namespace],
                "labelSelectors": label_selectors,
                "expressionSelectors": [
                    {
                        "key": "milvus.io/resource-group",
                        "operator": "In",
                        "values": list(target_rgs),
                    }
                ],
            },
            "mode": mode,
            "action": action,
            "direction": "both",
            "duration": duration,
        },
    }
    if params:
        config["spec"][action] = params

    return config


def _replace_rg_in_selector(selector, target_rg):
    """Replace milvus.io/resource-group values in a selector dict."""
    for expr in selector.get("expressionSelectors", []):
        if expr.get("key") == "milvus.io/resource-group":
            expr["values"] = [target_rg]


def _replace_rg_recursive(obj, target_rg):
    """Recursively find all selectors in a config and replace RG values.

    Handles both simple CRs (spec.selector) and Workflow templates
    (spec.templates[*].podChaos.selector, spec.templates[*].networkChaos.selector, etc.)
    """
    if isinstance(obj, dict):
        # Direct selector match
        if "expressionSelectors" in obj:
            _replace_rg_in_selector(obj, target_rg)
        # Recurse into all dict values
        for v in obj.values():
            _replace_rg_recursive(v, target_rg)
    elif isinstance(obj, list):
        for item in obj:
            _replace_rg_recursive(item, target_rg)


def load_chaos_template(template_path, namespace, release_name, target_rg=None):
    """Load external ChaosMesh YAML template and override metadata.

    Supports both simple CRs (PodChaos, NetworkChaos, etc.) and Workflow.
    If target_rg is provided, recursively replaces all milvus.io/resource-group
    values so the template rotates across RGs each cycle.
    """
    with open(template_path) as f:
        config = yaml.safe_load(f)
    # Override metadata to avoid name collision across cycles
    config["metadata"]["name"] = f"{config['metadata'].get('name', 'custom-chaos')}-{int(time.time())}"
    config["metadata"]["namespace"] = namespace
    # Recursively replace RG in all selectors
    if target_rg:
        _replace_rg_recursive(config, target_rg)
    return config


class TestChaosApplyMultiReplicas:
    @pytest.fixture(scope="function", autouse=True)
    def init_env(self, host, port, user, password, milvus_ns):
        if user and password:
            connections.connect("default", host=host, port=port, user=user, password=password)
        else:
            connections.connect("default", host=host, port=port)
        if connections.has_connection("default") is False:
            raise Exception("no connections")
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.milvus_sys = MilvusSys(alias="default")
        self.chaos_ns = constants.CHAOS_NAMESPACE
        self.milvus_ns = milvus_ns
        self.release_name = get_milvus_instance_name(self.milvus_ns, milvus_sys=self.milvus_sys)
        self.deploy_by = get_milvus_deploy_tool(self.milvus_ns, self.milvus_sys)
        self.chaos_configs = []

    def reconnect(self):
        if self.user and self.password:
            connections.connect("default", host=self.host, port=self.port, user=self.user, password=self.password)
        else:
            connections.connect("default", host=self.host, port=self.port)
        if connections.has_connection("default") is False:
            raise Exception("no connections")

    def teardown_method(self):
        for chaos_config in getattr(self, "chaos_configs", []):
            if not chaos_config:
                continue
            chaos_res = CusResource(
                kind=chaos_config["kind"],
                group=constants.CHAOS_GROUP,
                version=constants.CHAOS_VERSION,
                namespace=constants.CHAOS_NAMESPACE,
            )
            meta_name = chaos_config.get("metadata", {}).get("name", None)
            if meta_name:
                chaos_res.delete(meta_name, raise_ex=False)
        sleep(2)

    def _apply_single_chaos(self, chaos_config, chaos_duration_seconds, deadline=None):
        """Return the completed injection record, or None if it cannot fit before the deadline."""
        meta_name = chaos_config["metadata"]["name"]

        log.info(f"applying chaos: {meta_name}")
        log.info(f"chaos spec: {json.dumps(chaos_config['spec'], indent=2)}")

        chaos_res = CusResource(
            kind=chaos_config["kind"],
            group=constants.CHAOS_GROUP,
            version=constants.CHAOS_VERSION,
            namespace=constants.CHAOS_NAMESPACE,
        )
        if deadline is not None and time.time() + chaos_duration_seconds > deadline:
            log.info(f"skipping {meta_name}: insufficient time before the workload deadline")
            return None
        self.chaos_configs.append(chaos_config)
        chaos_res.create(chaos_config)
        create_time = datetime.fromtimestamp(time.time()).strftime("%Y-%m-%d %H:%M:%S.%f")
        log.info(f"chaos injected: {meta_name}")

        # Wait for chaos duration
        sleep(chaos_duration_seconds)

        # Delete chaos
        chaos_res.delete(meta_name)
        delete_time = datetime.fromtimestamp(time.time()).strftime("%Y-%m-%d %H:%M:%S.%f")
        log.info(f"chaos deleted: {meta_name}")

        # Verify deletion
        t0 = time.time()
        while time.time() - t0 < 60:
            res = chaos_res.list_all()
            chaos_list = [r["metadata"]["name"] for r in res["items"]]
            if meta_name not in chaos_list:
                break
            sleep(5)

        return {
            "meta_name": meta_name,
            "create_time": create_time,
            "delete_time": delete_time,
        }

    def _wait_recovery(self):
        """Wait for all pods to be ready and reconnect."""
        release_name = self.release_name
        t0 = time.time()
        wait_pods_ready(self.milvus_ns, f"app.kubernetes.io/instance={release_name}")
        wait_pods_ready(self.milvus_ns, f"release={release_name}")
        pods_ready_time = time.time() - t0
        log.info(f"all pods ready, recovery took {pods_ready_time:.1f}s")

        recovery_time = datetime.fromtimestamp(time.time()).strftime("%Y-%m-%d %H:%M:%S.%f")

        # Reconnect to verify service
        t0 = time.time()
        while time.time() - t0 < 120:
            try:
                self.reconnect()
                break
            except Exception as e:
                log.error(f"reconnect failed: {e}")
                sleep(2)
        log.info(f"service reconnected, took {time.time() - t0:.1f}s")

        return recovery_time, pods_ready_time

    def _apply_and_wait_chaos(
        self,
        chaos_type,
        target_rg,
        chaos_duration_seconds,
        mode="one",
        components=None,
        template_path=None,
        chaos_pool=None,
        deadline=None,
        steps=None,
    ):
        """Apply chaos to one RG with per-component injection, wait and recover.

        If template_path is provided, uses the external template directly.
        If chaos_pool is provided, randomly picks from the pool per component.
        Otherwise builds a single chaos config with chaos_type.

        Args:
            chaos_type: chaos type string (for record keeping)
            target_rg: single RG name to target
            chaos_duration_seconds: duration in seconds
            mode: 'one' or 'all'
            components: list of components to inject sequentially (e.g. ['querynode', 'streamingnode'])
            template_path: optional path to external ChaosMesh YAML template
            chaos_pool: list of chaos action dicts to randomly pick from
            deadline: latest time by which the scheduled fault duration must end
            steps: optional output list retaining completed injections if a later step raises

        Returns:
            Event record dict with per-component details.
        """
        release_name = self.release_name
        duration_str = format_duration_seconds(chaos_duration_seconds)

        record = {
            "target_rg": target_rg,
            "chaos_type": chaos_type,
            "mode": mode,
            "steps": steps if steps is not None else [],
        }

        if template_path:
            # Use external template, replace RG with current cycle's target
            log.info(f"using external template: {template_path}, target_rg={target_rg}")
            chaos_config = load_chaos_template(template_path, self.milvus_ns, release_name, target_rg=target_rg)
            step_record = self._apply_single_chaos(chaos_config, chaos_duration_seconds, deadline)
            if step_record is None:
                return record
            step_record["source"] = "template"
            step_record["target_rg"] = target_rg
            record["steps"].append(step_record)
        else:
            # Per-component sequential injection
            if not components:
                components = [None]  # No component filter, target all pods in RG

            random.shuffle(components)
            log.info(f"injection order: {components} (mode={mode})")

            for component in components:
                if chaos_pool:
                    # Pick from pool (mixed or multi-select)
                    picked = pick_mixed_chaos_action(chaos_pool)
                    actual_kind = picked["kind"]
                    actual_action = picked["action"]
                    actual_grace_period = picked.get("grace_period", 0)
                    actual_params = picked.get("params", None)
                    log.info(
                        f"chaos picked: kind={actual_kind}, action={actual_action}, "
                        f"grace_period={actual_grace_period}s, params={actual_params} "
                        f"for RG={target_rg}, component={component or 'all'}, mode={mode}"
                    )
                else:
                    # Single fixed chaos type (legacy)
                    actual_kind = "PodChaos"
                    actual_action = chaos_type
                    actual_grace_period = 0
                    actual_params = None

                if actual_kind == "NetworkChaos":
                    chaos_config = build_rg_network_chaos_config(
                        action=actual_action,
                        release_name=release_name,
                        namespace=self.milvus_ns,
                        target_rgs=[target_rg],
                        component=component,
                        mode=mode,
                        duration=duration_str,
                        params=actual_params,
                    )
                else:
                    chaos_config = build_rg_chaos_config(
                        chaos_type=actual_action,
                        release_name=release_name,
                        namespace=self.milvus_ns,
                        target_rgs=[target_rg],
                        component=component,
                        mode=mode,
                        duration=duration_str,
                        grace_period=actual_grace_period,
                    )
                step_record = self._apply_single_chaos(chaos_config, chaos_duration_seconds, deadline)
                if step_record is None:
                    break
                step_record["component"] = component or "all"
                step_record["mode"] = mode
                step_record["actual_kind"] = actual_kind
                step_record["actual_action"] = actual_action
                step_record["grace_period"] = actual_grace_period
                record["steps"].append(step_record)

        # Wait recovery after all injections in this cycle
        if record["steps"]:
            record["recovery_time"], record["pods_ready_time"] = self._wait_recovery()

        return record

    def test_chaos_apply(
        self,
        chaos_type,
        target_rgs,
        chaos_duration,
        chaos_mode,
        target_components,
        chaos_template,
        wait_signal,
        request_duration,
        wait_signal_timeout,
        signal_file,
    ):
        """One-shot chaos injection to specific RGs (for quick testing)."""
        log.info("*********************Multi-Replica Chaos Test Start**********************")
        chaos_duration_seconds = parse_duration(chaos_duration)
        if wait_signal:
            wait_signal_to_apply_chaos(
                timeout=wait_signal_timeout,
                signal_file=signal_file,
                request_duration=request_duration,
            )

        log.info(connections.get_connection_addr("default"))
        rg_list = [rg.strip() for rg in target_rgs.split(",") if rg.strip()]
        assert len(rg_list) > 0, "target_rgs must not be empty"

        components = [c.strip() for c in target_components.split(",") if c.strip()] if target_components else None
        template_path = chaos_template if chaos_template else None

        chaos_pool = build_chaos_action_pool(chaos_type)
        record = self._apply_and_wait_chaos(
            chaos_type,
            rg_list[0],
            chaos_duration_seconds,
            mode=chaos_mode,
            components=components,
            template_path=template_path,
            chaos_pool=chaos_pool,
        )

        with open(constants.CHAOS_INFO_SAVE_PATH, "w") as f:
            json.dump(record, f, indent=2)

        log.info("*********************Multi-Replica Chaos Test Completed**********************")

    def test_chaos_apply_periodic(
        self,
        chaos_type,
        target_rgs,
        chaos_duration,
        chaos_interval,
        request_duration,
        chaos_mode,
        target_components,
        chaos_template,
        wait_signal,
        wait_signal_timeout,
        signal_file,
    ):
        """Periodically inject chaos to RGs with per-component injection.

        Each cycle: pick next RG -> for each component, inject chaos (mode=one/all)
        -> wait duration -> delete -> recover -> wait interval.
        Runs for total request_duration (e.g. 24h).

        Args:
            chaos_type: pod-failure or pod-kill
            target_rgs: comma-separated RG names to rotate through
            chaos_duration: duration of each chaos injection per component
            chaos_interval: total interval between cycle starts
            request_duration: total test duration
            chaos_mode: 'one' (single random pod) or 'all' (all matching pods)
            target_components: comma-separated components (e.g. 'querynode,streamingnode')
            chaos_template: optional path to external ChaosMesh YAML
            wait_signal: whether to wait for signal before starting
        """
        log.info("*********************Periodic Chaos Test Start**********************")
        total_seconds = parse_duration(request_duration)
        interval_seconds = parse_duration(chaos_interval)
        chaos_dur_seconds = parse_duration(chaos_duration)
        start_time = time.time()
        end_time = start_time + total_seconds
        if wait_signal:
            ready_event = wait_signal_to_apply_chaos(
                timeout=wait_signal_timeout,
                signal_file=signal_file,
                request_duration=request_duration,
            )
            ready_deadline = ready_event.get("deadline_ts") if isinstance(ready_event, dict) else None
            if (
                isinstance(ready_deadline, (int, float))
                and not isinstance(ready_deadline, bool)
                and math.isfinite(ready_deadline)
            ):
                end_time = ready_deadline

        log.info(connections.get_connection_addr("default"))

        rg_list = [rg.strip() for rg in target_rgs.split(",") if rg.strip()]
        assert len(rg_list) > 0, "target_rgs must not be empty"

        components = [c.strip() for c in target_components.split(",") if c.strip()] if target_components else None
        template_path = chaos_template if chaos_template else None

        chaos_pool = build_chaos_action_pool(chaos_type)
        injections_per_round = len(components) if components and not template_path else 1
        round_duration = chaos_dur_seconds * injections_per_round
        remaining_budget = max(0.0, end_time - time.time())

        log.info("periodic chaos config:")
        log.info(f"  target RGs (round-robin): {rg_list}")
        log.info(f"  chaos type: {chaos_type}")
        log.info(f"  chaos mode: {chaos_mode}")
        log.info(f"  target components: {components or 'all (no filter)'}")
        log.info(f"  chaos template: {template_path or 'none (built-in)'}")
        log.info(f"  chaos duration per component: {chaos_duration} ({chaos_dur_seconds}s)")
        log.info(f"  interval between cycles: {chaos_interval} ({interval_seconds}s)")
        log.info(f"  total duration: {request_duration} ({total_seconds}s, remaining={remaining_budget:.0f}s)")
        log.info(f"  expected cycles: ~{int(remaining_budget // interval_seconds)}")
        if chaos_pool:
            pool_desc = [f"{a['kind']}:{a['action']}" for a in chaos_pool]
            log.info(f"  chaos pool: {pool_desc}")

        round_num = 0
        all_records = []

        while time.time() < end_time:
            cycle_start = time.time()
            elapsed = cycle_start - start_time
            remaining = end_time - cycle_start

            if remaining < round_duration:
                log.info(f"remaining time ({remaining:.0f}s) < full round duration ({round_duration}s), stopping")
                break

            round_num += 1
            # Round-robin: pick RG by index
            target_rg = rg_list[(round_num - 1) % len(rg_list)]
            log.info(
                f"===== Round {round_num} | elapsed={elapsed / 3600:.1f}h | remaining={remaining / 3600:.1f}h | target={target_rg} ====="
            )

            steps = []
            try:
                record = self._apply_and_wait_chaos(
                    chaos_type,
                    target_rg,
                    chaos_dur_seconds,
                    mode=chaos_mode,
                    components=components,
                    template_path=template_path,
                    chaos_pool=chaos_pool,
                    deadline=end_time,
                    steps=steps,
                )
                record["round"] = round_num
                all_records.append(record)
                log.info(
                    f"round {round_num}: target={target_rg}, completed {len(steps)}/{injections_per_round} injections"
                )
            except Exception as e:
                log.error(f"round {round_num} failed: {e}")
                all_records.append(
                    {
                        "round": round_num,
                        "target_rg": target_rg,
                        "error": str(e),
                        "steps": steps,
                        "time": datetime.fromtimestamp(time.time()).strftime("%Y-%m-%d %H:%M:%S.%f"),
                    }
                )

            # Wait for next interval
            cycle_elapsed = time.time() - cycle_start
            wait_time = interval_seconds - cycle_elapsed
            if wait_time > 0:
                if time.time() + wait_time + round_duration > end_time:
                    log.info("not enough remaining time for next cycle after interval wait, stopping")
                    break
                log.info(f"waiting {wait_time:.0f}s until next cycle")
                sleep(wait_time)

        # Save all event records
        summary = {
            "total_rounds": round_num,
            "completed_injections": sum(len(record["steps"]) for record in all_records),
            "total_duration_hours": (time.time() - start_time) / 3600,
            "chaos_type": chaos_type,
            "chaos_mode": chaos_mode,
            "target_components": components,
            "rg_list": rg_list,
            "records": all_records,
        }
        with open(constants.CHAOS_INFO_SAVE_PATH, "w") as f:
            json.dump(summary, f, indent=2)

        assert summary["completed_injections"] > 0, (
            f"No chaos injections completed; see {constants.CHAOS_INFO_SAVE_PATH}"
        )

        log.info("*********************Periodic Chaos Test Completed**********************")
        log.info(f"total rounds: {round_num}, duration: {(time.time() - start_time) / 3600:.1f}h")
