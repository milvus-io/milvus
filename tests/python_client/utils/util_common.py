import glob
import json
import math
import os
import re
import time
from decimal import Decimal

from utils.util_log import test_log as log
from yaml import full_load

CHAOS_SIGNAL_FILE_ENV = "CHAOS_SIGNAL_FILE"
CHAOS_WAIT_SIGNAL_TIMEOUT_ENV = "CHAOS_WAIT_SIGNAL_TIMEOUT"
DEFAULT_CHAOS_INIT_TIMEOUT_SECONDS = 30 * 60
_DURATION_PART_RE = re.compile(r"\s*(\d+(?:\.\d+)?)\s*([hms])", re.IGNORECASE)
_DURATION_UNITS = {"h": 3600, "m": 60, "s": 1}


def gen_experiment_config(yaml):
    """load the yaml file of chaos experiment"""
    with open(yaml) as f:
        _config = full_load(f)
        f.close()
    return _config


def findkeys(node, kv):
    # refer to https://stackoverflow.com/questions/9807634/find-all-occurrences-of-a-key-in-nested-dictionaries-and-lists
    if isinstance(node, list):
        for i in node:
            for x in findkeys(i, kv):
                yield x
    elif isinstance(node, dict):
        if kv in node:
            yield node[kv]
        for j in node.values():
            for x in findkeys(j, kv):
                yield x


def update_key_value(node, modify_k, modify_v):
    # update the value of modify_k to modify_v
    if isinstance(node, list):
        for i in node:
            update_key_value(i, modify_k, modify_v)
    elif isinstance(node, dict):
        if modify_k in node:
            node[modify_k] = modify_v
        for j in node.values():
            update_key_value(j, modify_k, modify_v)
    return node


def update_key_name(node, modify_k, modify_k_new):
    # update the name of modify_k to modify_k_new
    if isinstance(node, list):
        for i in node:
            update_key_name(i, modify_k, modify_k_new)
    elif isinstance(node, dict):
        if modify_k in node:
            value_backup = node[modify_k]
            del node[modify_k]
            node[modify_k_new] = value_backup
        for j in node.values():
            update_key_name(j, modify_k, modify_k_new)
    return node


def get_collections(file_name="all_collections.json"):
    try:
        with open(f"/tmp/ci_logs/{file_name}") as f:
            data = json.load(f)
            collections = data["all"]
    except Exception as e:
        log.error(f"get_all_collections error: {e}")
        return []
    return collections


def get_deploy_test_collections():
    try:
        with open("/tmp/ci_logs/deploy_test_all_collections.json") as f:
            data = json.load(f)
            collections = data["all"]
    except Exception as e:
        log.error(f"get_all_collections error: {e}")
        return []
    return collections


def get_chaos_test_collections():
    try:
        with open("/tmp/ci_logs/chaos_test_all_collections.json") as f:
            data = json.load(f)
            collections = data["all"]
    except Exception as e:
        log.error(f"get_all_collections error: {e}")
        return []
    return collections


def parse_duration_seconds(value):
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"Duration must be a finite positive number: {value}")
        return float(value)
    text = str(value).strip()
    if not text:
        raise ValueError("Duration must not be empty")
    try:
        seconds = float(text)
    except ValueError:
        pass
    else:
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError(f"Duration must be a finite positive number: {value}")
        return seconds

    pos = 0
    total = 0.0
    for match in _DURATION_PART_RE.finditer(text):
        if match.start() != pos:
            raise ValueError(f"Invalid duration format: {value!r}")
        total += float(match.group(1)) * _DURATION_UNITS[match.group(2).lower()]
        pos = match.end()
    if pos != len(text) or not math.isfinite(total) or total <= 0:
        raise ValueError(f"Invalid duration format: {value!r}")
    return total


def format_duration_seconds(value):
    seconds = parse_duration_seconds(value)
    if seconds.is_integer():
        return f"{int(seconds)}s"
    text = f"{Decimal(str(seconds)):f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return f"{text}s"


def resolve_wait_signal_timeout(timeout=None, request_duration=None):
    explicit = timeout if timeout is not None else os.environ.get(CHAOS_WAIT_SIGNAL_TIMEOUT_ENV)
    explicit_seconds = None
    if explicit is not None and str(explicit).strip() != "":
        explicit_seconds = parse_duration_seconds(explicit)
    duration_seconds = None
    if request_duration is not None and str(request_duration).strip() != "":
        duration_seconds = parse_duration_seconds(request_duration)
    if explicit_seconds is not None:
        return explicit_seconds
    if duration_seconds is not None:
        # Single-request chaos workloads run 4 sleeps of (request_duration // 10)
        # after serial checker initialization before publishing init_chaos=ready.
        warmup_seconds = 4 * (int(duration_seconds) // 10)
        return float(warmup_seconds + DEFAULT_CHAOS_INIT_TIMEOUT_SECONDS)
    return float(DEFAULT_CHAOS_INIT_TIMEOUT_SECONDS)


def wait_signal_to_apply_chaos(timeout=None, signal_file=None, request_duration=None, poll_interval=10):
    timeout_seconds = resolve_wait_signal_timeout(timeout=timeout, request_duration=request_duration)
    if (
        not isinstance(poll_interval, (int, float))
        or isinstance(poll_interval, bool)
        or not math.isfinite(poll_interval)
        or poll_interval <= 0
    ):
        raise ValueError(f"poll_interval must be a finite positive number: {poll_interval}")
    target_file = signal_file or os.environ.get(CHAOS_SIGNAL_FILE_ENV)
    deadline = time.monotonic() + timeout_seconds
    log.info(
        f"Waiting up to {timeout_seconds:.0f}s for chaos readiness signal "
        f"(signal_file={target_file or '/tmp/ci_logs/event_records*.jsonl'})"
    )
    while True:
        if target_file:
            ready_event = _get_chaos_ready_event(target_file)
            if ready_event is not None:
                log.info(f"Received chaos readiness from {target_file}")
                return ready_event
        else:
            files = glob.glob("/tmp/ci_logs/event_records*.jsonl")
            if files:
                ready_events = [_get_chaos_ready_event(path) for path in files]
                if all(event is not None for event in ready_events):
                    log.info(f"Received chaos readiness from {files}")
                    return _select_ready_event(ready_events)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(poll_interval, remaining))
    raise TimeoutError(f"Timed out after {timeout_seconds:.0f}s waiting for workload readiness before chaos injection")


def _get_chaos_ready_event(path):
    try:
        with open(path) as file:
            for line in file:
                if line.strip():
                    event = json.loads(line)
                    if event.get("event_name") == "init_chaos" and event.get("event_status") == "ready":
                        return event
    except (OSError, json.JSONDecodeError) as error:
        log.debug(f"Readiness file {path} is not readable yet: {error}")
    return None


def _select_ready_event(ready_events):
    dated_events = [
        (event["deadline_ts"], event)
        for event in ready_events
        if isinstance(event.get("deadline_ts"), (int, float))
        and not isinstance(event.get("deadline_ts"), bool)
        and math.isfinite(event["deadline_ts"])
    ]
    if dated_events:
        return min(dated_events, key=lambda item: item[0])[1]
    return ready_events[0]


def _has_chaos_ready_signal(path):
    return _get_chaos_ready_event(path) is not None


if __name__ == "__main__":
    d = {
        "id": "abcde",
        "key1": "blah",
        "key2": "blah blah",
        "nestedlist": [
            {
                "id": "qwerty",
                "nestednestedlist": [{"id": "xyz", "keyA": "blah blah blah"}, {"id": "fghi", "keyZ": "blah blah blah"}],
                "anothernestednestedlist": [{"id": "asdf", "keyQ": "blah blah"}, {"id": "yuiop", "keyW": "blah"}],
            }
        ],
    }
    print(list(findkeys(d, "id")))
    update_key_value(d, "none_id", "ccc")
    print(d)
