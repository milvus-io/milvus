"""T14 natural segment and cancellation log correlation. Migrated from Jenkins."""

import re
import subprocess
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path


def segment_identity(line):
    segment = re.search(r"\[segmentID=(\d+)\]", line)
    span = re.search(r"\[spanID=([0-9a-f]+)\]", line)
    return (segment[1], span[1]) if segment and span else None


@contextmanager
def live_server_logs(sources, *, local, kube, since):
    """Follow each source once; polling never waits on repeated kubectl logs calls."""
    with tempfile.TemporaryDirectory(prefix="rr-evidence-") as directory, ExitStack() as stack:
        streams = {}
        for component, pods in sources.items():
            streams[component] = []
            for index, pod in enumerate(pods):
                path = Path(directory) / f"{component}-{index}.log"
                error = path.with_suffix(".stderr")
                output = stack.enter_context(path.open("w"))
                stderr = stack.enter_context(error.open("w"))
                command = (
                    ["docker", "logs", "--follow", "--since", since, pod]
                    if local
                    else [*kube, "logs", "--follow", pod, "-c", component, "--since-time=" + since]
                )
                process = subprocess.Popen(
                    command, stdout=output, stderr=subprocess.STDOUT if local else stderr, text=True
                )

                def stop(process=process):
                    if process.poll() is None:
                        process.terminate()
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=5)

                stack.callback(stop)
                streams[component].append((pod, path, error, process))

        def read(component):
            lines = []
            for pod, path, error, process in streams[component]:
                if process.poll() is not None:
                    detail = re.sub(
                        r"(?i)(bearer\s+|token[=:]\s*)[^\s]+", r"\1<redacted>", error.read_text(errors="replace")
                    )[-2000:]
                    raise AssertionError(f"Log follower exited: source={pod} rc={process.returncode}; {detail}")
                content = path.read_text(errors="replace")
                # Do not parse a JSON span until the exporter finishes the line.
                complete = content[: content.rfind("\n") + 1]
                lines.extend(f"[{pod}] {line}" for line in complete.splitlines())
            return lines

        yield read


def segment_log_source(line):
    return re.split(r"\[\d{4}/\d{2}/\d{2} ", line, maxsplit=1)[0].strip()


def native_canceled_segments(lines, trace_id):
    """Attribute native cancellation only when one segment is active on that node."""
    active = {}
    native = set()
    failures = set()
    for line in lines:
        source = segment_log_source(line)
        if (
            "[ERROR] [CGO] [exec/Driver.cpp:" in line
            and f"[{trace_id}]" in line
            and "Operator::GetOutput failed" in line
            and "cancelled by the caller" in line
        ):
            candidates = active.get(source, set())
            if len(candidates) == 1:
                native.add(next(iter(candidates)))
            continue
        if f"[traceID={trace_id}]" not in line or "segments/segment.go:" not in line:
            continue
        segment = re.search(r"\[segmentID=(\d+)\]", line)
        span = re.search(r"\[spanID=([0-9a-f]+)\]", line)
        if not segment or not span:
            continue
        key = (source, segment[1], span[1])
        if '["search segment..."]' in line:
            active.setdefault(source, set()).add(key)
        elif any(
            f'["{event}"]' in line
            for event in (
                "search segment done",
                "search filter only segment done",
                "Search failed",
            )
        ):
            if '["Search failed"]' in line and key in native:
                failures.add(key)
            native.discard(key)
            active.get(source, set()).discard(key)
    return failures
