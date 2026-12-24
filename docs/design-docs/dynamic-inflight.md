# Dynamic inflight bytes for QueryNode loads

The [physical load scheduler](physical-load-scheduler.md) can cap the sum of
estimated added bytes for outstanding loads. A fixed ceiling can still admit
many loads when the native cache layer already has a queue. QueryNode can
use that queue to reduce the byte limit for new admissions and then raise it
as the queue clears. The controller leaves worker counts and priority intact.

## Configuration

Both settings are refreshable under `queryNode.load.scheduler`.
`maxInflightRatio` times available node capacity (the smaller of host and
container memory limits) gives the static ceiling **M**. Its default of
`0` disables both byte limiting and dynamic sampling.

| `dynamicInflightMode` | Applied byte limit when M is positive | Native sampling |
| --- | --- | --- |
| `disabled` (default, also used for invalid values) | M | Off |
| `observe` | M | Compute a target **W** and count additional byte refusals |
| `enforce` | W | Adjust W for future admissions |

Start with a positive ratio and `observe`. Compare the proposed limit with
bytes in use, queue wait, load duration and search latency at a fixed request
rate. Switch to `enforce` to test the effect on actual throughput and latency.
Observation sees the work admitted under the static ceiling. It cannot predict
how the queue or search latency will change once the limit is enforced.

## Measurements

One sampler per QueryNode runs every 250 ms for the lifetime of the scheduler.
It skips native calls when disabled or idle. The pacer records the peak added
bytes in each interval and whether at least two positive charges overlapped.
Provisional cache reservations count, as do short loads between two ticks.
Temporary loading buffers remain part of resource checks only.

The sampler reads the native load admission controller outside both Go locks.
Utilization is the larger of the reserved fractions of its byte and slot
budgets. A zero capacity contributes zero. Queue age is the oldest pending
wait across urgent, high and low priorities. These signals cover all users
of that controller. They do not identify the workload that caused a queue.

The C++ bridge refreshes the existing admission gauges as one snapshot.
If a metrics scrape holds the lock, the sampler skips that sample. Refreshing
queue ages walks pending requests under the native controller lock, so the
cost grows with queue length. Admission itself never calls the sampler.

## Adjusting the window

W starts at M. After each change, the controller waits at least five seconds
before changing W again.

* **Decrease** after three consecutive samples with utilization at least 85%,
  queue age at least 150 ms and overlapping charges in every interval. Let P
  be the largest of the three interval peaks. Set W to 75% of the smaller of
  W and P, rounded down in bytes, with a floor of `min(M, 32 MiB)`. Using P
  lets a small active workload respond even when M is large.
* **Increase** after at least 20 consecutive samples with utilization below
  70% and queue age below 5 ms, if a byte refusal occurred and usage peaked
  at 80% of W or higher. Add `max(16 MiB, M / 64)`, capped at M. Predicted extra
  byte refusals count in `observe`.
* **Probe** when two loads cannot fit together and usage stays below 80%.
  Six consecutive, non-overlapping healthy windows, each with a byte refusal,
  allow the same increase after about 30 seconds. A window without a refusal
  resets this count. Checking an oversized load while it waits for other
  loads to finish does not count as another refusal.

For example, with M = 128 MiB, two loads of 40 and 24 MiB can run together.
Three busy samples reduce W to 48 MiB. Both loads continue. Once the 24 MiB
load finishes, another 24 MiB request would exceed W. In `observe` it passes
the byte check. In `enforce` it waits. If the 40 MiB load stays active and
the native queue stays healthy, W rises to 64 MiB after about five seconds,
allowing the waiting request to retry.

## Admission and recovery

For tiered loads, the pacer checks the effective limit before and after
attempting to reserve cache quota. This can evict data synchronously but
does not queue for quota. The pacer also uses the current limit when
rechecking an oversized load. A growing limit can wake a waiting task
before another load finishes. The pacer checks the request again on
retry. An oversized task can still run alone. Memory, disk, cache and GPU
checks apply in all modes. Shrinking the window never revokes a running load.

A failed snapshot, unavailable capacity or sample taking over 250 ms breaks
the evidence streak. A gap above 375 ms also discards the interval. After
more than two seconds without a valid sample, the next limit check falls
back to M. Changing modes or raising M resets W to M. Lowering M clamps W.

## Metrics

Both metrics use the `node_id` label.

* `milvus_querynode_load_inflight_bytes` reports charged bytes (`kind="used"`),
  W (`target`) and the effective byte limit (`limit`). Gauges return to zero
  when sampling becomes idle or disabled.
* `milvus_querynode_load_inflight_events_total` counts window changes
  (`event="increase"` or `decrease`), unavailable or slow samples (`missed`)
  and extra byte refusals in observation mode (`would_block`). A tiered
  attempt counts at most once across its two checks. Retries are separate
  attempts, and passing a byte check alone does not guarantee admission.
