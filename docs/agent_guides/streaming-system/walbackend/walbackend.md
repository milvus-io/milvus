# WAL Backend

The WAL backend is the durable storage layer for WAL entries. Each PChannel maps 1:1 to a backend topic/partition. The backend is pluggable — implementations share a common `WALImpls` interface for append, read, and truncate operations.

## Supported Backends

- **Kafka**: Production-grade distributed log. Uses confluent-kafka-go. Message properties stored as Kafka headers.
- **Pulsar**: Alternative distributed messaging. Uses apache/pulsar-client-go. Async producer with exponential backoff initialization.
- **Woodpecker**: Milvus-native log storage (zilliztech/woodpecker). Supports writer fencing via `ErrFenced`.
- **RocksMQ (RMQ)**: In-process RocksDB-backed queue for standalone deployment. No network overhead but single-node only.

## Pulsar WAL compression

StreamingNode reads `pulsar.producerCompressionType` and `pulsar.producerCompressionLevel`
when it creates a Pulsar WAL producer. Omitting both keys enables `zstd` with the
`default` preset (level 5 in the pinned CGO client), including on upgrade.
An invalid ZSTD level also falls back to `default`. Select `faster` for level 1
or `better` for level 9. The `lz4` and `none` types ignore the level.
Set the type to `none` to keep new writes uncompressed. Keep the type consistent
on Proxy and StreamingNode and restart both after changing it. A level change
only requires restarting StreamingNode. When the limit is close to the broker
limit, upgrade Proxy first when enabling compression. Disable compression on
StreamingNode before removing the Proxy allowance.

In 3.0, Proxy repacks DML before StreamingNode appends it. Packing and
partial-update CAS validation read the current size limit independently.
CAS validation uses one limit for all insert messages. If a configuration
change lowers the limit below the size of a packed message, Proxy rejects
that attempt before submitting it to the WAL.

For compressed Pulsar writes, Proxy subtracts the larger of
`pulsar.messageReserveSize` (64 KiB by default) and the codec minimum from
`pulsar.maxMessageSize`. The minimum includes 8 KiB for metadata plus the
codec's worst-case expansion at the configured limit. All ZSTD levels use
the same bound. See `configs/milvus.yaml` for examples at different limits.
The client includes per-record metadata
in the compressed batch and copies the first record's properties to the
outer metadata. After packing rows, Proxy checks the insert with `EstimateSize()`.
This counts the body before encryption and the raw property keys and values.
Allow space in the reserve for framing and any expansion from encryption.
Delete packing uses a per-key estimate. Other WALs and `none` keep their
previous thresholds. The 16 KiB minimum payload takes precedence at very small
limits, which can leave less than the requested headroom.

This is a packing allowance. It cannot bound function outputs that StreamingNode
may add to the body before append. It does not apply to messages bypassing
Proxy DML packing. Keep the configured limit within the broker limit.
The Pulsar reader decodes each entry using its metadata. Compressed and
uncompressed entries can share a topic, and each cluster in a CDC topology
chooses its own settings.

## WALImpls Interface

All backends implement the same interface:
- `Append(ctx, msg) → MessageID` — Persist a message and return its backend-specific ID.
- `Read(ctx, opts) → ScannerImpls` — Create a scanner starting from a delivery policy (earliest, latest, or specific MessageID).
- `Truncate(ctx, messageID)` — Remove messages up to the given ID (log compaction).

## Append retry and writer lifetime

The WAL adaptor retries ordinary backend errors without a retry-count or elapsed-time
limit. One logical append keeps its allocated local TimeTick across backend attempts.
A backend attempt can persist a record and lose its response; retry copies are
handled by the scanner's physical TimeTick deduplication and chunk assembly.

The caller's cancellation is removed with `context.WithoutCancel`; the append context
is bound to the WAL's availability instead. Cancellation of that context ends the
writer lifecycle and requires WAL recovery before writes resume. `ErrFenced` likewise
means the old writer has lost write authority. A final cancellation/fencing error
must not be modeled as a failed request on an otherwise reusable healthy writer.
Recovery, rather than the error result, determines which records became durable.

This contract lets interceptors rely on the existing retry and recovery paths;
they do not need their own Commit retry state machine or a context-carried callback
to fence the WAL. `appendOneWithRetry` checks the outer append context itself;
a backend `context.Canceled` or `context.DeadlineExceeded` error alone does not
end the retry loop. Independent per-attempt cancellation/timeouts on a live writer
are retried. `ErrFenced` still terminates immediately because write authority is lost.
Tests should cancel the actual WAL lifecycle when exercising final cancellation.

Validation rejected before backend append is a separate case: no record was written,
so the relevant producer/transaction protocol handles that rejection directly.

## Key Packages

- `pkg/streaming/walimpls/` — `WALImpls` interface, Kafka/Pulsar/RMQ/Woodpecker implementations
- `internal/streamingnode/server/wal/adaptor/wal_adaptor.go` — logical append context, backend retry and writer fencing
- `internal/streamingnode/server/wal/adaptor/scanner_adaptor.go` — consumer ordering, physical deduplication and transaction assembly
