# Kafka WAL transactional fencing

Kafka WAL writers ordinarily share a non-transactional producer. Kafka accepts
writes from multiple such producers, so session loss alone cannot establish that
an old writer has stopped. This is the motivation for [issue #56227](https://github.com/milvus-io/milvus/issues/56227).

When `kafka.enableTransactionalWAL` is true, opening a read-write WAL initializes
one transactional producer with an ID derived from the physical Kafka topic.
Successive assignments of that topic use the same ID. Initialization fences the
previous transactional producer before WAL recovery can append its barrier.
Opening a read-only WAL only prepares scanner configuration. The option applies
to the local Kafka backend, including on a CDC secondary, and creates no
replicated configuration.

An append writes one physical record per transaction and returns its Kafka
offset after commit. Kafka readers use `read_committed` in this mode. Existing
non-transactional records remain readable with their original offsets.
The experimental implementation serializes and commits each physical append.
This trades latency and throughput for a small initial implementation that can
be evaluated independently of transaction batching.

The option is disabled by default and requires a restart. Transaction support
starts at Kafka 0.11.0.0. Broker settings, configured compression and credentials
must separately support the deployment, including access to the transactional
IDs and an available transaction coordinator. Failed initialization returns an
error and releases the producer.

Upgrade the participating servers and readers first. Stop and drain all writers
to the Kafka WAL topics before enabling the new mode everywhere. Ordinary
producers are outside Kafka transactional fencing. To revert, stop the
transactional writers, resolve their outstanding transactions and restart with
the option disabled. Readers of existing transactional history still need
`read_committed`, including during rollback.

StreamingCoord retains the existing node-loss grace. The deployment option does
not prove which writer protocol was used by an unreachable old owner or which
backend is active while a channel is switching WALs.
