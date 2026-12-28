# In-place field removal for StorageV3 schema bumps

Tracking issue [#57660](https://github.com/milvus-io/milvus/issues/57660)

Online schema evolution makes dropped
fields unavailable to clients. This change affects the later physical cleanup
of sealed StorageV3 segments. It leaves the DDL protocol, scheduling policy,
StorageV2 and QueryNode Reopen unchanged.

## Choosing a policy

DataCoord samples `dataCoord.compaction.bumpSchemaVersion.rewriteDroppedFieldGroups`
when it builds a plan. The existing `bumpSchemaVersion.enabled` setting still
controls periodic scheduling. Changing the new setting does not revisit
segments that already reached the target version.

| Setting | Group containing only dropped fields | Group with surviving fields | Other groups |
| --- | --- | --- | --- |
| `false` (default) | Remove the group | Remove the column names, keep the same files | Reuse |
| `true` | Remove the group | Write the surviving columns into a new group | Reuse |

Both modes preserve segment ID, row count, offsets and delete logs. TTL and
delete filtering remain the job of row compactions. All physical children of
a dropped array of structs participate in the diff. A segment several DDLs
behind can also need new columns or function outputs. DataNode materializes
those in the same pass. A pure metadata drop needs no record reader or writer.

## Publication and recovery

DataNode returns dropped physical field IDs, descriptors for any new groups
and statistics for newly written files. DataCoord checks the drop against the
target schema and the input layout. It can rebase on a concurrent index or L0
commit when the data groups are unchanged. An intervening data rewrite requires
a new plan. The inspected revision is checked again under the manifest lock.

DataCoord prepares the revision outside the segment metadata lock. It
then checks the manifest pointer and schema version under the lock and
publishes the pointer, statistics, data version and schema version together.
If the check fails, the task must retry on the latest layout. Replaying a
successful result observes the target schema version and skips the mutation.

On 3.0, RootCoord already cascades index drops for removed field IDs.
Retained fields keep their segment index records because row offsets and
values do not change. DataCoord clears text and JSON statistics only for
removed fields. The worker continues to commit additive-only materialization
on this branch. The optional plan flag signals that DataCoord accepts a drop
delta. Without this flag the worker uses the legacy replacement path.
Older workers can still return replacements.
CDC replicates the logical schema change. Each cluster manages its physical
files and policy independently.

The storage transaction can replace a statistics entry but cannot delete
its key. For each dropped field, DataCoord overwrites existing BM25, text
index and JSON statistics entries with empty files and metadata. Milvus
readers omit these empty entries. The previous revision retains its files.
DataCoord subtracts recorded BM25 bytes from the active statistics size.

## Accounting and reclamation

For a shared group measured at 40 MiB, hiding one column keeps 40 MiB in
the active insert size. Rewriting its survivors to 15 MiB deducts 40 MiB
and adds 15 MiB. Retiring the last column deducts the whole group in both
modes. The calculation uses uncompressed group measurements. Null counts and vector element counts are tracked separately.
Legacy segments with only an aggregate retain that estimate until refreshed
by a measured compaction. Rewritten survivors are never added twice.

A smaller active layout does not imply immediate reclamation in object
storage. Old revisions and snapshots can still reference retired files.
This change does not delete those objects or introduce per-file GC.
