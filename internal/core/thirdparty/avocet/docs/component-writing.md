# Shared component writing

`avocet/extension/component_writer.h` exposes the existing WriteComponent,
WriteBytes, ValidateComponentSink and ComponentSinkWriter helpers. Built-in
writers and extension writers share their original implementation and error
handling; no wire format, path convention or publication behavior changes.

For a ComponentSink, first call ValidateComponentSink(sink, with_positions).
It requires distinct stream objects and positions presence exactly matching the
index's capability, even when empty. Streams must also target independent,
unpublished entries; object-identity checks cannot detect two wrappers targeting
the same underlying file range. Then obtain ComponentSinkWriter(sink). It borrows
the sink and its streams through use. Request Positions only when the sink was
validated with positions enabled; the adapter assumes this precondition.

For each component, call WriteComponent(writer, kind, producer, context).
The host writer must invoke producer synchronously, exactly once on success,
and retain neither it nor its borrowed output stream. The helper rejects a
missing callback, no producer call or repeated producer calls. If serialization
throws and the host swallows that exception, the original producer exception is
re-thrown instead of treating the entry as complete. A host-thrown exception also
propagates. This is not protection against a host retaining callbacks after the
call or invoking them concurrently; those uses violate the borrowing contract.

WriteBytes(output, bytes, context) borrows bytes through the synchronous call,
writes in requests of at most 64KiB, handles positive short writes, and checks
cancellation between writes and on completion. Zero progress produces
FileWriteFailed; overreported writes produce UnexpectedError. Typed stream
exceptions are not converted. Empty bytes still receive the completion
cancellation check. Other allocation exceptions retain their existing behavior.

A complete index writer is responsible for the component sequence: positions
when present, then postings, dictionary and index_directory. WriteComponent
validates one invocation, not the entire sequence or the contents/formats. A
producer may generate bytes incrementally; it need not materialize a component
before writing. Built-in numeric writers continue using this streaming path.

The host owns stream creation, container prefixes/offsets, CRC metadata, Close,
flush/durability and final publication. These helpers only append bytes; they do
not close streams, truncate partial writes, publish an index or roll back earlier
components. If any stage fails, discard all unpublished outputs and retry with
fresh streams. Keep the immutable built result alive through serialization; the
helpers do not mutate or consume it. Do not infer that a valid last component
makes already failed writes atomic or safe to publish.

A public-only base-library consumer covers prefixed outputs, short writes,
request-size bounds, positions/sink validation, invalid callbacks, swallowed
producer errors, no progress, overreporting, cancellation and retry on fresh
outputs. The grouped build consumer writes FST/posting/position components,
releases its encoded buffers, and reads the written bytes independently. It does
not yet test a complete new backend BuildResult or host publication transaction.
Existing component-write tests retain built-in writer failure-path coverage.
