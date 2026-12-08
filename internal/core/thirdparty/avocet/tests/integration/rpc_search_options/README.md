This standalone regression exercises the Search RPC through a sealed INT64
INVERTED index. Build a dedicated Milvus node with
`-DMILVUS_INDEX_BACKEND_CMAKE=<absolute path to this directory>/milvus.cmake`.
Set `dataCoord.forceRebuildScalarSegmentIndex: true` and
`dataCoord.targetScalarIndexVersion: 6` on the test node.

With PyMilvus installed, run
`python3 search_options.py --uri http://127.0.0.1:<proxy-port>`.
The test creates and drops its own collection. It expects the fixture backend to
reject a missing or incorrect option, then checks the actual results for the
correct value.

Use a dedicated node. The fixture registers a second backend that supports the
Resident format, and the test selects it explicitly via index metadata.
