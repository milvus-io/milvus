# Go running-request L3 checkpoints

Run these tests against a dedicated Milvus test deployment. The
`running_requests_l3` build tag is required.

```sh
cd tests/go_client
go test -tags running_requests_l3 ./testcases \
  -run '^TestGoCancel(HybridSearchWorkerStreams|QueryWaitingForAutoLoad|MergedSearchGroupMember|LongSearchWorkerExit)$' \
  -count=1 -v
```

Set `MILVUS_RUNNING_REQUEST_CHECKPOINT_NAMESPACE` and
`MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_URI`. To send management requests
through a different Proxy, set `MILVUS_RUNNING_REQUEST_CHECKPOINT_OPERATOR_URI`.
Each test uses kubectl in the current context. Set the relevant
`MILVUS_RUNNING_REQUEST_CHECKPOINT_<ROLE>_POD` and optionally
`MILVUS_RUNNING_REQUEST_CHECKPOINT_<ROLE>_CONTAINER`.

| Test | Role and deployment requirements |
| --- | --- |
| HybridSearch worker streams | `HYBRID_WORKER` (default container `querynode`). Use the QueryView checkpoint image with streaming reduce enabled and one QueryNode serving the sealed data. The two ANN predicates produce distinct worker plans. |
| Query waiting for automatic load | `QUERYCOORD` (default container `mixcoord`). Use the QueryView checkpoint image with `proxy.enableAutoLoad=true` and `queryCoord.loadTimeoutSeconds` above 40 seconds. |
| Merged search group | `MERGE_WORKER` (default container `querynode`). Set `RR_QUERY_PATH=legacy` and use the existing RR19 T10 checkpoint build on a server version that routes Search through the legacy QueryNode scheduler. The default QueryView route does not exercise this case. |
| Long Search worker exit | `T14_WORKER` (default container `querynode`). Use the existing RR19 T14 native instrumentation and one QueryNode serving the sealed data. The computing case also requires the native Driver cancellation log from that same worker. The `compute_log` case requires the RR19 native batch checkpoint build with `RR_NATIVE_COMPUTE_CHECKPOINT=1`. Keep T14 checkpoint runs serial on the selected worker. Set `MILVUS_RUNNING_REQUEST_T14_REST_URI` and, when authentication is enabled, `MILVUS_RUNNING_REQUEST_T14_REST_TOKEN` to run the REST List/Cancel variants. |

To prepare the HybridSearch and Query checkpoint image, apply
`queryview_checkpoints.patch` to a disposable checkout before building the
image. Use the source revision from this PR and apply the patch with
`git apply --unidiff-zero`. The patch instruments the worker stream handler and
the coordinator readiness wait. A marker scopes each hook to the test's
unique collection ID.
The merge test uses the existing RR19 event files. Run that test without
concurrent users of the same T10 checkpoint on the selected QueryNode.

To run REST management variants of the internal task chain, HybridSearch
worker streams, and legacy merge tests, set
`MILVUS_RUNNING_REQUEST_CHECKPOINT_REST_URI` and, if required,
`MILVUS_RUNNING_REQUEST_CHECKPOINT_REST_TOKEN`. The original DQL call still
uses the Go SDK so the test can assert its server error code.
