# Authorization lifecycle and HybridSearch trace

Run these L3 cases serially against dedicated deployments. Build the Go
management worker from `tests/go_client` with
`go build -o /tmp/rr-go-management ./compat/running_requests_management`.
Set `MILVUS_RUNNING_REQUEST_GO_MANAGEMENT` to the resulting executable.

## Authorization lifecycle

Set `MILVUS_RUNNING_REQUEST_AUTH_PLAN` to a JSON file with
`disposable_cluster: true`, `namespace`, `configmap`, `config_key`,
`proxy_deployments`, and `proxy_uris`. The two URIs must target distinct
Proxy replicas and remain available across rollouts. The configuration
must be mounted on the listed deployments and must not be reconciled
while the test changes it. The test restores the original ConfigMap
value and verifies authentication on both Proxies after restart.
Supply an administrator token through the existing pytest token option.
The Python scenario issues REST management calls, matching the Jenkins
Python driver. The Go variant issues native SDK management calls.

## HybridSearch trace

Set `MILVUS_RUNNING_REQUEST_HYBRID_TRACE_PLAN` to a JSON file with
`namespace`, `proxy_uris` (target, operator), `proxy` (target `pod` and
numeric `node_id`), and `worker` (QueryNode `pod`). Both pod entries accept
a `container` override. Use one QueryNode serving the sealed test data,
DEBUG logs, and fully sampled stdout traces. The test follows logs
without arming the worker checkpoint and retains source logs under the
pytest temporary directory. It exercises PyMilvus, Go, and REST
management transports.

## Controlled segment wait

Set `MILVUS_RUNNING_REQUEST_SEGMENT_WAIT_PLAN` to a JSON file with
`namespace`, the two direct `proxy_uris`, and `worker` with `pod`
and optional `container`. Use the dedicated T14 segment-wait image.
