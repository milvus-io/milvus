# Running-request functional tests

Ordinary single-endpoint API tests live in the parent directory and use L0/L1 tags. Functional tests requiring a checkpoint image, multiple direct Proxies, authentication lifecycle changes, legacy SDKs, or trace/log evidence use L3 and require explicit selection:

```sh
pytest --tags L3 milvus_client/running_requests_l3
```

Daily L0/L1/L2 selection excludes this directory. Version compatibility and rollout tests live in `rolling_upgrade/` and also use L3. See `auth_and_trace.md`, the Go `testdata/running_request_l3/README.md`, and `rolling_upgrade/README.md` for environment contracts. No deployment is started by collection.

The original iterator checkpoint identity branch additionally requires `MILVUS_T13_ITERATOR_CHECKPOINT=1` and `MILVUS_L1_CHECKPOINT_PROVIDER`, whose `hold_request_exit(collection=..., state="Running")` context exposes `wait(timeout=...)`. The List record ID must equal the checkpoint ID before cancellation.

For the native Go iterator branch, build the worker from `tests/go_client`:

```sh
go build -o /tmp/rr-native-worker ./compat/running_requests_native
export MILVUS_RUNNING_REQUEST_GO_NATIVE=/tmp/rr-native-worker
```

Configure the original two-Proxy fixture inputs (`PROXY_A_URI`, `PROXY_B_URI`, `PROXY_A_ID`, `PROXY_B_ID`, `MILVUS_TOKEN`, `MILVUS_TEST_USER`). Tokens must be supplied through the environment. The worker is a helper process for functional tests and does not deploy an environment.
