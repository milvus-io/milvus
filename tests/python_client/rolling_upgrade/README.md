# Milvus Rolling Upgrade Tests

This directory contains automated tests for validating Milvus rolling upgrade functionality, ensuring that clusters can be upgraded to new versions without service disruption.

## Overview

Rolling upgrade tests verify that Milvus can perform seamless version upgrades while maintaining:
- Continuous service availability
- Data integrity
- Minimal performance impact
- Client operation compatibility

## Test Files

### Core Test Suites

1. **test_rolling_update_by_default.py**
   - Tests default rolling upgrade using Kubernetes CRD
   - Updates all components simultaneously
   - Validates cluster health and readiness

2. **test_rolling_update_one_by_one.py**
   - Tests granular component-by-component upgrades
   - Default order: indexNode → rootCoord → dataCoord/indexCoord → queryCoord → queryNode → dataNode → proxy
   - Supports pausing/resuming specific components

### Operation Tests

1. **testcases/test_concurrent_request_operation_for_rolling_update.py**
   - Validates system behavior under concurrent load during upgrades
   - Tests insert, search, query, and delete operations
   - Monitors success rates (>98% threshold) and RTO

2. **testcases/test_single_request_operation_for_rolling_update.py**
   - Tests individual operation types during upgrades
   - Includes collection creation, flush, and index operations
   - Tracks per-operation metrics and failures

### Utilities

- **monitor_rolling_update.py**: Standalone pod monitoring utility
- **conftest.py**: Test configuration and fixtures

## Configuration

### Milvus CRD Files

- **milvus_crd.yaml**: Standard cluster configuration
- **milvus_mixcoord_crd.yaml**: MixCoord deployment configuration

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `new_image_repo` | Target image repository | - |
| `new_image_tag` | Target version tag | - |
| `components_order` | Component update sequence | See test files |
| `paused_components` | Components to pause during update | [] |
| `paused_duration` | Pause duration in seconds | 300 |
| `request_duration` | Operation test duration | 1800 |
| `is_check` | Enforce success rate assertions | True |

## Running Tests

### Prerequisites

1. Kubernetes cluster with Milvus operator installed
2. kubectl configured with cluster access
3. Python environment with required dependencies

### Basic Usage

```bash
# Run default rolling upgrade test
pytest test_rolling_update_by_default.py -v

# Run one-by-one upgrade test
pytest test_rolling_update_one_by_one.py -v

# Run with custom parameters
pytest test_rolling_update_one_by_one.py \
  --new_image_repo=milvusdb/milvus \
  --new_image_tag=v2.4.1 \
  --paused_components=queryNode \
  --paused_duration=600
```

### Monitor Pod Status

```bash
# Monitor pods for 10 minutes with 5-second intervals
python monitor_rolling_update.py --duration 600 --interval 5 --release my-release
```

## Success Criteria

### During Upgrade
- **Success Rate**: ≥98% for all operations
- **RTO**: ≤10 seconds per operation type
- **Pod Status**: All pods eventually reach Ready state

### After Upgrade
- **Success Rate**: 100% for all operations
- **Cluster Health**: All components healthy
- **Data Integrity**: No data loss or corruption

## Test Results

Test results are saved in parquet format:
- `upgrade_result_<operation>_<timestamp>.parquet`
- Contains detailed metrics, failed requests, and RTO data

## Architecture

```
Rolling Upgrade Process:
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Old Image  │ --> │  Upgrading  │ --> │  New Image  │
└─────────────┘     └─────────────┘     └─────────────┘
       │                    │                    │
       v                    v                    v
  [Running Pods]      [Mixed Pods]         [Updated Pods]
       │                    │                    │
       └────────────────────┴────────────────────┘
                    Continuous Operations
```

## Running-request management upgrade coverage

The running-request tests use CaseLabel.L3, matching the other upgrade suites.

| File | Coverage | Required environment |
|------|----------|----------------------|
| test_running_requests_old_server.py | T07 SDK and REST compatibility with a pinned pre-feature server | MILVUS_RUNNING_REQUEST_OLD_SERVER_URI, MILVUS_RUNNING_REQUEST_OLD_SERVER_VERSION, and the selected legacy SDK executables |
| test_running_requests_mixed_proxy.py | T11 visibility and cancellation with old and new Proxies | MILVUS_RUNNING_REQUEST_MIXED_PROXY_URIS, new URI first |
| test_running_requests_rollout.py | T11 forward upgrade, data checks, mixed versions and Proxy restart | MILVUS_RUNNING_REQUEST_UPGRADE_PLAN |

Run the selected tests from tests/python_client against their dedicated environments.

    pytest --tags L3 -- rolling_upgrade/test_running_requests_old_server.py rolling_upgrade/test_running_requests_mixed_proxy.py rolling_upgrade/test_running_requests_rollout.py

Supply authentication through the standard --token option. Compatibility tests
use MILVUS_RUNNING_REQUEST_OLD_PYTHON, MILVUS_RUNNING_REQUEST_OLD_GO and
MILVUS_RUNNING_REQUEST_OLD_NODE for the selected legacy clients. Their workers
remain under milvus_client alongside the existing compatibility helpers.

The native Go SDK compatibility case stays in
 tests/go_client/testcases/running_request_old_server_test.go with the
running_requests_l3 build constraint used by the Go special suites.
