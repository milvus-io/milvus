#!/bin/bash

status=0

pods=("standalone" "datacoord" "proxy" "pulsar" "querynode" "rootcoord" "etcd")
for pod in "${pods[@]}"; do
    echo "run pod kill chaos test for pod $pod "
    if ! bash chaos_test.sh "$pod" pod_kill chaos-test; then
        status=1
    fi
done

worker_pods=("datanode" "indexnode" "proxy" "querynode")
for pod in "${worker_pods[@]}"; do
    echo "run pod kill chaos test for pod $pod with 2 replicas"
    if ! bash chaos_test.sh "$pod" pod_kill chaos-test 2; then
        status=1
    fi

    echo "run pod failure chaos test for pod $pod with 2 replicas"
    if ! bash chaos_test.sh "$pod" pod_failure chaos-test 2; then
        status=1
    fi
done

exit "${status}"
