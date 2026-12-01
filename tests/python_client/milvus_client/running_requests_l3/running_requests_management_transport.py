"""Wire adapters used by the running request L3 scenarios."""

import json
import subprocess
from os import environ

import pytest
import requests


def management_call(transport, uri, token, action, *, collection="", user="", ids=(), reason="", db=""):
    if transport == "go":
        worker = environ.get("MILVUS_RUNNING_REQUEST_GO_MANAGEMENT")
        if not worker:
            pytest.fail("Build the Go management worker and set MILVUS_RUNNING_REQUEST_GO_MANAGEMENT")
        payload = dict(
            URI=uri, Token=token, Action=action, Collection=collection, User=user, IDs=ids, Reason=reason, DB=db
        )
        child = subprocess.run([worker], input=json.dumps(payload), capture_output=True, text=True, timeout=15)
        assert child.returncode == 0, "Go management worker failed"
        reply = json.loads(child.stdout)
        if "Result" not in reply:
            return reply
        data = reply["Result"]
        rows_key = "Requests" if action == "list" else "Canceled"
        rows = [
            dict(
                id=row["ID"],
                trace=row["TraceID"],
                proxy=row["ProxyID"],
                tasks=row["TaskIDs"] or [],
                kind=row["Type"],
                user=row["User"],
                db=row["DBName"],
                state=row["State"],
                collection=row["CollectionName"],
                cancellable=row["Cancellable"],
                expr=row["Expr"],
                address=row["ClientAddr"],
            )
            for row in data[rows_key] or []
        ]
        nodes = data["NodeResults"]
        assert nodes and all(node["Err"] is None and not node["Unimplemented"] for node in nodes)
        return dict(
            code=0,
            rows=rows,
            nodes={node["NodeID"] for node in nodes},
            not_found=data.get("NotFound") or [],
            undetermined=data.get("Undetermined") or [],
        )

    payload = {"collectionName": collection} if action == "list" else {"requestIds": list(ids), "reason": reason}
    if db and action == "list":
        payload["dbName"] = db
    if user:
        payload["user"] = user
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    response = requests.post(
        f"{uri.rstrip('/')}/v2/vectordb/requests/running/{action}", json=payload, headers=headers, timeout=10
    )
    if response.status_code == 401:
        return {"code": 401}
    response.raise_for_status()
    reply = response.json()
    if reply["code"]:
        return {"code": reply["code"], "message": reply.get("message", "")}
    data = reply["data"]
    key = "requests" if action == "list" else "canceled"
    assert isinstance(data[key], list), data
    for row in data[key]:
        assert {
            "requestId",
            "proxyId",
            "type",
            "dbName",
            "collectionName",
            "user",
            "clientAddr",
            "nq",
            "topk",
            "expr",
            "startTimeMs",
            "queuedMs",
            "elapsedMs",
            "state",
            "taskIds",
            "traceId",
            "cancellable",
        } <= row.keys(), row
        assert isinstance(row["requestId"], str) and row["requestId"], row
        assert isinstance(row["taskIds"], list), row
    rows = [
        dict(
            id=row["requestId"],
            trace=row.get("traceId"),
            proxy=row["proxyId"],
            tasks=[int(task) for task in row.get("taskIds") or []],
            kind=row["type"],
            user=row.get("user"),
            db=row.get("dbName"),
            state=row.get("state"),
            collection=row["collectionName"],
            cancellable=row["cancellable"],
            expr=row.get("expr"),
            address=row.get("clientAddr"),
        )
        for row in data[key] or []
    ]
    nodes = data["nodeResults"]
    assert nodes and all(
        {"nodeId", "code", "message", "unimplemented"} <= node.keys()
        and node["code"] == 0
        and node["message"] == ""
        and not node["unimplemented"]
        for node in nodes
    )
    assert len({node["nodeId"] for node in nodes}) == len(nodes)
    return dict(
        code=0,
        rows=rows,
        nodes={node["nodeId"] for node in nodes},
        not_found=data.get("notFound") or [],
        undetermined=data.get("undetermined") or [],
    )
