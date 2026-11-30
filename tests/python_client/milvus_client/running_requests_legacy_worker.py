"""Run one DQL call in a separate, pinned PyMilvus interpreter."""

import json
import sys

import numpy as np
from pymilvus import AnnSearchRequest, MilvusClient, MilvusException, RRFRanker, __version__


def main():
    cfg = json.load(sys.stdin)
    client = MilvusClient(uri=cfg["uri"], token=cfg["token"])
    reply = {
        "version": __version__,
        "native_list": hasattr(client, "list_running_requests"),
        "native_cancel": hasattr(client, "cancel_requests"),
    }
    calls = []
    kind = cfg["kind"]
    stub = client._get_connection()._stub
    rpc = getattr(stub, kind)

    def counted_rpc(*args, **kwargs):
        calls.append(1)
        return rpc(*args, **kwargs)

    setattr(stub, kind, counted_rpc)
    try:
        options = {"collection_name": cfg["collection"], "limit": cfg["limit"], "timeout": 90}
        if kind == "Query":
            rows = client.query(**options, filter=cfg["expr"], output_fields=["id", "vector"])
            reply["rows"] = rows[:10]
            reply["count"] = len(rows)
        else:
            vectors = np.fromfile(cfg["vectors"], dtype="<f4").reshape(-1, 128).tolist()
            if kind == "Search":
                result = client.search(
                    **options,
                    data=vectors,
                    anns_field="vector",
                    filter=cfg["expr"],
                    search_params={"metric_type": "L2"},
                )
            else:
                ann = AnnSearchRequest(vectors, "vector", {"metric_type": "L2"}, cfg["limit"], expr=cfg["expr"])
                result = client.hybrid_search(**options, reqs=[ann, ann], ranker=RRFRanker())
            reply["hits"] = [{"id": hit["id"], "distance": hit["distance"]} for hit in result[0]]
            reply["count"] = len(result)
    except MilvusException as error:
        reply.update(code=error.code, message=error.message)
    finally:
        client.close()
    reply["rpc_count"] = len(calls)
    print(json.dumps(reply))


if __name__ == "__main__":
    main()
