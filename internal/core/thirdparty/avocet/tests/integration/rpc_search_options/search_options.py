"""Check SDK Search options against a standalone node built with this fixture."""

import argparse
import uuid

from pymilvus import DataType, MilvusClient, MilvusException


def check_search(client):
    name = f"avocet_search_options_{uuid.uuid4().hex}"
    schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vec", DataType.FLOAT_VECTOR, dim=2)
    schema.add_field("number", DataType.INT64)
    client.create_collection(name, schema=schema, consistency_level="Strong")
    try:
        client.insert(
            name,
            [{"id": i, "vec": [float(i % 7), float(i % 11)], "number": i % 13}
             for i in range(4096)],
        )
        client.flush(name, timeout=60)
        indexes = client.prepare_index_params()
        indexes.add_index("vec", index_type="FLAT", metric_type="L2")
        indexes.add_index(
            "number",
            index_type="INVERTED",
            params={"avocet_backend": "rpc-search-options-probe"},
        )
        client.create_index(name, indexes, timeout=60)
        client.load_collection(name, timeout=60)

        def search(params):
            return client.search(
                name,
                data=[[1.0, 1.0]],
                anns_field="vec",
                filter="number == 3",
                search_params={"metric_type": "L2", "params": params},
                limit=10,
                output_fields=["number"],
                timeout=15,
            )

        for params in ({}, {"private.search_probe": "wrong-value"}):
            try:
                search(params)
            except MilvusException as err:
                assert "avocet RPC probe: wrong search option" in err.message, err
            else:
                raise AssertionError(f"search should reject {params!r}")
        (hits,) = search({"private.search_probe": "opaque-rpc-value"})
        assert len(hits) == 10, hits
        assert all(hit["entity"]["number"] == 3 for hit in hits), hits
        print("Search RPC preserved the private string option")
    finally:
        client.drop_collection(name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True, help="Dedicated test node URI")
    client = MilvusClient(uri=parser.parse_args().uri, timeout=60)
    try:
        check_search(client)
    finally:
        client.close()
