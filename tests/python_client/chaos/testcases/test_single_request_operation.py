import time
from time import sleep

import pymilvus
import pytest
from chaos import chaos_commons as cc
from chaos import constants
from chaos.chaos_commons import assert_statistic
from chaos.checker import (
    AddFieldChecker,
    AlterCollectionChecker,
    BulkInsertChecker,
    CollectionCreateChecker,
    CollectionDropChecker,
    CollectionRenameChecker,
    DeleteChecker,
    EntityTTLChecker,
    EventRecords,
    FlushChecker,
    FullTextSearchChecker,
    GeoQueryChecker,
    HybridSearchChecker,
    IndexCreateChecker,
    InsertChecker,
    JsonQueryChecker,
    MinHashSearchChecker,
    Op,
    PartialUpdateChecker,
    PhraseMatchChecker,
    QueryChecker,
    ResultAnalyzer,
    SearchChecker,
    SnapshotRestoreChecker,
    StructArrayTextMatchChecker,
    TensorSearchChecker,
    TextMatchChecker,
    UpsertChecker,
)
from chaos.recovery_continuation import RecoveryContinuationChecker
from common.common_type import CaseLabel
from common.milvus_sys import MilvusSys
from delayed_assert import assert_expectations
from pymilvus import connections, utility
from utils.util_common import parse_duration_seconds
from utils.util_k8s import get_milvus_instance_name, wait_pods_ready
from utils.util_log import test_log as log


class TestBase:
    expect_create = constants.SUCC
    expect_insert = constants.SUCC
    expect_flush = constants.SUCC
    expect_index = constants.SUCC
    expect_search = constants.SUCC
    expect_query = constants.SUCC
    host = "127.0.0.1"
    port = 19530
    _chaos_config = None
    health_checkers = {}


class TestOperations(TestBase):
    @pytest.fixture(scope="function", autouse=True)
    def connection(self, host, port, user, password, uri, token, milvus_ns, minio_host, enable_import, minio_bucket):
        # Prioritize uri and token for connection
        if uri:
            actual_uri = uri
        else:
            actual_uri = f"http://{host}:{port}"

        if token:
            actual_token = token
        else:
            actual_token = f"{user}:{password}" if user and password else None

        if actual_token:
            connections.connect("default", uri=actual_uri, token=actual_token)
        else:
            connections.connect("default", uri=actual_uri)

        if connections.has_connection("default") is False:
            raise Exception("no connections")
        log.info(f"connect to milvus successfully, uri: {actual_uri}")
        pymilvus_version = pymilvus.__version__
        server_version = utility.get_server_version()
        log.info(f"server version: {server_version}")
        log.info(f"pymilvus version: {pymilvus_version}")
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.uri = actual_uri
        self.token = actual_token
        self.milvus_sys = MilvusSys(alias="default")
        self.milvus_ns = milvus_ns
        self.release_name = get_milvus_instance_name(self.milvus_ns, milvus_sys=self.milvus_sys)
        self.enable_import = enable_import
        self.minio_endpoint = f"{minio_host}:9000"
        self.bucket_name = minio_bucket
        yield
        checker = self.health_checkers.get(Op.recovery_continuation)
        if checker is not None:
            checker.close()

    def init_health_checkers(self, collection_name=None):
        c_name = collection_name
        checkers = {
            Op.create: CollectionCreateChecker(collection_name=c_name),
            Op.insert: InsertChecker(collection_name=c_name),
            Op.tensor_search: TensorSearchChecker(collection_name=c_name),
            Op.upsert: UpsertChecker(collection_name=c_name),
            Op.partial_update: PartialUpdateChecker(collection_name=c_name),
            Op.flush: FlushChecker(collection_name=c_name),
            Op.index: IndexCreateChecker(collection_name=c_name),
            Op.search: SearchChecker(collection_name=c_name),
            Op.full_text_search: FullTextSearchChecker(collection_name=c_name),
            Op.minhash_search: MinHashSearchChecker(collection_name=c_name),
            Op.hybrid_search: HybridSearchChecker(collection_name=c_name),
            Op.query: QueryChecker(collection_name=c_name),
            Op.text_match: TextMatchChecker(collection_name=c_name),
            Op.phrase_match: PhraseMatchChecker(collection_name=c_name),
            Op.json_query: JsonQueryChecker(collection_name=c_name),
            Op.geo_query: GeoQueryChecker(collection_name=c_name),
            Op.delete: DeleteChecker(collection_name=c_name),
            Op.drop: CollectionDropChecker(collection_name=c_name),
            Op.alter_collection: AlterCollectionChecker(collection_name=c_name),
            Op.add_field: AddFieldChecker(collection_name=c_name),
            Op.rename_collection: CollectionRenameChecker(collection_name=c_name),
            Op.restore_snapshot: SnapshotRestoreChecker(collection_name=c_name),
            Op.entity_ttl: EntityTTLChecker(),
        }
        stm_checker = StructArrayTextMatchChecker()
        if stm_checker.supported:
            checkers[Op.struct_array_text_match] = stm_checker
        if bool(self.enable_import):
            checkers[Op.bulk_insert] = BulkInsertChecker(
                collection_name=c_name, bucket_name=self.bucket_name, minio_endpoint=self.minio_endpoint
            )
        checkers[Op.recovery_continuation] = RecoveryContinuationChecker()
        self.health_checkers = checkers

    @pytest.mark.tags(CaseLabel.L3)
    def test_operations(self, request_duration, is_check):
        # start the monitor threads to check the milvus ops
        log.info("*********************Test Start**********************")
        log.info(connections.get_connection_addr("default"))
        request_duration_seconds = parse_duration_seconds(request_duration)
        event_records = EventRecords()
        c_name = None
        event_records.insert("init_health_checkers", "start")
        self.init_health_checkers(collection_name=c_name)
        recovery_checker = self.health_checkers[Op.recovery_continuation]
        event_records.insert("init_health_checkers", "finished")
        tasks = cc.start_monitor_threads(self.health_checkers)
        try:
            log.info("*********************Load Start**********************")
            # wait request_duration
            step_seconds = int(request_duration_seconds) // 10
            for i in range(10):
                sleep(step_seconds)
                # add an event so that the chaos can start to apply
                if i == 3:
                    remaining_steps = 10 - (i + 1)
                    event_records.insert(
                        "init_chaos", "ready", deadline_ts=time.time() + remaining_steps * step_seconds
                    )
                for checker in self.health_checkers.values():
                    checker.check_result()
            if is_check:
                assert_statistic(self.health_checkers, succ_rate_threshold=0.98)
                assert_expectations()
            # wait all pod ready
            wait_pods_ready(self.milvus_ns, f"app.kubernetes.io/instance={self.release_name}")
            time.sleep(60)
        finally:
            alive = cc.stop_monitor_threads(self.health_checkers, tasks)
        assert not alive, f"Checker threads did not stop: {alive}"
        # Integrity failures are fatal even when availability statistics are disabled.
        recovery_checker.verify()
        ra = ResultAnalyzer()
        ra.get_stage_success_rate()
        ra.show_result_table()
        log.info("*********************Chaos Test Completed**********************")
