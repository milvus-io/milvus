import threading
import time
from time import sleep

import pytest
from chaos import chaos_commons as cc
from chaos import constants
from chaos.chaos_commons import assert_statistic
from chaos.checker import (
    CollectionCreateChecker,
    DeleteChecker,
    EventRecords,
    FlushChecker,
    IndexCreateChecker,
    InsertChecker,
    Op,
    QueryChecker,
    SearchChecker,
)
from common.common_type import CaseLabel
from common.milvus_sys import MilvusSys
from pymilvus import connections
from utils.util_common import parse_duration_seconds
from utils.util_k8s import get_milvus_deploy_tool, get_milvus_instance_name, record_time_when_standby_activated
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
    def connection(self, host, port, user, password, uri, token, milvus_ns):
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
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.uri = actual_uri
        self.token = actual_token
        self.milvus_sys = MilvusSys(alias="default")
        self.chaos_ns = constants.CHAOS_NAMESPACE
        self.milvus_ns = milvus_ns
        self.release_name = get_milvus_instance_name(self.milvus_ns, milvus_sys=self.milvus_sys)
        self.deploy_by = get_milvus_deploy_tool(self.milvus_ns, self.milvus_sys)

    def init_health_checkers(self, collection_name=None):
        c_name = collection_name
        checkers = {
            Op.create: CollectionCreateChecker(collection_name=c_name),
            Op.insert: InsertChecker(collection_name=c_name),
            Op.flush: FlushChecker(collection_name=c_name),
            Op.index: IndexCreateChecker(collection_name=c_name),
            Op.search: SearchChecker(collection_name=c_name),
            Op.query: QueryChecker(collection_name=c_name),
            Op.delete: DeleteChecker(collection_name=c_name),
        }
        self.health_checkers = checkers

    @pytest.mark.tags(CaseLabel.L3)
    def test_operations(self, request_duration, target_component, is_check):
        # start the monitor threads to check the milvus ops
        log.info("*********************Test Start**********************")
        log.info(connections.get_connection_addr("default"))
        request_duration_seconds = parse_duration_seconds(request_duration)
        event_records = EventRecords()
        c_name = None
        event_records.insert("init_health_checkers", "start")
        self.init_health_checkers(collection_name=c_name)
        event_records.insert("init_health_checkers", "finished")
        cc.start_monitor_threads(self.health_checkers)
        log.info("*********************Load Start**********************")
        # start a thread to record the time when standby is activated
        t = threading.Thread(
            target=record_time_when_standby_activated,
            args=(self.milvus_ns, self.release_name, target_component),
            kwargs={"timeout": int(request_duration_seconds) // 2},
            daemon=True,
        )
        t.start()
        log.info("start a thread to reset health_checkers when standby is activated")
        step_seconds = int(request_duration_seconds) // 10
        event_records.insert("init_chaos", "ready", deadline_ts=time.time() + 10 * step_seconds)
        for i in range(10):
            sleep(step_seconds)
            for k, v in self.health_checkers.items():
                v.check_result()
        if is_check:
            assert_statistic(self.health_checkers, succ_rate_threshold=0.99)
            for k, v in self.health_checkers.items():
                log.info(f"{k} rto: {v.get_rto()}")
                rto = v.get_rto()
                pytest.assume(rto < 30, f"{k} rto expect 30s but get {rto}s")  # rto should be less than 30s

        log.info("*********************Chaos Test Completed**********************")
