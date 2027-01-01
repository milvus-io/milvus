import time

import pytest
from api.milvus import CollectionClient
from base.testbase import TestBase
from utils.constant import CaseLabel
from utils.utils import gen_collection_name, gen_unique_str


@pytest.mark.tags(CaseLabel.L0, CaseLabel.RBAC)
class TestRoleE2E(TestBase):
    def teardown_method(self):
        # because role num is limited, so we need to delete all roles after test
        rsp = self.role_client.role_list()
        all_roles = rsp["data"]
        # delete all roles except default roles
        for role in all_roles:
            if role.startswith("role") and role in self.role_client.role_names:
                payload = {"roleName": role}
                # revoke privilege from role
                rsp = self.role_client.role_describe(role)
                for d in rsp["data"]:
                    revoke_payload = {
                        "roleName": role,
                        "objectType": d["objectType"],
                        "objectName": d["objectName"],
                        "privilege": d["privilege"],
                    }
                    self.role_client.role_revoke(revoke_payload)
                self.role_client.role_drop(payload)
        super().teardown_method()

    def test_role_e2e(self):

        # list role before create
        rsp = self.role_client.role_list()
        # create role
        role_name = gen_unique_str("role")
        role_description = "rest role description"
        payload = {
            "roleName": role_name,
            "description": role_description,
        }
        rsp = self.role_client.role_create(payload)
        assert rsp["code"] == 0
        # list role after create
        rsp = self.role_client.role_list()
        assert role_name in rsp["data"]
        # describe role
        rsp = self.role_client.role_describe(role_name)
        assert rsp["code"] == 0
        assert rsp.get("description") == role_description
        # grant privilege to role
        payload = {"roleName": role_name, "objectType": "Global", "objectName": "*", "privilege": "CreateCollection"}
        rsp = self.role_client.role_grant(payload)
        assert rsp["code"] == 0
        # describe role after grant
        rsp = self.role_client.role_describe(role_name)
        assert rsp["code"] == 0
        assert rsp.get("description") == role_description
        privileges = []
        for p in rsp["data"]:
            privileges.append(p["privilege"])
        assert "CreateCollection" in privileges
        # revoke privilege from role
        payload = {"roleName": role_name, "objectType": "Global", "objectName": "*", "privilege": "CreateCollection"}
        rsp = self.role_client.role_revoke(payload)
        assert rsp["code"] == 0
        # describe role after revoke
        rsp = self.role_client.role_describe(role_name)
        assert rsp["code"] == 0
        assert rsp.get("description") == role_description
        privileges = []
        for p in rsp["data"]:
            privileges.append(p["privilege"])
        assert "CreateCollection" not in privileges
        # drop role
        payload = {"roleName": role_name}
        rsp = self.role_client.role_drop(payload)
        rsp = self.role_client.role_list()
        assert role_name not in rsp["data"]


@pytest.mark.tags(CaseLabel.L1, CaseLabel.RBAC)
class TestRolePrivilegeV2AndNegative(TestBase):
    @staticmethod
    def _wait_for_condition(fn, predicate, timeout=30, interval=0.5):
        deadline = time.monotonic() + timeout
        last_rsp = None
        while time.monotonic() < deadline:
            last_rsp = fn()
            if predicate(last_rsp):
                return last_rsp
            time.sleep(interval)
        return last_rsp

    def test_role_grant_revoke_v2_collection_privilege_enforced(self):
        """
        target: verify REST v2 grant_privilege_v2 and revoke_privilege_v2 enforce collection access
        method: create user/role without privileges, assert describe denied, grant CollectionReadOnly via v2,
                assert describe succeeds, revoke via v2, assert describe denied again
        expected: denied before grant and after revoke; allowed while granted
        """
        collection_name = gen_collection_name("rest_rbac_v2")
        self.name = collection_name
        rsp = self.collection_client.collection_create({"collectionName": collection_name, "dimension": 128})
        assert rsp["code"] == 0, rsp

        user_name = gen_unique_str("rest_rbac_u")
        role_name = gen_unique_str("rest_rbac_r")
        password = "RbacV2User123!"
        user_created = False
        role_created = False
        role_bound = False
        granted = False
        grant_payload = {
            "roleName": role_name,
            "dbName": "default",
            "collectionName": collection_name,
            "privilege": "CollectionReadOnly",
        }
        try:
            rsp = self.user_client.user_create({"userName": user_name, "password": password})
            assert rsp["code"] == 0, rsp
            user_created = True
            rsp = self.role_client.role_create({"roleName": role_name})
            assert rsp["code"] == 0, rsp
            role_created = True
            rsp = self.user_client.user_grant({"userName": user_name, "roleName": role_name})
            assert rsp["code"] == 0, rsp
            role_bound = True

            user_coll_client = CollectionClient(self.endpoint, f"{user_name}:{password}")

            def _is_denied(r):
                msg = r.get("message", "").lower()
                return r.get("code") == 1401 and ("privilege not permitted" in msg or "permission deny" in msg)

            rsp = self._wait_for_condition(
                lambda: user_coll_client.collection_describe(collection_name),
                _is_denied,
            )
            assert _is_denied(rsp), rsp

            rsp = self.role_client.role_grant_v2(grant_payload)
            assert rsp["code"] == 0, rsp
            granted = True

            rsp = self._wait_for_condition(
                lambda: user_coll_client.collection_describe(collection_name),
                lambda r: r.get("code") == 0,
            )
            assert rsp["code"] == 0, rsp
            assert rsp["data"]["collectionName"] == collection_name, rsp

            rsp = self.role_client.role_revoke_v2(grant_payload)
            assert rsp["code"] == 0, rsp
            granted = False

            rsp = self._wait_for_condition(
                lambda: user_coll_client.collection_describe(collection_name),
                _is_denied,
            )
            assert _is_denied(rsp), rsp
        finally:
            if granted:
                self.role_client.role_revoke_v2(grant_payload)
            if role_bound:
                self.user_client.user_revoke({"userName": user_name, "roleName": role_name})
            if user_created:
                self.user_client.user_drop({"userName": user_name})
            if role_created:
                self.role_client.role_drop({"roleName": role_name})

    def test_role_create_duplicate_rejected(self):
        """
        target: verify creating an already-existing role fails
        method: create role twice with the same name
        expected: first succeeds, second reports the duplicate role
        """
        role_name = gen_unique_str("rest_dup_role")
        created = False
        try:
            rsp = self.role_client.role_create({"roleName": role_name})
            assert rsp["code"] == 0, rsp
            created = True
            rsp = self.role_client.role_create({"roleName": role_name})
            assert rsp["code"] == 1100 and "already exists" in rsp["message"], rsp
        finally:
            if created:
                self.role_client.role_drop({"roleName": role_name})

    @pytest.mark.parametrize("role_name", ["admin", "public"])
    def test_role_drop_builtin_role_rejected(self, role_name):
        """
        target: verify dropping built-in roles admin and public is rejected
        method: call role_drop on admin and public
        expected: default role protection rejects the drop and both roles remain
        """
        rsp = self.role_client.role_drop({"roleName": role_name})
        assert rsp["code"] == 1401 and "default role" in rsp["message"], rsp
        rsp = self.role_client.role_list()
        assert rsp["code"] == 0, rsp
        assert {"admin", "public"}.issubset(rsp["data"]), rsp
