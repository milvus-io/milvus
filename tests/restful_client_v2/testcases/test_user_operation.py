import time

import pytest
from api.milvus import CollectionClient
from base.testbase import TestBase
from pymilvus import MilvusClient
from utils.constant import CaseLabel
from utils.utils import gen_collection_name, gen_unique_str


class TestUserE2E(TestBase):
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

    @pytest.mark.tags(CaseLabel.L0, CaseLabel.RBAC)
    def test_user_e2e(self):
        # list user before create

        rsp = self.user_client.user_list()
        # create user
        user_name = gen_unique_str("user")
        password = "1234578"
        user_description = "rest user description"
        updated_description = "rest updated user description"
        payload = {"userName": user_name, "password": password, "description": user_description}
        rsp = self.user_client.user_create(payload)
        assert rsp["code"] == 0
        try:
            # list user after create
            rsp = self.user_client.user_list()
            assert user_name in rsp["data"]
            # describe user
            rsp = self.user_client.user_describe(user_name)
            assert rsp["code"] == 0
            assert rsp.get("description") == user_description

            # update user password
            new_password = "87654321"
            payload = {
                "userName": user_name,
                "password": password,
                "newPassword": new_password,
                "description": updated_description,
            }
            rsp = self.user_client.user_password_update(payload)
            assert rsp["code"] == 0
            rsp = self.user_client.user_describe(user_name)
            assert rsp["code"] == 0
            assert rsp.get("description") == updated_description
        finally:
            # drop user
            payload = {"userName": user_name}
            self.user_client.user_drop(payload)

        rsp = self.user_client.user_list()
        assert user_name not in rsp["data"]

    @pytest.mark.tags(CaseLabel.L0, CaseLabel.RBAC)
    def test_user_binding_role(self):
        # create user
        user_name = gen_unique_str("user")
        password = "12345678"
        role_name = gen_unique_str("role")
        collection_name = gen_collection_name()
        self.name = collection_name
        user_created = False
        role_bound = False
        user_milvus_client = None
        try:
            payload = {"userName": user_name, "password": password}
            rsp = self.user_client.user_create(payload)
            assert rsp["code"] == 0, rsp
            user_created = True
            # list user after create
            rsp = self.user_client.user_list()
            assert user_name in rsp["data"]
            # create role
            payload = {
                "roleName": role_name,
            }
            rsp = self.role_client.role_create(payload)
            assert rsp["code"] == 0, rsp
            # privilege to role
            payload = {"roleName": role_name, "objectType": "Global", "objectName": "*", "privilege": "All"}
            rsp = self.role_client.role_grant(payload)
            assert rsp["code"] == 0, rsp
            # bind role to user
            payload = {"userName": user_name, "roleName": role_name}
            rsp = self.user_client.user_grant(payload)
            assert rsp["code"] == 0, rsp
            role_bound = True
            # describe user roles
            rsp = self.user_client.user_describe(user_name)
            assert rsp["code"] == 0, rsp
            rsp = self.role_client.role_describe(role_name)
            assert rsp["code"] == 0, rsp

            # test user has privilege with pymilvus MilvusClient
            uri = self.user_client.endpoint
            user_milvus_client = MilvusClient(uri=f"{uri}", token=f"{user_name}:{password}")
            assert isinstance(user_milvus_client.list_collections(), list)
            # wait to make sure user has been updated
            time.sleep(5)

            # create collection with user
            payload = {
                "collectionName": collection_name,
                "schema": {
                    "fields": [
                        {"fieldName": "book_id", "dataType": "Int64", "isPrimary": True, "elementTypeParams": {}},
                        {"fieldName": "word_count", "dataType": "Int64", "elementTypeParams": {}},
                        {
                            "fieldName": "book_describe",
                            "dataType": "VarChar",
                            "elementTypeParams": {"max_length": "256"},
                        },
                        {"fieldName": "book_intro", "dataType": "FloatVector", "elementTypeParams": {"dim": "128"}},
                    ]
                },
            }
            user_collection_client = CollectionClient(self.endpoint, f"{user_name}:{password}")
            rsp = user_collection_client.collection_create(payload)
            assert rsp["code"] == 0, rsp
        finally:
            if user_milvus_client is not None:
                user_milvus_client.close()
            if role_bound:
                self.user_client.user_revoke({"userName": user_name, "roleName": role_name})
            if user_created:
                self.user_client.user_drop({"userName": user_name})


@pytest.mark.tags(CaseLabel.L1, CaseLabel.RBAC)
class TestUserNegative(TestBase):
    def test_create_user_with_short_password(self):
        # list user before create

        rsp = self.user_client.user_list()
        # create user
        user_name = gen_unique_str("user")
        password = "1234"
        payload = {"userName": user_name, "password": password}
        rsp = self.user_client.user_create(payload)
        assert rsp["code"] == 1100

    def test_create_user_twice(self):
        # list user before create

        rsp = self.user_client.user_list()
        # create user
        user_name = gen_unique_str("user")
        password = "12345678"
        payload = {"userName": user_name, "password": password}
        try:
            for i in range(2):
                rsp = self.user_client.user_create(payload)
                if i == 0:
                    assert rsp["code"] == 0
                else:
                    assert rsp["code"] == 1100
                    assert "user already exists" in rsp["message"]
        finally:
            self.user_client.user_drop({"userName": user_name})
