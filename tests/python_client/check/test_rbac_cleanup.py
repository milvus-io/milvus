import pytest
from common.common_type import CheckTasks
from milvus_client import test_milvus_client_rbac as rbac


def test_unexpected_privilege_group_creation_is_cleaned_up(monkeypatch):
    dropped = []

    class Client:
        def create_privilege_group(self, name, **kwargs):
            assert name == "test-role"

        def drop_privilege_group(self, name, **kwargs):
            dropped.append(name)

    case = rbac.TestMilvusClientRbacInvalid()
    case.setup_method(test_unexpected_privilege_group_creation_is_cleaned_up)
    client = Client()
    monkeypatch.setattr(case, "_client", lambda: client)
    with pytest.raises(AssertionError, match="expect get error"):
        case.create_privilege_group(client, "test-role", check_task=CheckTasks.err_res)
    rbac._teardown_rbac(case)
    assert dropped == ["test-role"]
