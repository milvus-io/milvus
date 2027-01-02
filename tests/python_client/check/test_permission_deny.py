import pytest
from check.func_check import Error, ResponseChecker
from common.common_type import CheckTasks
from pymilvus.exceptions import DescribeCollectionException, MilvusException

VISIBILITY_DENIED = "not allowed to access collection: privilege not permitted"


def check_denied(operation, error):
    return ResponseChecker(Error(error), operation, CheckTasks.check_permission_deny, None, False).run()


def test_insert_requires_insert_permission_denial():
    check_denied("insert", MilvusException(code=7, message="PrivilegeInsert: permission deny to user"))


def test_direct_permission_denied():
    check_denied("drop_role", MilvusException(code=7, message="PrivilegeDropOwnership: permission deny"))


@pytest.mark.parametrize(
    "operation,error",
    [
        ("drop_role", MilvusException(code=1401, message="the role[admin] is a default role, which can't be dropped")),
        ("drop_role", DescribeCollectionException(code=1401, message=VISIBILITY_DENIED)),
        ("insert", DescribeCollectionException(code=1401, message=VISIBILITY_DENIED)),
        ("insert", MilvusException(code=7, message="PrivilegeDescribeCollection: permission deny")),
        ("insert", MilvusException(code=1401, message=VISIBILITY_DENIED)),
        ("insert", DescribeCollectionException(code=1800, message=VISIBILITY_DENIED)),
        ("insert", DescribeCollectionException(code=1401, message="privilege not permitted")),
    ],
)
def test_unrelated_errors_do_not_prove_permission_denial(operation, error):
    with pytest.raises(AssertionError):
        check_denied(operation, error)


def test_success_does_not_prove_permission_denial():
    with pytest.raises(AssertionError):
        ResponseChecker(None, "insert", CheckTasks.check_permission_deny, None, True).run()
