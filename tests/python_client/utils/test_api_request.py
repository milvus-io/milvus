from base.client_v2_base import TestMilvusClientV2Base as ClientBase
from base.connections_wrapper import ApiConnectionsWrapper


def test_connect_redacts_credentials_in_request_log(caplog):
    class FakeConnection:
        def connect(self, alias, user, password, db_name, token):
            assert (password, token) == ("dummy-password", "dummy-token")

    wrapper = ApiConnectionsWrapper()
    wrapper.connection = FakeConnection()
    wrapper.connect(alias="test_alias", password="dummy-password", token="dummy-token")

    assert any("(api_request)" in message and "test_alias" in message for message in caplog.messages)
    assert "dummy-password" not in caplog.text
    assert "dummy-token" not in caplog.text


def test_update_password_redacts_both_positional_passwords(caplog):
    class FakeClient:
        def update_password(self, user, old_password, new_password, reset_connection, timeout):
            assert (old_password, new_password) == ("dummy-old", "dummy-new")

    ClientBase().update_password(FakeClient(), "user", "dummy-old", "dummy-new")
    assert any("(api_request)" in message and "update_password" in message for message in caplog.messages)
    assert "dummy-old" not in caplog.text
    assert "dummy-new" not in caplog.text
