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
