from types import SimpleNamespace

import pytest
from milvus_pytest_redaction import REDACTED_TOKEN, credential_pattern, redact_report


@pytest.mark.parametrize("option", ["uri", "endpoint", "secondary_endpoint"])
def test_redact_malformed_endpoint_and_decoded_password(option):
    endpoint = "https://qa:p%40ss.word@db.example:badport/books"
    config = SimpleNamespace(option=SimpleNamespace(**{option: endpoint}, token="primary-token"))
    message = f"connection failed: {endpoint}, p@ss.word, primary-token"
    report = SimpleNamespace(longrepr=("case.py", 7, message), sections=[("log", message)])

    redact_report(report, credential_pattern(config))

    expected = (
        f"connection failed: https://{REDACTED_TOKEN}@db.example:badport/books, {REDACTED_TOKEN}, {REDACTED_TOKEN}"
    )
    assert report.longrepr == ("case.py", 7, expected)
    assert report.sections == [("log", expected)]


def test_clean_endpoint_preserves_structured_traceback():
    config = SimpleNamespace(
        option=SimpleNamespace(endpoint="https://db.example/books", secondary_token="backup-token")
    )
    traceback = object()
    report = SimpleNamespace(longrepr=traceback, longreprtext="connection failed", sections=[("log", "backup-token")])
    redact_report(report, credential_pattern(config))
    assert report.longrepr is traceback
    assert report.sections == [("log", REDACTED_TOKEN)]
