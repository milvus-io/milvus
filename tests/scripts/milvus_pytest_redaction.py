"""Remove configured Milvus credentials from pytest reports before export."""

import re
from urllib.parse import unquote

REDACTED_TOKEN = "[REDACTED MILVUS TOKEN]"


def credential_pattern(config):
    options = getattr(config, "option", None)
    secrets = {getattr(options, name, "") for name in ("token", "secondary_token")}
    for name in ("uri", "endpoint", "secondary_endpoint"):
        endpoint = getattr(options, name, "") or ""
        # A malformed port or IPv6 host can be the cause of the traceback.
        # Read only the authority so redaction works even when URL parsing fails.
        authority = re.split(r"[/#?]", endpoint.partition("//")[2], maxsplit=1)[0]
        userinfo = authority.rpartition("@")[0]
        if userinfo:
            password = userinfo.partition(":")[2]
            secrets.update((userinfo, unquote(userinfo), password, unquote(password)))

    values = sorted(filter(None, secrets), key=len, reverse=True)
    return re.compile("|".join(map(re.escape, values))) if values else None


def redact_report(report, pattern):
    if pattern is None:
        return

    if isinstance(report.longrepr, tuple):
        report.longrepr = tuple(
            pattern.sub(REDACTED_TOKEN, part) if isinstance(part, str) else part for part in report.longrepr
        )
    elif report.longrepr is not None:
        rendered = report.longreprtext
        if pattern.search(rendered):
            report.longrepr = pattern.sub(REDACTED_TOKEN, rendered)

    report.sections = [(name, pattern.sub(REDACTED_TOKEN, text)) for name, text in report.sections]
    if isinstance(getattr(report, "wasxfail", None), str):
        report.wasxfail = pattern.sub(REDACTED_TOKEN, report.wasxfail)
