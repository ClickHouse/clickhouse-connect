import os
import time
from datetime import timezone

import pytest

from clickhouse_connect.datatypes.format import clear_all_formats
from clickhouse_connect.driver import tzutil

os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()


@pytest.fixture(autouse=True)
def clean_global_state():
    clear_all_formats()
    tzutil.local_tz = timezone.utc


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    """Count each setup of a pq_tls test, before its fixtures run: a plugin that runs the setup or the test again
    keeps the item, so its properties add up. The test body counts its own runs as pq_tls_run."""
    if item.get_closest_marker("pq_tls"):
        item.user_properties.append(("pq_tls_attempt", item.name))


def pytest_terminal_summary(terminalreporter) -> None:
    """Print the PQ-TLS lines that the TLS tests record, and the outcome of each attempt of the pq_tls tests.

    An attempt whose call fails before its handshake has no PQ-TLS line, but its outcome is printed too. The number
    of attempts is the larger of the setups (pq_tls_attempt) and the runs of the body (pq_tls_run), so a rerun of the
    setup or the call, and a second run of the body in the same call, print a "retried" line for each earlier
    attempt; a rerun report prints a "rerun" line. A setup error with no retry, and a test that skips before its
    handshake (for example outside of Cloud), print no result: the Cloud step then finds no passed result for that
    case. The xdist workers do not show test logs. The Cloud job checks these lines.
    """
    reports = [report for group in terminalreporter.stats.values() for report in group if hasattr(report, "when")]
    pq_tests = {
        report.nodeid
        for report in reports
        if any(name in ("pq_tls", "pq_tls_attempt", "pq_tls_run") for name, _ in getattr(report, "user_properties", ()))
    }
    lines = []
    for report in reports:
        if report.nodeid not in pq_tests:
            continue
        properties = getattr(report, "user_properties", ())
        values = [value for name, value in properties if name == "pq_tls"]
        if report.when == "call":
            if report.outcome == "skipped" and not values:
                continue
            lines.extend(values)
            attempts = max(sum(name == kind for name, _ in properties) for kind in ("pq_tls_attempt", "pq_tls_run"))
            lines.extend([f"PQ-TLS-RESULT {report.head_line} retried"] * (attempts - 1))
            lines.append(f"PQ-TLS-RESULT {report.head_line} {report.outcome}")
        elif report.outcome == "rerun":
            lines.append(f"PQ-TLS-RESULT {report.head_line} {report.outcome}")
    if lines:
        terminalreporter.section("PQ-TLS")
        for line in lines:
            terminalreporter.write_line(line)


@pytest.fixture(
    params=[
        # the server reads a block comment as a token separator, so this is a SELECT and query_limit applies
        ("SELECT/*c*/number FROM numbers(9)", [(0,), (1,)]),
        # the query already has a LIMIT, so the client must not append its own
        ("SELECT number FROM numbers(9)/*c*/LIMIT 1", [(0,)]),
        ("SELECT number FROM numbers(9) LIMIT/*c*/1", [(0,)]),
        # comments of the server lexer hide a LIMIT, so query_limit applies
        ("SELECT number FROM numbers(9) // LIMIT 5", [(0,), (1,)]),
        ("SELECT number FROM numbers(9) # LIMIT 5", [(0,), (1,)]),
        ("SELECT number FROM numbers(9) #! LIMIT 5", [(0,), (1,)]),
        ("SELECT number FROM numbers(9) // LIMIT 0", [(0,), (1,)]),
        ("SELECT number FROM numbers(9) /* a /* b */ LIMIT 0 */", [(0,), (1,)]),
        # quoted text is not a clause, so a real LIMIT after it still counts and a LIMIT inside it does not
        ("SELECT number AS `a--b` FROM numbers(9) LIMIT 1", [(0,)]),
        ("SELECT number, $$--$$ AS tag FROM numbers(9) LIMIT 1", [(0, "--")]),
        ("SELECT number FROM numbers(9) WHERE toString(number) != 'a\\'b-- LIMIT 0' LIMIT 1", [(0,)]),
        ("SELECT number FROM numbers(9) WHERE toString(number) != ' LIMIT 1'", [(0,), (1,)]),
        ("SELECT number AS `LIMIT 0--` FROM numbers(9)", [(0,), (1,)]),
        ("SELECT number FROM numbers(9) LIMIT 1", [(0,)]),
    ]
)
def query_limit_comment_case(request):
    return request.param
