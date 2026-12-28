from datetime import timezone
from types import SimpleNamespace

import pytest

from clickhouse_connect.driver._backend.models import ServerInfo
from clickhouse_connect.driver._backend.orchestration import InitializationResult
from clickhouse_connect.driver._backend.tcpcommon import _output_clause, command_context
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient


@pytest.mark.parametrize(
    "sql,clause",
    [
        ("SELECT 13 FORMAT TSV", "FORMAT"),
        ('SELECT 13 FORMAT "JSON"', "FORMAT"),
        ("SELECT 13 FORMAT `JSON`", "FORMAT"),
        ("SELECT 13 SETTINGS max_threads = 1 FORMAT TSV", "FORMAT"),
        ("SELECT 13 WHERE 13 IN (13) FORMAT TSV", "FORMAT"),
        ("SELECT * FORMAT TSV", "FORMAT"),
        ("SELECT * FROM system.tables GROUP BY database, table FORMAT JSONEachRow", "FORMAT"),
        ("SELECT * FROM system.tables ORDER BY database, table FORMAT TSV SETTINGS max_threads = 1", "FORMAT"),
        ("SELECT 13 GROUP BY ALL FORMAT TSV", "FORMAT"),
        ("SELECT {v:UInt8} FORMAT TSV", "FORMAT"),
        ("SELECT 13 WHERE 13 = {v:UInt8} FORMAT TSV SETTINGS max_threads = 1", "FORMAT"),
        ("SELECT 13 INTO OUTFILE {p:String}", None),
        ("SELECT 13 INTO OUTFILE 'user_1.tsv'", "INTO OUTFILE"),
        ("SELECT 13 INTO OUTFILE $$user_1.tsv$$", "INTO OUTFILE"),
        ("SELECT $$ INTO OUTFILE 'user_1.tsv' $$", None),
        ("SELECT 'FORMAT TSV'", None),
        ("SELECT 13 FROM (SELECT 13 FORMAT TSV)", None),
        ("WITH 13 AS format SELECT format value", None),
        ("WITH 13 AS format SELECT DISTINCT format value", None),
        ("SELECT ALL format value FROM t", None),
        ("SELECT 13, format value FROM t", None),
        ("SELECT format FROM t ORDER BY format DESC", None),
        ("SELECT * FROM format t", None),
        ("SELECT * FROM into outfile WHERE n = 13", None),
        ("SELECT format('{}', 13)", None),
        ("ALTER TABLE t ADD COLUMN format String", None),
        ("DROP TABLE IF EXISTS format SYNC", None),
        ("FORMAT TSV", None),
    ],
)
def test_output_clause(sql, clause):
    assert _output_clause(sql) == clause


@pytest.mark.parametrize(
    "version, has_collection",
    [
        ("26.12.1.100", False),
        ("27.1.1.2264", True),
    ],
)
@pytest.mark.parametrize("client_cls", [TcpClient, TcpAsyncClient])
def test_command_context_geometry_collection_version_cutoff(client_cls, version, has_collection):
    assert command_context({})._has_geometry_collection is False
    assert command_context({}, geometry_collection=has_collection)._has_geometry_collection is has_collection

    client = client_cls.__new__(client_cls)
    client._backend = SimpleNamespace(_builtin_settings=frozenset(), _geometry_collection=False)
    client._response_method = None
    client._explicit_response_method = False
    init_result = InitializationResult(
        server_info=ServerInfo(version, timezone.utc, {}),
        client_setting_writes=(),
        protocol_version=0,
        timezone_dst_safe=True,
        apply_server_timezone=False,
        builtin_settings=frozenset(),
    )
    client._apply_init_result(init_result)
    assert client._backend._geometry_collection is has_collection
    assert command_context({}, geometry_collection=client._backend._geometry_collection)._has_geometry_collection is has_collection
