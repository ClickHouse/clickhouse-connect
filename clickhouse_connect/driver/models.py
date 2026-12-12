import re
from collections.abc import Mapping
from typing import NamedTuple

from clickhouse_connect.datatypes.base import ClickHouseType
from clickhouse_connect.datatypes.registry import _get_from_server_name

_DESCRIBE_OPEN_INDENT = re.compile(r"\(\n +")
_DESCRIBE_COMMA_INDENT = re.compile(r",\n +")


def _compact_describe_type(type_name: str) -> str:
    """Remove indentation from a DESCRIBE type name."""
    type_name = _DESCRIBE_OPEN_INDENT.sub("(", type_name)
    return _DESCRIBE_COMMA_INDENT.sub(", ", type_name)


class ColumnDef(NamedTuple):
    """
    ClickHouse column definition from DESCRIBE TABLE command
    """

    name: str
    type: str
    default_type: str
    default_expression: str
    comment: str
    codec_expression: str
    ttl_expression: str

    @property
    def type_name(self) -> str:
        return _compact_describe_type(self.type).strip()

    @property
    def ch_type(self) -> ClickHouseType:
        return _get_from_server_name(self.type_name)


class SettingDef(NamedTuple):
    """
    ClickHouse setting definition from system.settings table
    """

    name: str
    value: str
    readonly: int


class SettingStatus(NamedTuple):
    """
    Get the setting "status" from a ClickHouse server setting
    """

    is_set: bool
    is_writable: bool


def setting_status(server_settings: Mapping[str, SettingDef], key: str) -> SettingStatus:
    setting = server_settings.get(key)
    if not setting:
        return SettingStatus(False, False)
    return SettingStatus(setting.value != "0", setting.readonly != 1)
