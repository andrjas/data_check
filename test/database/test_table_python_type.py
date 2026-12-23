from unittest.mock import Mock

from sqlalchemy import DateTime, Numeric, String
from sqlalchemy.types import TypeEngine

from data_check.sql.table import Table


def test_column_info_handles_types_without_python_type():
    sql = Mock()
    sql.inspector.get_columns.return_value = [
        {"name": "unknown", "type": TypeEngine()},
        {"name": "created", "type": DateTime()},
        {"name": "label", "type": String()},
        {"name": "amount", "type": Numeric(30)},
    ]

    info = Table(sql, "example").column_info

    assert info.date_column_names == ["created"]
    assert info.string_column_names == ["label"]
    assert info.decimal_column_names == ["amount"]
    assert set(info.dtypes) == {"created", "label"}
