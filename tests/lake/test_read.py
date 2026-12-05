import pytest

from lite_indexer.lake.read import lake_sql


def test_sql_lists_every_date_and_is_chain_first():
    sql = lake_sql("ethereum", "token_transfers", ["2026-12-04", "2026-12-05"])
    assert "rmi-chain-data/biglake/ethereum/token_transfers/date=2026-12-04" in sql
    assert "date=2026-12-05" in sql
    assert sql.startswith("SELECT *")
    assert "read_parquet(" in sql


def test_columns_are_honoured():
    sql = lake_sql("base", "traces", ["2026-12-04"], columns="from_address, to_address")
    assert sql.startswith("SELECT from_address, to_address")


def test_empty_window_is_an_error():
    with pytest.raises(ValueError):
        lake_sql("ethereum", "token_transfers", [])
