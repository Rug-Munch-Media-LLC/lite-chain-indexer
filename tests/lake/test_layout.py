import pytest

from lite_indexer.lake.layout import partition_uri


def test_uri_is_chain_first_and_lifecycle_covered():
    assert partition_uri("ethereum", "token_transfers", "2026-12-04") == (
        "rugmunch-b2:rmi-chain-data/biglake/ethereum/token_transfers/date=2026-12-04/data.parquet"
    )


@pytest.mark.parametrize(
    "chain,table,day",
    [
        ("Ethereum", "t", "2026-12-04"),
        ("ethereum", "Token", "2026-12-04"),
        ("ethereum", "t", "2026-13-01"),
        ("ethereum", "t", "20261204"),
        ("", "t", "2026-12-04"),
    ],
)
def test_rejects_malformed_parts(chain, table, day):
    with pytest.raises(ValueError):
        partition_uri(chain, table, day)
