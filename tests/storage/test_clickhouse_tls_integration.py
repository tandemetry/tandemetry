import asyncio

import pytest
from clickhouse_connect.driver.exceptions import OperationalError

from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import clickhouse_client
from tests.tls_certificates import TlsFiles

pytestmark = pytest.mark.integration


async def current_user(settings: ClickHouseSettings) -> str:
    async with clickhouse_client(settings) as client:
        user: str = (await client.query("SELECT currentUser()")).result_rows[0][0]
        return user


def test_the_client_queries_the_https_port_verified_by_the_ca(
    clickhouse_tls_settings: ClickHouseSettings,
) -> None:
    assert asyncio.run(current_user(clickhouse_tls_settings)) == clickhouse_tls_settings.username


@pytest.mark.parametrize("trusted", ["foreign", "system"])
def test_a_certificate_the_client_does_not_trust_is_refused(
    clickhouse_tls_settings: ClickHouseSettings, tls_files: TlsFiles, trusted: str
) -> None:
    ca_file = tls_files.foreign_ca if trusted == "foreign" else None
    untrusting = clickhouse_tls_settings.model_copy(update={"ca_file": ca_file})
    with pytest.raises(OperationalError, match="CERTIFICATE_VERIFY_FAILED"):
        asyncio.run(current_user(untrusting))
