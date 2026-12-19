import asyncio

import pytest
from sqlalchemy import text

from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import postgres_engine
from tests.tls_certificates import TlsFiles

pytestmark = pytest.mark.integration

CONNECTION_ENCRYPTED = text("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")


async def encrypted(settings: PostgresSettings) -> bool:
    async with postgres_engine(settings) as engine, engine.connect() as connection:
        return bool(await connection.scalar(CONNECTION_ENCRYPTED))


@pytest.mark.parametrize("mode", ["require", "verify-full"])
def test_the_connection_is_encrypted(
    postgres_server: PostgresSettings, tls_files: TlsFiles, mode: str
) -> None:
    ca_file = tls_files.ca if mode == "verify-full" else None
    settings = postgres_server.model_copy(update={"ssl_mode": mode, "ca_file": ca_file})
    assert asyncio.run(encrypted(settings))


@pytest.mark.parametrize("trusted", ["foreign", "system"])
def test_verify_full_refuses_a_certificate_it_does_not_trust(
    postgres_server: PostgresSettings, tls_files: TlsFiles, trusted: str
) -> None:
    ca_file = tls_files.foreign_ca if trusted == "foreign" else None
    settings = postgres_server.model_copy(update={"ssl_mode": "verify-full", "ca_file": ca_file})
    with pytest.raises(OSError, match="CERTIFICATE_VERIFY_FAILED"):
        asyncio.run(encrypted(settings))
