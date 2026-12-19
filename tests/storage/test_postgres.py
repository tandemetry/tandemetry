import ssl
from pathlib import Path
from typing import Literal

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

from tandemetry.settings import PostgresSettings
from tandemetry.storage.postgres import MIGRATIONS, next_revision_id, postgres_tls
from tests.tls_certificates import issue_tls_files


@pytest.mark.parametrize(
    ("head", "following"), [(None, "0001"), ("0001", "0002"), ("0099", "0100")]
)
def test_revisions_are_numbered_after_the_head(head: str | None, following: str) -> None:
    assert next_revision_id(head) == following


def test_the_revision_chain_has_one_head_and_numbered_ids() -> None:
    config = Config()
    config.set_main_option("script_location", str(MIGRATIONS))
    scripts = ScriptDirectory.from_config(config)
    assert len(scripts.get_heads()) == 1
    revisions = sorted(script.revision for script in scripts.walk_revisions())
    assert revisions == [
        next_revision_id(None if i == 0 else revisions[i - 1]) for i in range(len(revisions))
    ]


@pytest.mark.parametrize("mode", ["prefer", "require"])
def test_unverified_modes_pass_through_to_asyncpg(mode: Literal["prefer", "require"]) -> None:
    assert postgres_tls(PostgresSettings(ssl_mode=mode)) == mode


def test_verify_full_checks_the_certificate_and_host_name(tmp_path: Path) -> None:
    files = issue_tls_files(tmp_path)
    context = postgres_tls(PostgresSettings(ssl_mode="verify-full", ca_file=files.ca))
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode is ssl.CERT_REQUIRED
    assert context.check_hostname
    assert len(context.get_ca_certs()) == 1
