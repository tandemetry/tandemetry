import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

from tandemetry.storage.postgres import MIGRATIONS, next_revision_id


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
