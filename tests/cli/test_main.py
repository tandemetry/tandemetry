import pytest

from tandemetry.cli import commands, main
from tandemetry.settings import Settings


def test_every_subcommand_is_wired() -> None:
    assert set(commands(Settings.model_construct())) == {
        "migrate",
        "publish-sample",
        "consume",
        "attribute",
        "serve",
        "normalize",
        "backfill",
    }


def test_invalid_settings_are_reported_in_one_line_each(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("TANDEMETRY_API__METRICS_TOKEN", "short-secret")
    with pytest.raises(SystemExit) as exit_request:
        main()
    assert exit_request.value.code == 1
    assert capsys.readouterr().err.strip() == (
        "tandemetry: TANDEMETRY_API__METRICS_TOKEN: Value error, needs 32+ characters"
    )
