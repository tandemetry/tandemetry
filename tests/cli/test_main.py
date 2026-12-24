import pytest

from tandemetry.cli import commands, main
from tandemetry.cli.base import MetricsExposingCommand
from tandemetry.settings import Settings


def test_every_subcommand_is_wired() -> None:
    assert set(commands(Settings.model_construct())) == {
        "migrate",
        "api-keys",
        "publish-sample",
        "consume",
        "attribute",
        "serve",
        "normalize",
        "backfill",
        "replay-dead-letters",
        "report",
    }


def test_invalid_settings_are_reported_in_one_line_each(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("TANDEMETRY_API__TRUSTED_PROXIES", "*")
    with pytest.raises(SystemExit) as exit_request:
        main()
    assert exit_request.value.code == 1
    assert capsys.readouterr().err.strip() == (
        "tandemetry: TANDEMETRY_API__TRUSTED_PROXIES: "
        "Value error, name the proxies: with * any client could choose its address"
    )


def test_only_long_running_commands_serve_metrics() -> None:
    wired = commands(Settings.model_construct())
    exposing = {
        name for name, command in wired.items() if isinstance(command, MetricsExposingCommand)
    }
    assert exposing == {"serve", "normalize", "consume", "attribute"}
