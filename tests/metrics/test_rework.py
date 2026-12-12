import re
from pathlib import Path

import pytest
from pydantic import ValidationError

from tandemetry.metrics.rework import (
    ReworkIgnoreError,
    ReworkIgnoreList,
    ReworkIgnoreLoader,
    configured_rework_ignores,
)

ISSUE_PATHS = {
    "uv.lock",
    "package-lock.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "poetry.lock",
    "Cargo.lock",
    "go.sum",
    "CHANGELOG.md",
}


def ignored(pattern: str, path: str) -> bool:
    return re.fullmatch(ReworkIgnoreList(paths=(pattern,)).regex, path) is not None


@pytest.mark.parametrize(
    ("pattern", "path", "expected"),
    [
        ("uv.lock", "uv.lock", True),
        ("uv.lock", "web/app/uv.lock", True),
        ("uv.lock", "uv.lock.bak", False),
        ("uv.lock", "xuv.lock", False),
        ("uv.lock", "uvxlock", False),
        ("*.pb.go", "api/v1/x.pb.go", True),
        ("*.pb.go", "api/v1/x.go", False),
        ("gen/**", "gen/a/b.py", True),
        ("gen/**", "src/gen/a.py", False),
        ("/root.txt", "root.txt", True),
        ("/root.txt", "a/root.txt", False),
        ("docs/*.md", "docs/a.md", True),
        ("docs/*.md", "docs/a/b.md", False),
        ("**/fixtures/*.json", "tests/fixtures/a.json", True),
        ("**/fixtures/*.json", "fixtures/a.json", True),
        ("file?.txt", "file1.txt", True),
        ("file?.txt", "file/.txt", False),
        ("a+b(c)$.txt", "a+b(c)$.txt", True),
        ("vendor/", "vendor/a.go", True),
        ("vendor/", "x/vendor/a/b.go", True),
        ("vendor/", "vendor", False),
        ("web/dist/", "web/dist/a.js", True),
        ("web/dist/", "x/web/dist/a.js", False),
        ("a/**/b.txt", "a/b.txt", True),
        ("a/**/b.txt", "a/x/y/b.txt", True),
        ("a**b.txt", "axyb.txt", True),
        ("a**b.txt", "ax/yb.txt", False),
    ],
)
def test_globs_match_like_gitignore(pattern: str, path: str, expected: bool) -> None:
    assert ignored(pattern, path) is expected


def test_any_listed_pattern_matches() -> None:
    regex = ReworkIgnoreList(paths=("uv.lock", "gen/**")).regex
    assert re.fullmatch(regex, "gen/x.py")
    assert re.fullmatch(regex, "a/uv.lock")
    assert not re.fullmatch(regex, "src/x.py")


@pytest.mark.parametrize(
    "pattern", ["", "/", "*", "**", "**/*", "[ab].lock", "!keep.lock", "a\\b", " a.lock", "a.lock "]
)
def test_unsupported_patterns_are_rejected(pattern: str) -> None:
    with pytest.raises(ValidationError):
        ReworkIgnoreList(paths=(pattern,))


def test_extended_keeps_order_without_duplicates() -> None:
    built_in = ReworkIgnoreList(paths=("uv.lock", "go.sum"))
    custom = ReworkIgnoreList(paths=("go.sum", "gen/**"))
    assert built_in.extended(custom).paths == ("uv.lock", "go.sum", "gen/**")


@pytest.mark.parametrize(
    "path",
    [
        *sorted(ISSUE_PATHS),
        "web/yarn.lock",
        "README.md",
        "docs/roadmap.md",
        "packages/ui/docs/a.png",
    ],
)
def test_packaged_list_ignores_lock_files_changelogs_and_docs(path: str) -> None:
    assert re.fullmatch(ReworkIgnoreLoader().load().regex, path)


@pytest.mark.parametrize("path", ["src/app.py", "web/docs.ts", "markdown.py", "docs.py"])
def test_packaged_list_keeps_code(path: str) -> None:
    assert not re.fullmatch(ReworkIgnoreLoader().load().regex, path)


def test_invalid_file_raises_rework_ignore_error(tmp_path: Path) -> None:
    path = tmp_path / "ignored.yaml"
    path.write_text("paths: []", encoding="utf-8")
    with pytest.raises(ReworkIgnoreError, match="invalid rework ignore list"):
        ReworkIgnoreLoader(path).load()


def test_only_the_built_in_list_is_configured_by_default() -> None:
    assert configured_rework_ignores(None) == ReworkIgnoreLoader().load()


def test_custom_rework_ignores_extend_the_built_in_list(tmp_path: Path) -> None:
    custom = tmp_path / "ignored.yaml"
    custom.write_text("paths: [uv.lock, 'gen/**']", encoding="utf-8")
    ignores = configured_rework_ignores(custom)
    assert ignores.paths.count("uv.lock") == 1
    assert ignores.paths[-1] == "gen/**"


def test_custom_rework_ignores_may_replace_the_built_in_list(tmp_path: Path) -> None:
    custom = tmp_path / "ignored.yaml"
    custom.write_text("paths: ['gen/**']", encoding="utf-8")
    assert configured_rework_ignores(custom, replace_built_in=True).paths == ("gen/**",)
