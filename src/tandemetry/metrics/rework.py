import re
from pathlib import Path
from typing import Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

DEFAULT_IGNORED_PATHS = Path(__file__).with_name("rework_ignored_paths.yaml")
UNSUPPORTED_GLOB = re.compile(r"^!|[\[\]\\]")
GLOB_TOKENS = re.compile(r"\*\*/|/\*\*$|\*\*|\*|\?|[^*?]")
GLOB_TRANSLATIONS = {"**/": "(?:.*/)?", "/**": "/.*", "**": "[^/]*", "*": "[^/]*", "?": "[^/]"}
ONLY_WILDCARDS = re.compile(r"^[*?/]*$")
ANY_DIRECTORY = "(?:.*/)?"
REGEX_METACHARACTERS = re.compile(r"([.^$|()+{}])")


class ReworkIgnoreError(Exception):
    """Raised when a rework ignore list cannot be read or is invalid."""


def glob_regex(pattern: str) -> str:
    """RE2 pattern for a gitignore-style glob; without a `/` it matches at any depth."""
    name = pattern.removesuffix("/")
    rooted = "/" in name
    glob = name.removeprefix("/") + ("/**" if pattern.endswith("/") else "")
    body = "".join(
        GLOB_TRANSLATIONS.get(token) or REGEX_METACHARACTERS.sub(r"\\\1", token)
        for token in GLOB_TOKENS.findall(glob)
    )
    return body if rooted else ANY_DIRECTORY + body


class ReworkIgnoreList(BaseModel):
    """Paths whose changes never count as rework."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    paths: tuple[str, ...] = Field(min_length=1)

    @field_validator("paths")
    @classmethod
    def _supported_globs(cls, paths: tuple[str, ...]) -> tuple[str, ...]:
        for path in paths:
            if path != path.strip() or ONLY_WILDCARDS.match(path) or UNSUPPORTED_GLOB.search(path):
                raise ValueError(f"unsupported pattern {path!r}: use names with *, ?, ** and /")
        return paths

    @property
    def regex(self) -> str:
        """One anchored RE2 pattern matching any of the paths."""
        return f"^(?:{'|'.join(glob_regex(path) for path in self.paths)})$"

    def extended(self, other: Self) -> Self:
        """This list followed by the paths of `other` it does not have yet."""
        return self.model_copy(update={"paths": tuple(dict.fromkeys(self.paths + other.paths))})


class ReworkIgnoreLoader:
    """Loads and validates a rework ignore list from a YAML file."""

    def __init__(self, path: Path = DEFAULT_IGNORED_PATHS) -> None:
        self._path = path

    def load(self) -> ReworkIgnoreList:
        try:
            raw = yaml.safe_load(self._path.read_text(encoding="utf-8"))
            return ReworkIgnoreList.model_validate(raw)
        except (OSError, yaml.YAMLError, ValidationError) as error:
            raise ReworkIgnoreError(f"invalid rework ignore list {self._path}: {error}") from error


def configured_rework_ignores(custom: Path | None) -> ReworkIgnoreList:
    """The built-in rework ignore list, extended by the deployment's list when given."""
    built_in = ReworkIgnoreLoader().load()
    return built_in if custom is None else built_in.extended(ReworkIgnoreLoader(custom).load())
