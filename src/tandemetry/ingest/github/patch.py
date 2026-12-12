import re
from dataclasses import dataclass

from tandemetry.events.payloads import LineRange, LineRanges

HUNK_HEADER = re.compile(r"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
NO_NEWLINE_MARKER = "\\"


@dataclass(frozen=True)
class ChangedLines:
    """Runs of removed lines in the old file and of added lines in the new file."""

    old: LineRanges
    new: LineRanges


def changed_lines(patch: str) -> ChangedLines | None:
    """The lines a unified diff edits, or `None` when the diff is malformed."""
    reader = _PatchReader()
    lines = patch.removesuffix("\n").split("\n")
    if all(reader.read(line.removesuffix("\r")) for line in lines):
        return reader.finish()
    return None


def _hunk_start(start: str, count: str | None) -> tuple[int, int]:
    lines = 1 if count is None else int(count)
    return int(start) + (lines == 0), lines


class _PatchReader:
    def __init__(self) -> None:
        self._old: list[LineRange] = []
        self._new: list[LineRange] = []
        self._old_line = self._new_line = 0
        self._old_left = self._new_left = 0
        self._run: tuple[int, int] | None = None
        self._in_hunk = False

    def read(self, line: str) -> bool:
        header = HUNK_HEADER.match(line)
        if header is not None:
            return self._start_hunk(header)
        if not self._in_hunk:
            return False
        if line.startswith(NO_NEWLINE_MARKER):
            return True
        if line.startswith("-"):
            self._open_run()
            self._old_line += 1
            self._old_left -= 1
        elif line.startswith("+"):
            self._open_run()
            self._new_line += 1
            self._new_left -= 1
        else:
            self._close_run()
            self._old_line += 1
            self._new_line += 1
            self._old_left -= 1
            self._new_left -= 1
        return self._old_left >= 0 and self._new_left >= 0

    def finish(self) -> ChangedLines | None:
        if not self._in_hunk or not self._hunk_complete():
            return None
        return ChangedLines(old=tuple(self._old), new=tuple(self._new))

    def _start_hunk(self, header: re.Match[str]) -> bool:
        if not self._hunk_complete():
            return False
        previous_old, previous_new = self._old_line, self._new_line
        self._old_line, self._old_left = _hunk_start(header[1], header[2])
        self._new_line, self._new_left = _hunk_start(header[3], header[4])
        self._in_hunk = True
        return previous_old < self._old_line and previous_new < self._new_line

    def _hunk_complete(self) -> bool:
        self._close_run()
        return self._old_left == 0 and self._new_left == 0

    def _open_run(self) -> None:
        if self._run is None:
            self._run = (self._old_line, self._new_line)

    def _close_run(self) -> None:
        if self._run is not None:
            old_start, new_start = self._run
            self._old.append(LineRange(start=old_start, end=self._old_line - 1))
            self._new.append(LineRange(start=new_start, end=self._new_line - 1))
            self._run = None
