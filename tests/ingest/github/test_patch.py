import pytest

from tandemetry.events.payloads import LineRange
from tandemetry.ingest.github.patch import ChangedLines, changed_lines


def lines(*ranges: tuple[int, int]) -> tuple[LineRange, ...]:
    return tuple(LineRange(start=start, end=end) for start, end in ranges)


@pytest.mark.parametrize(
    ("patch", "old", "new"),
    [
        pytest.param("@@ -3,2 +3,3 @@\n a\n+b\n c", lines((4, 3)), lines((4, 4)), id="addition"),
        pytest.param("@@ -3,3 +3,2 @@\n a\n-b\n c", lines((4, 4)), lines((4, 3)), id="deletion"),
        pytest.param(
            "@@ -10,4 +10,5 @@ def main():\n a\n-b\n+B\n+C\n d\n e",
            lines((11, 11)),
            lines((11, 12)),
            id="modification",
        ),
        pytest.param(
            "@@ -1,5 +1,5 @@\n-a\n+A\n b\n c\n d\n-e\n+E",
            lines((1, 1), (5, 5)),
            lines((1, 1), (5, 5)),
            id="two runs in one hunk",
        ),
        pytest.param(
            "@@ -2,2 +2,2 @@\n-a\n+A\n b\n@@ -40,2 +40,3 @@ class C:\n x\n+y\n z",
            lines((2, 2), (41, 40)),
            lines((2, 2), (41, 41)),
            id="two hunks",
        ),
        pytest.param("@@ -0,0 +1,2 @@\n+a\n+b", lines((1, 0)), lines((1, 2)), id="new file"),
        pytest.param("@@ -1,2 +0,0 @@\n-a\n-b", lines((1, 2)), lines((1, 0)), id="deleted file"),
        pytest.param("@@ -5,0 +6,1 @@\n+a", lines((6, 5)), lines((6, 6)), id="insert after 5"),
        pytest.param("@@ -1 +1 @@\n-a\n+b", lines((1, 1)), lines((1, 1)), id="counts omitted"),
        pytest.param(
            "@@ -1,1 +1,1 @@\n-a\n\\ No newline at end of file\n+a\n\\ No newline at end of file",
            lines((1, 1)),
            lines((1, 1)),
            id="no newline marker",
        ),
        pytest.param("@@ -1,2 +1,2 @@\n a\n b", lines(), lines(), id="context only"),
        pytest.param(
            "@@ -1,3 +1,3 @@\n a\x0cb\n-c\u2028d\n+C\re\n f",
            lines((2, 2)),
            lines((2, 2)),
            id="form feed, line separator and lone CR inside lines",
        ),
        pytest.param(
            "@@ -1,2 +1,2 @@\r\n a\r\n--- b\r\n+++ b\r\n",
            lines((2, 2)),
            lines((2, 2)),
            id="CRLF and content starting like file headers",
        ),
    ],
)
def test_changed_lines_are_the_runs_of_removed_and_added_lines(
    patch: str, old: tuple[LineRange, ...], new: tuple[LineRange, ...]
) -> None:
    assert changed_lines(patch) == ChangedLines(old=old, new=new)


@pytest.mark.parametrize(
    "patch",
    [
        pytest.param("", id="empty"),
        pytest.param("+a", id="no header"),
        pytest.param("@@ -1,2 +1,2 @@\n-a", id="hunk shorter than its header"),
        pytest.param("@@ -1,1 +1,1 @@\n-a\n-b\n+a", id="hunk longer than its header"),
        pytest.param("@@ -132,7 +132,7 @@ module Test @@ -1000,7 +1000,7 @@", id="two headers"),
        pytest.param("@@ -0,2 +1,2 @@\n a\n b", id="line zero"),
        pytest.param("@@ -5,1 +5,1 @@\n a\n@@ -1,1 +1,1 @@\n b", id="hunks going backwards"),
    ],
)
def test_a_malformed_patch_has_no_changed_lines(patch: str) -> None:
    assert changed_lines(patch) is None
