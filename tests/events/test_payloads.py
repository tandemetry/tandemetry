import pytest
from pydantic import ValidationError

from tandemetry.events.payloads import CheckConclusion, CheckRun, FileChange, LineRange

SHA = "a" * 40


@pytest.mark.parametrize("sha", ["a" * 39, "A" * 40, "g" * 40], ids=["short", "upper", "non-hex"])
def test_malformed_sha_is_rejected(sha: str) -> None:
    with pytest.raises(ValidationError):
        CheckRun(check_run_id=1, name="ci", head_sha=sha, conclusion=CheckConclusion.SUCCESS)


def test_unknown_conclusion_is_rejected() -> None:
    with pytest.raises(ValidationError):
        CheckRun.model_validate(
            {"check_run_id": 1, "name": "ci", "head_sha": SHA, "conclusion": "exploded"}
        )


def test_negative_line_counts_are_rejected() -> None:
    with pytest.raises(ValidationError):
        FileChange(path="a.py", additions=-1, deletions=0)


@pytest.mark.parametrize(("start", "end"), [(4, 4), (4, 9), (4, 3), (1, 0)])
def test_a_line_range_may_be_the_gap_before_its_start(start: int, end: int) -> None:
    assert LineRange(start=start, end=end).end == end


def test_a_line_range_ending_before_its_gap_is_rejected() -> None:
    with pytest.raises(ValidationError, match="start - 1"):
        LineRange(start=4, end=2)


def test_a_file_change_stored_without_ranges_has_unknown_lines() -> None:
    change = FileChange.model_validate_json('{"path": "a.py", "additions": 1, "deletions": 0}')
    assert (change.old_ranges, change.new_ranges) == (None, None)


def test_a_file_change_knows_both_sides_of_its_lines_or_neither() -> None:
    with pytest.raises(ValidationError, match="both be known"):
        FileChange(path="a.py", additions=1, deletions=0, new_ranges=())
