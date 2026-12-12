from itertools import count

from tandemetry.events.payloads import Commit, PullRequest, PullRequestAction

HUMAN_LOGIN = "octocat"
HUMAN_EMAIL = "dev@example.com"
CLAUDE_TRAILER = "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
_shas = count(1_000_000)


def pull_request(
    number: int = 7,
    action: PullRequestAction = PullRequestAction.OPENED,
    *,
    author: str = HUMAN_LOGIN,
    body: str = "Fixes a bug.",
    head_branch: str = "fix/login",
    labels: tuple[str, ...] = (),
) -> PullRequest:
    return PullRequest(
        number=number,
        action=action,
        author=author,
        body=body,
        head_branch=head_branch,
        labels=labels,
    )


def commit(
    sha: int | None = None,
    pull_request: int | None = 7,
    message: str = "Fix the bug",
    *,
    author_login: str | None = HUMAN_LOGIN,
    author_email: str = HUMAN_EMAIL,
) -> Commit:
    return Commit(
        sha=f"{next(_shas) if sha is None else sha:040x}",
        pull_request=pull_request,
        author_login=author_login,
        author_email=author_email,
        message=message,
    )


PULL_REQUEST = pull_request()
