CREATE OR REPLACE VIEW pull_request_outcomes AS
WITH
    (SELECT argMax(regex, synced_at) FROM rework_ignored_paths) AS rework_ignored_regex,
    toIntervalDay(14) AS outcome_window,
    'This reverts commit ([0-9a-f]{40})' AS revert_pattern,
    merges AS (
        SELECT
            repo_id,
            toUInt32(JSONExtractUInt(payload, 'pull_request')) AS pull_request,
            min(occurred_at) AS merged_at,
            any(JSONExtractString(payload, 'merge_commit_sha')) AS merge_commit_sha,
            groupUniqArrayArray(
                arrayMap(f -> JSONExtractString(f, 'path'), JSONExtractArrayRaw(payload, 'files'))
            ) AS paths
        FROM events
        WHERE type = 'merge'
        GROUP BY repo_id, pull_request
    ),
    commits AS (
        SELECT DISTINCT
            repo_id,
            toUInt32(JSONExtractUInt(payload, 'pull_request')) AS pull_request,
            JSONExtractString(payload, 'sha') AS sha,
            regexpExtract(JSONExtractString(payload, 'message'), revert_pattern, 1) AS reverted_sha
        FROM events
        WHERE type = 'commit' AND JSONExtractUInt(payload, 'pull_request') > 0
    ),
    pull_request_shas AS (
        SELECT repo_id, merge_commit_sha AS sha, pull_request FROM merges
        UNION DISTINCT
        SELECT repo_id, sha, pull_request FROM commits
    ),
    direct_commits AS (
        SELECT
            repo_id,
            sha,
            min(pushed_at) AS pushed_at,
            any(paths) AS paths,
            any(regexpExtract(message, revert_pattern, 1)) AS reverted_sha
        FROM (
            SELECT
                repo_id,
                occurred_at AS pushed_at,
                (repo_id, JSONExtractString(payload, 'head_sha')) IN (SELECT repo_id, merge_commit_sha FROM merges) AS merge_push,
                arrayJoin(JSONExtractArrayRaw(payload, 'commits')) AS pushed_commit,
                JSONExtractString(pushed_commit, 'sha') AS sha,
                JSONExtractString(pushed_commit, 'message') AS message,
                JSONExtract(pushed_commit, 'paths', 'Array(String)') AS paths
            FROM events
            WHERE type = 'push'
        )
        WHERE (repo_id, sha) NOT IN (SELECT repo_id, sha FROM pull_request_shas)
        GROUP BY repo_id, sha
        HAVING NOT max(merge_push)
    ),
    direct_reverts AS (
        SELECT DISTINCT d.repo_id AS repo_id, d.sha AS sha, s.pull_request AS reverted_pr
        FROM direct_commits AS d
        INNER JOIN pull_request_shas AS s ON s.repo_id = d.repo_id AND s.sha = d.reverted_sha
        WHERE d.reverted_sha != '' AND s.pull_request > 0
    ),
    signalled_reverts AS (
        SELECT c.repo_id AS repo_id, c.pull_request AS revert_pr, s.pull_request AS reverted_pr
        FROM commits AS c
        INNER JOIN pull_request_shas AS s ON s.repo_id = c.repo_id AND s.sha = c.reverted_sha
        WHERE c.reverted_sha != ''
        UNION ALL
        SELECT
            repo_id,
            revert_pr,
            arrayJoin([
                toUInt32OrZero(regexpExtract(head_branch, '^revert-(\\d+)-', 1)),
                if(lower(body_reference[1]) = lower(repo), toUInt32OrZero(body_reference[2]), 0)
            ]) AS reverted_pr
        FROM (
            SELECT
                repo_id,
                repo,
                toUInt32(JSONExtractUInt(payload, 'number')) AS revert_pr,
                JSONExtractString(payload, 'head_branch') AS head_branch,
                extractGroups(JSONExtractString(payload, 'body'), '(?m)^Reverts ([\\w.-]+/[\\w.-]+)#(\\d+)') AS body_reference
            FROM events
            WHERE type = 'pull_request'
        )
    ),
    revert_targets AS (
        SELECT DISTINCT repo_id, revert_pr, reverted_pr
        FROM signalled_reverts
        WHERE reverted_pr > 0 AND revert_pr != reverted_pr
    ),
    revert_times AS (
        SELECT t.repo_id AS repo_id, t.reverted_pr AS pull_request, r.merged_at AS reverted_at
        FROM revert_targets AS t
        INNER JOIN merges AS r ON r.repo_id = t.repo_id AND r.pull_request = t.revert_pr
        UNION ALL
        SELECT d.repo_id AS repo_id, v.reverted_pr AS pull_request, d.pushed_at AS reverted_at
        FROM direct_commits AS d
        INNER JOIN direct_reverts AS v ON v.repo_id = d.repo_id AND v.sha = d.sha
    ),
    reverts AS (
        SELECT t.repo_id AS repo_id, t.pull_request AS pull_request, toNullable(min(t.reverted_at)) AS reverted_at
        FROM revert_times AS t
        INNER JOIN merges AS p ON p.repo_id = t.repo_id AND p.pull_request = t.pull_request
        WHERE t.reverted_at > p.merged_at AND t.reverted_at <= p.merged_at + outcome_window
        GROUP BY t.repo_id, t.pull_request
    ),
    landed_changes AS (
        SELECT
            repo_id,
            pull_request,
            merged_at,
            paths,
            (repo_id, pull_request) IN (SELECT repo_id, revert_pr FROM revert_targets) AS is_revert
        FROM merges
        UNION ALL
        SELECT
            repo_id,
            toUInt32(0) AS pull_request,
            pushed_at AS merged_at,
            paths,
            (repo_id, sha) IN (SELECT repo_id, sha FROM direct_reverts) AS is_revert
        FROM direct_commits
    ),
    changed_paths AS (
        SELECT
            repo_id,
            pull_request,
            merged_at,
            arrayJoin(arrayFilter(p -> rework_ignored_regex = '' OR NOT match(p, rework_ignored_regex), paths)) AS path,
            is_revert
        FROM landed_changes
    ),
    reworks AS (
        SELECT repo_id, pull_request, toNullable(min(next_change_at)) AS reworked_at
        FROM (
            SELECT
                repo_id,
                pull_request,
                merged_at,
                minIf(merged_at, NOT is_revert) OVER (
                    PARTITION BY repo_id, path
                    ORDER BY toUnixTimestamp64Milli(merged_at) DESC
                    RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                ) AS next_change_at
            FROM changed_paths
        )
        WHERE pull_request > 0
          AND next_change_at > toDateTime64(0, 6, 'UTC')
          AND next_change_at <= merged_at + outcome_window
        GROUP BY repo_id, pull_request
    )
SELECT
    f.repo_id AS repo_id,
    f.repo AS repo,
    f.pull_request AS pull_request,
    f.cohort AS cohort,
    f.agent AS agent,
    f.opened_at AS opened_at,
    assumeNotNull(f.merged_at) AS merged_at,
    r.reverted_at AS reverted_at,
    w.reworked_at AS reworked_at,
    toBool(assumeNotNull(f.merged_at) <= now64(6) - outcome_window) AS outcome_ready
FROM pull_request_facts AS f
LEFT JOIN reverts AS r ON r.repo_id = f.repo_id AND r.pull_request = f.pull_request
LEFT JOIN reworks AS w ON w.repo_id = f.repo_id AND w.pull_request = f.pull_request
WHERE f.merged_at IS NOT NULL
