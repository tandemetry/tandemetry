CREATE OR REPLACE VIEW pull_request_facts AS
WITH
    failed_shas AS (
        SELECT DISTINCT repo_id, JSONExtractString(payload, 'head_sha') AS sha
        FROM events
        WHERE type = 'check_run'
          AND JSONExtractString(payload, 'conclusion') IN ('failure', 'timed_out')
    ),
    activity AS (
        SELECT
            repo_id,
            toUInt32(JSONExtractUInt(payload, if(type = 'pull_request', 'number', 'pull_request'))) AS pull_request,
            type,
            JSONExtractString(payload, 'action') AS action,
            JSONExtractString(payload, 'author') AS author,
            JSONExtractString(payload, 'reviewer') AS reviewer,
            occurred_at,
            type = 'commit'
                AND (repo_id, JSONExtractString(payload, 'sha')) IN (SELECT repo_id, sha FROM failed_shas) AS failed_commit
        FROM events
        WHERE type IN ('pull_request', 'merge', 'review', 'commit')
    ),
    pull_requests AS (
        SELECT
            repo_id,
            pull_request,
            countIf(type = 'pull_request' AND action = 'opened') > 0 AS was_opened,
            minIf(occurred_at, type = 'pull_request' AND action = 'opened') AS opened_at,
            maxIf(occurred_at, type = 'pull_request' AND action = 'closed') AS last_closed_at,
            maxIf(occurred_at, type = 'pull_request' AND action = 'reopened') AS last_reopened_at,
            countIf(type = 'merge') > 0 AS was_merged,
            minIf(occurred_at, type = 'merge') AS first_merged_at,
            anyIf(author, type = 'pull_request' AND action = 'opened') AS author,
            groupArrayIf((occurred_at, reviewer), type = 'review') AS reviews,
            max(failed_commit) AS has_failed_check
        FROM activity
        WHERE pull_request > 0
        GROUP BY repo_id, pull_request
    )
SELECT
    p.repo_id AS repo_id,
    a.repo AS repo,
    p.pull_request AS pull_request,
    a.label AS cohort,
    a.agent AS agent,
    p.opened_at AS opened_at,
    if(p.was_merged, toNullable(p.first_merged_at), NULL) AS merged_at,
    multiIf(p.last_closed_at > p.last_reopened_at, toNullable(p.last_closed_at), merged_at) AS closed_at,
    nullIf(
        arrayMin(r -> r.1, arrayFilter(r -> r.2 != p.author, p.reviews)),
        toDateTime64(0, 6, 'UTC')
    ) AS first_review_at,
    toBool(p.has_failed_check) AS has_failed_check
FROM pull_requests AS p
INNER JOIN (
    SELECT repo_id, pull_request, repo, label, agent
    FROM pull_request_attributions FINAL
) AS a ON a.repo_id = p.repo_id AND a.pull_request = p.pull_request
WHERE p.was_opened
