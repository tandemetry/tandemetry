CREATE OR REPLACE VIEW weekly_metrics AS
SELECT g.* REPLACE (if(g.scope = 'all', '', n.name) AS repo)
FROM (
    SELECT
        toStartOfWeek(f.opened_at, 1) AS week,
        if(grouping(f.repo_id) = 0, 'repository', 'all') AS scope,
        if(grouping(f.cohort) = 0, 'cohort', 'agent') AS breakdown,
        f.repo_id AS repo_id,
        '' AS repo,
        f.cohort AS cohort,
        f.agent AS agent,
        count() AS pull_requests,
        count() / sum(count()) OVER (PARTITION BY week, scope, repo_id, breakdown) AS pr_share,
        countIf(f.cohort = 'mixed') AS mixed,
        countIf(f.closed_at IS NOT NULL) AS closed,
        countIf(f.merged_at IS NOT NULL) AS merged,
        merged / nullIf(closed, 0) AS merge_rate,
        countIf(f.merged_at IS NOT NULL AND f.cohort = 'agent') AS merged_autonomously,
        merged_autonomously / nullIf(merged, 0) AS autonomy,
        countIf(f.has_failed_check) AS ci_failed,
        ci_failed / pull_requests AS ci_failure_rate,
        quantileExactInclusive(0.5)(dateDiff('second', f.opened_at, f.first_review_at)) / 3600 AS median_hours_to_first_review,
        quantileExactInclusive(0.5)(dateDiff('second', f.opened_at, f.merged_at)) / 3600 AS median_hours_to_merge
    FROM pull_request_facts AS f
    GROUP BY GROUPING SETS ((week, cohort), (week, agent), (week, repo_id, cohort), (week, repo_id, agent))
) AS g
LEFT JOIN (
    SELECT repo_id, argMax(repo, attributed_at) AS name
    FROM pull_request_attributions
    GROUP BY repo_id
) AS n ON n.repo_id = g.repo_id
WHERE g.breakdown = 'cohort' OR g.agent IS NOT NULL
SETTINGS force_grouping_standard_compatibility = 1, group_by_use_nulls = 0
