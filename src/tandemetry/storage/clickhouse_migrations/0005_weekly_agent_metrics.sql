CREATE OR REPLACE VIEW weekly_agent_metrics AS
SELECT *
FROM (
    SELECT
        toStartOfWeek(opened_at, 1) AS week,
        agent,
        count() AS pull_requests,
        count() / sum(count()) OVER (PARTITION BY week) AS pr_share,
        countIf(cohort = 'mixed') AS mixed,
        countIf(closed_at IS NOT NULL) AS closed,
        countIf(merged_at IS NOT NULL) AS merged,
        merged / nullIf(closed, 0) AS merge_rate,
        countIf(merged_at IS NOT NULL AND cohort = 'agent') AS merged_autonomously,
        merged_autonomously / nullIf(merged, 0) AS autonomy,
        countIf(has_failed_check) AS ci_failed,
        ci_failed / pull_requests AS ci_failure_rate,
        quantileExactInclusive(0.5)(dateDiff('second', opened_at, first_review_at)) / 3600 AS median_hours_to_first_review,
        quantileExactInclusive(0.5)(dateDiff('second', opened_at, merged_at)) / 3600 AS median_hours_to_merge
    FROM pull_request_facts
    GROUP BY week, agent
)
WHERE agent IS NOT NULL
