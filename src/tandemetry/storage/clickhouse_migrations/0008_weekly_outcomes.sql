CREATE OR REPLACE VIEW weekly_outcomes AS
SELECT g.* REPLACE (if(g.scope = 'all', '', n.name) AS repo)
FROM (
    SELECT
        toStartOfWeek(o.opened_at, 1) AS week,
        if(grouping(o.repo_id) = 0, 'repository', 'all') AS scope,
        if(grouping(o.cohort) = 0, 'cohort', 'agent') AS breakdown,
        o.repo_id AS repo_id,
        '' AS repo,
        o.cohort AS cohort,
        o.agent AS agent,
        count() AS merged,
        countIf(o.outcome_ready) AS settled,
        countIf(o.outcome_ready AND o.reverted_at IS NOT NULL) AS reverted,
        reverted / nullIf(settled, 0) AS revert_rate,
        countIf(o.outcome_ready AND o.reworked_at IS NOT NULL) AS reworked,
        reworked / nullIf(settled, 0) AS rework_rate
    FROM pull_request_outcomes AS o
    GROUP BY GROUPING SETS ((week, cohort), (week, agent), (week, repo_id, cohort), (week, repo_id, agent))
) AS g
LEFT JOIN (
    SELECT repo_id, argMax(repo, attributed_at) AS name
    FROM pull_request_attributions
    GROUP BY repo_id
) AS n ON n.repo_id = g.repo_id
WHERE g.breakdown = 'cohort' OR g.agent IS NOT NULL
SETTINGS force_grouping_standard_compatibility = 1, group_by_use_nulls = 0
