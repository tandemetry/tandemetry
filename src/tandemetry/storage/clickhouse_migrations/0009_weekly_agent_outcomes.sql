CREATE OR REPLACE VIEW weekly_agent_outcomes AS
SELECT
    toStartOfWeek(opened_at, 1) AS week,
    agent,
    count() AS merged,
    countIf(outcome_ready) AS settled,
    countIf(outcome_ready AND reverted_at IS NOT NULL) AS reverted,
    reverted / nullIf(settled, 0) AS revert_rate,
    countIf(outcome_ready AND reworked_at IS NOT NULL) AS reworked,
    reworked / nullIf(settled, 0) AS rework_rate
FROM pull_request_outcomes
WHERE agent IS NOT NULL
GROUP BY week, agent
