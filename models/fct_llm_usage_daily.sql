{{ config(materialized='table', schema='data_finance_business') }}

-- LLM usage per (day, vendor, model) for personal dashboards and LLM reports.
-- Sourced from fct_infrastructure_cost_daily, which reads the live provider
-- collector (infra_provider_events) and falls back to the frozen raw loads in
-- int_llm_usage_legacy only for vendor-days the collector does not cover.
--
-- source = 'api_usage' rows are consumption: tokens from provider_usage, and
-- one cost basis per vendor-day so nothing double counts:
--   * billed_cost (provider cost report) when the vendor-day has one
--     (Anthropic from 2026-09-21, OpenAI throughout),
--   * otherwise provider_usage cost (OpenRouter throughout, Anthropic before
--     2026-09-21).
-- Anthropic tokens and billed cost share model names, so they land on the
-- same row. OpenAI bills at organization level: its cost sits on a
-- model = NULL row and its per-model token rows carry cost = NULL.
-- source = 'receipt' rows are payments (credit top-ups), never consumption.
WITH base AS (
  SELECT * FROM {{ ref('fct_infrastructure_cost_daily') }}
  WHERE vendor IN ('anthropic', 'openai', 'openrouter')
), billed_days AS (
  SELECT DISTINCT d, vendor FROM base WHERE cost_basis = 'billed_cost'
), consumption AS (
  SELECT b.d, b.vendor, b.model,
    IF(b.cost_basis = 'provider_usage', b.prompt_tokens, 0) AS prompt_tokens,
    IF(b.cost_basis = 'provider_usage', b.completion_tokens, 0) AS completion_tokens,
    IF(b.cost_basis = 'provider_usage', b.total_tokens, 0) AS total_tokens,
    IF(b.cost_basis = 'provider_usage', b.cached_tokens, 0) AS cached_tokens,
    IF(b.cost_basis = 'provider_usage', b.cache_creation_tokens, 0) AS cache_creation_tokens,
    IF(b.cost_basis = 'provider_usage', b.requests, NULL) AS requests,
    CASE
      WHEN bd.d IS NOT NULL AND b.cost_basis = 'billed_cost' THEN b.cost_usd
      WHEN bd.d IS NULL AND b.cost_basis = 'provider_usage' THEN b.cost_usd
    END AS cost
  FROM base b
  LEFT JOIN billed_days bd USING (d, vendor)
  WHERE b.cost_basis IN ('provider_usage', 'billed_cost')
)
SELECT d, vendor, model,
  SUM(prompt_tokens) AS prompt_tokens,
  SUM(completion_tokens) AS completion_tokens,
  SUM(total_tokens) AS total_tokens,
  SUM(cached_tokens) AS cached_tokens,
  SUM(cache_creation_tokens) AS cache_creation_tokens,
  CAST(SUM(cost) AS FLOAT64) AS cost,
  SUM(requests) AS requests,
  COALESCE(SUM(total_tokens), 0) > 0 AS has_token_data,
  'api_usage' AS source
FROM consumption
GROUP BY 1, 2, 3
UNION ALL
SELECT d, vendor, model,
  0 AS prompt_tokens, 0 AS completion_tokens, 0 AS total_tokens,
  0 AS cached_tokens, 0 AS cache_creation_tokens,
  CAST(SUM(cost_usd) AS FLOAT64) AS cost,
  CAST(NULL AS INT64) AS requests, FALSE AS has_token_data, 'receipt' AS source
FROM base
WHERE cost_basis = 'receipt_payment'
GROUP BY 1, 2, 3
