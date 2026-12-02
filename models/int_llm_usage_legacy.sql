{{ config(materialized='table', schema='data_finance_business') }}

-- Frozen pre-collector LLM usage (Anthropic, OpenRouter, OpenAI raw loads and
-- receipts). The raw tables stopped updating 2026-10-22 when jarvis removed
-- their backfill steps; fct_infrastructure_cost_daily uses these rows only for
-- vendor-days that infra_provider_events does not cover. Formerly
-- fct_llm_usage_daily, which now reads fct_infrastructure_cost_daily.

WITH or_raw AS (
  -- Aggregate loads only (platform='openrouter_api', set by
  -- openrouter_backfill.py). Per-request rows from the agent token-logger are
  -- excluded: they are a subset of the same key's daily aggregate and were
  -- double-counting every day the logger ran.
  SELECT * FROM `data-warehouse-475122.data_finance_business.fct_openrouter_requests`
  WHERE platform = 'openrouter_api' AND generation_id IS NULL
),
or_dedup AS (
  -- OpenRouter's analytics settle late: a day fetched at 06:00 can be partial
  -- (missing models) and complete only 24-48h later. The backfill re-fetches a
  -- rolling window, so keep ONLY the newest load per (day, model); older
  -- partial loads of the same day are superseded, not summed.
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY DATE(ts), model
    ORDER BY loaded_at DESC
  ) AS rn
  FROM or_raw
),
ant_dedup AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY bucket_start, model
    ORDER BY loaded_at DESC
  ) AS rn
  FROM `data-warehouse-475122.data_finance_business.fct_anthropic_usage_daily`
),
oai_dedup AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY bucket_start, model
    ORDER BY loaded_at DESC
  ) AS rn
  FROM `data-warehouse-475122.data_finance_business.fct_openai_usage_daily`
),

or_agg AS (
  SELECT
    DATE(ts) AS d, 'openrouter' AS vendor, model,
    SUM(prompt_tokens) AS prompt_tokens, SUM(completion_tokens) AS completion_tokens,
    SUM(total_tokens) AS total_tokens, SUM(cached_tokens) AS cached_tokens,
    0 AS cache_creation_tokens, SUM(cost) AS cost, COUNT(*) AS requests,
    TRUE AS has_token_data, 'api_usage' AS source
  FROM or_dedup WHERE rn = 1
  GROUP BY 1, 2, 3
),
ant_agg AS (
  SELECT
    DATE(bucket_start) AS d, 'anthropic' AS vendor, model,
    SUM(input_tokens) AS prompt_tokens, SUM(output_tokens) AS completion_tokens,
    SUM(input_tokens + output_tokens + COALESCE(cache_creation_tokens,0) + COALESCE(cached_input_tokens,0)) AS total_tokens,
    SUM(cached_input_tokens) AS cached_tokens, SUM(cache_creation_tokens) AS cache_creation_tokens,
    SUM(cost_usd) AS cost, NULL AS requests, TRUE AS has_token_data, 'api_usage' AS source
  FROM ant_dedup WHERE rn = 1
  GROUP BY 1, 2, 3
),
oai_agg AS (
  SELECT
    DATE(bucket_start) AS d, 'openai' AS vendor, model,
    SUM(input_tokens) AS prompt_tokens, SUM(output_tokens) AS completion_tokens,
    -- OpenAI input_tokens already includes cached input.
    SUM(input_tokens + output_tokens) AS total_tokens,
    SUM(cached_tokens) AS cached_tokens, 0 AS cache_creation_tokens,
    -- Legacy collector copied the organization day cost onto every model.
    -- A model-level allocation cannot be recovered from that export.
    CAST(NULL AS FLOAT64) AS cost, SUM(requests) AS requests, TRUE AS has_token_data, 'api_usage' AS source
  FROM oai_dedup WHERE rn = 1
  GROUP BY 1, 2, 3
),
oai_cost AS (
  SELECT DATE(bucket_start) AS d, 'openai' AS vendor,
    CAST(NULL AS STRING) AS model,
    0 AS prompt_tokens, 0 AS completion_tokens, 0 AS total_tokens,
    0 AS cached_tokens, 0 AS cache_creation_tokens,
    -- Each legacy row contains the same org/day bill. Keep its newest value once.
    ARRAY_AGG(cost_usd IGNORE NULLS ORDER BY loaded_at DESC LIMIT 1)[SAFE_OFFSET(0)] AS cost,
    CAST(NULL AS INT64) AS requests, FALSE AS has_token_data, 'provider_billed' AS source
  FROM oai_dedup WHERE rn = 1
  GROUP BY 1
),
receipts AS (
  SELECT
    d, vendor, CAST(NULL AS STRING) AS model,
    0 AS prompt_tokens, 0 AS completion_tokens, 0 AS total_tokens,
    0 AS cached_tokens, 0 AS cache_creation_tokens,
    total AS cost, CAST(NULL AS INT64) AS requests, FALSE AS has_token_data, 'receipt' AS source
  FROM `data-warehouse-475122.data_finance_business.fct_llm_receipts`
)

SELECT * FROM or_agg
UNION ALL
SELECT * FROM ant_agg
UNION ALL
SELECT * FROM oai_agg
UNION ALL
SELECT * FROM oai_cost
UNION ALL
SELECT * FROM receipts
