-- =====================================================================
-- Athena setup + analysis queries for the stock pipeline
-- Replace YOUR-BUCKET with your bucket name before running.
-- Run each statement separately in the Athena query editor.
-- =====================================================================


-- ---------- SETUP (run once) ----------

-- 1. Database
CREATE DATABASE IF NOT EXISTS stock_pipeline;


-- 2. Table over the CSV files in S3.
--    Partition projection means new days show up automatically
--    (no MSCK REPAIR TABLE or Glue crawler needed).
CREATE EXTERNAL TABLE IF NOT EXISTS stock_pipeline.daily_prices (
    ticker       string,
    trade_date   date,
    open_price   double,
    high_price   double,
    low_price    double,
    close_price  double,
    volume       bigint
)
PARTITIONED BY (dt string)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://YOUR-BUCKET/prices/'
TBLPROPERTIES (
    'skip.header.line.count'      = '1',
    'projection.enabled'          = 'true',
    'projection.dt.type'          = 'date',
    'projection.dt.format'        = 'yyyy-MM-dd',
    'projection.dt.range'         = '2020-01-01,NOW',
    'projection.dt.interval'      = '1',
    'projection.dt.interval.unit' = 'DAYS',
    'storage.location.template'   = 's3://YOUR-BUCKET/prices/dt=${dt}/'
);


-- 3. View with daily returns, reused by the queries below
CREATE OR REPLACE VIEW stock_pipeline.daily_returns AS
SELECT
    ticker,
    trade_date,
    close_price,
    volume,
    LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date)              AS prev_close,
    close_price / LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date) - 1     AS daily_return,
    ln(close_price / LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date))     AS log_return
FROM stock_pipeline.daily_prices;


-- Quick check: how many days of data per ticker?
SELECT ticker, COUNT(*) AS days, MIN(trade_date) AS first_day, MAX(trade_date) AS last_day
FROM stock_pipeline.daily_prices
GROUP BY ticker
ORDER BY ticker;


-- ---------- ANALYSIS ----------

-- Q1. Latest close and today's % change, biggest gainers first
SELECT
    ticker,
    trade_date,
    ROUND(close_price, 2)        AS close_price,
    ROUND(daily_return * 100, 2) AS pct_change
FROM stock_pipeline.daily_returns
WHERE trade_date = (SELECT MAX(trade_date) FROM stock_pipeline.daily_prices)
ORDER BY pct_change DESC;


-- Q2. 20-day and 50-day moving averages with a simple trend signal
WITH ma AS (
    SELECT
        ticker,
        trade_date,
        close_price,
        AVG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date
                               ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS sma_20,
        AVG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date
                               ROWS BETWEEN 49 PRECEDING AND CURRENT ROW) AS sma_50
    FROM stock_pipeline.daily_prices
)
SELECT
    ticker,
    trade_date,
    ROUND(close_price, 2) AS close_price,
    ROUND(sma_20, 2)      AS sma_20,
    ROUND(sma_50, 2)      AS sma_50,
    CASE
        WHEN sma_20 > sma_50 AND close_price > sma_20 THEN 'Uptrend'
        WHEN sma_20 < sma_50 AND close_price < sma_20 THEN 'Downtrend'
        ELSE 'Mixed'
    END AS trend_signal
FROM ma
WHERE trade_date = (SELECT MAX(trade_date) FROM stock_pipeline.daily_prices)
ORDER BY ticker;


-- Q3. Annualized volatility over the last 30 trading days (riskiest first)
--     Standard deviation of daily log returns x sqrt(252 trading days)
WITH recent AS (
    SELECT
        ticker,
        log_return,
        ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY trade_date DESC) AS rn
    FROM stock_pipeline.daily_returns
    WHERE log_return IS NOT NULL
)
SELECT
    ticker,
    ROUND(stddev_samp(log_return) * sqrt(252) * 100, 2) AS annualized_vol_pct,
    COUNT(*)                                             AS days_used
FROM recent
WHERE rn <= 30
GROUP BY ticker
ORDER BY annualized_vol_pct DESC;


-- Q4. 20-trading-day return ranking (roughly one month)
WITH ranked AS (
    SELECT
        ticker,
        close_price,
        ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY trade_date DESC) AS rn
    FROM stock_pipeline.daily_prices
)
SELECT
    ticker,
    ROUND(MAX(CASE WHEN rn = 1  THEN close_price END), 2) AS latest_close,
    ROUND(MAX(CASE WHEN rn = 21 THEN close_price END), 2) AS close_20d_ago,
    ROUND(100 * (MAX(CASE WHEN rn = 1  THEN close_price END)
               / MAX(CASE WHEN rn = 21 THEN close_price END) - 1), 2) AS return_20d_pct
FROM ranked
WHERE rn IN (1, 21)
GROUP BY ticker
ORDER BY return_20d_pct DESC;


-- Q5. Ten biggest single-day moves in the dataset
SELECT
    ticker,
    trade_date,
    ROUND(prev_close, 2)         AS prev_close,
    ROUND(close_price, 2)        AS close_price,
    ROUND(daily_return * 100, 2) AS pct_change
FROM stock_pipeline.daily_returns
WHERE daily_return IS NOT NULL
ORDER BY ABS(daily_return) DESC
LIMIT 10;


-- Q6. Maximum drawdown: worst peak-to-trough drop for each stock
WITH peaks AS (
    SELECT
        ticker,
        trade_date,
        close_price,
        MAX(close_price) OVER (PARTITION BY ticker ORDER BY trade_date
                               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_peak
    FROM stock_pipeline.daily_prices
)
SELECT
    ticker,
    ROUND(100 * MIN(close_price / running_peak - 1), 2) AS max_drawdown_pct
FROM peaks
GROUP BY ticker
ORDER BY max_drawdown_pct;


-- Q7. Correlation of daily returns between every pair of stocks
--     (near 1 = move together, near 0 = unrelated: useful for diversification)
SELECT
    a.ticker                                AS stock_1,
    b.ticker                                AS stock_2,
    ROUND(corr(a.daily_return, b.daily_return), 3) AS correlation,
    COUNT(*)                                AS days_compared
FROM stock_pipeline.daily_returns a
JOIN stock_pipeline.daily_returns b
  ON a.trade_date = b.trade_date
 AND a.ticker < b.ticker
WHERE a.daily_return IS NOT NULL
  AND b.daily_return IS NOT NULL
GROUP BY a.ticker, b.ticker
ORDER BY correlation DESC;


-- Q8. Unusual volume: days where volume was 2x+ the 20-day average
WITH v AS (
    SELECT
        ticker,
        trade_date,
        volume,
        AVG(volume) OVER (PARTITION BY ticker ORDER BY trade_date
                          ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING) AS avg_vol_20
    FROM stock_pipeline.daily_prices
)
SELECT
    ticker,
    trade_date,
    volume,
    CAST(avg_vol_20 AS bigint)     AS avg_vol_20,
    ROUND(volume / avg_vol_20, 2)  AS volume_ratio
FROM v
WHERE avg_vol_20 IS NOT NULL
  AND volume >= 2 * avg_vol_20
ORDER BY trade_date DESC, volume_ratio DESC;
