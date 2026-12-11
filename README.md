# Serverless Stock Market Data Pipeline (AWS)

An automated pipeline that collects daily stock prices after every market close, stores them in S3, runs financial analysis with SQL in Athena, and emails alerts on big price moves. It includes cost controls that shut the pipeline off if spending goes over budget.

## Architecture

```
EventBridge (weekdays, after close)
        │
        ▼
Lambda: lambda_function.py ──► Alpha Vantage API (daily prices)
        │            │
        ▼            ▼
   S3 (CSV)      SNS "stock-alerts" ──► email: "AAPL UP +4.5%"
        │
        ▼
   Athena (SQL: returns, volatility, moving averages, drawdown, correlation)

AWS Budgets ($5/mo) ──► SNS "billing-alerts" ──► email
                                          └──► Lambda: kill_switch.py ──► disables the EventBridge rule
CloudWatch alarm (Lambda errors) ──► SNS ──► email
```

**AWS services:** Lambda, EventBridge, S3, Athena, SNS, CloudWatch, AWS Budgets, IAM

## Analysis included (`athena_queries.sql`)

| Query | What it shows |
|---|---|
| Q1 | Latest close and daily % change |
| Q2 | 20/50-day moving averages with an uptrend/downtrend signal |
| Q3 | 30-day annualized volatility |
| Q4 | 20-trading-day return ranking |
| Q5 | Ten biggest single-day moves |
| Q6 | Maximum drawdown (worst peak-to-trough drop) |
| Q7 | Correlation of returns between every pair of stocks |
| Q8 | Unusual volume days (2x the 20-day average) |

## Results

Sample output from about 100 trading days of data for 10 stocks (Aug–Dec 2026).

**Trend signals (Q2):** 8 of 10 stocks and the S&P 500 ETF (SPY) traded below both their 20-day and 50-day moving averages, which points to a broad market pullback. Visa (V) was the only stock in an uptrend.

<img width="1526" height="345" alt="Q2 (trends)" src="https://github.com/user-attachments/assets/d8e032ef-c829-4546-a7bb-18a181089707" />

**Maximum drawdown (Q6):** Visa had the smallest peak-to-trough decline (-7.95%). NVDA had the largest (-47.53%).

<img width="1536" height="336" alt="Q6 (drawdown)" src="https://github.com/user-attachments/assets/09e7c14f-79d2-4efb-bba3-5183f5e11d7f" />

**Correlation of daily returns (Q7):** the banks move together (BAC–JPM 0.76, GS–JPM 0.70), so holding several of them gives less diversification than it seems. Apple had low correlation with the banks (about 0.33–0.36).

<img width="1538" height="856" alt="Q7 (correlation)" src="https://github.com/user-attachments/assets/c8fc6831-b39f-4b00-8fd9-5f492f7da1d2" />

## Design decisions

- **Standard SNS topics, not FIFO:** email and Lambda subscribers need Standard topics, and alert emails don't need strict ordering.
- **Standard Lambda, not durable execution:** each run takes about 2–3 minutes, and re-running is safe because each day's files are overwritten (no duplicates).
- **Partition projection in Athena:** new days are queryable right away, with no crawler or `MSCK REPAIR` needed.
- **Least-privilege IAM:** each function can do only the one or two actions it needs.
- **Cost controls:** a $5 budget with tiered alerts, and a kill switch that pauses the pipeline at 100% of the budget.

---

## Setup (in this order)

Use one region for everything (this project uses `us-east-2`, Ohio; change the region in the `iam/` files if you use another). In the files in `iam/`, replace `ACCOUNT_ID` with your 12-digit account ID and `YOUR-BUCKET` with your bucket name.

### 0. Cost protection first
- Get a free API key at alphavantage.co. The free tier has a small daily request limit, which is fine for about 10 tickers once a day.
- Turn on MFA for your root user and do the rest of the work as an IAM user.

### 1. S3 bucket
Create a bucket (for example `yourname-stock-pipeline`). Keep "Block all public access" on. Create a second folder or bucket for Athena query results (for example `s3://yourname-stock-pipeline/athena-results/`).

### 2. SNS topic for price alerts
SNS > Create topic > Standard > name: `stock-alerts`. Add an **Email** subscription and click the confirmation link in your inbox.

### 3. Pipeline Lambda
1. Lambda > Create function > Python 3.12 (or newer) > name: `stock-pipeline`.
2. Paste in `lambda_function.py`. No layers or packages are needed.
3. Configuration > General: **timeout 5 minutes**, memory 128 MB.
4. Configuration > Environment variables:

   | Key | Example |
   |---|---|
   | `ALPHA_VANTAGE_API_KEY` | your key |
   | `BUCKET_NAME` | `yourname-stock-pipeline` |
   | `ALERT_TOPIC_ARN` | ARN of `stock-alerts` |
   | `TICKERS` | `AAPL,MSFT,NVDA,AMZN,GOOGL,JPM,GS,BAC,V,SPY` |
   | `ALERT_THRESHOLD_PCT` | `3` |

5. Configuration > Permissions > click the role > Add permissions > Create inline policy > JSON > paste `iam/pipeline-lambda-policy.json`.
6. **Backfill history:** Test tab > event JSON `{"backfill": true}` > Test. This loads about 100 days of data.
7. **Test the alert:** run a test with `{"force_alert": true}` and lower `ALERT_THRESHOLD_PCT` to `0.1` temporarily. You should get an email. Set it back to `3` afterward.

### 4. Schedule (EventBridge rule)
In the Lambda: Add trigger > **EventBridge (CloudWatch Events)** > Create a new rule:
- Name: `stock-pipeline-daily`
- Schedule expression: `cron(30 22 ? * MON-FRI *)`

Schedules run in UTC, so this is 5:30 PM ET in winter and 6:30 PM ET in summer. Either way it runs after the close.

### 5. Athena
1. Athena > Settings > set the query result location to your `athena-results/` folder.
2. Open `athena_queries.sql`, replace `YOUR-BUCKET`, and run the **SETUP** statements one at a time.
3. Run the quick check, then Q1–Q8.

### 6. Failure alerts (CloudWatch)
CloudWatch > Alarms > Create alarm > metric: Lambda > By Function Name > `stock-pipeline` > **Errors**:
- Statistic Sum, period 1 day, threshold `>= 1`
- Notification: the `stock-alerts` topic (or a separate `ops-alerts` topic)

The Lambda raises an error whenever any ticker fails, so this alarm catches API problems and broken runs.

### 7. Budget + kill switch
1. SNS > Create topic `billing-alerts` > add your email subscription and confirm it.
2. Topic > Edit > **Access policy**: add the statement in `iam/billing-alerts-topic-statement.json` to the existing `Statement` list. Don't replace the whole policy. Without this, AWS Budgets can't publish and alerts fail silently.
3. Lambda > Create function `budget-kill-switch` (Python) > paste `kill_switch.py`.
   - Env var: `SCHEDULE_RULE_NAME` = `stock-pipeline-daily`
   - Add inline policy `iam/kill-switch-policy.json` to its role
   - Add trigger > SNS > `billing-alerts`
4. Billing > Budgets > Create budget > Cost budget > **$5 monthly**. Alerts:
   - 50% and 80% of actual cost: email directly to yourself
   - **100% of actual cost: SNS topic `billing-alerts`** (emails you and triggers the kill switch)

To restart the pipeline after the kill switch fires: EventBridge > Rules > `stock-pipeline-daily` > Enable.

Billing data updates a few times a day, so the kill switch protects against gradual overspending, not instant spikes.

---

## Running locally (optional)

```bash
ALPHA_VANTAGE_API_KEY=yourkey DRY_RUN=true TICKERS=AAPL,MSFT python lambda_function.py
```
This prints the CSV rows and any alert instead of writing to AWS.

## Security notes
- **Never commit your API key.** Keep it only in the Lambda environment variable. Add a `.gitignore` for any local `.env` file.
- The IAM policies follow least privilege: the pipeline can write only to `prices/` and publish only to one topic, and the kill switch can disable only one rule.

## Estimated cost
At this scale (about 10 tickers, one run per weekday), the cost should be a few cents a month or less: Lambda and SNS usage are tiny, the S3 data is a few MB, and Athena charges per data scanned. The budget alerts are there as a safety net anyway.
