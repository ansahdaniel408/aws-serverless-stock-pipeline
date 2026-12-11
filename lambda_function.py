"""
Stock price pipeline (AWS Lambda, Python 3.12+, no extra packages needed).

Each run (triggered by an EventBridge schedule on weekdays after market close):
  1. Pulls daily OHLCV prices for each ticker from the Alpha Vantage API
  2. Writes them to S3 as CSV, one small file per ticker per day:
         s3://<bucket>/prices/dt=YYYY-MM-DD/<TICKER>.csv
     Re-running on the same day overwrites the same files, so there are no duplicates.
  3. Sends ONE SNS email listing every stock that moved at least the alert threshold today

Environment variables
  ALPHA_VANTAGE_API_KEY   your free API key (required)
  BUCKET_NAME             S3 bucket for the data (required unless DRY_RUN)
  ALERT_TOPIC_ARN         SNS topic for price alerts (required unless DRY_RUN)
  TICKERS                 comma-separated list, default below
  ALERT_THRESHOLD_PCT     e.g. 3 means alert on moves of +/-3% or more (default 3)
  SECONDS_BETWEEN_CALLS   pause between API calls to respect rate limits (default 15)
  BACKFILL                "true" to write all ~100 days the API returns (run once at the start)
  DRY_RUN                 "true" to print instead of writing to S3 / publishing to SNS

Test events you can use in the Lambda console
  {"backfill": true}       load ~100 days of history
  {"force_alert": true}    check the latest move even if it isn't from today (to test SNS)
"""

import csv
import io
import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

API_URL = "https://www.alphavantage.co/query"
DEFAULT_TICKERS = "AAPL,MSFT,NVDA,AMZN,GOOGL,JPM,GS,BAC,V,SPY"
CSV_FIELDS = ["ticker", "trade_date", "open_price", "high_price",
              "low_price", "close_price", "volume"]


# ---------- helpers ----------

def env_flag(name):
    return os.environ.get(name, "false").strip().lower() in ("1", "true", "yes")


def parse_daily_prices(ticker, payload):
    """Turn an Alpha Vantage TIME_SERIES_DAILY response into a list of rows, oldest first."""
    series = payload.get("Time Series (Daily)")
    if not series:
        # Alpha Vantage returns HTTP 200 with a message for bad symbols or rate limits
        msg = (payload.get("Note") or payload.get("Information")
               or payload.get("Error Message") or str(payload)[:200])
        raise ValueError(f"{ticker}: no price data returned ({msg})")

    rows = []
    for day, v in series.items():
        rows.append({
            "ticker": ticker,
            "trade_date": day,
            "open_price": float(v["1. open"]),
            "high_price": float(v["2. high"]),
            "low_price": float(v["3. low"]),
            "close_price": float(v["4. close"]),
            "volume": int(v["5. volume"]),
        })
    rows.sort(key=lambda r: r["trade_date"])
    return rows


def fetch_daily_prices(ticker, api_key):
    params = urllib.parse.urlencode({
        "function": "TIME_SERIES_DAILY",
        "symbol": ticker,
        "outputsize": "compact",   # last ~100 trading days (free tier)
        "apikey": api_key,
    })
    with urllib.request.urlopen(f"{API_URL}?{params}", timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return parse_daily_prices(ticker, payload)


def latest_change(rows):
    """Percent change from the previous close to the latest close."""
    if len(rows) < 2:
        return None
    prev, last = rows[-2], rows[-1]
    pct = (last["close_price"] / prev["close_price"] - 1) * 100
    return {
        "ticker": last["ticker"],
        "trade_date": last["trade_date"],
        "close_price": last["close_price"],
        "prev_close": prev["close_price"],
        "pct_change": round(pct, 2),
    }


def row_to_csv(row):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=CSV_FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerow(row)
    return buf.getvalue()


def s3_key(row):
    return f"prices/dt={row['trade_date']}/{row['ticker']}.csv"


def build_alert(movers, threshold):
    """One email for all big movers, biggest move first."""
    movers = sorted(movers, key=lambda m: abs(m["pct_change"]), reverse=True)
    day = movers[0]["trade_date"]
    lines = [f"Stocks that moved {threshold:g}% or more on {day}:", ""]
    for m in movers:
        direction = "UP" if m["pct_change"] > 0 else "DOWN"
        lines.append(
            f"  {m['ticker']:<6} {direction:<5} {m['pct_change']:+.2f}%   "
            f"close ${m['close_price']:,.2f} (prev ${m['prev_close']:,.2f})"
        )
    lines += ["", "Sent automatically by your AWS stock pipeline."]
    subject = f"Stock alert: {len(movers)} big mover(s) on {day}"
    return subject[:100], "\n".join(lines)   # SNS subjects max out at 100 characters


# ---------- Lambda entry point ----------

def lambda_handler(event, context):
    event = event or {}
    api_key = os.environ.get("ALPHA_VANTAGE_API_KEY", "")
    if not api_key:
        raise RuntimeError("Set the ALPHA_VANTAGE_API_KEY environment variable")

    tickers = [t.strip().upper()
               for t in os.environ.get("TICKERS", DEFAULT_TICKERS).split(",") if t.strip()]
    threshold = float(os.environ.get("ALERT_THRESHOLD_PCT", "3"))
    pause = float(os.environ.get("SECONDS_BETWEEN_CALLS", "15"))
    backfill = env_flag("BACKFILL") or bool(event.get("backfill"))
    force_alert = bool(event.get("force_alert"))
    dry_run = env_flag("DRY_RUN")

    if dry_run:
        s3 = sns = None
    else:
        import boto3
        s3, sns = boto3.client("s3"), boto3.client("sns")
        bucket = os.environ["BUCKET_NAME"]
        topic_arn = os.environ["ALERT_TOPIC_ARN"]

    today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    files_written, movers, failures = 0, [], {}

    for i, ticker in enumerate(tickers):
        if i:
            time.sleep(pause)   # free API tier is rate limited
        try:
            rows = fetch_daily_prices(ticker, api_key)
        except Exception as exc:   # keep going so one bad ticker doesn't stop the rest
            print(f"ERROR {ticker}: {exc}")
            failures[ticker] = str(exc)
            continue

        for row in (rows if backfill else rows[-1:]):
            if dry_run:
                print(s3_key(row), row_to_csv(row).splitlines()[1])
            else:
                s3.put_object(Bucket=bucket, Key=s3_key(row),
                              Body=row_to_csv(row).encode("utf-8"),
                              ContentType="text/csv")
            files_written += 1

        change = latest_change(rows)
        # Only alert on today's move, so a holiday re-run doesn't resend yesterday's alert
        if change and (force_alert or change["trade_date"] == today) \
                and abs(change["pct_change"]) >= threshold:
            movers.append(change)

    if movers:
        subject, message = build_alert(movers, threshold)
        if dry_run:
            print("--- ALERT ---\n" + subject + "\n" + message)
        else:
            sns.publish(TopicArn=topic_arn, Subject=subject, Message=message)

    summary = {
        "run_date": today,
        "mode": "backfill" if backfill else "daily",
        "tickers_ok": len(tickers) - len(failures),
        "files_written": files_written,
        "alerts_sent": len(movers),
        "failures": failures,
    }
    print(json.dumps(summary))

    if failures:
        # Marks the run as failed so the CloudWatch "Errors" alarm (and its SNS email) fires
        raise RuntimeError(f"Failed tickers: {', '.join(failures)}")
    return summary


if __name__ == "__main__":
    # Local test:  ALPHA_VANTAGE_API_KEY=yourkey DRY_RUN=true TICKERS=AAPL,MSFT python lambda_function.py
    lambda_handler({"force_alert": True}, None)
