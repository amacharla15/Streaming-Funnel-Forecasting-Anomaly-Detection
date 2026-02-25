import os
import time
import argparse
import pandas as pd
from sqlalchemy import create_engine, text

def compute_bands(df, span, std_window, k):
    y = df["purchases"].astype(float)
    yhat = y.ewm(span=span, adjust=False).mean()
    resid = y - yhat
    s = resid.rolling(std_window, min_periods=max(5, std_window // 3)).std()
    med = s.median()
    if pd.isna(med):
        med = 0.0
    s = s.fillna(med)
    lower = yhat - k * s
    upper = yhat + k * s
    return yhat, lower, upper, resid, s

def upsert_forecast(conn, rows):
    stmt = text("""
        insert into funnel.forecast_results (dt_minute, model_version, yhat, yhat_lower, yhat_upper)
        values (:dt_minute, :model_version, :yhat, :yhat_lower, :yhat_upper)
        on conflict (dt_minute, model_version) do update
        set yhat = excluded.yhat,
            yhat_lower = excluded.yhat_lower,
            yhat_upper = excluded.yhat_upper
    """)
    conn.execute(stmt, rows)

def upsert_anoms(conn, rows):
    stmt = text("""
        insert into funnel.anomaly_flags (dt_minute, model_version, is_anomaly, anomaly_score, reason)
        values (:dt_minute, :model_version, :is_anomaly, :anomaly_score, :reason)
        on conflict (dt_minute, model_version) do update
        set is_anomaly = excluded.is_anomaly,
            anomaly_score = excluded.anomaly_score,
            reason = excluded.reason
    """)
    conn.execute(stmt, rows)

def run_once(engine, lookback_minutes, span, std_window, k, model_version):
    q = """
    select dt_minute, purchases
    from funnel.funnel_metrics_minute
    where dt_minute >= (now() at time zone 'utc') - (:lookback || ' minutes')::interval
    order by dt_minute asc
    """
    df = pd.read_sql(text(q), engine, params={"lookback": int(lookback_minutes)})
    if df.empty:
        return 0, 0

    df["dt_minute"] = pd.to_datetime(df["dt_minute"], utc=True)

    yhat, lower, upper, resid, s = compute_bands(df, span, std_window, k)

    z = (resid.abs() / s.replace(0.0, 1.0)).fillna(0.0)
    is_anom = (df["purchases"].astype(float) < lower) | (df["purchases"].astype(float) > upper)

    forecast_rows = []
    anom_rows = []

    n = len(df)
    i = 0
    while i < n:
        dt = df.iloc[i]["dt_minute"].to_pydatetime()
        forecast_rows.append({
            "dt_minute": dt,
            "model_version": model_version,
            "yhat": float(yhat.iloc[i]),
            "yhat_lower": float(lower.iloc[i]),
            "yhat_upper": float(upper.iloc[i]),
        })
        anom_rows.append({
            "dt_minute": dt,
            "model_version": model_version,
            "is_anomaly": bool(is_anom.iloc[i]),
            "anomaly_score": float(z.iloc[i]),
            "reason": "outside_band" if bool(is_anom.iloc[i]) else "ok",
        })
        i += 1

    with engine.begin() as conn:
        upsert_forecast(conn, forecast_rows)
        upsert_anoms(conn, anom_rows)

    return len(forecast_rows), len(anom_rows)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--interval", type=int, default=60)
    ap.add_argument("--lookback-minutes", type=int, default=180)
    ap.add_argument("--span", type=int, default=20)
    ap.add_argument("--std-window", type=int, default=30)
    ap.add_argument("--k", type=float, default=3.0)
    ap.add_argument("--model-version", type=str, default="ewma_v1")
    args = ap.parse_args()

    pg_user = os.getenv("PGUSER", "funnel")
    pg_pass = os.getenv("PGPASSWORD", "funnel")
    pg_host = os.getenv("PGHOST", "postgres")
    pg_port = os.getenv("PGPORT", "5432")
    pg_db = os.getenv("PGDATABASE", "funnel")

    url = f"postgresql+psycopg2://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}"
    engine = create_engine(url)

    if not args.loop:
        n1, n2 = run_once(engine, args.lookback_minutes, args.span, args.std_window, args.k, args.model_version)
        print(f"wrote forecast_rows={n1} anomaly_rows={n2}")
        return

    while True:
        try:
            n1, n2 = run_once(engine, args.lookback_minutes, args.span, args.std_window, args.k, args.model_version)
            print(f"wrote forecast_rows={n1} anomaly_rows={n2}")
        except Exception as e:
            print(f"error: {e}")
        time.sleep(args.interval)

if __name__ == "__main__":
    main()
