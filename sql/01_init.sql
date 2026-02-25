CREATE SCHEMA IF NOT EXISTS funnel;

CREATE TABLE IF NOT EXISTS funnel.funnel_metrics_minute (
  dt_minute            TIMESTAMPTZ PRIMARY KEY,
  views                INTEGER NOT NULL DEFAULT 0,
  carts                INTEGER NOT NULL DEFAULT 0,
  purchases            INTEGER NOT NULL DEFAULT 0,
  conversion_rate      DOUBLE PRECISION NOT NULL DEFAULT 0,
  loaded_time          TIMESTAMPTZ NOT NULL DEFAULT now(),
  max_event_time_seen  TIMESTAMPTZ,
  lag_seconds          INTEGER
);

CREATE TABLE IF NOT EXISTS funnel.forecast_results (
  dt_minute       TIMESTAMPTZ NOT NULL,
  model_version   TEXT NOT NULL,
  yhat            DOUBLE PRECISION,
  yhat_lower      DOUBLE PRECISION,
  yhat_upper      DOUBLE PRECISION,
  PRIMARY KEY (dt_minute, model_version)
);

CREATE INDEX IF NOT EXISTS idx_forecast_model_version ON funnel.forecast_results(model_version);

CREATE TABLE IF NOT EXISTS funnel.anomaly_flags (
  dt_minute      TIMESTAMPTZ NOT NULL,
  model_version  TEXT NOT NULL,
  is_anomaly     BOOLEAN NOT NULL DEFAULT false,
  anomaly_score  DOUBLE PRECISION,
  reason         TEXT,
  PRIMARY KEY (dt_minute, model_version)
);

CREATE INDEX IF NOT EXISTS idx_anomaly_is_anomaly ON funnel.anomaly_flags(is_anomaly);