"""
RetailPulse DE Platform
Forecasting Module — Demand forecasting with ARIMA, Prophet, LSTM comparison
Outputs: Demand trends, Sales forecasts, Inventory prediction
"""

import logging
import os
import warnings
import json
from datetime import datetime, timedelta
from typing import Optional

import numpy as np
import pandas as pd

warnings.filterwarnings("ignore")
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Forecasting")

DELTA_BASE      = os.getenv("DELTA_BASE_PATH",     "/tmp/retailpulse/delta")
FORECAST_OUTPUT = os.getenv("FORECAST_OUTPUT_PATH", "/tmp/retailpulse/forecasts")
os.makedirs(FORECAST_OUTPUT, exist_ok=True)


# ── Data loader ───────────────────────────────────────────────────────────────
def load_daily_sales(store_id: Optional[str] = None, category: Optional[str] = None) -> pd.DataFrame:
    """Load Gold daily revenue as time-series DataFrame."""
    try:
        from deltalake import DeltaTable
        dt  = DeltaTable(f"{DELTA_BASE}/gold/daily_revenue")
        df  = dt.to_pandas()
    except Exception:
        # Generate synthetic fallback data for demo
        logger.warning("Delta unavailable — generating synthetic time-series data for forecasting demo.")
        dates = pd.date_range(end=datetime.today(), periods=180, freq="D")
        np.random.seed(42)
        base = 150000
        trend = np.linspace(0, 50000, 180)
        seasonal = 20000 * np.sin(np.linspace(0, 4 * np.pi, 180))
        noise = np.random.normal(0, 8000, 180)
        df = pd.DataFrame({
            "event_date":   dates.strftime("%Y-%m-%d"),
            "store_id":     "ALL",
            "store_region": "ALL",
            "daily_revenue": np.maximum(base + trend + seasonal + noise, 10000),
            "transaction_count": np.random.randint(800, 2500, 180),
        })

    df["event_date"] = pd.to_datetime(df["event_date"])
    df = df.sort_values("event_date")

    if store_id and "store_id" in df.columns:
        df = df[df["store_id"] == store_id]

    # Aggregate across stores if not filtered
    agg = df.groupby("event_date").agg(
        daily_revenue=("daily_revenue", "sum"),
        transaction_count=("transaction_count", "sum"),
    ).reset_index()
    return agg


# ── ARIMA Forecasting ─────────────────────────────────────────────────────────
def forecast_arima(df: pd.DataFrame, horizon_days: int = 30) -> pd.DataFrame:
    """ARIMA(2,1,2) demand forecast."""
    try:
        from statsmodels.tsa.arima.model import ARIMA

        ts = df.set_index("event_date")["daily_revenue"]
        model  = ARIMA(ts, order=(2, 1, 2))
        result = model.fit()

        forecast     = result.forecast(steps=horizon_days)
        conf_int     = result.get_forecast(steps=horizon_days).conf_int(alpha=0.05)
        future_dates = pd.date_range(start=ts.index[-1] + timedelta(days=1), periods=horizon_days, freq="D")

        return pd.DataFrame({
            "date":          future_dates,
            "forecast":      forecast.values,
            "lower_95":      conf_int.iloc[:, 0].values,
            "upper_95":      conf_int.iloc[:, 1].values,
            "model":         "ARIMA(2,1,2)",
            "generated_at":  datetime.now().isoformat(),
        })
    except ImportError:
        logger.warning("statsmodels not installed — using naive forecast for ARIMA")
        return _naive_forecast(df, horizon_days, model_name="ARIMA(fallback)")


# ── Prophet Forecasting ───────────────────────────────────────────────────────
def forecast_prophet(df: pd.DataFrame, horizon_days: int = 30) -> pd.DataFrame:
    """Facebook Prophet demand forecast with Indian retail seasonality."""
    try:
        from prophet import Prophet

        prophet_df = df.rename(columns={"event_date": "ds", "daily_revenue": "y"})
        prophet_df["ds"] = pd.to_datetime(prophet_df["ds"])

        model = Prophet(
            yearly_seasonality=True,
            weekly_seasonality=True,
            daily_seasonality=False,
            seasonality_mode="multiplicative",
            changepoint_prior_scale=0.05,
        )
        # Add Indian festival seasonality (approximate dates)
        model.add_seasonality(name="diwali_season", period=365.25, fourier_order=5)
        model.fit(prophet_df)

        future   = model.make_future_dataframe(periods=horizon_days)
        forecast = model.predict(future)
        future_only = forecast[forecast["ds"] > prophet_df["ds"].max()]

        return pd.DataFrame({
            "date":         future_only["ds"].values,
            "forecast":     future_only["yhat"].values,
            "lower_95":     future_only["yhat_lower"].values,
            "upper_95":     future_only["yhat_upper"].values,
            "trend":        future_only["trend"].values,
            "model":        "Prophet",
            "generated_at": datetime.now().isoformat(),
        })
    except ImportError:
        logger.warning("prophet not installed — using naive forecast")
        return _naive_forecast(df, horizon_days, model_name="Prophet(fallback)")


# ── LSTM Forecasting ──────────────────────────────────────────────────────────
def forecast_lstm(df: pd.DataFrame, horizon_days: int = 30, lookback: int = 30) -> pd.DataFrame:
    """LSTM sequence forecasting using TensorFlow/Keras."""
    try:
        import tensorflow as tf
        from sklearn.preprocessing import MinMaxScaler

        tf.get_logger().setLevel("ERROR")
        ts = df["daily_revenue"].values.reshape(-1, 1)

        scaler = MinMaxScaler()
        ts_scaled = scaler.fit_transform(ts)

        # Build sequences
        X, y = [], []
        for i in range(lookback, len(ts_scaled)):
            X.append(ts_scaled[i - lookback:i, 0])
            y.append(ts_scaled[i, 0])
        X, y = np.array(X), np.array(y)
        X = X.reshape(X.shape[0], X.shape[1], 1)

        # LSTM model
        model = tf.keras.Sequential([
            tf.keras.layers.LSTM(64, return_sequences=True, input_shape=(lookback, 1)),
            tf.keras.layers.Dropout(0.2),
            tf.keras.layers.LSTM(32),
            tf.keras.layers.Dropout(0.2),
            tf.keras.layers.Dense(1),
        ])
        model.compile(optimizer="adam", loss="mse")
        model.fit(X, y, epochs=30, batch_size=16, verbose=0,
                  validation_split=0.1)

        # Multi-step forecast
        input_seq = ts_scaled[-lookback:].reshape(1, lookback, 1)
        predictions = []
        for _ in range(horizon_days):
            pred = model.predict(input_seq, verbose=0)[0, 0]
            predictions.append(pred)
            input_seq = np.append(input_seq[:, 1:, :], [[[pred]]], axis=1)

        forecasts = scaler.inverse_transform(np.array(predictions).reshape(-1, 1)).flatten()
        future_dates = pd.date_range(
            start=df["event_date"].iloc[-1] + timedelta(days=1),
            periods=horizon_days, freq="D"
        )
        std_dev = forecasts.std() * 0.1

        return pd.DataFrame({
            "date":         future_dates,
            "forecast":     forecasts,
            "lower_95":     forecasts - 1.96 * std_dev,
            "upper_95":     forecasts + 1.96 * std_dev,
            "model":        "LSTM",
            "generated_at": datetime.now().isoformat(),
        })
    except ImportError:
        logger.warning("TensorFlow not installed — using naive forecast for LSTM")
        return _naive_forecast(df, horizon_days, model_name="LSTM(fallback)")


def _naive_forecast(df: pd.DataFrame, horizon_days: int, model_name: str = "Naive") -> pd.DataFrame:
    """Simple exponential smoothing fallback."""
    alpha = 0.3
    ts = df["daily_revenue"].values
    level = ts[0]
    for v in ts[1:]:
        level = alpha * v + (1 - alpha) * level

    noise_std = ts.std() * 0.05
    forecasts = [level + i * (ts[-1] - ts[0]) / max(len(ts), 1) for i in range(1, horizon_days + 1)]
    forecasts = np.array(forecasts)
    future_dates = pd.date_range(
        start=df["event_date"].iloc[-1] + timedelta(days=1),
        periods=horizon_days, freq="D"
    )
    return pd.DataFrame({
        "date":         future_dates,
        "forecast":     forecasts,
        "lower_95":     forecasts - 1.96 * noise_std,
        "upper_95":     forecasts + 1.96 * noise_std,
        "model":        model_name,
        "generated_at": datetime.now().isoformat(),
    })


# ── Model comparison ──────────────────────────────────────────────────────────
def evaluate_models(df: pd.DataFrame, test_days: int = 14) -> dict:
    """Walk-forward evaluation — train on first N-test_days, test on last test_days."""
    train = df.iloc[:-test_days]
    test  = df.iloc[-test_days:]
    actual = test["daily_revenue"].values

    results = {}
    for name, fn in [("ARIMA", forecast_arima), ("Prophet", forecast_prophet), ("LSTM", forecast_lstm)]:
        try:
            fc = fn(train, horizon_days=test_days)
            preds = fc["forecast"].values[:len(actual)]
            mae   = float(np.mean(np.abs(preds - actual)))
            rmse  = float(np.sqrt(np.mean((preds - actual) ** 2)))
            mape  = float(np.mean(np.abs((preds - actual) / np.maximum(actual, 1))) * 100)
            results[name] = {"MAE": round(mae, 2), "RMSE": round(rmse, 2), "MAPE_%": round(mape, 2)}
            logger.info(f"  {name}: MAE={mae:.0f} RMSE={rmse:.0f} MAPE={mape:.1f}%")
        except Exception as e:
            results[name] = {"error": str(e)}

    best_model = min(
        {k: v for k, v in results.items() if "MAPE_%" in v},
        key=lambda k: results[k]["MAPE_%"],
        default="ARIMA"
    )
    results["best_model"] = best_model
    return results


# ── Inventory demand forecast ─────────────────────────────────────────────────
def forecast_inventory_demand(store_id: Optional[str] = None, horizon_days: int = 14) -> pd.DataFrame:
    """Forecast units needed per store for inventory planning."""
    df = load_daily_sales(store_id)
    df["units"] = df["transaction_count"] * 2.1  # avg units per transaction

    unit_df = df.rename(columns={"units": "daily_revenue"})
    fc = forecast_arima(unit_df, horizon_days)
    fc.rename(columns={"forecast": "predicted_units"}, inplace=True)
    fc["restock_quantity"] = (fc["predicted_units"] * 1.2).round().astype(int)  # 20% buffer
    return fc


# ── Main runner ───────────────────────────────────────────────────────────────
def run_forecasting_pipeline(horizon_days: int = 30) -> None:
    logger.info("Starting RetailPulse Forecasting Pipeline...")
    df = load_daily_sales()
    logger.info(f"Loaded {len(df)} days of sales data")

    # Run all models
    logger.info("Running ARIMA...")
    arima_fc   = forecast_arima(df, horizon_days)
    logger.info("Running Prophet...")
    prophet_fc = forecast_prophet(df, horizon_days)
    logger.info("Running LSTM...")
    lstm_fc    = forecast_lstm(df, horizon_days)

    # Combine forecasts
    combined = pd.concat([arima_fc, prophet_fc, lstm_fc], ignore_index=True)
    combined_path = f"{FORECAST_OUTPUT}/combined_forecast_{datetime.now().strftime('%Y%m%d')}.csv"
    combined.to_csv(combined_path, index=False)
    logger.info(f"Combined forecast saved: {combined_path}")

    # Evaluate
    logger.info("Evaluating models...")
    eval_results = evaluate_models(df, test_days=min(14, len(df) // 4))
    eval_path = f"{FORECAST_OUTPUT}/model_evaluation_{datetime.now().strftime('%Y%m%d')}.json"
    with open(eval_path, "w") as f:
        json.dump(eval_results, f, indent=2)
    logger.info(f"Evaluation saved: {eval_path}")
    logger.info(f"Best model: {eval_results.get('best_model','N/A')}")

    # Inventory demand forecast
    inv_fc = forecast_inventory_demand(horizon_days=14)
    inv_path = f"{FORECAST_OUTPUT}/inventory_demand_forecast.csv"
    inv_fc.to_csv(inv_path, index=False)
    logger.info(f"Inventory forecast saved: {inv_path}")

    logger.info("Forecasting pipeline complete.")
    return {"arima": arima_fc, "prophet": prophet_fc, "lstm": lstm_fc, "evaluation": eval_results}


if __name__ == "__main__":
    run_forecasting_pipeline(horizon_days=30)
