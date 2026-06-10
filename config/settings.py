"""
Central configuration for the trading signal system.
Override any value via environment variables.
"""

import os

# ── Symbols to track ──────────────────────────────────────────────────────────
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT").split(",")

# ── Kafka ─────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW         = os.getenv("KAFKA_TOPIC_RAW", "raw_ticks")
KAFKA_TOPIC_FEATURES    = os.getenv("KAFKA_TOPIC_FEATURES", "feature_vectors")
KAFKA_TOPIC_SIGNALS     = os.getenv("KAFKA_TOPIC_SIGNALS", "trading_signals")
KAFKA_CONSUMER_GROUP    = os.getenv("KAFKA_CONSUMER_GROUP", "signal-pipeline")

# ── Redis ─────────────────────────────────────────────────────────────────────
REDIS_HOST             = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT             = int(os.getenv("REDIS_PORT", 6379))
REDIS_TICK_BUFFER_SIZE = int(os.getenv("REDIS_TICK_BUFFER_SIZE", 1000))  # ticks per symbol

# ── Feature Engineering ───────────────────────────────────────────────────────
WINDOW_SIZES      = [10, 20, 50]        # rolling window sizes (in ticks)
PREDICTION_HORIZON = 5                  # minutes ahead to predict
LABEL_THRESHOLD   = 0.003              # 0.3% price move = BUY/SELL signal

# ── Model ─────────────────────────────────────────────────────────────────────
MODEL_PATH        = os.getenv("MODEL_PATH", "model/artifacts/xgb_model.pkl")
FEATURE_COLS_PATH = os.getenv("FEATURE_COLS_PATH", "model/artifacts/feature_cols.json")

# ── API ───────────────────────────────────────────────────────────────────────
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", 8000))