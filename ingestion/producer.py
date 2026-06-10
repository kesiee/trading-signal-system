import asyncio
import json
import logging
import signal
import sys
from datetime import datetime, timezone

import websockets
from kafka import KafkaProducer

from config.settings import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_RAW, SYMBOLS

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("producer")


def build_stream_url(symbols: list) -> str:
    # Futures kline stream: fstream.binance.com with continuousKline_1m
    streams = "/".join([f"{symbol.lower()}_perpetual@continuousKline_1m" for symbol in symbols])
    return f"wss://fstream.binance.com/stream?streams={streams}"


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )


def parse_kline(raw: dict) -> dict:
    # Extract kline data from futures stream
    data = raw["data"]
    k = data["k"]
    return {
        "symbol": data["ps"],
        "interval": k["i"],
        "open": float(k["o"]),
        "high": float(k["h"]),
        "low": float(k["l"]),
        "close": float(k["c"]),
        "volume": float(k["v"]),
        "trades": k["n"],
        "is_closed": k["x"],
        "kline_start": k["t"],
        "kline_close": k["T"],
        "timestamp": datetime.fromtimestamp(k["T"] / 1000, tz=timezone.utc).isoformat()
    }


async def stream(producer: KafkaProducer, symbols: list):
    url = build_stream_url(symbols)
    
    while True:
        try:
            async with websockets.connect(url) as ws:
                logger.info("Connected to Binance futures stream")
                async for message in ws:
                    raw = json.loads(message)
                    kline = parse_kline(raw)
                    
                    # Only process closed candles
                    if not kline["is_closed"]:
                        continue
                    
                    producer.send(KAFKA_TOPIC_RAW, key=kline["symbol"], value=kline)
                    logger.info(f"{kline['symbol']} - Close: {kline['close']}")

        except websockets.ConnectionClosed as e:
            logger.warning(f"Connection closed: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"Unexpected error: {e}. Reconnecting in 10s...")
            await asyncio.sleep(10)


def main():
    producer = create_producer()

    def shutdown(sig, frame):
        logger.info("Shutting down...")
        producer.flush()
        producer.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    asyncio.run(stream(producer, SYMBOLS))


if __name__ == "__main__":
    main()