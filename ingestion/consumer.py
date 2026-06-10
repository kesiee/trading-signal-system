import json
import signal
import logging
from kafka import KafkaConsumer
import redis

from config.settings import (
    KAFKA_TOPIC_RAW,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    REDIS_HOST,
    REDIS_PORT,
    REDIS_TICK_BUFFER_SIZE,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

consumer = None
redis_client = None
running = True


def push_to_buffer(r, candle):
    """Push candle to Redis rolling buffer for a symbol."""
    symbol = candle.get("symbol")
    if not symbol:
        logger.warning("Candle missing symbol field")
        return

    key = f"ticks:{symbol}"
    pipe = r.pipeline()
    pipe.rpush(key, json.dumps(candle))
    pipe.ltrim(key, -REDIS_TICK_BUFFER_SIZE, -1)
    pipe.execute()


def shutdown_handler(signum, frame):
    """Graceful shutdown on SIGINT/SIGTERM."""
    global running
    logger.info(f"Received signal {signum}, shutting down gracefully...")
    running = False


def main():
    """Main consumer loop."""
    global consumer, redis_client, running
    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    # Initialize Kafka consumer
    consumer = KafkaConsumer(
        KAFKA_TOPIC_RAW,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )

    # Initialize Redis client
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
    )

    logger.info("Consumer started, listening for messages...")
    message_count = {}

    try:
        for message in consumer:
            if not running:
                break

            candle = message.value
            symbol = candle.get("symbol")
            push_to_buffer(redis_client, candle)

            # Log every 10 candles per symbol to avoid spam
            message_count[symbol] = message_count.get(symbol, 0) + 1
            if message_count[symbol] % 10 == 0:
                logger.info(f"Processed {message_count[symbol]} candles for {symbol}")

    except Exception as e:
        logger.error(f"Error in consumer loop: {e}")
    finally:
        if consumer:
            consumer.close()
        logger.info("Consumer shutdown complete")


if __name__ == "__main__":
    main()