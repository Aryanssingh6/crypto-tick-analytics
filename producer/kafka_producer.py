import os
import logging
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv

from simulator import generate_ticks
from binance_client import stream_binance

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_LOCAL_BOOTSTRAP_SERVERS", "localhost:9092"
)

TOPIC = os.getenv("KAFKA_TOPIC", "raw_ticks")

SYMBOLS = os.getenv(
    "CRYPTO_SYMBOLS",
    "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT"
).split(",")

INTERVAL = float(os.getenv("SIMULATOR_INTERVAL", "1"))

DATA_SOURCE = os.getenv("DATA_SOURCE", "simulator")

BINANCE_WS_URL = os.getenv(
    "BINANCE_WS_URL",
    "wss://stream.binance.com:9443/stream"
)

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": "crypto-tick-producer",
    "acks": "all",
    "enable.idempotence": True,
    "retries": 5,
    "retry.backoff.ms": 500,
    "delivery.timeout.ms": 30000,
    "compression.type": "lz4",
    "linger.ms": 10
})


def delivery_report(err, msg):
    if err is not None:
        logger.error("Delivery failed: %s", err)
    else:
        logger.info(
            "Published | Symbol: %s | Partition: %s | Offset: %s",
            msg.key().decode(),
            msg.partition(),
            msg.offset()
        )


def publish_tick(tick):
    while True:
        try:
            producer.produce(
                topic=TOPIC,
                key=tick.symbol.encode("utf-8"),
                value=tick.model_dump_json().encode("utf-8"),
                callback=delivery_report
            )
            producer.poll(0)
            break

        except BufferError:
            logger.warning("Queue full. Waiting...")
            producer.poll(1)


def main():
    logger.info("Crypto Kafka Producer started")
    logger.info("Broker: %s", BOOTSTRAP_SERVERS)
    logger.info("Topic: %s", TOPIC)

    try:
        if DATA_SOURCE == "binance":
            ticks = stream_binance(
                SYMBOLS,
                BINANCE_WS_URL,
                INTERVAL
            )
        else:
            ticks = generate_ticks(SYMBOLS, INTERVAL)

        for tick in ticks:
            publish_tick(tick)

    except KeyboardInterrupt:
        logger.info("Stopping producer...")

    finally:
        remaining = producer.flush(30)

        if remaining:
            logger.error("%s messages not delivered", remaining)
        else:
            logger.info("Producer queue flushed")


if __name__ == "__main__":
    main()
