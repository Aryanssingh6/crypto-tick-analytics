import json
import logging
import time

from datetime import datetime, timezone

import websocket
import certifi
import ssl
from pydantic import ValidationError

from schema import CryptoTick
from simulator import generate_ticks

logger = logging.getLogger(__name__)


def stream_binance(symbols, base_url, interval=1.0):

    streams = "/".join(
        f"{symbol.lower()}@trade"
        for symbol in symbols
    )

    url = f"{base_url}?streams={streams}"

    failures = 0
    max_retries = 3

    while failures < max_retries:

        ws = None

        try:
            logger.info("Connecting to Binance WebSocket")

            ws = websocket.create_connection(
                url,
                timeout=15,
                sslopt={
                    "ca_certs": certifi.where(),
                    "cert_reqs": ssl.CERT_REQUIRED
                }
            )

            logger.info("Binance connected successfully")

            while True:

                message = ws.recv()

                if not message:
                    raise ConnectionError(
                        "WebSocket connection closed"
                    )

                try:
                    payload = json.loads(message)
                    trade = payload.get("data", payload)

                    if trade.get("e") != "trade":
                        continue

                    tick = CryptoTick(
                        trade_id=trade["t"],
                        symbol=trade["s"],
                        price=float(trade["p"]),
                        quantity=float(trade["q"]),
                        event_time=datetime.fromtimestamp(
                            trade["T"] / 1000,
                            tz=timezone.utc
                        ),
                        ingestion_time=datetime.now(
                            timezone.utc
                        ),
                        is_buyer_maker=trade["m"],
                        source="binance"
                    )

                except (
                    ValidationError,
                    ValueError,
                    KeyError,
                    TypeError
                ) as error:

                    logger.warning(
                        "Invalid trade skipped: %s",
                        error
                    )
                    continue

                failures = 0
                yield tick

        except (
            websocket.WebSocketException,
            OSError
        ) as error:

            failures += 1

            logger.warning(
                "Binance connection failed (%s/%s): %s",
                failures,
                max_retries,
                error
            )

            if failures < max_retries:
                time.sleep(2 ** failures)

        finally:
            if ws is not None:
                ws.close()

    logger.warning(
        "Binance unavailable. Switching to simulator."
    )

    yield from generate_ticks(symbols, interval)
