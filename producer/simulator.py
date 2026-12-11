import random
import time
from datetime import datetime, timezone

from schema import CryptoTick


BASE_PRICES = {
    "BTCUSDT": 95000.0,
    "ETHUSDT": 3500.0,
    "SOLUSDT": 180.0,
    "BNBUSDT": 650.0,
    "XRPUSDT": 2.5
}


def generate_ticks(symbols, interval=1.0):
    prices = BASE_PRICES.copy()
    trade_id = time.time_ns()

    while True:
        for symbol in symbols:
            trade_id += 1

            change = random.uniform(-0.002, 0.002)
            prices[symbol] *= (1 + change)

            now = datetime.now(timezone.utc)

            tick = CryptoTick(
                trade_id=trade_id,
                symbol=symbol,
                price=round(prices[symbol], 6),
                quantity=round(
                    random.uniform(0.001, 5), 6
                ),
                event_time=now,
                ingestion_time=now,
                is_buyer_maker=random.choice(
                    [True, False]
                ),
                source="simulator"
            )

            yield tick

        time.sleep(interval)


if __name__ == "__main__":
    for tick in generate_ticks(list(BASE_PRICES)):
        print(tick.model_dump_json(), flush=True)
