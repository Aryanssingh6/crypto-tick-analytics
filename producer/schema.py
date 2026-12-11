from pydantic import BaseModel, Field
from typing import Literal
from datetime import datetime


class CryptoTick(BaseModel):
    trade_id: int = Field(ge=0)
    symbol: Literal[
        "BTCUSDT",
        "ETHUSDT",
        "SOLUSDT",
        "BNBUSDT",
        "XRPUSDT"
    ]
    price: float = Field(gt=0, allow_inf_nan=False)
    quantity: float = Field(gt=0, allow_inf_nan=False)
    event_time: datetime
    ingestion_time: datetime
    is_buyer_maker: bool
    source: Literal["binance", "simulator"]
