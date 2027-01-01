import os
import asyncio
import json
import websockets
from confluent_kafka import Producer
from parse import parse

p = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")})
URL = "wss://ws-feed.exchange.coinbase.com"
SUB = {
    "type": "subscribe",
    "product_ids": ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "ADA-USD", "AVAX-USD"],
    "channels": ["matches", "heartbeats"],
}


async def main():
    async for ws in websockets.connect(URL):
        try:
            await ws.send(json.dumps(SUB))
            async for msg in ws:
                t = parse(msg)
                if t:
                    p.produce(
                        "trades_raw",
                        key=t["product_id"],
                        value=json.dumps(t),
                    )
                    p.poll(0)
        except websockets.ConnectionClosed:
            continue
        finally:
            p.flush(5)


asyncio.run(main())
