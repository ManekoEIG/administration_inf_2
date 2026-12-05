import os
import json
import uuid
import random
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from aiokafka import AIOKafkaProducer

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")

producer: AIOKafkaProducer = None
PRODUCTS = ["Молоко", "Хлеб", "Яблоки", "Сыр", "Кофе", "Макароны", "Шоколад"]


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    await producer.start()
    yield
    await producer.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
async def index():
    return f"""
    <!DOCTYPE html>
    <html lang="ru">
    <head>
        <meta charset="UTF-8">
        <title>User Service — Оформление заказов</title>
        <style>
            body {{ font-family: sans-serif; max-width: 780px; margin: 40px auto; background: #f8fafc; }}
            button {{ padding: 12px 22px; font-size: 16px; background: #2563eb; color: #fff; border: none; border-radius: 8px; cursor: pointer; }}
            button:hover {{ background: #1d4ed8; }}
            .card {{ background: #fff; padding: 14px; margin-top: 12px; border-radius: 8px; border-left: 5px solid #2563eb; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }}
            .meta {{ color: #059669; font-weight: bold; margin-top: 6px; font-family: monospace; }}
        </style>
    </head>
    <body>
        <h1>🛒 Сервис пользователя (Producer)</h1>
        <p>Брокер: <b>{KAFKA_SERVERS}</b> | Топик: <b>{KAFKA_TOPIC}</b></p>
        <button onclick="createOrder()">Создать заказ</button>
        <div id="log"></div>

        <script>
            async function createOrder() {{
                const res = await fetch('/api/orders', {{ method: 'POST' }});
                const data = await res.json();
                const log = document.getElementById('log');
                const div = document.createElement('div');
                div.className = 'card';
                div.innerHTML = `
                    <div><b>Order ID:</b> <code>${{data.order.orderId}}</code></div>
                    <div><b>Товары:</b> ${{data.order.items.join(', ')}}</div>
                    <div class="meta">Partition: ${{data.partition}} | Offset: ${{data.offset}}</div>
                `;
                log.prepend(div);
            }}
        </script>
    </body>
    </html>
    """


@app.post("/api/orders")
async def create_order():
    order_id = str(uuid.uuid4())
    order = {
        "orderId": order_id,
        "items": random.sample(PRODUCTS, k=random.randint(2, 4)),
    }
    meta = await producer.send_and_wait(topic=KAFKA_TOPIC, key=order_id, value=order)
    return {
        "order": order,
        "partition": meta.partition,
        "offset": meta.offset,
    }
