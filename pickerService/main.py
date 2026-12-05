import os
import json
import asyncio
from datetime import datetime
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from aiokafka import AIOKafkaConsumer

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "picker-group")
INSTANCE_NAME = os.getenv("INSTANCE_NAME", "picker-1")
PROCESS_DELAY_SEC = float(os.getenv("PROCESS_DELAY_SEC", "2"))

processed_orders = []
assigned_partitions = []


async def consume_loop():
    global assigned_partitions
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    await consumer.start()
    try:
        while True:
            assigned_partitions = sorted([tp.partition for tp in consumer.assignment()])
            result = await consumer.getmany(timeout_ms=500)
            for tp, messages in result.items():
                for msg in messages:
                    await asyncio.sleep(PROCESS_DELAY_SEC)
                    await consumer.commit()
                    processed_orders.insert(
                        0,
                        {
                            "time": datetime.now().strftime("%H:%M:%S"),
                            "instance": INSTANCE_NAME,
                            "orderId": msg.value.get("orderId"),
                            "items": msg.value.get("items", []),
                            "partition": msg.partition,
                            "offset": msg.offset,
                        },
                    )
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(consume_loop())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
async def index():
    return f"""
    <!DOCTYPE html>
    <html lang="ru">
    <head>
        <meta charset="UTF-8">
        <title>Picker Service — {INSTANCE_NAME}</title>
        <style>
            body {{ font-family: sans-serif; max-width: 780px; margin: 40px auto; background: #f0fdf4; }}
            .badge {{ background: #16a34a; color: #fff; padding: 4px 10px; border-radius: 6px; }}
            .card {{ background: #fff; padding: 14px; margin-top: 12px; border-radius: 8px; border-left: 5px solid #16a34a; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }}
            .meta {{ color: #15803d; margin-top: 6px; font-family: monospace; font-weight: bold; }}
        </style>
    </head>
    <body>
        <h1>📦 Сервис сборщика: <span class="badge">{INSTANCE_NAME}</span></h1>
        <p>Группа: <b>{KAFKA_GROUP_ID}</b> | Топик: <b>{KAFKA_TOPIC}</b> | Назначенные партиции: <b id="parts">...</b></p>
        <div id="orders"></div>

        <script>
            async function refresh() {{
                const res = await fetch('/api/status');
                const data = await res.json();
                document.getElementById('parts').innerText = data.partitions.length ? data.partitions.join(', ') : 'нет (простой)';
                const container = document.getElementById('orders');
                container.innerHTML = data.orders.map(o => `
                    <div class="card">
                        <div><b>[${{o.time}}] Экземпляр: ${{o.instance}}</b> — Заказ <code>${{o.orderId}}</code></div>
                        <div>Товары: ${{o.items.join(', ')}}</div>
                        <div class="meta">Partition: ${{o.partition}} | Offset: ${{o.offset}}</div>
                    </div>
                `).join('');
            }}
            setInterval(refresh, 1000);
            refresh();
        </script>
    </body>
    </html>
    """


@app.get("/api/status")
async def status():
    return {"partitions": assigned_partitions, "orders": processed_orders}
