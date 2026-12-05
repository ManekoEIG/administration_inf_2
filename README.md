# Лабораторная работа №3 — Kafka для двух сервисов

**Для запуска:**
```bash
docker compose up --build -d
```

**Адреса после запуска:**

| Компонент | Адрес |
| :--- | :--- |
| `user-service` (Producer) | http://localhost:8000 |
| `picker-service-1` (Consumer) | http://localhost:8001 |
| Kafka UI | http://localhost:8080 |
| Prometheus | http://localhost:9090 |
| Grafana (`admin` / `admin`) | http://localhost:3000 |

---

## 1. Сервисы

Мы написали два небольших HTTP-сервиса на **Python (FastAPI + aiokafka)** и упаковали каждый в свой Docker-образ. Все параметры подключения вынесли в переменные окружения: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID`, `INSTANCE_NAME`, `PROCESS_DELAY_SEC`.

### `user-service` (Producer)

При старте сервиса через `lifespan` инициализируется `AIOKafkaProducer`. На веб-странице (`http://localhost:8000`) мы сделали кнопку **«Создать заказ»**, которая отправляет `POST /api/orders`, генерирует уникальный `orderId` (UUID), пишет событие в топик `orders` и выводит на экран присвоенные брокером `partition` и `offset`.

```python
order_id = str(uuid.uuid4())
order = {"orderId": order_id, "items": random.sample(PRODUCTS, k=random.randint(2, 4))}
meta = await producer.send_and_wait(topic=KAFKA_TOPIC, key=order_id, value=order)
```

`send_and_wait()` дожидается подтверждения записи от брокера, чтобы вернуть точные `partition` и `offset`. В качестве ключа сообщения мы передали `orderId`: Kafka вычисляет хэш ключа и гарантирует, что все события по одному заказу попадут в одну и ту же партицию с сохранением порядка.

![Страница user-service](media/user-service.png)

### `picker-service` (Consumer)

В фоновой задаче `consume_loop()` мы создали `AIOKafkaConsumer`, подписались на топик `orders` в составе consumer-группы `picker-group` и запустили бесконечный цикл чтения через `getmany()`. Каждая запись «собирается» с паузой (`PROCESS_DELAY_SEC = 2` сек), после чего вызывается ручной `commit()` (гарантия доставки **at-least-once**).

```python
consumer = AIOKafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_SERVERS,
    group_id=KAFKA_GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)
```

Чтение из Kafka вынесено в отдельный фоновый `asyncio.Task`, чтобы консьюмер непрерывно поддерживал heartbeat с координатором группы и не провоцировал ребалансировки при обновлении страницы (`http://localhost:8001`). HTTP-эндпоинт `GET /` только отдаёт уже накопленный в памяти список обработанных заказов вместе с `INSTANCE_NAME` и списком назначенных партиций.

![Страница picker-service](media/picker-service-1.png)

### `Dockerfile`

Одинаковый для обоих сервисов — на базе `python:3.11-slim`, с установкой зависимостей из `requirements.txt` и запуском `uvicorn` на порту `8000`:

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py .
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
```

---

## 2. Kafka и сервисы через `docker-compose.yml`

Всю инфраструктуру мы описали декларативно в `docker-compose.yml`. Брокер Kafka работает в режиме **KRaft** (`KAFKA_PROCESS_ROLES: broker,controller`) без ZooKeeper, а топик `orders` создаётся контейнером `kafka-init` после прохождения `healthcheck` брокером:

```yaml
  kafka-init:
    image: apache/kafka:3.8.0
    depends_on:
      kafka:
        condition: service_healthy
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
          --topic orders --bootstrap-server kafka:9092 \
          --partitions 1 --replication-factor 1
```

Контейнеры общаются внутри сети Docker Compose по имени сервиса `kafka:9092` (а не `localhost:9092`, так как внутри контейнера `localhost` указывает на сам контейнер).

---

## 3. Kafka UI

Для визуального контроля кластера мы добавили в `docker-compose.yml` веб-интерфейс `kafka-ui`:

```yaml
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
```

На `http://localhost:8080` мы проверили кластер `local`, топик `orders`, его партиции и группу потребителей `picker-group`.

![Kafka UI — сообщения топика orders](media/kafka-ui-topic.png)

---

## 4. Бизнес-ситуации через конфигурацию

### Ситуация 1. Подготовка к распродаже и попытка отката партиций

* **Проблема:** Изначально топик `orders` создан с 1 партицией. В Kafka одну партицию внутри одной consumer-группы может читать только один потребитель, поэтому при всплеске заказов во время распродажи параллельная обработка невозможна.
* **Решение через конфиг:** В блоке `kafka-init` файла `docker-compose.yml` мы добавили декларативную команду `--alter` (так как `--create --if-not-exists` не меняет уже существующий топик) и переприменили конфиг через `docker compose up -d`:
  ```yaml
        /opt/kafka/bin/kafka-topics.sh --alter \
          --topic orders --bootstrap-server kafka:9092 \
          --partitions 3 || true
  ```
* **Результат:** В Kafka UI у топика `orders` стало **3 партиции (`0`, `1`, `2`)**, и новые заказы начали распределяться между ними по хэшу ключа `orderId`.

![Kafka UI — 3 партиции топика orders](media/kafka-ui-3-partitions.png)

* **Попытка уменьшить партиции обратно до 1:** После окончания распродажи мы убрали лишних сборщиков из `docker-compose.yml`, но уменьшить количество партиций существующего топика **невозможно** (Kafka отклоняет запрос с ошибкой `InvalidPartitionsException`). Партиция — это неизменяемый append-only лог на диске, а целевая партиция вычисляется по остатку от деления хэша ключа на количество партиций (`hash(key) % N`). Уменьшение числа партиций сломало бы маршрутизацию по ключу и целостность смещений. Единственный способ уменьшить число партиций — создать новый топик и переключить сервисы на него.

### Ситуация 2. Масштабирование сборщиков и превышение числа партиций

Мы раскомментировали в `docker-compose.yml` экземпляры `picker-service-2` (`:8002`), `picker-service-3` (`:8003`) и `picker-service-4` (`:8004`) с одинаковым `KAFKA_GROUP_ID: picker-group`, но разными `INSTANCE_NAME`.

* **2 и 3 сборщика на 3 партиции:** Произошла ребалансировка, и заказы равномерно распределились между экземплярами.
* **4 сборщика > 3 партиций:** Трое сборщиков разобрали партиции (`picker-1` — партиция `0`, `picker-3` — партиция `1`, `picker-4` — партиция `2`), а четвёртый экземпляр (`picker-2`) штатно подключился к группе, но остался в горячем резерве со статусом **`Назначенные партиции: нет (простой)`**.

![Масштабирование сборщиков и простой лишнего экземпляра](media/pickers-scaling.jpg)

Максимальный параллелизм внутри одной consumer-группы жёстко равен числу партиций. Если один из активных сборщиков упадёт, сработает ребалансировка, и резервный экземпляр автоматически подхватит его партицию.

### Ситуация 3. Сборщик упал во время деплоя

Мы остановили контейнер сборщика командой `docker compose stop picker-service-1` и создали 5 заказов через `user-service`.

1. `user-service` продолжил принимать заказы без ошибок.
2. В Kafka UI в разделе **Consumers → picker-group** группа перешла в статус `EMPTY` (`Members: 0`), а показатель **Consumer Lag** вырос до `5` — сообщения сохранились в партициях топика.
3. После запуска сборщика (`docker compose start picker-service-1`) произошла ребалансировка, он вычитал все 5 накопленных заказов начиная с последнего закоммиченного `offset`, и `lag` вернулся к `0`.

![Рост Consumer Lag при остановке сборщика](media/kafka-ui-lag.png)

Продюсеру не важно, запущены ли консьюмеры — он пишет в лог брокера, а Kafka работает как надёжный буфер и хранит сообщения до истечения `retention`.

---

## 5. Бизнес-ситуации через Kafka UI и Retention

### Ситуация 4. Разбор жалобы на конкретный заказ

Мы создали заказ с `Order ID: 8bb27b49-8472-4a4e-ba99-9362f9376a6c` (`Partition: 2 | Offset: 3`). В Kafka UI мы открыли **Topics → orders → Messages**, нашли это сообщение по ключу `orderId` и проверили позицию группы `picker-group` для партиции `2`: `Current Offset` оказался больше `3` (`Lag = 0`), что подтвердило успешную обработку заказа сборщиком.

![Поиск конкретного заказа в Kafka UI](media/kafka-ui-message-search.png)

### Ситуация 5. Пересчёт истории для аналитики

Мы остановили сборщик (`docker compose stop picker-service-1`), в Kafka UI открыли **Consumers → picker-group → Reset Offsets**, выбрали топик `orders`, режим **`EARLIEST`** и отметили все партиции (`0, 1, 2`). После запуска `docker compose start picker-service-1` сборщик заново обработал всю историю заказов с `offset = 0`.

![Сброс смещений и пересчёт истории](media/kafka-ui-reset-offsets.gif)

В отличие от классической очереди (RabbitMQ), которая удаляет сообщение сразу после `ack`, Kafka хранит события в логе в течение срока `retention`, а группа хранит лишь указатель чтения (`offset`), который можно сдвинуть назад.

### Ситуация 6. Очистка диска по политике Retention

В `docker-compose.yml` мы уменьшили время хранения сообщений до 15 секунд (`KAFKA_LOG_RETENTION_MS: 15000`, `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS: 5000`) и применили конфиг через `docker compose up -d`. После создания нескольких заказов и ожидания ~20 секунд счётчик сообщений в топике `orders` обнулился — фоновый процесс очистки сегментов Kafka удалил просроченные данные независимо от факта их прочтения.

---

## 6. Мониторинг и алерты

### Экспорт метрик и дашборд Grafana

Для сбора метрик брокера и consumer-групп мы подняли **`kafka-exporter`** (`:9308`), настроили его опрос в **`Prometheus`** (`:9090`) каждые `5s` и собрали дашборд в **`Grafana`** (`:3000`). На панели выведены:
* **Consumer Group Lag по партициям:** `sum(kafka_consumergroup_lag{consumergroup="picker-group"}) by (partition)` — показывает всплески отставания при остановке сборщика и быстрое разгребание очереди после запуска.
* **Скорость поступления сообщений:** `rate(kafka_topic_partition_current_offset{topic="orders"}[1m])` — отражает входящую нагрузку от `user-service` по партициям `0, 1, 2`.

![Дашборд мониторинга Grafana](media/grafana-dashboard.png)

### Обоснование трёх алертов

| Метрика / Условие | Что ловит | Чем грозит |
| :--- | :--- | :--- |
| `sum(kafka_consumergroup_lag{consumergroup="picker-group"}) > 50` | Устойчивый рост отставания потребителей (сборщики не справляются с потоком или упали) | Заказы скапливаются в топике без обработки — задержки сборки и доставки клиентам |
| `sum(kafka_topic_partition_under_replicated_partition) > 0` | Партиции, у которых число реплик в ISR меньше `replication.factor` *(на 1 брокере всегда 0, выбрано для многоброкерного кластера)* | Снижение отказоустойчивости — при падении лидера партиции возможна потеря данных или отказ записи |
| `kafka_brokers < 1` (или `up{job="kafka"} == 0`) | Падение узла брокера Kafka или потерю связи с ним | Полная остановка приёма и обработки заказов во всей системе |

---

## Возникшие трудности

* **`kafka-init` падал с `exit 1` при повторном запуске.** После раскомментирования `--alter --partitions 3` повторный запуск `docker compose up -d` завершался с `InvalidPartitionsException`, так как у топика уже было 3 партиции, и `depends_on: condition: service_completed_successfully` блокировал старт сервисов. **Решение:** добавили `|| true` в конце команды `--alter`, сделав инициализацию полностью идемпотентной.
* **Неактивная кнопка `Reset Offsets` в Kafka UI.** При попытке сбросить смещения для группы `picker-group` кнопка оставалась заблокированной, несмотря на выбранный `EARLIEST`. **Решение:** сначала остановили активный консьюмер (`docker compose stop picker-service-1`), а затем явно выбрали все партиции (`0, 1, 2`) в выпадающем списке `Partitions`.

---

## Итог

Вдвоём подняли с нуля асинхронный конвейер обработки заказов на базе Kafka в режиме KRaft, развернули два сервиса на Python, протестировали масштабирование по партициям, падение потребителя, сброс `offset` и очистку лога по `retention` через Kafka UI, а также прикрутили сбор метрик в Prometheus и Grafana. Лаба показалась более интуивной и понятной, такак уже паработали с графаной и не пришлось разбираться в мониторинге и графика. Сделали за один день, принце для понимания самой кафки очень не плохая и наглаядная. Особо рассказать не чего, такак. Самое трудное, это было распредлеть все сборщины реплики на одном экране. Впринцепе лаборотораня прошла в очень упрощёенном режиме, по сравнению с другими 




