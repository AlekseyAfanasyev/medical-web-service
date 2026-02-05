import json
import os

from kafka import KafkaConsumer, KafkaProducer

# Kafka configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')

# Kafka Consumer - слушает входящие запросы
consumer = KafkaConsumer(
    "diagnosis-requests",
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    group_id="orchestrator-group",
    auto_offset_reset='latest'
)

# Kafka Producer - отправляет в нужную очередь
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    max_request_size=10485760,
)

# Таблица маршрутизации
ROUTES = {"shoulder": "shoulder-queue", "knee": "knee-queue"}

print("Orchestrator запущен. Ожидание запросов...")
print(f"Kafka broker: {KAFKA_BROKER}")

for message in consumer:
    data = message.value
    task_id = data["task_id"]
    joint_type = data["joint_type"]

    # Определяем куда отправить
    target_queue = ROUTES.get(joint_type, "shoulder-queue")

    # Отправляем в нужную очередь
    producer.send(target_queue, value=data)
    producer.flush()

    print(f"Задача {task_id} - {joint_type} - {target_queue}")