import base64
import json
import threading
import time
import uuid
import os

from flask import Flask, jsonify, render_template, request
from kafka import KafkaConsumer, KafkaProducer

app = Flask(__name__)

# Kafka configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    max_request_size=10485760,
)

# Словарь для хранения результатов
results = {}

# Слушает результаты от воркеров
def result_consumer():
    consumer = KafkaConsumer(
        "diagnosis-results",
        bootstrap_servers=[KAFKA_BROKER],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        group_id="api-results-group",
        auto_offset_reset='latest'
    )

    for message in consumer:
        result = message.value
        task_id = result["task_id"]
        results[task_id] = result
        print(f"Получен результат для задачи {task_id}")


# Запускаем consumer в отдельном потоке
threading.Thread(target=result_consumer, daemon=True).start()


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/diagnose", methods=["POST"])
def diagnose():
    # Отправка запроса на диагностику
    if "image" not in request.files:
        return jsonify({"error": "Нет изображения"}), 400

    file = request.files["image"]
    joint_type = request.form.get("joint_type", "shoulder")

    # Генерируем ID задачи
    task_id = str(uuid.uuid4())

    # Читаем и кодируем изображение
    image_data = file.read()
    image_base64 = base64.b64encode(image_data).decode("utf-8")

    # Отправляем в Kafka
    message = {
        "task_id": task_id,
        "joint_type": joint_type,
        "image_base64": image_base64,
        "timestamp": time.time(),
    }

    producer.send("diagnosis-requests", value=message)
    producer.flush()

    # Сохраняем статус
    results[task_id] = {"status": "pending"}

    print(f"Отправлена задача {task_id} ({joint_type})")

    return jsonify({"task_id": task_id, "status": "pending"})


@app.route("/api/result/<task_id>", methods=["GET"])
def get_result(task_id):
    # Получение результата диагностики
    if task_id not in results:
        return jsonify({"error": "Задача не найдена"}), 404

    return jsonify(results[task_id])


if __name__ == "__main__":
    print(f"Запуск API Gateway на порту 5000")
    print(f"Kafka broker: {KAFKA_BROKER}")
    app.run(host="0.0.0.0", port=5000, debug=False, threaded=True)