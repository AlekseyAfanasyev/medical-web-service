import base64
import datetime
import io
import json
import time
import uuid

from kafka import KafkaProducer
from PIL import Image

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"], value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def create_fake_image():
    # Создаём простое серое изображение 320x320
    img = Image.new("RGB", (320, 320), color=(128, 128, 128))

    # Конвертируем в base64
    buffer = io.BytesIO()
    img.save(buffer, format="JPEG")
    image_base64 = base64.b64encode(buffer.getvalue()).decode("utf-8")

    return image_base64


# Отправляет тестовый запрос в систему
def send_test_request(joint_type, task_name, task_number=None):
    task_id = str(uuid.uuid4())

    message = {
        "task_id": task_id,
        "joint_type": joint_type,
        "image_base64": create_fake_image(),
        "timestamp": time.time(),
        "test_name": task_name,
        "task_number": task_number,
    }

    if task_number is not None:
        print(f"Отправка: {task_name} [№{task_number}] (ID: {task_id[:8]}...) - {joint_type}")
    else:
        print(f"Отправка: {task_name} (ID: {task_id[:8]}...) - {joint_type}")

    producer.send("diagnosis-requests", value=message)
    producer.flush()

    return task_id


print("=" * 60)
print("ДЕМОНСТРАЦИЯ РАБОТЫ СИСТЕМЫ")
print("=" * 60)
print()

# ============================================================
# ТЕСТ 1: Маршрутизация (Orchestrator)
# ============================================================
print("ТЕСТ 1: Демонстрация маршрутизации Orchestrator")
print("-" * 60)

send_test_request("shoulder", "Тест плеча #1")
time.sleep(0.5)
send_test_request("knee", "Тест колена #1")
time.sleep(0.5)
send_test_request("shoulder", "Тест плеча #2")

print()
print("Смотри логи Orchestrator:")
input("Нажми Enter для следующего теста...")
print()

# ============================================================
# ТЕСТ 2: Параллельная обработка
# ============================================================
print("ТЕСТ 2: Демонстрация параллельной обработки")
print("-" * 60)
print("Отправляем 10 запросов одновременно...")
print()

tasks = []
for i in range(10):
    task_id = send_test_request("shoulder", f"Параллельная задача #{i + 1}")
    tasks.append(task_id)

print()
print("Смотри логи Shoulder Worker:")
print()
input("Нажми Enter для следующего теста...")
print()

# ============================================================
# ТЕСТ 3: Разделение нагрузки
# ============================================================
print("ТЕСТ 3: Разделение нагрузки между типами")
print("-" * 60)
print("Отправляем смешанные запросы...")
print()

for i in range(6):
    if i % 2 == 0:
        send_test_request("shoulder", f"Плечо #{i + 1}")
    else:
        send_test_request("knee", f"Колено #{i + 1}")
    time.sleep(0.3)

print()
print("Смотри логи обоих воркеров:")
print()
input("Нажмите Enter для следующего теста...")
print()

# ============================================================
# ТЕСТ 4: Нагрузочное тестирование
# ============================================================
print("ТЕСТ 4: Нагрузочное тестирование")
print("-" * 60)
print("Отправляем 20 запросов...")
print()

start_time = time.time()
task_ids = []

for i in range(20):
    joint = "shoulder" if i % 3 == 0 else "knee"
    task_id = send_test_request(joint, "Нагрузка", task_number=i + 1)
    task_ids.append((i + 1, task_id, joint))

elapsed = time.time() - start_time

print()
print(f"Отправлено 20 запросов за {elapsed:.2f} секунд")
print()
print("Список отправленных задач:")
for num, tid, joint in task_ids:
    print(f"   №{num:2d}: {tid[:8]}... ({joint})")

producer.close()
