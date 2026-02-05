"""
Тестирование системы с реальными медицинскими изображениями
"""

import base64
import io
import json
import os
import time
import uuid

from kafka import KafkaProducer
from PIL import Image

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    max_request_size=10485760,  # 10MB для больших изображений
)


def load_image_from_file(image_path):
    """Загружает реальное изображение и конвертирует в base64"""
    try:
        with open(image_path, "rb") as f:
            image_data = f.read()
        image_base64 = base64.b64encode(image_data).decode("utf-8")
        print(f"   ✅ Загружено: {image_path} ({len(image_data)} bytes)")
        return image_base64
    except FileNotFoundError:
        print(f"   ❌ Файл не найден: {image_path}")
        return None
    except Exception as e:
        print(f"   ❌ Ошибка загрузки: {e}")
        return None


def create_fake_image():
    """Создаёт фейковое изображение (запасной вариант)"""
    img = Image.new("RGB", (320, 320), color=(128, 128, 128))
    buffer = io.BytesIO()
    img.save(buffer, format="JPEG")
    image_base64 = base64.b64encode(buffer.getvalue()).decode("utf-8")
    return image_base64


def send_test_request(joint_type, task_name, image_base64):
    """Отправляет тестовый запрос в систему"""
    if not image_base64:
        print("   ⚠️  Используем фейковое изображение")
        image_base64 = create_fake_image()

    task_id = str(uuid.uuid4())

    message = {
        "task_id": task_id,
        "joint_type": joint_type,
        "image_base64": image_base64,
        "timestamp": time.time(),
        "test_name": task_name,
    }

    print(f"📤 Отправка: {task_name} (ID: {task_id[:8]}...) → {joint_type}")
    producer.send("diagnosis-requests", value=message)
    producer.flush()

    return task_id


print("=" * 70)
print("🏥 ТЕСТИРОВАНИЕ С РЕАЛЬНЫМИ МЕДИЦИНСКИМИ ИЗОБРАЖЕНИЯМИ")
print("=" * 70)
print()

# Проверяем наличие тестовых изображений
print("📁 Проверка наличия изображений...")
print()

SHOULDER_IMAGE = "test_images/shoulder_A1.png"
KNEE_IMAGE = "test_images/knee_D1.png"

shoulder_exists = os.path.exists(SHOULDER_IMAGE)
knee_exists = os.path.exists(KNEE_IMAGE)

if shoulder_exists:
    print(f"   ✅ Найдено: {SHOULDER_IMAGE}")
else:
    print(f"   ⚠️  Не найдено: {SHOULDER_IMAGE}")

if knee_exists:
    print(f"   ✅ Найдено: {KNEE_IMAGE}")
else:
    print(f"   ⚠️  Не найдено: {KNEE_IMAGE}")

print()

if not shoulder_exists and not knee_exists:
    print("⚠️  Реальные изображения не найдены!")
    print("📝 Инструкция:")
    print("   1. Создайте папку 'test_images' в корне проекта")
    print("   2. Положите туда:")
    print("      - shoulder_A1.png (снимок плеча класса A1)")
    print("      - knee_D1.png (снимок колена класса D1)")
    print()
    print("   Или используйте свои пути, отредактировав переменные:")
    print("   SHOULDER_IMAGE и KNEE_IMAGE в скрипте")
    print()
    response = input("Продолжить с фейковыми изображениями? (y/n): ")
    if response.lower() != "y":
        print("Выход...")
        exit()
    print()

# ============================================================
# ТЕСТ 1: Реальное изображение плеча
# ============================================================
print("=" * 70)
print("📋 ТЕСТ 1: Диагностика реального снимка плеча (A1)")
print("-" * 70)
print()

shoulder_img = load_image_from_file(SHOULDER_IMAGE) if shoulder_exists else None
send_test_request("shoulder", "Реальный снимок плеча A1", shoulder_img)

print()
print("✅ Ожидаемый результат: A1")
print("✅ Смотрите лог Shoulder Worker для проверки предсказания")
print()
input("Нажмите Enter для следующего теста...")
print()

# ============================================================
# ТЕСТ 2: Реальное изображение колена
# ============================================================
print("=" * 70)
print("📋 ТЕСТ 2: Диагностика реального снимка колена (D1)")
print("-" * 70)
print()

knee_img = load_image_from_file(KNEE_IMAGE) if knee_exists else None
send_test_request("knee", "Реальный снимок колена D1", knee_img)

print()
print("✅ Ожидаемый результат: зависит от модели")
print("✅ Смотрите лог Knee Worker для проверки предсказания")
print()
input("Нажмите Enter для следующего теста...")
print()

# ============================================================
# ТЕСТ 3: Смешанная нагрузка с реальными изображениями
# ============================================================
print("=" * 70)
print("📋 ТЕСТ 3: Смешанная нагрузка (реальные + синтетические)")
print("-" * 70)
print()

shoulder_img = load_image_from_file(SHOULDER_IMAGE) if shoulder_exists else None
knee_img = load_image_from_file(KNEE_IMAGE) if knee_exists else None

tasks = []
for i in range(6):
    if i % 2 == 0:
        task_id = send_test_request("shoulder", f"Плечо #{i + 1}", shoulder_img)
    else:
        task_id = send_test_request("knee", f"Колено #{i + 1}", knee_img)
    tasks.append(task_id)

print()
print(f"✅ Отправлено {len(tasks)} задач")
print("✅ Смотрите логи Worker'ов:")
print("   - Предсказания для реальных снимков")
print("   - Параллельная обработка")
print()
input("Нажмите Enter для следующего теста...")
print()

# ============================================================
# ТЕСТ 4: Нагрузочное тестирование с реальными изображениями
# ============================================================
print("=" * 70)
print("📋 ТЕСТ 4: Нагрузочное тестирование (10 реальных снимков)")
print("-" * 70)
print()

shoulder_img = load_image_from_file(SHOULDER_IMAGE) if shoulder_exists else None
knee_img = load_image_from_file(KNEE_IMAGE) if knee_exists else None

start_time = time.time()

for i in range(10):
    if i % 2 == 0:
        send_test_request("shoulder", f"Нагрузка плечо #{i + 1}", shoulder_img)
    else:
        send_test_request("knee", f"Нагрузка колено #{i + 1}", knee_img)

elapsed = time.time() - start_time

print()
print(f"✅ Отправлено 10 реальных снимков за {elapsed:.2f} секунд")
print("✅ Смотрите логи:")
print("   - Orchestrator: маршрутизация")
print("   - Worker'ы: предсказания для реальных данных")
print("   - Производительность обработки реальных изображений")
print()

print("=" * 70)
print("🎉 ТЕСТИРОВАНИЕ ЗАВЕРШЕНО!")
print("=" * 70)
print()
print("📊 Итоги:")
print(f"   - Изображения плеча: {'✅ Реальные' if shoulder_exists else '⚠️  Синтетические'}")
print(f"   - Изображения колена: {'✅ Реальные' if knee_exists else '⚠️  Синтетические'}")
print(f"   - Время обработки: {elapsed:.2f} сек")
print()
print("📝 Проверьте:")
print("   1. Логи Worker'ов - правильность предсказаний")
print("   2. API Gateway - получение всех результатов")
print("   3. Kafka топики через CLI:")
print("      docker exec kafka kafka-console-consumer \\")
print("        --bootstrap-server localhost:9092 \\")
print("        --topic diagnosis-results \\")
print("        --from-beginning")

producer.close()
