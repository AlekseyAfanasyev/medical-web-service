import base64
import io
import json
import time
import os
from concurrent.futures import ThreadPoolExecutor

import torch
import torch.nn as nn
import torch.nn.functional as F
from kafka import KafkaConsumer, KafkaProducer
from PIL import Image
from torchvision import transforms
from torchvision.models import efficientnet_b0

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
MODEL_PATH = os.getenv('MODEL_PATH', 'models/shoulder_model_cpu.pth')


class ShoulderNet(nn.Module):
    def __init__(self, num_classes=4):
        super().__init__()
        self.model = efficientnet_b0(weights=None)
        self.model.classifier[1] = nn.Linear(1280, num_classes)

    def forward(self, x):
        return self.model(x)


print(f"Путь к модели: {MODEL_PATH}")
model = ShoulderNet(num_classes=4)
state_dict = torch.load(MODEL_PATH, map_location="cpu")
model.model.load_state_dict(state_dict)
model.eval()

# Трансформация изображения
IMG_SIZE = 320
transform = transforms.Compose(
    [
        transforms.Grayscale(num_output_channels=3),
        transforms.Resize((IMG_SIZE, IMG_SIZE)),
        transforms.ToTensor(),
        transforms.Normalize(mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225]),
    ]
)

CLASS_NAMES = ["A1", "C1", "D1", "Others"]

# Kafka
consumer = KafkaConsumer(
    "shoulder-queue",
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    group_id="shoulder-worker-group",
    auto_offset_reset="latest",
)

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER], value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Обработка одного изображения
def process_image(message):
    task_id = message["task_id"]
    task_number = message.get("task_number", "?")
    test_name = message.get("test_name", "Задача")

    try:
        start_time = time.time()
        start_str = time.strftime("%H:%M:%S", time.localtime(start_time))

        print(f"[{start_str}] Начало обработки: {test_name} (ID: {task_id[:8]}...)")

        # Декодируем изображение
        image_data = base64.b64decode(message["image_base64"])
        image = Image.open(io.BytesIO(image_data)).convert("RGB")

        # Подготовка изображения
        x = transform(image).unsqueeze(0)

        # Прогноз
        with torch.no_grad():
            logits = model(x)
            probs = F.softmax(logits, dim=1)[0]

        pred_idx = torch.argmax(probs).item()
        pred_class = CLASS_NAMES[pred_idx]

        end_time = time.time()
        end_str = time.strftime("%H:%M:%S", time.localtime(end_time))
        processing_time = end_time - start_time

        # Результат
        result = {
            "task_id": task_id,
            "status": "completed",
            "joint_type": "shoulder",
            "prediction": pred_class,
            "confidence": float(probs[pred_idx]),
            "probabilities": {cls: float(p) for cls, p in zip(CLASS_NAMES, probs)},
            "processing_time": processing_time,
        }

        # Отправляем результат обратно
        producer.send("diagnosis-results", value=result)
        producer.flush()

        print(
            f"[{end_str}] Завершено: {test_name} - {pred_class} ({probs[pred_idx]:.2f}) | Время: {processing_time:.3f}с"
        )

    except Exception as e:
        end_time = time.time()
        end_str = time.strftime("%H:%M:%S", time.localtime(end_time))
        print(f"[{end_str}] Ошибка в задаче №{task_number} (ID: {task_id[:8]}...): {e}")
        result = {"task_id": task_id, "status": "error", "error": str(e)}
        producer.send("diagnosis-results", value=result)
        producer.flush()


# Параллельная обработка
print("Shoulder Worker запущен. Ожидание задач")
print(f"Kafka broker: {KAFKA_BROKER}")

with ThreadPoolExecutor(max_workers=3) as executor:
    for message in consumer:
        executor.submit(process_image, message.value)