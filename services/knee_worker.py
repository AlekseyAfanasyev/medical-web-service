import base64
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from PIL import Image

# YOLOv12
try:
    from ultralytics import YOLO

    YOLO_OK = True
except ImportError:
    YOLO_OK = False

# Конфигурация
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
MODEL_PATH = os.getenv("MODEL_PATH", "models/knee_model.pt")
IMG_SIZE = 640
CONF_THRESHOLD = 0.25

# Загружаем YOLOv12 модель
if not YOLO_OK:
    raise RuntimeError("ultralytics недоступен!")

if not os.path.exists(MODEL_PATH):
    raise FileNotFoundError(f"Модель не найдена: {MODEL_PATH}")

print(f"Путь к модели: {MODEL_PATH}")
model = YOLO(MODEL_PATH)

# Получаем названия классов из модели
class_names_dict = model.names if hasattr(model, "names") else {}
print(f"Классы модели: {class_names_dict}")

# Kafka
consumer = KafkaConsumer(
    "knee-queue",
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    group_id="knee-worker-group",
    auto_offset_reset="latest",
)

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER], value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def calculate_class_probabilities(detections, class_names):
    """
    Вычисляет агрегированные вероятности для каждого класса
    на основе всех детекций
    """
    class_scores = {name: 0.0 for name in class_names.values()}

    if not detections:
        return class_scores

    # Суммируем confidence для каждого класса
    for det in detections:
        class_name = det["class"]
        class_scores[class_name] += det["conf"]

    # Нормализуем чтобы сумма была 1.0
    total = sum(class_scores.values())
    if total > 0:
        class_scores = {k: v / total for k, v in class_scores.items()}

    return class_scores


def get_main_prediction(detections, class_names):
    """
    Определяет главное предсказание на основе детекций
    """
    if not detections:
        return "No Detection", 0.0

    # Группируем по классам и суммируем confidence
    class_sums = {}
    for det in detections:
        cls = det["class"]
        if cls not in class_sums:
            class_sums[cls] = 0.0
        class_sums[cls] += det["conf"]

    # Находим класс с максимальной суммой
    if class_sums:
        main_class = max(class_sums.items(), key=lambda x: x[1])
        return main_class[0], main_class[1]

    return "No Detection", 0.0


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

        # Конвертируем в numpy array
        img_array = np.array(image)

        # YOLO инференс с сохранением визуализации
        results = model.predict(
            source=img_array,
            imgsz=IMG_SIZE,
            conf=CONF_THRESHOLD,
            iou=0.5,
            max_det=50,
            device="cpu",
            verbose=False,
            save=False,
        )

        result = results[0]

        # Получаем изображение с нарисованными боксами
        annotated_img = result.plot()

        # Конвертируем в PIL Image и затем в base64
        annotated_pil = Image.fromarray(annotated_img)
        buffer = io.BytesIO()
        annotated_pil.save(buffer, format="JPEG", quality=95)
        annotated_base64 = base64.b64encode(buffer.getvalue()).decode("utf-8")

        # Извлекаем детекции
        detections = []
        if hasattr(result, "boxes") and result.boxes is not None:
            boxes = result.boxes

            if hasattr(boxes, "xyxy") and boxes.xyxy is not None:
                xyxy = boxes.xyxy.cpu().numpy()
                conf = boxes.conf.cpu().numpy()
                cls = boxes.cls.cpu().numpy()

                for i in range(len(xyxy)):
                    x1, y1, x2, y2 = xyxy[i].tolist()
                    class_id = int(cls[i])
                    confidence = float(conf[i])
                    class_name = class_names_dict.get(class_id, str(class_id))

                    detections.append(
                        {
                            "det_id": i,
                            "class_id": class_id,
                            "class": class_name,
                            "conf": confidence,
                            "bbox": [float(x1), float(y1), float(x2), float(y2)],
                            "area": float((x2 - x1) * (y2 - y1)),
                        }
                    )

        # Вычисляем вероятности для всех классов
        probabilities = calculate_class_probabilities(detections, class_names_dict)

        # Определяем главное предсказание
        main_prediction, main_confidence = get_main_prediction(detections, class_names_dict)

        end_time = time.time()
        end_str = time.strftime("%H:%M:%S", time.localtime(end_time))
        processing_time = end_time - start_time

        result_data = {
            "task_id": task_id,
            "status": "completed",
            "joint_type": "knee",
            "prediction": main_prediction,
            "confidence": main_confidence,
            "probabilities": probabilities,
            "detections": detections,
            "detections_count": len(detections),
            "annotated_image": annotated_base64,
            "processing_time": processing_time,
        }

        # Отправляем результат обратно
        producer.send("diagnosis-results", value=result_data)
        producer.flush()

        print(
            f"[{end_str}] Завершено: {test_name} - {main_prediction} "
            f"(conf: {main_confidence:.2f}, детекций: {len(detections)}) | "
            f"Время: {processing_time:.3f}с"
        )

    except Exception as e:
        end_time = time.time()
        end_str = time.strftime("%H:%M:%S", time.localtime(end_time))
        print(f"[{end_str}] Ошибка в задаче №{task_number} (ID: {task_id[:8]}...): {e}")
        result_data = {"task_id": task_id, "status": "error", "joint_type": "knee", "error": str(e)}
        producer.send("diagnosis-results", value=result_data)
        producer.flush()


# Параллельная обработка
print("Knee Worker запущен. Ожидание задач...")
print(f"Kafka broker: {KAFKA_BROKER}")

with ThreadPoolExecutor(max_workers=3) as executor:
    for message in consumer:
        executor.submit(process_image, message.value)