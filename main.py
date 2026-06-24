"""Єдина точка входу та пісочниця для запуску всієї архітектурної системи.

Цей модуль оркеструє роботу всіх розроблених компонентів на різних рівнях:
1. Ініціалізує та тестує власний асинхронний EventBus та лістенери інтернет-магазину.
2. Демонструє Log-Based підхід до збереження даних (модель топіків та зміщень Apache Kafka).
3. Перевіряє роботу FastAPI Webhook-сервера та симулює обробку вхідних HTTP-запитів.
4. Інтегрує зовнішній брокер повідомлень RabbitMQ для розподіленого обміну подіями.
"""

import os
import time
import threading

from event_bus import EventBus
from services_listeners import NotificationService, AnalyticsService, global_logger
from worker import start_worker
from webhook_server import WebhookData, receive_order_webhook, run_server
from kafka_file import FileKafkaProducer, FileKafkaConsumer
from producer import send_event


if __name__ == "__main__":
    files_to_clean = ["events.log", "kafka_topic_orders.log", "offset_orders_analytics_team.txt"]
    for f in files_to_clean:
        if os.path.exists(f):
            os.remove(f)

    bus = EventBus()
    notifier = NotificationService()
    analyzer = AnalyticsService()

    bus.subscribe("order.created", notifier.send_email)
    bus.subscribe("order.paid", notifier.send_sms)
    bus.subscribe("order.*", analyzer.handle_order_events)
    bus.subscribe("user.deleted", analyzer.handle_user_events)
    bus.subscribe("user.*", global_logger)

    bus.start_worker()

    print("🚀 Симуляція інтернет-магазину запущена...")

    bus.emit("user.registered", {"user_id": 1, "email": "buyer@test.com"})
    bus.emit("order.created", {"order_id": 501, "email": "buyer@test.com", "total": 1200})
    time.sleep(0.3)

    bus.emit("order.paid", {"order_id": 501, "total": 1200})
    bus.emit("user.deleted", {"user_id": 99})

    bus.stop_worker()

    bus.replay_from_file("events.log")

    print("\n=== ДЕМОНСТРАЦІЯ ІМПОРТОВАНОЇ LOG-BASED KAFKA НА ФАЙЛАХ ===")
    k_producer = FileKafkaProducer("orders")
    k_consumer = FileKafkaConsumer("orders", "analytics_team")

    k_producer.send({"id": 105, "item": "Tablet"})
    print(f"📥 Зчитано з файлового логу Kafka: {k_consumer.poll()}")

    print("\n=== ЗАПУСК ТА СИМУЛЯЦІЯ WEBHOOK FASTAPI ===")

    test_payload = WebhookData(order_id=777, status="paid", total=4500.0)

    print("⏳ Симулюємо прямий виклик логіки вебхука...")
    receive_order_webhook(test_payload, background_tasks=None)

    server_thread = threading.Thread(target=run_server, args=(bus,), daemon=True)
    server_thread.start()
    time.sleep(1)

    print("\n=== ДЕМОНСТРАЦІЯ РОБОТИ З RABBITMQ ===")

    rabbitmq_worker_thread = threading.Thread(
        target=start_worker,
        args=(["user.*"],),
        daemon=True
    )
    rabbitmq_worker_thread.start()
    time.sleep(1)

    print("⏳ Відправляємо тестову подію через RabbitMQ продюсер...")
    send_event("user.registered", {"user_id": 888, "status": "active_in_rabbitmq"})
    time.sleep(1)

    print("\n✅ Абсолютно всі компоненти та імпорти успішно задіяні в main.py!")
    print("💡 FastAPI сервер залишається активним на http://127.0.0.1:8000")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n👋 Роботу програми завершено користувачем.")
