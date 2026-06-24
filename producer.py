"""Модуль розподіленого видавця (Publisher) для інтеграції з RabbitMQ.

Інкапсулює низькорівневу логіку роботи з протоколом AMQP, надаючи простий інтерфейс
для публікації бізнес-подій у зовнішні топік-обмінники (Topic Exchanges) для мікросервісів.
"""

import json


def send_event(routing_key, data):
    """Синхронно публікує пакет даних у брокер повідомлень RabbitMQ.

    Встановлює короткочасне з'єднання з локальним сервером, декларує обмінник
    типу 'topic' і транслює туди серіалізоване в JSON корисне навантаження події.

    Параметри:
        routing_key (str): Ключ маршрутизації в крапковій нотації (напр., 'user.registered').
            Визначає, в які саме черги воркерів обмінник направить цю подію.
        data (dict): Словник із контекстними даними та станом об'єкта для передачі.
    """
    try:
        import pika
    except ImportError:
        print("⚠️ Пакет 'pika' не встановлено. send_event не виконано.")
        return

    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
        channel = connection.channel()
        channel.exchange_declare(exchange='shop_events', exchange_type='topic')

        channel.basic_publish(
            exchange='shop_events',
            routing_key=routing_key,
            body=json.dumps(data)
        )
        print(f"📤 [RabbitMQ Producer] Подію '{routing_key}' надіслано в брокер.")
        connection.close()
    except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError) as e:
        print(f"❌ Помилка мережі або конфігурації RabbitMQ у продюсері: {e}")
    except Exception as e:
        print(f"💥 Непередбачувана помилка під час публікації події: {e}")

    finally:
        if connection and connection.is_open:
            connection.close()
