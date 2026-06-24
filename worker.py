"""Модуль фонових асинхронних консюмерів (воркерів) для роботи з RabbitMQ.

Цей модуль відповідає за підписку на AMQP-топіки, підтримку постійного з'єднання
з брокером повідомлень RabbitMQ та обробку вхідних повідомлень у розподіленій системі.
"""

import json


def callback(ch, method, body):
    """Стандартний обробник (callback) доставки повідомлень з брокера RabbitMQ.

    Десеріалізує вхідний JSON-пакет, виводить інформацію про подію в консоль
    та надсилає брокеру явне підтвердження успішної обробки (basic_ack).

    Параметри:
        ch (pika.channel.Channel): Екземпляр каналу зв'язку з RabbitMQ.
        method (pika.spec.Deliver): Об'єкт метаданих методу доставки (містить routing_key, delivery_tag).
        properties (pika.spec.BasicProperties): Властивості AMQP-повідомлення.
        body (bytes): Вхідне повідомлення у вигляді байтового рядка (JSON формат).
    """
    data = json.loads(body)
    print(f"📥 [RabbitMQ Worker] Отримано подію '{method.routing_key}': {data}")
    ch.basic_ack(delivery_tag=method.delivery_tag)


def start_worker(binding_keys=["user.*"]):
    """Ініціалізує підключення до RabbitMQ і запускає блокуючий цикл прослуховування черги.

    Створює тимчасову ексклюзивну чергу, прив'язує її до обмінника типу 'topic'
    за вказаними шаблонами (routing keys) та починає споживання повідомлень.

    Параметри:
        binding_keys (list of str, optional): Список шаблонів масок (wildcards) для фільтрації
            подій обмінником. За замовчуванням слухає всі події користувачів ['user.*'].
    """
    try:
        import pika
    except ImportError:
        print("⚠️ Пакет 'pika' не встановлено. Функція start_worker не може запуститись.")
        return

    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
        channel = connection.channel()
        channel.exchange_declare(exchange='shop_events', exchange_type='topic')

        result = channel.queue_declare(queue='', exclusive=True)
        queue_name = result.method.queue

        for binding_key in binding_keys:
            channel.queue_bind(exchange='shop_events', queue=queue_name, routing_key=binding_key)

        print(f"👷 [RabbitMQ Worker] Запущено. Слухає: {binding_keys}")
        channel.basic_consume(queue=queue_name, on_message_callback=callback)
        channel.start_consuming()
    except (pika.exceptions.AMQPConnectionError, pika.exceptions.AMQPChannelError) as e:
        print(f"❌ Помилка мережі або конфігурації RabbitMQ у worker: {e}")
    except Exception as e:
        print(f"💥 Непередбачувана помилка під час роботи воркера: {e}")
