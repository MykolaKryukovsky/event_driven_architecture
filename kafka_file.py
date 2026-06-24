"""Модуль спрощеної реалізації розподіленого сховища повідомлень (Log-Based Storage).

Імітує базову архітектуру Apache Kafka, де події послідовно дописуються в кінець
файлу (Topic), а споживачі (Consumers) незалежно зчитують дані, фіксуючи свій
прогрес за допомогою числового покажчика зміщення (Offset).
"""

import os
import json
import time


class FileKafkaProducer:
    """Продюсер для запису та збереження повідомлень у файлову структуру топіків."""

    def __init__(self, topic_name):
        """Ініціалізує продюсера та прив'язує його до лог-файлу конкретного топіку.

        Параметри:
            topic_name (str): Назва топіку, яка визначає ім'я результуючого файлу логів.
        """
        self.filename = f"kafka_topic_{topic_name}.log"

    def send(self, data):
        """Лінійно дописує нове повідомлення (пакет) в кінець файлу топіку.

        Параметри:
            data (dict): Корисне навантаження події, яке серіалізується в JSON-рядок.
        """
        packet = {"data": data, "timestamp": time.time()}
        with open(self.filename, "a", encoding="utf-8") as f:
            f.write(json.dumps(packet) + "\n")


class FileKafkaConsumer:
    """Консюмер (споживач) для незалежного зчитування нових повідомлень за логом зміщення (Offset)."""

    def __init__(self, topic_name, consumer_group_id):
        """Ініціалізує консюмера, завантажує збережений оффсет та прив'язує його до топіку.

        Параметри:
            topic_name (str): Назва топіку, з якого зчитуються повідомлення.
            consumer_group_id (str): Ідентифікатор групи споживачів для ізоляції збереженого оффсету.
        """
        self.filename = f"kafka_topic_{topic_name}.log"
        self.offset_file = f"offset_{topic_name}_{consumer_group_id}.txt"
        self.offset = self._load_offset()

    def _load_offset(self):
        """Внутрішній метод для зчитування останнього збереженого оффсету з файлу конфігурації.

        Повертає:
            int: Порядковий номер рядка (індекс), з якого потрібно продовжити читання.
        """
        if os.path.exists(self.offset_file):
            with open(self.offset_file, "r") as f:
                return int(f.read().strip())
        return 0

    def _save_offset(self):
        """Внутрішній метод для збереження поточного оффсету на диск після успішного зчитування подій."""
        with open(self.offset_file, "w") as f:
            f.write(str(self.offset))

    def poll(self):
        """Опитує лог-файл (топік) та повертає масив нових повідомлень, що з'явилися після оффсету.

        Автоматично оновлює стан покажчика зміщення та фіксує його у файлі на диску.

        Повертає:
            list of dict: Список десеріалізованих нових подій. Якщо нових подій немає — повертає [].
        """
        if not os.path.exists(self.filename):
            return []
        new_events = []
        with open(self.filename, "r", encoding="utf-8") as f:
            lines = f.readlines()
            if len(lines) > self.offset:
                for line in lines[self.offset:]:
                    new_events.append(json.loads(line.strip()))
                self.offset = len(lines)
                self._save_offset()
        return new_events
