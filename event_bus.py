"""Модуль розширеної реалізації EventBus, що підтримує асинхронні черги,
фільтрацію подій за масками (wildcards), ведення історії логів та можливість replay (відтворення подій).

Цей модуль є центральним хабом для слабкопов'язаної локальної взаємодії в
Подієво-орієнтованій архітектурі (EDA).
"""

import json
import fnmatch
import queue
import threading
from datetime import datetime
from collections import defaultdict


class EventBus:
    """Розширена шина подій (EventBus), яка підтримує асинхронний стрімінг подій,
    логування та зіставлення шаблонів за допомогою масок (wildcards).
    """

    def __init__(self, log_filename="events.log"):
        self.listeners = defaultdict(list)
        self.history = []
        self.log_filename = log_filename
        self.queue = queue.Queue()
        self.is_running = False
        self._worker_thread = None

    def subscribe(self, event_pattern, callback):
        """Реєструє підписника на конкретну назву події або на шаблон з маскою (wildcard)."""

        if callback not in self.listeners[event_pattern]:
            self.listeners[event_pattern].append(callback)

    def unsubscribe(self, event_pattern, callback):
        """Видаляє зареєстрованого підписника з певного шаблону події.


        Параметри:
            event_pattern (str): Назва події або шаблон, від якого потрібно відписатися.
            callback (callable): Функція зворотного виклику, яку необхідно видалити.
        """
        if event_pattern in self.listeners:
            if callback in self.listeners[event_pattern]:
                self.listeners[event_pattern].remove(callback)
            if not self.listeners[event_pattern]:
                del self.listeners[event_pattern]

    def emit(self, event_name, data=None):
        """Асинхронно додає нову бізнес-подію у чергу обробки.

        Параметри:
            event_name (str): Чіткий ідентифікатор події (напр., 'order.paid').
            data (dict, optional): Корисне навантаження, що містить деталі події та контекст стану.
        """
        timestamp = datetime.now().isoformat()
        event_packet = {"event": event_name, "data": data, "timestamp": timestamp}
        self.queue.put(event_packet)

    def start_worker(self):
        """Запускає фоновий потік-демон (worker) для неблокуючої обробки подій із черги."""
        if self.is_running:
            return
        self.is_running = True
        self._worker_thread = threading.Thread(target=self._process_queue, daemon=True)
        self._worker_thread.start()

    def stop_worker(self):
        """Грейсфул (коректно) блокує виконання, поки всі події в черзі не будуть повністю оброблені,
        після чого зупиняє фоновий потік.
        """
        self.queue.join()
        self.is_running = False

    def _process_queue(self):
        """Внутрішній нескінченний цикл воркера, який витягує елементи з черги з явним таймаутом."""
        while self.is_running:
            try:
                event_packet = self.queue.get(timeout=1)
                self._execute_event(event_packet)
                self.queue.task_done()
            except queue.Empty:
                continue

    def _execute_event(self, event_packet):
        """Внутрішній синхронний диспетчер для зіставлення масок та безпосереднього виклику підписників.

        Параметри:
            event_packet (dict): Структура події, яка містить ключі 'event', 'data' та 'timestamp'.
        """
        event_name = event_packet["event"]
        data = event_packet["data"]
        self.history.append(event_packet)
        self._write_to_log_file(event_packet)

        for pattern, callbacks in self.listeners.items():
            if fnmatch.fnmatch(event_name, pattern):
                for callback in callbacks:
                    try:
                        callback(event_name, data)
                    except KeyError as e:
                        print(f"💥 [Error] Помилка у listener {pattern}: {e}")

    def _write_to_log_file(self, event_packet):
        """Дописує серіалізований JSON-рядок події у файл на постійний диск.

        Параметри:
            event_packet (dict): Повна структура пакета події для збереження.
        """
        try:
            with open(self.log_filename, "a", encoding="utf-8") as f:
                f.write(json.dumps(event_packet, ensure_ascii=False) + "\n")
        except Exception as e:
            print(f"💥 [Error] Не вдалося записати лог: {e}")

    def replay_from_file(self, filename=None):
        """Симулює архітектурний підхід Event Sourcing у стилі Kafka, зчитуючи минулі події
        з історичного JSON-логу та повторно викликаючи для них активних підписників.

        Параметри:
            filename (str, optional): Шлях до цільового файлу логів. За замовчуванням береться log_filename.
        """
        target_file = filename or self.log_filename
        print(f"\n🔄 --- СИМУЛЯЦІЯ REPLAY З ФАЙЛУ: {target_file} ---")
        try:
            with open(target_file, "r", encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    packet = json.loads(line.strip())
                    print(f" ▶️ Replaying: {packet['event']} | Дані: {packet['data']}")
                    for pattern, callbacks in self.listeners.items():
                        if fnmatch.fnmatch(packet['event'], pattern):
                            for callback in callbacks:
                                try:
                                    callback(packet['event'], packet['data'])
                                except KeyError as e:
                                    print(f"⚠️ [Replay Warning] Відсутні дані для {pattern}: {e}")
        except FileNotFoundError:
            print(f"⚠️ Файл {target_file} не знайдено.")
