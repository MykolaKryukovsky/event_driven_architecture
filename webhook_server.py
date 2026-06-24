"""Модуль HTTP API сервера для приймання зовнішніх вебхуків (Webhook Listener).

Перетворює вхідні безстатусні HTTP POST запити від сторонніх систем
(наприклад, Stripe, LiqPay або GitHub) у внутрішні асинхронні події шини EventBus.
"""

from fastapi import FastAPI, BackgroundTasks
from pydantic import BaseModel


app = FastAPI()
_shared_bus = None


class WebhookData(BaseModel):
    """Схема валідації Pydantic для структурування вхідних JSON-даних вебхука.

    Атрибути:
        order_id (int): Унікальний ідентифікатор замовлення.
        status (str): Поточний статус оплати або обробки (напр., 'paid', 'created').
        total (float): Загальна фінансова сума замовлення.
    """
    order_id: int
    status: str
    total: float


def receive_order_webhook(payload: WebhookData):
    """Внутрішня бізнес-логіка обробки даних, отриманих через вебхук.

    Аналізує статус замовлення і, у разі підтвердження оплати ('paid'),
    транслює подію у спільну шину евентів для подальшого реагування воркерів.

    Параметри:
        payload (WebhookData): Валідований Pydantic-об'єкт із даними про замовлення.
        background_tasks (BackgroundTasks): Контекст виконання фонових задач FastAPI.

    Повертає:
        dict: Словник зі статусом обробки запиту ('emitted' або 'ignored').
    """
    print(f"🌐 [FastAPI Webhook Logic] Отримано дані замовлення #{payload.order_id}")
    if payload.status == "paid" and _shared_bus:
        _shared_bus.emit("order.paid", {"order_id": payload.order_id, "total": payload.total})
        return {"status": "emitted"}
    return {"status": "ignored"}


@app.post("/webhook/order")
def post_webhook(payload: WebhookData, background_tasks: BackgroundTasks):
    """Публічний HTTP ендпоінт (маршрут) для приймання POST-запитів вебхуків.

    Приймає сирий JSON, автоматично валідує його через схему WebhookData
    та передає на обробку внутрішній логіці сервера.

    Параметри:
        payload (WebhookData): Автоматично десеріалізовані дані запиту.
        background_tasks (BackgroundTasks): Інструмент для відкладеного виконання задач.

    Повертає:
        dict: Результат виконання операції маршрутизації події.
    """
    return receive_order_webhook(payload, background_tasks)


def run_server(bus_instance):
    """Допоміжний метод для ініціалізації та старту вебсервера з головного файлу main.py.

    Зв'язує локальну шину подій із вебсервером через глобальне посилання
    та запускає ASGI-сервер Uvicorn на локальному хості.

    Параметри:
        bus_instance (EventBus): Активний екземпляр шини подій для реєстрації у сервері.
    """
    global _shared_bus
    _shared_bus = bus_instance
    import uvicorn
    print("🕸️ Запуск FastAPI сервера на http://127.0.0.1:8000...")
    uvicorn.run(app, host="127.0.0.1", port=8000, log_level="warning")
