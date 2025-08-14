# Orders Demo

Мини-сервис на Go, который принимает заказы из Kafka, сохраняет их в PostgreSQL и отдаёт по HTTP. Для быстрых ответов держит кэш в памяти и на старте прогревает его из БД. Есть простая веб-страница поиска заказа по order_uid.
## Как это устроено
producer → Kafka (orders) → API/consumer → PostgreSQL ↘ 

                            in-memory cache → HTTP JSON + веб
## Технологии
Go, Redpanda/Kafka, PostgreSQL, Docker Compose.

## Структура проекта

cmd/api            — вход для HTTP + consumer

internal/app       — маршруты, запуск, кэш

internal/db        — репозиторий и работа с БД

internal/kafka     — consumer/producer

internal/model     — модели заказа

web/index.html     — простая страница поиска

producer.go        — отправка тестового заказа

sample_order.json  — пример сообщения

docker-compose.yml — Redpanda + PostgreSQL
