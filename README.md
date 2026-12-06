# integration-types

Выполнил студент ИВТ-ЦТКС-203М **Габдеев Айрат**

Практики по шаблонам интеграции корпоративных приложений: обмен сообщениями через RabbitMQ
(практики 1-2) и синхронная HTTP-интеграция с защитой от сбоя внешней зависимости (практика 3).
Приложения (по одному за задания) на Java 17/21, сборка - Maven, запуск - Docker Compose.

| Папка                     | Задача                                                              | Шаблон                                    |
|---------------------------|---------------------------------------------------------------------|-------------------------------------------|
| [dispatcher](dispatcher/) | Заявки на ремонт скважин: заявка должна попасть ровно одной бригаде | Точка-точка + конкурирующие потребители   |
| [trading](trading/)       | Цена на баррель: каждый отдел получает свою копию                   | Публикация-подписка + Dead Letter Channel |
| [overhaul](overhaul/)     | Капремонт скважины: единая смета из расчётов трёх исполнителей      | Composed Message Processor + Correlation Identifier |
| [requests](requests/)     | Проверка запчастей у медленного склада + просмотр заявки            | Timeout + Retry + Circuit Breaker + Bulkhead + Rate Limiting |

## Запуск

Нужен только Docker. Каждая задача - самостоятельный проект со своим `docker-compose.yml`;
порты брокера совпадают, поэтому задачи запускаются по очереди:

```bash
cd dispatcher        # или trading, overhaul
docker compose up -d --build
docker compose logs -f
docker compose down  # перед запуском следующей задачи с брокером
```

`requests` брокера не использует (порты 8080/8081), его можно поднимать параллельно с остальными:

```bash
cd requests
docker compose up -d --build
docker compose logs -f client requests
```

RabbitMQ management UI: http://localhost:15672 (guest/guest).

Подробности решения и шаблоны из лекции - в README внутри каждой папки.
