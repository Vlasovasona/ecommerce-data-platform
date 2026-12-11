# ecommerce-data-platform

__Проект посвящен разработке корпоративной дата платформы для обработки и анализа транзационных данных интернет-магазина__

## Лабораторная работа №3

[Отчёт и диаграммы](LAB_3_REPORT.md)

Потоковый контур воспроизводит жизненный цикл заказов из [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Airflow 3 с LocalExecutor скачивает снимок по Kaggle API и запускает симулятор отдельным DAG. Apache Spark Structured Streaming читает Kafka и записывает исходные сообщения в Iceberg Bronze. Lakekeeper предоставляет Iceberg REST Catalog, SeaweedFS хранит Parquet и файлы метаданных, PostgreSQL хранит состояния Airflow и каталога в двух базах. [Airflow в Docker](https://airflow.apache.org/docs/apache-airflow/3.1.7/howto/docker-compose/), [Lakekeeper и S3](https://docs.lakekeeper.io/docs/latest/storage-s3/)

## Запуск стенда

Нужны Docker с Compose v2+, доступ к реестрам образов, PyPI, Maven Central и Kaggle, а также 6 ГБ ОЗУ для Docker. Стенд использует локальные учётные данные. Интерфейсы Airflow и Spark доступны на loopback.

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps -a
```

Если Kaggle запрашивает аутентификацию, добавьте в `.env` значение `KAGGLE_API_TOKEN` или пару `KAGGLE_USERNAME` и `KAGGLE_KEY`, затем выполните `docker compose up -d airflow-scheduler`. [Управление API-токенами Kaggle](https://www.kaggle.com/settings/api)

1. Откройте [Airflow](http://localhost:8080), выберите `olist_download` и нажмите **Trigger**. Для быстрого прогона в параметре `max_orders` укажите `100`. Значение `0` воспроизводит все заказы, `speed` задаёт коэффициент ускорения относительно интервалов источника.
2. После завершения `download` откройте автоматически созданный запуск `olist_replay`. Задача `publish_events` выводит количество событий, подтверждённых Kafka. Для независимого воспроизведения можно запустить `olist_replay` вручную с `snapshot_id` из журнала `download`.
3. Проверьте [Spark UI](http://localhost:4040) и выполните SQL. После завершения публикации дайте Spark обработать оставшиеся микропакеты.

```bash
docker compose exec spark /opt/spark/bin/spark-sql -e "
SELECT event_type, synthetic_time, COUNT(*) AS events,
       MIN(event_time) AS first_event, MAX(ingested_at) AS last_ingest
FROM lakehouse.bronze.olist_events
GROUP BY event_type, synthetic_time
ORDER BY event_type"

docker compose exec spark /opt/spark/bin/spark-sql -e "
SELECT file_format, SUM(record_count) AS records
FROM lakehouse.bronze.olist_events.files
GROUP BY file_format"
```

Для проверки повторной доставки запустите тот же `olist_replay` с тем же снимком и лимитом. После обработки очереди итоговое число записей в Bronze должно совпасть с числом до повтора. Для диагностики используйте `docker compose logs --tail=100 airflow-scheduler spark iceberg-init`. Команда `docker compose down` останавливает стенд с сохранением томов.

Локальные проверки хронологии, гранулярности и сохранения снимка выполняются без Docker под Python 3.11+.

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```
