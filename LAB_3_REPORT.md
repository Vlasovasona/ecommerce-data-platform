# Лабораторная работа №3. Проектирование на уровне методов и классов

| Поле | Значение |
| --- | --- |
| Студент | Власова Софья Юрьевна |
| Группа | РИС-23-1 |
| Вариант | Корпоративная дата-платформа для анализа транзакций интернет-магазина |
| Вариант использования | UC-18 «Запуск симулятора потока» из [ЛР №1](LAB_1.md#3-диаграмма-вариантов-использования) |
| Репозиторий | [Vlasovasona/ecommerce-data-platform](https://github.com/Vlasovasona/ecommerce-data-platform) |

**Цель работы** — спроектировать и реализовать сквозной сценарий воспроизведения Olist с применением KISS, YAGNI, DRY и SOLID.

Инженер запускает `olist_download` в Airflow. DAG выгружает полный снимок Olist через Kaggle API (FR-01 для источника Olist) и запускает `olist_replay` с идентификатором этого снимка. Симулятор воспроизводит события с заданным ускорением (FR-18). Независимый потоковый процесс Spark пишет сообщения в таблицу Bronze (FR-02 и Bronze-часть FR-05). [Карточка датасета Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

## 1. C4. Контейнеры и компоненты

Исходные диаграммы из [ЛР №2](LAB_2.md) приведены ниже. На их детализации для UC-18 фиолетовым выделены контейнеры и компоненты, для которых реализован код.

<details>
<summary>Диаграммы контейнеров и компонентов Airflow из ЛР №2</summary>

![C4. Контейнеры из ЛР №2](C4_model/02-containers.png)

![C4. Компоненты оркестратора из ЛР №2](C4_model/03-components-AF.png)

</details>

### C4. Контейнеры сценария

```mermaid
flowchart LR
    Eng["Инженер данных"]
    Kaggle["Kaggle<br/>Внешний API · Olist"]
    subgraph Platform["Аналитическая дата-платформа"]
        AF["Оркестратор · Airflow 3<br/>Загрузка снимка и запуск воспроизведения"]
        Replay["Симулятор потока · Python<br/>Сборка и публикация событий"]
        Files[("Снимки Olist<br/>Docker volume · CSV")]
        PG[("База метаданных · PostgreSQL<br/>airflow и iceberg")]
        Kafka["Брокер сообщений · Kafka<br/>olist.transactions.v1"]
        Spark["Обработка данных · Spark<br/>Чтение Kafka и запись Bronze"]
        Catalog["Каталог Iceberg · Lakekeeper<br/>REST API"]
        Store[("Lakehouse · SeaweedFS<br/>Parquet и файлы метаданных Iceberg")]

        AF -->|"Сохраняет CSV"| Files
        AF -->|"Ставит задачу LocalExecutor"| Replay
        AF -->|"Читает и пишет состояния DAG"| PG
        Replay -->|"Читает CSV по snapshot_id"| Files
        Replay -->|"Публикует JSON"| Kafka
        Spark -->|"Читает топик"| Kafka
        Spark -->|"Коммитит снимки REST"| Catalog
        Spark -->|"Пишет объекты по S3"| Store
        Catalog -->|"Хранит состояние каталога"| PG
    end
    Eng -->|"Запускает DAG через UI / REST"| AF
    AF -->|"Скачивает ZIP по HTTPS"| Kaggle

    classDef implemented fill:#f1e8ff,stroke:#6b36a7,color:#211432,stroke-width:3px
    class AF,Replay,Spark implemented
```

Логический контейнер «Симулятор потока» выполняется в процессе задачи `olist_replay.publish_events` внутри сервиса `airflow-scheduler`. Снимок хранится в томе `olist-snapshots` и передаётся между DAG по идентификатору. `olist_download` запускается вручную, чтобы инженер мог выбрать объём и скорость прогона. Spark запускается сервисом Compose и читает брокер независимо от запусков Airflow.

### C4. Компоненты оркестратора и точки интеграции

```mermaid
flowchart TB
    Eng["Инженер данных"]
    Kaggle["Kaggle API"]
    Files[("Снимки Olist")]
    PG[("PostgreSQL · airflow")]
    Kafka["Брокер сообщений · Kafka"]
    Catalog["Каталог Iceberg · Lakekeeper"]
    Store[("Lakehouse · SeaweedFS")]

    subgraph AF["Оркестратор · Apache Airflow 3"]
        API["API-сервер<br/>UI, REST API и Execution API"]
        Scheduler["Планировщик<br/>Scheduler и LocalExecutor"]
        Processor["Процессор DAG<br/>Разбор Python-файлов"]
        Package["Пакет DAG · dags/"]
        DAGs["Набор DAG платформы<br/>olist_download и olist_replay"]
        Loader["Загрузка снимка<br/>fetch_snapshot · KaggleSource"]
        Snapshots["Хранилище снимков<br/>SnapshotStore"]
        Processor -->|"Читает определения"| Package
        Package -->|"Определяет задачи"| DAGs
        Scheduler -->|"Выполняет задачи"| DAGs
        DAGs -->|"Запускает дочерний DAG через Execution API"| API
        DAGs -->|"Запускает загрузку"| Loader
        DAGs -->|"Разрешает snapshot_id"| Snapshots
        Loader -->|"Сохраняет архив"| Snapshots
    end
    subgraph Replay["Симулятор потока · задача LocalExecutor"]
        Replayer["Планирование отправок · replay"]
        Timeline["Предметная область · build_timeline"]
        Producer["Публикатор · KafkaPublisher"]
        Replayer -->|"Строит события"| Timeline
        Replayer -->|"Отправляет JSON"| Producer
    end
    subgraph Spark["Обработка данных · Apache Spark"]
        Stream["Structured Streaming · main, decode_envelope"]
        Bronze["Запись Bronze · write_batch"]
        Stream -->|"Передаёт микропакет"| Bronze
    end
    Eng --> API
    API -->|"Запуски и состояния"| PG
    Scheduler -->|"Читает очереди задач"| PG
    Processor -->|"Сохраняет сериализованные DAG"| PG
    Loader --> Kaggle
    Snapshots --> Files
    DAGs --> Replayer
    Timeline -->|"Читает транзакционные CSV"| Files
    Producer --> Kafka
    Stream -->|"Читает offsets"| Kafka
    Bronze -->|"Коммит Iceberg"| Catalog
    Bronze -->|"Запись Parquet"| Store

    classDef implemented fill:#f1e8ff,stroke:#6b36a7,color:#211432,stroke-width:3px
    class Package,DAGs,Loader,Snapshots,Replayer,Timeline,Producer,Stream,Bronze implemented
```

## 2. Диаграмма последовательности UC-18

Запуск DAG асинхронный. API сразу возвращает идентификатор запуска. После воспроизведения инженер проверяет состояние `olist_replay` в Airflow и читает зафиксированные данные через Spark SQL.

```mermaid
sequenceDiagram
    actor Engineer as Инженер данных
    participant API as Airflow API / UI
    participant PG as PostgreSQL airflow / iceberg
    participant Scheduler as Планировщик LocalExecutor
    participant DAGs as Набор DAG платформы
    participant Load as Загрузка снимка
    participant Kaggle as Kaggle API
    participant Snap as SnapshotStore
    participant Sim as Симулятор
    participant Domain as Хронология событий
    participant Producer as KafkaPublisher
    participant Kafka as Брокер Kafka
    participant Spark as Spark Structured Streaming
    participant Bronze as Запись Bronze
    participant S3 as Lakehouse SeaweedFS
    participant Rest as Каталог Lakekeeper

    Engineer->>API: POST /api/v2/dags/olist_download/dagRuns (conf, logical_date)
    API->>PG: INSERT dag_run(dag_id, run_id, conf)
    PG-->>API: run_id, queued
    API-->>Engineer: 200, run_id, state=queued
    Scheduler->>PG: SELECT dag_run(dag_id, state=queued)
    PG-->>Scheduler: Параметры запуска
    Scheduler->>DAGs: execute_workload(task_instance=download)
    DAGs->>Load: fetch_snapshot(KaggleSource, SnapshotStore, dataset)
    Load->>Kaggle: download(dataset, destination)
    alt Kaggle вернул архив или повторная попытка успешна
        Kaggle-->>Load: ZIP
        Load->>Snap: save(archive, workspace)
        Snap-->>Load: snapshot_id опубликованного снимка
        Load-->>DAGs: snapshot_id в XCom
        DAGs-->>Scheduler: download=success
        Scheduler->>DAGs: execute_workload(task_instance=start_replay)
        DAGs->>API: trigger_dag_run(dag_id=olist_replay, replay_run_id, conf)
        API->>PG: INSERT dag_run(dag_id, replay_run_id, conf)
        PG-->>API: replay_run_id
        API-->>DAGs: replay_run_id поставлен в очередь
        DAGs-->>Scheduler: start_replay=success
        Scheduler->>PG: SELECT dag_run(dag_id=olist_replay, state=queued)
        PG-->>Scheduler: snapshot_id, speed, max_orders
        Scheduler->>DAGs: execute_workload(task_instance=publish_events)
        DAGs->>Snap: resolve(snapshot_id)
        Snap-->>DAGs: Путь к снимку CSV
        DAGs->>Sim: replay(snapshot, publisher, speed, max_orders)
        Sim->>Domain: build_timeline(snapshot, max_orders)
        Domain-->>Sim: События, отсортированные по event_time
        par Воспроизведение
            loop Каждый исторический интервал с учётом speed
                Sim->>Producer: publish(key=order_id, value=event.to_json())
                Producer-->>Sim: Сообщение поставлено в очередь producer
                Producer->>Kafka: Produce(topic, key, value)
                Kafka-->>Producer: partition, offset
            end
            Sim->>Producer: finish()
            Producer-->>Sim: Все отправки подтверждены Kafka
            Sim-->>DAGs: Число опубликованных событий
            DAGs->>API: PATCH task state(task_instance_id, success)
            API->>PG: UPDATE task_instance(task_instance_id, state)
            PG-->>API: Изменение сохранено
            API-->>DAGs: Статус задачи принят
            DAGs-->>Scheduler: Задача завершена
        and Потоковое чтение
            loop Микропакет с данными
                Spark->>Kafka: Fetch(topic, partition, start_offset)
                Kafka-->>Spark: Ключи, значения, timestamps, offsets
                Spark->>Bronze: write_batch(batch, batch_id)
                Bronze->>S3: PutObject(bucket, file_key, parquet_bytes)
                S3-->>Bronze: ETag
                Bronze->>Rest: commitTable(table, requirements, updates)
                Rest->>PG: UPDATE metadata_location(table, expected_location, new_location)
                PG-->>Rest: Коммит подтверждён
                Rest-->>Bronze: Новый снимок Iceberg
                Bronze-->>Spark: MERGE завершён, можно подтвердить offsets
            end
        end
        Engineer->>API: GET /api/v2/dags/olist_replay/dagRuns/{replay_run_id}
        API->>PG: SELECT dag_run(dag_id=olist_replay, replay_run_id)
        PG-->>API: state=success
        API-->>Engineer: 200, state=success
        Engineer->>Spark: spark-sql -e (SELECT COUNT(*) FROM lakehouse.bronze.olist_events)
        Spark->>Rest: loadTable(namespace=bronze, table=olist_events)
        Rest-->>Spark: Снимок и ссылка на файлы метаданных
        Spark->>S3: GetObject(bucket, file_key)
        S3-->>Spark: Данные снимка
        Spark-->>Engineer: Число записей Bronze
    else Kaggle недоступен после настройки повторов
        Kaggle-->>Load: HTTP или сетевая ошибка
        Load-->>DAGs: Ошибка загрузки
        DAGs->>API: PATCH task state(task_instance_id, failed)
        API->>PG: UPDATE task_instance(task_instance_id, state)
        PG-->>API: Изменение сохранено
        API-->>DAGs: Статус задачи принят
        DAGs-->>Scheduler: download=failed, start_replay=upstream_failed
        Engineer->>API: GET /api/v2/dags/olist_download/dagRuns/{run_id}
        API->>PG: SELECT dag_run(dag_id=olist_download, run_id)
        PG-->>API: state=failed
        API-->>Engineer: 200, state=failed и журнал download в UI
    end
```

## 3. ERD. Данные снимка Olist

ERD описывает зерно сущностей, по которым симулятор читает снимок и строит ключи событий. CSV сохраняются в исходном виде. Bronze хранит одну строку на событие с исходной записью в `raw_value` и транспортными метаданными. Такой формат позволяет перечитать историческое сообщение и построить отдельные факты по позициям, платежам и отзывам при переходе к Silver. [DDL фактической таблицы Bronze](src/olist_pipeline/bronze.py)

`NN` означает обязательное поле, `NULL` — необязательное, `U` — уникальное поле, `NU` — поле без индивидуальной уникальности. Поля с `PK` и маркером «часть PK» образуют составной уникальный ключ. Это логические ограничения контракта снимка.

```mermaid
erDiagram
    BUYER ||--|{ CUSTOMER : "получает идентификаторы"
    CUSTOMER ||--o| ORDERS : "оформляет"
    ORDERS ||--o{ ORDER_ITEM : "содержит"
    ORDERS ||--o{ PAYMENT : "оплачивается"
    ORDERS ||--o{ REVIEW : "получает"
    PRODUCT ||--o{ ORDER_ITEM : "входит в"
    SELLER ||--o{ ORDER_ITEM : "исполняет"

    BUYER {
        string customer_unique_id PK "NN / U, уникальные значения из CSV покупателей"
    }
    CUSTOMER {
        string customer_id PK "NN / U, идентификатор покупателя в заказе"
        string customer_unique_id FK "NN / NU, один покупатель в разных заказах"
        string customer_city "NN / NU"
        string customer_state "NN / NU"
    }
    ORDERS {
        string order_id PK "NN / U"
        string customer_id FK "NN / U"
        string order_status "NN / NU"
        timestamp order_purchase_timestamp "NN / NU"
        timestamp order_approved_at "NULL / NU"
        timestamp order_delivered_carrier_date "NULL / NU"
        timestamp order_delivered_customer_date "NULL / NU"
        timestamp order_estimated_delivery_date "NN / NU"
    }
    ORDER_ITEM {
        string order_id PK, FK "NN / NU, часть PK"
        int order_item_id PK "NN / NU, часть PK"
        string product_id FK "NN / NU"
        string seller_id FK "NN / NU"
        timestamp shipping_limit_date "NN / NU"
        decimal price "NN / NU"
        decimal freight_value "NN / NU"
    }
    PAYMENT {
        string order_id PK, FK "NN / NU, часть PK"
        int payment_sequential PK "NN / NU, часть PK"
        string payment_type "NN / NU"
        int payment_installments "NN / NU"
        decimal payment_value "NN / NU"
    }
    REVIEW {
        string order_id PK, FK "NN / NU, часть PK"
        string review_id PK "NN / NU, часть PK"
        timestamp review_creation_date PK "NN / NU, часть PK"
        timestamp review_answer_timestamp PK "NN / NU, часть PK"
        int review_score "NN / NU"
        string review_comment_title "NULL / NU"
        string review_comment_message "NULL / NU"
    }
    PRODUCT {
        string product_id PK "NN / U"
        string product_category_name "NULL / NU"
        int product_weight_g "NULL / NU"
    }
    SELLER {
        string seller_id PK "NN / U"
        string seller_city "NN / NU"
        string seller_state "NN / NU"
    }
```

`BUYER` — логическая проекция уникальных идентификаторов реальных покупателей. Один покупатель может иметь несколько `customer_id` в разных заказах. `ORDER_ITEM` разрешает связь заказов и товаров M:N. Для заказа допустимы несколько записей отзыва, поэтому ключ отзыва дополнен датами отправки анкеты и ответа. Ключ платежа состоит из заказа и номера платежа. Например, у заказа с двумя позициями и двумя платежами симулятор создаёт две записи каждого типа. Соединение обеих групп по `order_id` до агрегации дало бы четыре строки и удвоило суммы.

## 4. Реализация и принципы проектирования

| Принцип | Где применён | Фрагмент или файл | Что даёт |
| --- | --- | --- | --- |
| KISS | Планирование отправки событий | `remaining_delay = started_at + historical_delay / speed - monotonic()` в [replay.py](src/olist_pipeline/replay.py) | Интервалы вычисляются от общего начала на монотонных часах, поэтому задержка одной отправки не сдвигает весь график. |
| YAGNI | Физическая модель Bronze | `CREATE TABLE ... USING iceberg` в [bronze.py](src/olist_pipeline/bronze.py) | Одна таблица хранит конверт и исходное сообщение для текущего сценария. Расчёт фактов и витрин отложен до обработки Silver и Gold. |
| DRY | Сборка событий из CSV | `EventRule.build(row, purchase_time)` в [events.py](src/olist_pipeline/events.py) | Единый код строит идентификатор, нормализует время и формирует объект события для всех типов. |
| SRP | Kafka-адаптер | `KafkaPublisher.publish(key, value)` и `finish()` в [kafka.py](src/olist_pipeline/kafka.py) | Настройки Kafka, управление очередью и подтверждения доставки сосредоточены в одном классе. |
| OCP | События жизненного цикла заказа | Таблица `RULES` в [events.py](src/olist_pipeline/events.py) | Для нового события из существующего CSV достаточно добавить правило. Алгоритмы сортировки, отправки и записи Bronze принимают тот же конверт. |
| LSP | Подстановка источника архива | `KaggleSource` в [dataset.py](src/olist_pipeline/dataset.py) и `FixtureSource` в [тесте](tests/test_pipeline.py) | Обе реализации возвращают путь к скачанному ZIP в переданном каталоге. `fetch_snapshot` одинаково обрабатывает архивы и сообщает об отсутствующих CSV. |
| ISP | Интерфейс публикации | Протокол `Publisher` в [replay.py](src/olist_pipeline/replay.py) | Симулятору нужны только отправка ключа со значением и ожидание доставки. Такой контракт подходит и для регистрации сообщений в тесте. |
| DIP | Сценарий скачивания снимка | `fetch_snapshot(source: ArchiveSource, store: SnapshotStore)` в [dataset.py](src/olist_pipeline/dataset.py) | Сценарий зависит от контракта источника. Конкретный `KaggleSource` выбирает вызывающая задача [olist_download](dags/olist_download.py). |

### Событийное время и восстановление

- Подтверждение, передача перевозчику и доставка публикуются при наличии фактической метки. Прогноз доставки и срок отгрузки сохраняются в исходной строке. Даты снимка интерпретируются в `America/Sao_Paulo` и переводятся в UTC.
- Позиции и платежи воспроизводятся по времени покупки с `synthetic_time=true`. Для отзывов используются даты создания анкеты и ответа. `ingested_at` берётся из времени добавления записи в Kafka.
- Один раздел Kafka сохраняет порядок публикации. Spark сохраняет offsets на отдельном томе после записи микропакета. Стабильный `event_id` и вставка через `MERGE` позволяют переиграть снимок или заново обработать микропакет после сбоя.
- Декодирование читает поля конверта, а `raw_value` сохраняет байты Kafka. Если заголовок не содержит распознаваемый идентификатор и время, `record_id` строится из топика, раздела и offset. Сценарии инъекции ошибок из FR-18 и маршрутизация в DLQ из FR-06 относятся к следующему этапу. [Spark Structured Streaming и Kafka](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html), [Iceberg MERGE](https://iceberg.apache.org/docs/1.9.2/spark-writes/)

## 5. Дополнительные принципы

| Принцип | Заключение | Применение в проекте |
| --- | --- | --- |
| BDUF | Отклоняем | C4 из ЛР №2 задаёт границы Kafka, Spark и Lakehouse. Схемы витрин и конфигурацию будущих REST-источников определим по конкретным сценариям после проверки формата событий. |
| SoC | Применяем | Airflow отвечает за получение снимка и запуск воспроизведения, симулятор — за зерно и время событий, Spark и Iceberg — за сохранение и повтор обработки. Ошибку каждой стадии можно локализовать по её журналам. |
| MVP | Применяем | Инженер может запустить один исходный снимок, наблюдать поток и запросить сохранённые события. Этот сценарий задаёт минимальный объём учебного стенда. |
| PoC | Применяем | Режим `max_orders=100` проверяет совместимость Kaggle, Airflow, Kafka, Spark и Iceberg на небольшой выборке. Полный снимок нужен для последующей оценки производительности. |

## 6. Запуск и проверка

Команды запуска, проверки строк Bronze и проверки формата файлов приведены в [README](README.md#запуск-стенда). Исходники C4, диаграммы последовательности и ERD приведены в Mermaid в этом отчёте.

| Проверка | Результат |
| --- | --- |
| Сборка и запуск Docker Compose | Kafka, Airflow с LocalExecutor, PostgreSQL, Spark, Lakekeeper и SeaweedFS запустились. Airflow разобрал оба DAG без ошибок. |
| Olist, первые 100 заказов | Kaggle API вернул ZIP с девятью CSV. Симулятор отправил 786 сообщений, Iceberg сохранил 786 уникальных записей в Parquet. |
| Восстановление и повтор первых 100 заказов | После перезапуска Spark и повторной отправки 786 сообщений checkpoint достиг offset 1 572. В Bronze сохранилось 786 записей. |
| Полный прогон Olist | Запуск `lab3_full_olist` через REST API передал в Kafka 807 840 событий. Spark SQL подтвердил 807 840 уникальных записей по 99 441 заказу, все файлы в формате Parquet. Checkpoint достиг offset 809 412 с учётом двух предыдущих отправок по 786 сообщений. |
| Модульные тесты и диаграммы | Прошли два теста Python. Mermaid разобрал обе диаграммы C4, диаграмму последовательности и ERD. |
