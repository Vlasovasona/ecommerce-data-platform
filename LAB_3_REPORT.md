# Лабораторная работа №3. Принципы проектирования на уровне методов и классов

## Титульный блок

| Поле | Значение |
|---|---|
| **Учащийся** | Власова Софья Юрьевна |
| **Группа** | РИС-23-1 |
| **Вариант** | Корпоративная дата-платформа для анализа транзакций интернет-магазина |
| **Ссылка на работу №1** | [LAB_1.md](LAB_1.md) |
| **Ссылка на работу №2** | [LAB_2.md](LAB_2.md) |
| **Хранилище** | [ecommerce-data-platform](https://github.com/Vlasovasona/ecommerce-data-platform) |
| **Выбранный вариант использования** | UC-18 [FR-18] «Запуск симулятора потока» |

**Тема:** Использование принципов проектирования на уровне методов и классов.

**Цель:** Получить опыт проектирования и реализации модулей с использованием принципов KISS, YAGNI, DRY, SOLID и других.

---

## Краткое описание выбранного варианта использования

Инженер запускает `olist_download`. Airflow выгружает снимок Olist из Kaggle (FR-01) и передаёт его идентификатор в `olist_replay`. Сценарий выбран из-за правил восстановления хронологии и сохранения разной гранулярности заказов, позиций, платежей и отзывов. Симулятор в задаче Airflow публикует события в Kafka, а Spark сохраняет их в Iceberg Bronze (FR-02 и часть FR-05).

---

## Оглавление

1. [Диаграмма контейнеров](#1-диаграмма-контейнеров)
2. [Диаграмма компонентов](#2-диаграмма-компонентов)
3. [Диаграмма последовательностей](#3-диаграмма-последовательностей)
4. [Модель базы данных Olist](#4-модель-базы-данных-olist)
5. [Применение основных принципов разработки](#5-применение-основных-принципов-разработки)
6. [Дополнительные принципы разработки](#6-дополнительные-принципы-разработки)
7. [Запуск и проверка](#7-запуск-и-проверка)

---

## 1. Диаграмма контейнеров

![Диаграмма контейнеров из ЛР №2 с выделением реализованных контейнеров](C4_model/02-container-LR3.png)

**Детализируемый контейнер — «Оркестратор» (Apache Airflow 3).** Фиолетовая обводка в выдержке ниже обозначает контейнер, раскрытый на следующем уровне. Симулятор выполняется внутри оркестратора в задаче `olist_replay.publish_events`.

---

## 2. Диаграмма компонентов

![Диаграмма компонентов AF](C4_model/03-components-AF.png)

**Компоненты с прикладным кодом выделены фиолетовым.** `Executor` запускает задачи из `DAG directory`, а `Worker` выполняет их код в локальном процессе внутри `airflow-scheduler`. `Webserver` на схеме соответствует сервису `airflow-ui`, который запускает API-сервер Airflow 3.

| № | Компонент | Роль | Функциональное требование | Файл с кодом |
|---|---|---|---|---|
| 1 | **DAG directory** | Определения двух DAG и передача параметров запуска | FR-01, FR-14, FR-18 | [olist_download.py](dags/olist_download.py), [olist_replay.py](dags/olist_replay.py) |
| 2 | **Worker** | Загрузка архива и сохранение снимка | FR-01 | [dataset.py](src/olist_pipeline/dataset.py) |
| 3 | **Worker** | Хронология событий, интервалы воспроизведения и публикация | FR-18, FR-02 | [events.py](src/olist_pipeline/events.py), [replay.py](src/olist_pipeline/replay.py), [kafka.py](src/olist_pipeline/kafka.py) |
| 4 | Executor, Scheduler и Webserver | Выполнение задач, планирование и интерфейс запуска | FR-14 | [docker-compose.yml](docker-compose.yml) |

PostgreSQL хранит состояния запусков, задач и XCom. Файловые журналы задач на стенде хранятся в томе `airflow-logs`.

---

## 3. Диаграмма последовательности

Диаграмма показывает путь от запуска `olist_download` инженером до записи событий в Iceberg.


```mermaid
sequenceDiagram
    actor Engineer as Инженер данных
    participant Download as Airflow · olist_download
    participant Kaggle as KaggleSource
    participant S3 as SnapshotStore / SeaweedFS
    participant Replay as Airflow · olist_replay
    participant Kafka as KafkaPublisher / Kafka
    participant Spark as Spark Structured Streaming
    participant Bronze as Iceberg Bronze

    Engineer->>Download: Trigger DAG olist_download (speed, max_orders)
    alt Параметры валидны, запуск зарегистрирован
        Download-->>Engineer: run_id, queued

        Download->>Kaggle: download(dataset, destination)
        alt Архив получен
            Kaggle-->>Download: archive (Path)
        else Kaggle недоступен, отказано в доступе или истёк тайм-аут
            Kaggle-->>Download: Ошибка скачивания
            break Текущая попытка download завершилась ошибкой
                Download-->>Engineer: up_for_retry, после исчерпания попыток failed
            end
        end

        Download->>S3: store.save(archive)
        alt ZIP валиден и S3 сохранил объект
            S3-->>Download: snapshot_id (str)
        else Ключ SHA-256 уже существует, S3 вернул HTTP 412
            S3-->>Download: Тот же snapshot_id (str)
        else Повреждённый ZIP, отсутствует CSV или запись в S3 не удалась
            S3-->>Download: Ошибка проверки или записи
            break Текущая попытка download завершилась ошибкой
                Download-->>Engineer: up_for_retry, после исчерпания попыток failed
            end
        end

        Download->>Replay: TriggerDagRunOperator(trigger_dag_id, trigger_run_id, conf)
        alt Запуск зарегистрирован
            Replay-->>Download: replay_run_id, queued
            Download-->>Engineer: olist_download success
        else Запуск с тем же идентификатором уже существует
            Replay-->>Download: DagRunAlreadyExists
            break Используется ранее созданный запуск
                Download-->>Engineer: Задача start_replay получает skipped
            end
        else Airflow не смог зарегистрировать запуск
            Replay-->>Download: Ошибка запуска
            break Воспроизведение не запущено
                Download-->>Engineer: Задача start_replay получает failed
            end
        end

        Replay->>S3: store.open(snapshot_id)
        alt ZIP прочитан порциями и SHA-256 совпал
            S3-->>Replay: snapshot (zipfile.Path)
        else Снимок отсутствует, чтение прервано или SHA-256 не совпал
            S3-->>Replay: Ошибка чтения или проверки
            break Текущая попытка publish_events завершилась ошибкой
                Replay-->>Engineer: up_for_retry, после исчерпания попыток failed
            end
        end

        loop Для каждого события
            Replay->>Kafka: publisher.publish(key, value)
            alt Сообщение поставлено в локальную очередь
                Kafka-->>Replay: publish вернул None
            else Локальная очередь заполнена
                Kafka-->>Replay: BufferError, адаптер вызывает poll и повторяет отправку
            else Обнаружена ошибка доставки или отправки
                Kafka-->>Replay: Исключение
                break Текущая попытка publish_events завершилась ошибкой
                    Replay-->>Engineer: up_for_retry, после исчерпания попыток failed
                end
            end
        end

        Replay->>Kafka: publisher.finish()
        alt Kafka подтвердила все сообщения
            Kafka-->>Replay: Очередь опустела, ошибок доставки нет
            Replay-->>Engineer: olist_replay success, published (int)
        else Ошибка доставки или остались неподтверждённые сообщения
            Kafka-->>Replay: RuntimeError
            Replay-->>Engineer: up_for_retry, после исчерпания попыток failed
        end
    else Некорректные параметры или Airflow не смог создать запуск
        Download-->>Engineer: Ошибка запуска в API / UI
    end

    Note over Kafka,Spark: Spark читает Kafka независимо от состояния DAG
    loop Микропакеты с интервалом 10 секунд
        Spark->>Kafka: Fetch(topic, partition, start_offset)
        alt Доступны сообщения
            Kafka-->>Spark: Данные и offsets микропакета
        else Новых сообщений нет
            Kafka-->>Spark: Пустой результат
        else Чтение Kafka завершилось ошибкой
            Kafka-->>Spark: Ошибка брокера или недоступный offset
            break После исчерпания попыток чтения запрос завершается
                Note over Spark: Compose перезапускает Spark при аварийном выходе
            end
        end

        opt Микропакет содержит записи
            Spark->>Spark: decode_envelope(messages)
            alt Заголовок распознан
                Spark-->>Spark: record_id из event_id
            else Заголовок не распознан
                Spark-->>Spark: record_id из Kafka topic, partition и offset, исходные байты сохранены
            end

            Spark->>Spark: write_batch(batch, batch_id)
            alt Дубликаты сведены к одной строке на record_id
                Spark->>Bronze: MERGE INTO olist_events (incoming, record_id)
                alt Коммит Iceberg успешен
                    Bronze-->>Spark: MERGE выполнен
                    Spark-->>Spark: write_batch завершён, затем фиксируется checkpoint
                else Каталог или хранилище недоступны, коммит завершился ошибкой
                    Bronze-->>Spark: Исключение MERGE
                    Spark-->>Spark: write_batch завершился ошибкой, checkpoint не продвинут
                end
            else Ошибка вычисления микропакета
                Spark-->>Spark: write_batch завершился ошибкой, checkpoint не продвинут
            end
        end
    end
```


### Хранение исходного снимка в SeaweedFS

```mermaid
flowchart LR
    Kaggle["Kaggle · исходный ZIP"] --> Download["Airflow · olist_download"]
    Download -->|Условный S3 PutObject| Raw["SeaweedFS · warehouse/raw/olist"]
    Raw -->|S3 GetObject порциями| Replay["Airflow · olist_replay"]
    Replay --> Kafka["Kafka"]
    Kafka --> Spark["Spark Structured Streaming"]
    Spark --> Bronze["Iceberg Bronze · Parquet в SeaweedFS"]
```

---

## 4. Модель базы данных Olist

ERD описывает логическую модель исходного снимка Olist. `NN` означает обязательное поле, `NULL` — необязательное, `U` — индивидуально уникальное, `NU` — без индивидуальной уникальности. Поля, отмеченные `PK` в одной сущности, вместе образуют её первичный ключ. `FK` отмечает внешний ключ.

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

- **1..*** — у каждого покупателя `BUYER` есть один или несколько идентификаторов в `CUSTOMER`. `BUYER` выделен логически по уникальным значениям `customer_unique_id`.
- **0..1** — одной записи `CUSTOMER` соответствует не более одного заказа. У каждого заказа есть ровно один `customer_id`.
- **M:N** — заказ может содержать несколько товаров, а товар может встречаться в нескольких заказах. Связь реализована через `ORDER_ITEM` с составным ключом `(order_id, order_item_id)`.
- У заказа может быть несколько позиций, платежей и отзывов. Каждая запись относится к одному заказу. Позиции и платежи образуют отдельные факты. Например, соединение двух позиций с двумя платежами по одному `order_id` даст четыре строки и удвоит суммы.

В RAW исходные CSV хранятся в ZIP в SeaweedFS. В Bronze каждое событие сохраняется в одной строке Iceberg с исходным сообщением и метаданными Kafka. Ключи ERD описывают связи исходных сущностей. [DDL таблицы Bronze](src/olist_pipeline/bronze.py)

---

## 5. Применение основных принципов разработки

| Принцип | Где применён | Фрагмент или файл | Что даёт |
| --- | --- | --- | --- |
| KISS | Планирование отправки событий | `remaining_delay = started_at + historical_delay / speed - monotonic()` в [replay.py](src/olist_pipeline/replay.py) | Время каждой отправки рассчитывается от общего начала по монотонным часам. После задержки симулятор сокращает или пропускает ожидание перед следующей отправкой. |
| YAGNI | Физическая модель Bronze | `CREATE TABLE ... USING iceberg` в [bronze.py](src/olist_pipeline/bronze.py) | Одна таблица хранит конверт и исходное сообщение для текущего сценария. Факты и витрины для этого сценария отложены. |
| DRY | Сборка событий из CSV | `EventRule.build(row, purchase_time)` в [events.py](src/olist_pipeline/events.py) | Единый код строит идентификатор, нормализует время и формирует объект события для всех типов. |
| SRP | Kafka-адаптер | `KafkaPublisher.publish(key, value)` и `finish()` в [kafka.py](src/olist_pipeline/kafka.py) | Настройки Kafka, управление очередью и подтверждения доставки сосредоточены в одном классе. |
| OCP | События жизненного цикла заказа | Таблица `RULES` в [events.py](src/olist_pipeline/events.py) | Для нового типа события из уже используемого CSV с тем же контрактом достаточно добавить правило. Алгоритмы сортировки, отправки и записи Bronze принимают тот же конверт. |
| LSP | Подстановка источника архива | `KaggleSource` в [dataset.py](src/olist_pipeline/dataset.py) и `FixtureSource` в [тесте](tests/test_pipeline.py) | Обе реализации возвращают путь к ZIP в переданном каталоге. `fetch_snapshot` передаёт архив в `SnapshotStore.save()`, который проверяет CSV перед записью в SeaweedFS. |
| ISP | Интерфейс публикации | Протокол `Publisher` в [replay.py](src/olist_pipeline/replay.py) | Симулятору нужны только отправка ключа со значением и ожидание доставки. В тесте `RecordingPublisher` реализует тот же контракт и записывает сообщения для проверки их порядка и содержимого. |
| DIP | Сценарий скачивания снимка | `fetch_snapshot(source: ArchiveSource, store: SnapshotStore, dataset: str = DATASET)` в [dataset.py](src/olist_pipeline/dataset.py) | Для получения архива функция зависит от протокола `ArchiveSource`. Конкретный `KaggleSource` выбирает вызывающая задача [olist_download](dags/olist_download.py). |

---

## 6. Дополнительные принципы разработки

| Принцип | Заключение | Применение в проекте |
| --- | --- | --- |
| BDUF | Отклоняем | C4 из ЛР №2 задаёт границы Kafka, Spark и Lakehouse. Схемы витрин и конфигурацию будущих REST-источников определим по конкретным сценариям после проверки формата событий. |
| SoC | Применяем | Airflow оркестрирует загрузку и воспроизведение. SeaweedFS хранит исходный архив, симулятор формирует события, Kafka передаёт их, Spark ведёт checkpoint и пишет микропакеты в Iceberg. |
| MVP | Применяем | Инженер может скачать снимок Olist, запустить его воспроизведение и проверить сохранённые события запросом Spark SQL. Этот сценарий задаёт минимальный объём учебного стенда. |
| PoC | Применяем | Режим `max_orders=100` сохраняет полный исходный ZIP в SeaweedFS и ограничивает воспроизведение первыми 100 заказами. Так проверяется прохождение событий через Kafka и Spark в Iceberg. |

---

## 7. Запуск и проверка

Команды запуска, проверки строк Bronze и проверки формата файлов приведены в [README](README.md#запуск-стенда). Диаграммы C4 встроены как PNG. Диаграмма последовательности, схема Raw Snapshot и ERD приведены в Mermaid.

| Проверка | Результат |
| --- | --- |
| Сборка и запуск Docker Compose | Kafka, Airflow с LocalExecutor, PostgreSQL, Spark, Lakekeeper и SeaweedFS запустились. Airflow разобрал оба DAG без ошибок. |
| Первоначальный прогон Olist, первые 100 заказов | Kaggle API вернул ZIP с девятью CSV. Симулятор отправил 786 сообщений, Iceberg сохранил 786 уникальных записей в Parquet. |
| Первоначальный стенд, восстановление и повтор первых 100 заказов | После перезапуска Spark и повторной отправки 786 сообщений checkpoint достиг offset 1 572. В Bronze сохранилось 786 записей. |
| Полный прогон Olist до переноса Raw Snapshot в SeaweedFS | Запуск `lab3_full_olist` через REST API передал в Kafka 807 840 событий. Spark SQL подтвердил 807 840 уникальных записей по 99 441 заказу, все файлы в формате Parquet. Checkpoint достиг offset 809 412 с учётом двух предыдущих отправок по 786 сообщений. |
| Модульные тесты и диаграммы | Прошли два теста Python. Проверен синтаксис диаграммы последовательности, схемы Raw Snapshot и ERD. |
| Raw Snapshot в SeaweedFS | Снимок Olist сохранён по S3. SeaweedFS отклонил условную перезапись с HTTP 412. При чтении этого снимка Kafka подтвердила 786 событий первых 100 заказов. После этого Spark SQL показал 807 840 строк в уже заполненной таблице Bronze. |
