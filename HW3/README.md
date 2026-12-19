# Hotel bookings: Airflow + PySpark

Проект содержит ежедневный Airflow DAG для обработки бронирований отеля и шести аналитических отчётов на PySpark.

## Содержимое

- `bookings.csv`, `clients.csv`, `meal_plans.csv`, `room_types.csv` — исходные таблицы;
- `hotel_analytics.py` — функции загрузки, обогащения, аналитики и проверок;
- `dags/hotel_bookings_dag.py` — DAG `hotel_bookings_daily_analytics`;
- `data/processed/` — создаётся при запуске, содержит обогащённые данные в Parquet;
- `results/` — создаётся при запуске, содержит CSV-отчёты по каждому запросу.

## Установка

Нужны Python, Java и зависимости из `requirements.txt`:

```bash
pip install -r requirements.txt
```

Версию Airflow рекомендуется устанавливать с официальным constraints-файлом, соответствующим версии Python и Airflow: <https://airflow.apache.org/docs/apache-airflow/stable/installation/index.html>.

## Подключение DAG к Airflow

1. Добавьте папку проекта в `PYTHONPATH`, чтобы Airflow мог импортировать `hotel_analytics.py`.
2. Скопируйте или создайте ссылку на `dags/hotel_bookings_dag.py` в каталог `dags` Airflow.
3. В Airflow включите DAG `hotel_bookings_daily_analytics` и запустите его вручную для первой проверки.

Например, при запуске из корня данного проекта:

```bash
export PYTHONPATH="$(pwd):$PYTHONPATH"
airflow dags test hotel_bookings_daily_analytics 2026-01-01
```

## Логика DAG

`prepare_data` загружает и объединяет четыре CSV, добавляет вычисляемые поля и сохраняет Parquet. Затем параллельно выполняются `query_1`–`query_6`. После каждого запроса запускается своя проверка непустого результата. Финальная задача `report_final_status` сообщает об успехе либо перечисляет задачи с проблемным статусом.

## Результаты

Каждая аналитическая задача сохраняет один или несколько CSV-отчётов в `results/query_N/`. Записи выводятся как Spark CSV-каталоги с одним файлом `part-*.csv`.
