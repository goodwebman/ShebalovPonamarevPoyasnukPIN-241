# Происхождение данных: почасовой спрос Seoul Bike Sharing Demand

## 1. Контекст анализа

### Вопрос

Основной вопрос [Project Brief](project_brief.md), разобранный в ЛР № 5 ([метрики](metrics.md)): как различается
средний почасовой спрос на прокат велосипедов по часам суток в разные сезоны и в рабочие, выходные и праздничные дни?

### Выбранное значение метрики

**Средний почасовой спрос в рабочие дни в 18 часов - 1 766,3 аренды в час.**

| Свойство          | Значение                                                                                                    |
|-------------------|-------------------------------------------------------------------------------------------------------------|
| Метрика           | `avg_rentals_per_hour` - средний почасовой спрос                                                            |
| Единица измерения | Аренды за один час работы проката                                                                           |
| Период            | Весь снимок: 2017-12-01 00:00 - 2018-11-30 23:00                                                            |
| Срез              | `day_type = 'workday'`, `rental_hour = 18`                                                                  |
| Состав расчёта    | 247 часов группы (по одному на каждую рабочую дату), из них 238 значений в среднем; 9 нерабочих часов исключены |
| Точное значение   | 420 383 аренды / 238 значений = 1 766,315…                                                                  |

### Исходные данные

- Первоисточник: набор Seoul Bike Sharing Demand, UCI Machine Learning Repository (ID 560, DOI
  [10.24432/C5F62R](https://doi.org/10.24432/C5F62R), CC BY 4.0), прямой CSV
  `https://archive.ics.uci.edu/ml/machine-learning-databases/00560/SeoulBikeData.csv`. Файл 604 166 байт, SHA-256
  `373339b71a8935d69e9af0abf26a70744632119862eeb3919efb389a7b749c60` ([происхождение снимка](../data/source/README.md)).
- Способ загрузки: DAG Airflow `ingest_raw` с логической датой `2026-10-24`. Задача `wait_for_primary_source`
  (`HttpSensor`, запрос `HEAD`) ждёт доступности источника, задача `load_to_raw` скачивает файл и сохраняет байты без
  изменений; существующий объект не перезаписывается.
- Исходный датасет в `raw`:

```text
s3://raw/seoul_bike_sharing/ingested_on=2026-10-24/SeoulBikeData.csv
```

## 2. Схема происхождения данных (data lineage)

Пунктир - вход, который не участвует в обычном запуске. Скруглённые узлы - временные таблицы и представления DuckDB,
которые существуют только во время выполнения ноутбука; в метке указаны ноутбук и ячейка, где они создаются.

```mermaid
flowchart TD
    src["Источник UCI<br/>SeoulBikeData.csv (HTTP)"]
    fallback["data/source/SeoulBikeData.csv<br/>Git-снимок для ручного fallback"]
    raw["raw: s3://raw/seoul_bike_sharing/ingested_on=2026-10-24/<br/>SeoulBikeData.csv (8 760 строк)"]
    raw_data(["TEMP VIEW raw_data<br/>profile_quality.ipynb, ячейка setup"])
    checked(["TEMP VIEW parsed_raw → checked_data<br/>profile_quality.ipynb, ячейки rule-helpers, prepare-sql"])
    staging_data(["TEMP VIEW staging_data<br/>profile_quality.ipynb, ячейка prepare-sql"])
    quarantine_data(["TEMP VIEW quarantine_data<br/>profile_quality.ipynb, ячейка prepare-sql"])
    staging["staging: s3://staging/seoul_bike_sharing/source_ingested_on=2026-10-24/<br/>staging.parquet (8 760 строк, 15 полей)"]
    quarantine["staging: …/source_ingested_on=2026-10-24/<br/>quarantine.parquet (0 строк)"]
    staging_view(["TEMP VIEW staging<br/>build_mart.ipynb, ячейка input"])
    mart_build(["TEMP TABLE hourly_rentals<br/>build_mart.ipynb, ячейка build"])
    mart["mart: s3://mart/seoul_bike_sharing/source_ingested_on=2026-10-24/<br/>hourly_rentals.parquet (8 760 строк, 8 полей)"]
    input(["TEMP TABLE hourly_rentals<br/>calculate_metrics.ipynb, ячейка input"])
    overall(["TEMP TABLE metrics_overall<br/>общий итог, 1 строка<br/>calculate_metrics.ipynb, ячейка overall"])
    main(["TEMP TABLE metrics_by_day_type_hour<br/>основная группировка, 72 строки<br/>calculate_metrics.ipynb, ячейка main-grouping"])
    refined(["TEMP TABLE metrics_by_season_day_type_hour<br/>уточняющая группировка, 288 строк<br/>calculate_metrics.ipynb, ячейка refined-grouping"])
    values(["TEMP TABLE functioning_hour_rentals<br/>отдельные значения, 8 465 строк<br/>calculate_metrics.ipynb, ячейка values"])

    src -->|"DAG ingest_raw: HttpSensor ждёт источник, load_to_raw копирует байты без изменений"| raw
    fallback -.->|"ручная загрузка, если источник недоступен"| raw
    raw -->|"заголовок Latin-1 через csv_header, данные read_csv со 2-й строки, все поля как строки"| raw_data
    raw_data -->|"разбор даты, часа и числа аренд; 9 правил качества как признаки нарушений"| checked
    checked -->|"нарушено критическое правило: 14 исходных полей + причины"| quarantine_data
    checked -->|"нет критических нарушений: snake_case, явные типы, флаг влажности"| staging_data
    quarantine_data -->|"COPY в Parquet (0 строк, схема из 16 полей)"| quarantine
    staging_data -->|"COPY в Parquet, перечитывание и проверка баланса"| staging
    staging -->|"read_parquet всех строк"| staging_view
    staging_view -->|"8 из 15 полей без фильтра и JOIN; вычислены rental_isodow и day_type"| mart_build
    mart_build -->|"COPY в Parquet, перечитывание и 34 проверки"| mart
    mart -->|"read_parquet всех 8 760 строк"| input
    input -->|"метрики по всем строкам"| overall
    input -->|"GROUP BY day_type, rental_hour; доля через sum() OVER ()"| main
    input -->|"GROUP BY season, day_type, rental_hour; отметка малых групп"| refined
    input -->|"WHERE is_functioning_hour; признаки строки сохранены"| values
```

Где выполняются преобразования:

| Шаг                         | Файл                                                                                                  | Результат проверок                                                                                               |
|-----------------------------|-------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------|
| Загрузка в `raw`            | [airflow/dags/ingest_raw.py](../airflow/dags/ingest_raw.py), [src/ingestion/load_raw.py](../src/ingestion/load_raw.py) | Чтение raw-объекта: [scripts/read_raw.py](../scripts/read_raw.py); снимки экрана в `docs/screenshots/lab-02/` |
| Профиль, качество, staging  | [notebooks/profile_quality.ipynb](../notebooks/profile_quality.ipynb)                                 | [docs/data_quality_report.md](data_quality_report.md), шаг 6 ноутбука                                            |
| Сборка витрины              | [notebooks/build_mart.ipynb](../notebooks/build_mart.ipynb)                                           | [docs/mart.md](mart.md), раздел 5 ноутбука                                                                       |
| Расчёт метрик               | [notebooks/calculate_metrics.ipynb](../notebooks/calculate_metrics.ipynb)                             | [docs/metrics.md](metrics.md), раздел 4 ноутбука                                                                 |

Ключи, фильтры и правила на пути:

- **raw → staging.** Ключ - пара `Date` × `Hour`; правило `date_hour_unique` подтвердило уникальность. Строка уходит в
  карантин при нарушении любого из семи критических правил (обязательные поля, дата в периоде, час 0-23, число аренд -
  целое неотрицательное, допустимые категории, уникальность ключа, отсутствие аренд в нерабочий час). Нарушений нет:
  **8 760 raw = 8 760 staging + 0 карантин**. Правило влажности (`flag`) отметило 17 часов признаком
  `quality_humidity_in_physical_range_violated`, строки сохранены. Raw-объект после запуска не изменился (ETag, размер,
  время изменения).
- **staging → mart.** Фильтров и `JOIN` нет, справочники не используются: **8 760 staging = 8 760 витрина + 0
  исключённых**. Сверка всех полей со `staging` через `EXCEPT ALL` в обе стороны расхождений не нашла, пройдены все
  34 проверки, у каждой из 365 дат 24 часа.
- **mart → результаты ЛР № 5.** Витрина читается целиком. Нерабочие часы отсекаются не фильтром строк, а условием
  `FILTER (WHERE is_functioning_hour)` в среднем и медиане и условием `WHERE is_functioning_hour` в выборке значений.
  Пройдены 20 проверок: суммы часов и аренд по обеим группировкам равны общему итогу (8 760 часов, 6 172 314 аренд),
  доли дают 100 %, значений в выборке 8 465 - столько же, сколько рабочих часов, уточнение, свёрнутое по сезонам,
  совпадает с основной группировкой.

## 3. Маршрут данных для выбранного значения метрики

### Сохранённый вывод

Файл [notebooks/calculate_metrics.ipynb](../notebooks/calculate_metrics.ipynb), раздел «2. Метрики, общий итог и
основная группировка», ячейка `main-grouping` (запуск № 6). В выведенной таблице строка «Тип дня» = `workday`,
«Час» = `18`; столбец «Средний спрос, аренд/ч» = **1766.3**. В той же строке: «Часов» 247, «Рабочих» 238,
«Нерабочих» 9, «Значений в среднем» 238, «Аренд всего» 420 383. В таблице DuckDB это строка
`metrics_by_day_type_hour` с условием `day_type = 'workday' AND rental_hour = 18`, столбец `avg_rentals_per_hour`;
вывод округлён до 0,1, таблица хранит точное значение.

### SQL расчёта

Формула задана один раз в ячейке `metrics-sql` и подставляется в запрос ячейки `main-grouping`:

```sql
-- METRICS_SQL (фрагмент)
count(*) AS hours,
count(*) FILTER (WHERE is_functioning_hour) AS functioning_hours,
count(rented_bike_count) FILTER (WHERE is_functioning_hour) AS demand_values,
avg(rented_bike_count) FILTER (WHERE is_functioning_hour) AS avg_rentals_per_hour,
sum(rented_bike_count) AS total_rentals

-- main-grouping
SELECT day_type, rental_hour, count(DISTINCT rental_date) AS dates, {METRICS_SQL}
FROM hourly_rentals
GROUP BY day_type, rental_hour
```

- Группировка - `day_type` × `rental_hour`: в выбранную группу попадают строки, где `day_type = 'workday'` и
  `rental_hour = 18`, - 247 строк, по одной на каждую рабочую дату снимка.
- Формула - среднее `rented_bike_count` по строкам группы с `is_functioning_hour = true`. Число значений -
  `demand_values` = 238; оно же знаменатель среднего.
- Нерабочие часы. 9 часов группы приходятся на даты остановки проката (2018-04-11, 2018-05-10, 2018-09-18, 2018-09-19,
  2018-09-28, 2018-10-02, 2018-10-04, 2018-11-06, 2018-11-09). В них `rented_bike_count = 0` - известный ноль из-за
  остановки. Условие `FILTER` исключает их из среднего; если бы их учитывали, среднее упало бы до
  420 383 / 247 = 1 702,0. В сумму аренд группы они входят, но ничего не добавляют, поэтому здесь
  среднее = `total_rentals / demand_values` = 420 383 / 238.
- Пропуски. `avg` пропускает `NULL`, и такой час уменьшил бы `demand_values`, оставшись в `functioning_hours`. В витрине
  `NULL` в `rented_bike_count` нет (проверено в ЛР № 4 и в ячейке `input`), поэтому 238 = 238.
- Отрицательных значений нет: их не пропускает критическое правило ЛР № 3 `rented_count_non_negative_integer`.
- Флаг влажности на значение не влияет: помеченные часы участвуют в расчёте наравне с остальными.

### Входные данные расчёта

Запрос ячейки `input` читает витрину целиком и без отбора строк:

```sql
CREATE OR REPLACE TEMP TABLE hourly_rentals AS
SELECT * FROM read_parquet('s3://mart/seoul_bike_sharing/source_ingested_on=2026-10-24/hourly_rentals.parquet',
                           hive_partitioning = false)
```

Путь собран из параметров `DATASET_SLUG`, `SOURCE_INGESTED_ON`, `MART_NAME` (ячейка `parameters`). Перед расчётом
проверяется, что схема из восьми полей совпадает с ожидаемой.

### Ключевые поля

- **`rented_bike_count`** - мера в формуле. В витрине перенесено из `staging` без изменения. В staging -
  `parsed_count`: строка `Rented Bike Count` из raw, если она целиком состоит из цифр, приведённая к `INTEGER`.
- **`is_functioning_hour`** - фильтр в `FILTER`. Перенесено из `staging` без изменения; в staging -
  `"Functioning Day" = 'Yes'`.
- **`day_type`** - группировка и условие отбора строки. Вычисляется при сборке витрины:
  `CASE WHEN is_holiday THEN 'holiday' WHEN isodow(rental_date) IN (6, 7) THEN 'weekend' ELSE 'workday' END`.
  За ним стоят два поля raw: `Holiday` (через `is_holiday = "Holiday" = 'Holiday'`) и `Date` (через `rental_date`).
- **`rental_hour`** - группировка и условие отбора строки. Перенесено из `staging`; в staging - строка `Hour` из цифр,
  приведённая к `INTEGER`.
- **`count(*)`** - `hours` = 247: одна строка - один час одной даты, поэтому для группы «рабочий день × 18 часов» это
  число рабочих дат. Каждая строка витрины входит в одну группу, так как пара `rental_date` × `rental_hour` уникальна
  (`date_hour_unique` в ЛР № 3, проверка ключа в ЛР № 4). Поле группировки `rental_hour` получено из `Hour`.

Связь полей через одно исходное поле: `rental_date`, `rental_isodow` и `day_type` получены из одного поля raw `Date`.
`rental_date` - разобранная дата, `rental_isodow` - её ISO-день недели, а `day_type` использует тот же день недели вместе
с признаком праздника. Ошибка разбора `Date` изменила бы все три поля сразу.

### Словарь ключевых полей

Полный маппинг всех восьми полей витрины - в [docs/mart.md](mart.md), раздел «2. Сопоставление полей»; определения
остальных метрик - в [docs/metrics.md](metrics.md), раздел «2. Метрики».

| Поле витрины          | Смысл                                         | Тип       | Единица        | Источник в raw                  | Преобразование raw → staging → mart                                                                                                     | Роль в расчёте                                |
|-----------------------|-----------------------------------------------|-----------|----------------|---------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------|
| `rented_bike_count`   | Число аренд за час во всей системе проката    | `INTEGER` | Аренды за час  | `Rented Bike Count`             | Строка из цифр → `INTEGER` (`parsed_count`); в mart без изменения                                                                       | Мера: числитель среднего                      |
| `is_functioning_hour` | Работал ли прокат в этот час                  | `BOOLEAN` | Признак        | `Functioning Day`               | `"Functioning Day" = 'Yes'`; в mart без изменения                                                                                       | Фильтр: какие часы входят в среднее           |
| `day_type`            | Тип дня: `workday`, `weekend`, `holiday`      | `VARCHAR` | Категория      | `Holiday`, `Date`               | `Holiday = 'Holiday'` → `is_holiday`; `Date` по формату `%d/%m/%Y` → `rental_date`; в mart `CASE` с приоритетом праздника               | Группировка, отбор `workday`                  |
| `rental_hour`         | Час суток наблюдения                          | `INTEGER` | Час, 0-23      | `Hour`                          | Строка из цифр → `INTEGER`; в mart без изменения                                                                                        | Группировка, отбор часа 18                    |
| `rental_date`         | Дата наблюдения                               | `DATE`    | Дата           | `Date`                          | `try_strptime(trim("Date"), '%d/%m/%Y')::DATE`; в mart без изменения                                                                    | Источник `day_type`; `dates` в группе - 247    |

## 4. Влияние замены признака праздника официальным календарём

**Сценарий.** Признак `Holiday` источника расходится с официальным календарём выходных Республики Корея (Project
Brief, раздел 5.1). Предположим, что тип дня будет строиться по официальному календарю: в staging появится вход -
справочник праздничных дат, а `is_holiday` будет получаться соединением с ним по `rental_date` вместо разбора
`Holiday`.

**Где возникает изменение.** На шаге `raw → staging` в [profile_quality.ipynb](../notebooks/profile_quality.ipynb):
меняется происхождение `is_holiday`, к схеме добавляется справочник как вход в соединение. Raw-объект и правила
качества, кроме `categories_valid` для `Holiday`, не меняются; ключ `Date` × `Hour` и число строк сохраняются, если
соединение `LEFT JOIN` по дате не размножает строки - это нужно проверить уникальностью дат в справочнике.

**Что затронет.**

| Набор данных или результат                     | Затронуто?            | Через что                                                                                                                                 |
|------------------------------------------------|-----------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| `staging.parquet`                              | Да                    | Значения `is_holiday` на изменившихся датах; остальные 14 полей - нет                                                                     |
| `hourly_rentals.parquet`                       | Да                    | `is_holiday` и `day_type` (правило `CASE`); `rental_date`, `rental_hour`, `rental_isodow`, `season`, `is_functioning_hour`, `rented_bike_count` - нет |
| Проверки ЛР № 4                                | Частично              | Число дат по типам (18 / 100 / 247) и минимум рабочих часов праздничного профиля; баланс строк и сверка со staging - нет                   |
| `metrics_overall`                              | Нет                   | Не группирует по `day_type`: 8 760 часов, 729,2 аренды в час, 6 172 314 аренд не изменятся                                                 |
| `metrics_by_day_type_hour`                     | Да                    | `GROUP BY day_type`: размеры групп, средние, медианы, суммы и доли всех типов дня, затронутых переносом дат; знаменатель доли не изменится |
| `metrics_by_season_day_type_hour`              | Да                    | То же в сезонах, где есть изменившиеся даты: зима (декабрь 2017), весна (май 2018), лето (июнь), осень (сентябрь)                          |
| `functioning_hour_rentals`                     | Частично              | Меняется только столбец `day_type` у изменившихся дат; число значений (8 465) и их сумма - нет                                            |

**Влияние на выбранное значение - да.** Группа «рабочий день × 18 часов» отбирается по `day_type`, а перенос дат
меняет её состав в обе стороны. Из названных в Project Brief дат рабочими станут 2017-12-22 (пятница) и 2018-05-01
(вторник), сейчас отнесённые к праздникам; праздниками станут 2018-05-07 (понедельник), 2018-06-13 и 2018-09-26 (среды),
сейчас рабочие. Изменятся `hours`, `demand_values`, `total_rentals` и `avg_rentals_per_hour`. По значениям витрины в
18 часов этих дат (671 и 2 082 аренды у входящих, 2 268, 2 479 и 2 339 у выходящих, все часы рабочие) оценка
среднего - (420 383 + 671 + 2 082 − 2 268 − 2 479 − 2 339) / (238 + 2 − 3) = 416 050 / 237 ≈ 1 755,5 аренды в час.
Оценка учитывает только перечисленные даты; итог зависит от полного состава справочника. Знаменатель доли
`period_total_rentals` (6 172 314) и общий итог от изменения не зависят.
