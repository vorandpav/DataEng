# Lab 6 — Iceberg + PySpark (Frontend, медианы навыков)

Вариант: роль **Программист, разработчик** + Frontend в названии.  
Усложнение: вторая витрина (порог 10) и снапшоты через Spark SQL.

## Что внутри

| Путь | Назначение |
|------|------------|
| `bronze.py` | сырой CSV → Iceberg `bronze.vacancies` |
| `silver.py` | вариант, типы, навыки, зарплата на руки, проверки, партиции |
| `gold.py` | витрина стеков, порог 30, метка `hw3` |
| `compare_lab3.py` | сверка топ-10 и контрольная медиана без НДФЛ |
| `snapshots_spark.py` | порог 10 через Spark SQL, история снапшотов, чтение `hw3` |
| `lib/config.py` | пути, пороги, Spark/каталог |
| `lib/variant.py` | фильтр Frontend + разбор skills |
| `catalog.db` / `warehouse/` | каталог SQLite и Parquet-таблицы |
| `ОТЧЁТ.md` | пошаговый отчёт с выводами |
| `lab6-silver-gold.zip` | архив сдачи (catalog + silver + gold) |

CSV: `../lab3/data/it_vacancies_2024.csv`.

## Быстрый повтор

Нужны **Temurin 17** и **Python 3.11**. Системная Microsoft Java 17.0.19 роняет Spark.

```powershell
cd C:\Users\Professional\DataEng\lab6
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install -r .\requirements.txt

py bronze.py
py silver.py
py gold.py
py compare_lab3.py
py snapshots_spark.py
```

Архив (таблицы лежат как `silver.db` / `gold.db`):

```powershell
Compress-Archive -Path catalog.db, warehouse\silver.db, warehouse\gold.db -DestinationPath lab6-silver-gold.zip -Force
```

Ссылка на архив:

```
https://drive.google.com/file/d/1vkWmdrpYDM6FIwYNW5lLWFmFRrJGAnL9/view?usp=sharing
```
