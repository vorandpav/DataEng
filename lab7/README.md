# Lab 7 — Kafka + regex decision + Iceberg (Frontend)

Вариант: роль **Программист, разработчик** + Frontend в названии.  
Конвейер: silver (lab6) → Kafka `vacancies` → regex → Kafka `answers` → Iceberg `stream.answers`.

Без GPU: decision на регулярках, пауза 1–2 с на вакансию. Каталог Iceberg — из lab6.

## Запуск

Нужны Docker, Python 3.11 и выполненная lab6.

```powershell
cd C:\Users\Professional\DataEng\lab7
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install -r .\requirements.txt

docker compose up -d
py prepare_batch.py
py run_experiment.py
py verify.py
py summarize.py
```

`run_experiment.py` сам: сброс → monitor/sink/decision → producer → kill decision на ~75 → простой 120 с → рестарт → ожидание LAG=0.

Вручную: `py monitor.py`, `py sink.py`, `.\run_decision_regex.ps1`, `py producer.py`; лаг — `.\lag.ps1`.

Чистый перезапуск: `py reset.py --topics --table --archive-logs`.
