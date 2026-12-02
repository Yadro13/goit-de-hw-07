# GoIT Data Engineering · ДЗ 07 · Apache Airflow

Зібрав DAG, який обирає один тип олімпійських медалей, рахує відповідні рядки в MySQL і перевіряє, чи встиг записати результат. Для цього ДЗ підняв свій стенд у Docker Compose. Airflow 3.4.0 виконує DAG, PostgreSQL зберігає його метадані, а MySQL 8.4 — вихідні дані й результати підрахунку.

## Звідки взяв дані

Завантажив відкритий датасет олімпійських результатів за 1896–2016 роки. У `olympic_dataset.athlete_event_results` завантажив усі **271 116 рядків**, включно з рядками без медалі. Рахую через `COUNT(*) WHERE medal = …`. Один рядок — результат спортсмена в окремій дисципліні. У командній дисципліні внесок кожного спортсмена рахується за його рядком. Це мій локальний набір даних, тому на скриншотах курсу можуть бути інші цифри. [Джерело даних](https://github.com/rgriff23/Olympic_history)

## Як працює DAG

1. `create_table` створює `olympic_dataset.medal_counts` через `IF NOT EXISTS`. Додав `run_id` до полів `id`, `medal_type`, `count` і `created_at`. За ним можна знайти рядок конкретного запуску. Якщо повторити задачу запису в тому самому запуску, другий рядок не з’явиться, а час першого запису збережеться.
2. `pick_medal` випадково вибирає `Bronze`, `Silver` або `Gold` та передає значення через XCom. У ручному запуску можу задати `medal_override`, щоб окремо перевірити потрібну гілку.
3. `pick_medal_task` читає XCom і вибирає одну з трьох гілок. Дві інші отримують статус `skipped`.
4. `calc_bronze`, `calc_silver` або `calc_gold` одним SQL-запитом рахує рядки потрібного типу й записує суму з поточним часом MySQL у UTC.
5. `generate_delay` виконує `time.sleep(n)` у `PythonOperator`. Правило `none_failed_min_one_success` пропускає далі успішну гілку, коли дві інші пропущені. За замовчуванням чекаю одну секунду.
6. `check_for_correctness` бере найновіший рядок і звіряє його `run_id` з поточним запуском. Вік рахую за годинником MySQL. Якщо на момент перевірки минуло більше 30 секунд, `SqlSensor` завершується зі статусом `failed`.

## Що вийшло

Перший запуск зробив без `medal_override`. Випадково випала **Bronze**. Потім окремо прогнав **Silver** і **Gold**, щоб перевірити кожну гілку. У всіх трьох запусках одна гілка відпрацювала, дві отримали `skipped`, а сенсор пройшов.

| Запуск | Медаль | Рядків у MySQL | Затримка, с | Вік запису, с | Сенсор |
| --- | --- | ---: | ---: | ---: | --- |
| `hw07-random` | Bronze | 13 295 | 1 | 5,893 | `success` |
| `hw07-fresh-silver` | Silver | 13 116 | 1 | 2,993 | `success` |
| `hw07-fresh-gold` | Gold | 13 372 | 1 | 3,695 | `success` |
| `hw07-delay-35` | Gold | 13 372 | 35 | 36,955 | `failed` |

На графі першого запуску видно, що після розгалуження спрацювала тільки `calc_bronze`.

![Airflow · граф успішного запуску з гілкою Bronze](screenshots/01-graph-fresh.png)

У сітці видно всі чотири запуски. У четвертому `calc_gold` та `generate_delay` завершилися успішно, а остання задача впала.

![Airflow · три успішні запуски й один з помилкою сенсора](screenshots/02-run-history.png)

Після паузи у 35 секунд сенсор побачив, що запису вже **36,955 с**, і завершився з помилкою. Вік включає паузу й час між задачами: від створення рядка в MySQL до запиту сенсора.

![Airflow · лог сенсора з віком запису понад 30 секунд](screenshots/03-sensor-failed.png)

У MySQL залишилися всі чотири рядки, включно з останнім Gold. Звірив кожен результат з окремим `COUNT(*)` у вихідній таблиці. `created_at` у MySQL збережено в UTC.

![MySQL · чотири рядки в таблиці medal_counts](screenshots/04-mysql-results.png)

## Як запустити

Команди запускаю з кореня репозиторію в Ubuntu під WSL. Потрібні Python 3 і Docker Compose.

```bash
curl -fsSL https://raw.githubusercontent.com/rgriff23/Olympic_history/master/data/athlete_events.csv \
  -o /tmp/athlete_events.csv
python3 prepare.py --source /tmp/athlete_events.csv
docker compose up -d
```

`prepare.py` готує файл імпорту MySQL та генерує паролі й Fernet-ключ у локальному `.env`. MySQL підхоплює SQL під час першої ініціалізації тому. UI відкриваю на [127.0.0.1:18707](http://127.0.0.1:18707). У DAG `olympic_medals` натискаю **Trigger** і залишаю значення за замовчуванням. Після завершення першого запуску повторюю його з `delay_seconds=35`. Обидва запуски можна зробити і через CLI, підставивши унікальні ідентифікатори.

```bash
docker compose exec airflow airflow dags trigger --run-id sample-fresh olympic_medals
# Дочекайтесь завершення sample-fresh.
docker compose exec airflow airflow dags trigger --run-id sample-stale \
  --conf '{"delay_seconds":35,"medal_override":"Gold"}' olympic_medals
```

Рядки, які записав DAG, дивлюся так:

```bash
docker compose exec mysql sh -c \
  'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u olympics -D olympic_dataset -e "SELECT * FROM medal_counts ORDER BY id;"'
```

У спільному репозиторії GoIT токен GitHub потрібен для `git push`, а DAG перед здачею пакують з публічним RSA-ключем через `encrypt_and_archive.sh`. У своєму репозиторії використав звичайний доступ до GitHub і власний локальний Fernet-ключ Airflow. [Інструкція GoIT](https://drive.google.com/file/d/1sN0Z7Qmd-LsSATPNAuSiVG4lt9Z5lqMs/view)
