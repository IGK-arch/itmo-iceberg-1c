# Apache Iceberg и расчёт зарплат в PySpark

Лабораторная работа № 6. Карташов Игорь Олегович, J3312, ИТМО. Вариант 1 «Программист, разработчик на 1С».

[Отчёт PDF](output/pdf/Карташов_Игорь_J3312_Iceberg_PySpark.pdf) · [Архив Silver и Gold](output/iceberg-silver-gold.zip) · [Три топ-10](results/top30.csv) · [Сравнение снапшотов](results/snapshot-comparison.json)

Таблицы Bronze, Silver и Gold лежат в S3-совместимом RustFS. В SQLite хранится каталог. PyIceberg читает и фиксирует снапшоты. Локальный PySpark обрабатывает данные и считает итоговые показатели.

## Как повторить

Нужны Python 3.10+, Java 17, Docker и исходный CSV преподавателя из ДЗ № 3. SHA-256 исходника и эталонные результаты лежат в [reference/hw3.json](reference/hw3.json). [Исходный CSV](https://drive.google.com/file/d/1rLEu3N2isIBhAkK1EcSJ2482ouOPAots/view) · [Репозиторий ДЗ № 3](https://github.com/IGK-arch/itmo-mapreduce-1c/tree/b3e6ac9d331fa38e5e29281469fdfc8a3743da9a).

Команды выполняются из корня репозитория в Bash.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
bash scripts/start-rustfs.sh
set -a
source tmp/s3.env
set +a
python -u lakehouse.py --csv /path/to/it_vacancies_2024.csv --as-of 2026-12-11
```

Для полного повтора нужен пустой каталог. На существующем хранилище можно взять отдельный префикс и каталог состояния, например `--prefix replay --state tmp/replay`. Параметр `--stage process` продолжает расчёт с готового Bronze, а `--stage verify` заново читает обе версии Gold и обновляет историю, сравнение и список объектов. Для подключения к уже запущенному RustFS задайте `S3_ENDPOINT` и его ключи. В стандартном запуске ключи читаются из `tmp/s3.env`. В отчётном прогоне использованы Ubuntu под WSL2, Zulu Java 17, Spark 3.5.8 с `local[4]` и RustFS 1.0.3. Скрипты `bootstrap-wsl.sh` и `run-wsl.sh` позволяют вынести Java, пакеты и временный Parquet на другой диск или в память WSL.

## Логика расчёта

- Bronze содержит все вакансии и все поля исходного CSV. Поля остаются строками и записываются через PyIceberg в Parquet.
- Silver содержит фильтр варианта из ДЗ № 3, типизированные поля, список навыков и зарплату на руки. Iceberg разбивает записи по `month(published_at)`. Причины и действия для проверок описаны рядом с выражениями в [transforms.py](transforms.py) и в [lakehouse.py](lakehouse.py). Проблемы с зарплатой и датой снимка влияют только на соответствующее поле.
- Зарплаты переводятся по официальным курсам Банка России на день публикации. Обозначение BYR в CSV соответствует белорусскому рублю, для периода 2023–2024 использован BYN. Для gross=true применяется модель 12 одинаковых выплат, 13 % с первых 5 млн ₽ годового дохода и 15 % с превышения. Курсы зафиксированы в `reference/cbr_rates.csv`, формирование файла воспроизводится скриптом `scripts/fx_rates.py`. [Курсы ЦБ](https://www.cbr.ru/development/SXML) · [Ставки ФНС для периода данных](https://www.nalog.gov.ru/html/sites/www.rn24.nalog.ru/nvkk/07-2024.pdf#page=4).
- Gold содержит стеки из одного, двух и трёх навыков. Для каждого сохранены число вакансий, число пригодных зарплат и медиана. Тег `hw3` закрепляет расчёт с порогом 30 зарплат. В `main` порог равен 10. У обеих версий одна схема.

## Подтверждения

Ключи бакета и размеры объектов сохранены в [evidence/s3-objects.json](evidence/s3-objects.json), адреса таблиц и их метаданных в [evidence/tables.json](evidence/tables.json). [История Iceberg](evidence/snapshots.json) содержит ID и родителя каждого снапшота Gold. [Результаты запросов](results/snapshot-comparison.json) показывают обе версии. Эти файлы и снимки терминала подтверждают хранение в S3.

В [evidence/hw3-match.json](evidence/hw3-match.json) записаны сверенные SHA-256 полных таблиц частот. В [results/top30.csv](results/top30.csv) есть сохранённые числа ДЗ № 3, контрольный пересчёт по его зарплатному правилу и значения новой витрины. Независимую проверку можно повторить через `python scripts/audit.py /path/to/it_vacancies_2024.csv`.

## Как прочитать архив

В ZIP лежат отдельный каталог SQLite, Parquet обеих версий Gold и всех месячных партиций Silver, манифесты и метаданные Iceberg. Восстановление проверено в отдельном экземпляре RustFS. [Вывод команд](evidence/archive-check.txt).

Запустите RustFS и задайте его `S3_ENDPOINT` и ключи, как при основном запуске. Скрипт создаёт бакет с исходным именем, проверяет SHA-256 каждого объекта и загружает его по исходному ключу. SQLite берётся из архива.

```bash
python scripts/backup.py restore output/iceberg-silver-gold.zip --state tmp/restored
python scripts/backup.py check output/iceberg-silver-gold.zip --state tmp/restored
```
