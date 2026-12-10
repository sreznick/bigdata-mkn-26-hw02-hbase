# Стенд для домашней работы по HBase

Условие: [homework-hbase.md](homework-hbase.md).

В комплекте сервер HBase 2.6.3 с Thrift v1 и клиент Python 3.12 с HappyBase, pytest и генератором данных. Класс `Storage` и CLI находятся в `solution.py`.

## Запуск

Нужны Docker Engine с Docker Compose 2.17+ либо Docker Desktop с этой версией Compose. Для Docker выделите не менее 4 ГБ памяти и 2 CPU. Первая сборка скачивает дистрибутив HBase из архива Apache и зависимости Python. Поддерживаются amd64 и arm64 без принудительной эмуляции.

Из этой директории:

```bash
docker compose build
docker compose up -d --wait hbase
docker compose run --rm client python -m smoke
```

Если Compose установлен отдельной программой, используйте `docker-compose` вместо `docker compose` во всех командах.

Проверка должна вывести `OK: connection, create, put/get, range scan, TTL, regions`. Она создаёт временную таблицу и удаляет её после проверки. Проверяется в том числе, что TTL учитывает переданное время записи.

Интерфейс HBase: <http://localhost:16010>. Первый запуск может занять несколько минут. Если сервер не готов:

```bash
docker compose ps
docker compose logs --tail=100 hbase
```

## Работа с Python

Код решения размещайте в корне репозитория: он подключён в клиент как `/work`. Файлы сохраняются на компьютере после завершения контейнера. На Linux при создании файлов из контейнера можно добавить `--user "$(id -u):$(id -g)"` к `docker compose run`.

```bash
docker compose run --rm client bash
docker compose run --rm client python solution.py --help
docker compose run --rm client pytest -q
```

В клиентском образе доступна функция подключения:

```python
from hbase_client import connect

connection = connect()
try:
    print(connection.tables())
finally:
    connection.close()
```

Адрес берётся из `HBASE_HOST` и `HBASE_PORT`, заданных в Compose. Клиент подключается к `hbase:9090` внутри Docker-сети. Используются buffered transport и binary protocol. На компьютер Thrift-порт не публикуется.

Для администрирования таблиц доступен HBase Shell:

```bash
docker compose exec hbase hbase shell
```

Справка HappyBase: <https://happybase.readthedocs.io/en/latest/api.html>. HBase Shell содержит встроенную команду `help`.

## Задание 1. История автомобиля

В таблице `events` на каждое событие приходится одна строка. Ключ состоит из длины
UTF-8 идентификатора машины (4 байта), самого идентификатора, обратного времени
`2⁶³ − 1 − event_time` (8 байт) и UTF-8 идентификатора события. Числа записаны
старшим байтом вперёд. Длина однозначно задаёт границу идентификатора машины.
Все события машины идут от новых к старым, а внутри миллисекунды — по возрастанию `event_id`.

`get_latest` читает начало диапазона машины с заданным лимитом. Для `get_trip`
обе границы сканирования включают машину и обратное время. Клиент сортирует
выбранный интервал по возрастанию `(event_time, event_id)`.
Границы `--from` и `--to` задаются в Unix-миллисекундах. Первая включена, вторая исключена.

Все запросы возвращают событие целиком. Оно хранится как JSON в ячейке `d:event`.
У семейства `d` одна версия и TTL 2 592 000 секунд. При записи метка ячейки равна
`event_time` в миллисекундах. При повторной доставке ключ и версия совпадают,
а запоздавшие события занимают своё место в истории.

Для ручной проверки выполните команды в одном терминале. Генератор создаст файл,
в котором у `test-001` есть ровно два события в первую миллисекунду.

```bash
BASE=$(( ($(date +%s) - 172800) * 1000 ))
docker compose run --rm client python -m generate_data /data/events.jsonl --base-time "$BASE"
docker compose run --rm client python solution.py schema
docker compose run --rm client python solution.py load /data/events.jsonl
docker compose run --rm client python solution.py query trip --vehicle test-001 --from "$BASE" --to "$((BASE + 1))"
docker compose run --rm client python solution.py query latest --vehicle test-001 --limit 2
docker compose run --rm client pytest -q tests/test_task1.py
```

Для этого набора `trip` возвращает `event-00000000`, `event-00000001`, а `latest`
на свежей таблице — `event-00019998`, `event-00019999`. Повторите `load` с тем же файлом
и сравните результаты. Интеграционные тесты создают и удаляют собственные временные таблицы.

## Задание 2. Четыре региона

Флаг `--distributed` выбирает отдельную таблицу `events_distributed`. Первым байтом
ключа становится номер `crc32(event_id в UTF-8) % 4`. Для разных событий одной
машины получаются разные префиксы, а для повтора — тот же. Команда `schema`
создаёт таблицу с тремя границами регионов `01`, `02`, `03` (в hex).
Для этого клиент использует HBase Shell из серверного образа. Чтение и запись
в обоих режимах выполняются через HappyBase.

`trip` читает четыре диапазона по машине и времени и сортирует найденные события.
`latest` берёт до `limit` первых строк из каждого диапазона и сливает четыре
отсортированных списка. Для `limit=20` достаточно прочитать до 80 строк при любой
длине истории. Четыре сканирования возвращают длинные результаты порциями.

Используйте файл и переменную `BASE` из задания 1. Результаты обоих запросов должны совпасть в двух режимах.

```bash
docker compose build client
docker compose run --rm client python solution.py --distributed schema
docker compose run --rm client python solution.py --distributed load /data/events.jsonl
docker compose run --rm client python solution.py --distributed query latest --vehicle test-001 --limit 2
docker compose run --rm client python solution.py --distributed query trip --vehicle test-001 --from "$BASE" --to "$((BASE + 1))"
printf "list_regions 'events_distributed'\n" | docker compose exec -T hbase hbase shell -n
docker compose run --rm client pytest -q tests/test_task1.py tests/test_task2.py
```

`list_regions` показывает четыре региона после создания таблицы. Тест загружает
400 событий одной машины, считает записи в каждом физическом регионе и проверяет
количество сканирований и прочитанных строк для обоих запросов.

## Данные

Сгенерируйте уменьшенный входной файл:

```bash
docker compose run --rm client python -m generate_data /data/events.jsonl
```

Формат — JSON Lines: одно событие на строку, имена и типы полей соответствуют условию. Файл содержит 27 200 различных событий: 20 000 от испытательного автомобиля и по 360 от 20 обычных. Для обычных автомобилей интервал составляет 10 секунд; для испытательного — в среднем 100 событий в секунду, включая разные события с одинаковым временем. Около 0,1% событий аварийные. Добавлены 272 повторные доставки с неизменными полями; события перемешаны по времени доставки с задержками до 24 часов. Время доставки не входит в запись.

По умолчанию события начинаются за двое суток до генерации, чтобы они не истекли сразу после загрузки с TTL 30 дней. Для воспроизводимого набора можно указать `--seed 42 --base-time <Unix-миллисекунды>`. Один и тот же файл используйте для сравнения схем и повторных загрузок. После длительного перерыва создайте свежий набор и используйте чистые таблицы: TTL отсчитывается от времени события.

Генератор — входные данные для разработки, а не замена автоматическим проверкам решения. Граничные случаи из условия проверяются отдельными небольшими наборами.

## Остановка и хранение

```bash
docker compose down
```

Данные HBase остаются в именованном volume `hbase-homework_hbase-data`. Код решения и каталог `data/` остаются на компьютере. После повторного запуска таблицы доступны снова.

Чтобы начать с пустого HBase, выполните следующую команду. Она удаляет **все таблицы и данные этого стенда**:

```bash
docker compose down -v
```

## Устройство стенда

HBase работает в standalone-режиме: Master, RegionServer и ZooKeeper запускаются в одной JVM, данные хранятся на локальной файловой системе контейнера в `/data`, подключённой к volume. Thrift запускается отдельным процессом в том же контейнере. При остановке одного процесса контейнер завершается; при остановке контейнера оба процесса получают сигнал завершения.

Таблицы могут содержать несколько регионов, но все они обслуживаются одним RegionServer. На этом стенде можно проверить схему, распределение записей по регионам и результаты запросов; измерение масштабирования по нескольким серверам требует отдельного кластера. Автоматическое разбиение регионов при большом объёме данных выполняет HBase.

Дистрибутив сервера проверяется по зафиксированной SHA-512. Версии Python-зависимостей закреплены в `docker/client/requirements.txt`. Стенд предназначен для локального выполнения работы; внешние сервисы хранения не требуются.

Документация: [режимы HBase](https://hbase.apache.org/docs/configuration/hbase-run-models/), [исходный код Thrift v1](https://github.com/apache/hbase/tree/rel/2.6.3/hbase-thrift).
