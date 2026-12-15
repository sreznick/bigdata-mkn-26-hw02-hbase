"""Заготовка решения домашней работы по HBase."""
import argparse
import json
from pathlib import Path
from itertools import groupby, batched, islice
from heapq import merge

BATCH_SIZE = 10_000
REGIONS = 4
REGIONS_ZFILL = 1


def create_rowkey(vehicle_id, event_time=0, event_id=''):
    """Если хочется добавить региональную соль, делайте это в vehicle_id заранее!"""
    if event_time == 0:
        return vehicle_id + '|'
    return vehicle_id + '|' + str(event_time).zfill(14) + '|' + event_id


def create_alarm_rowkey(event_time=0, event_id=''):
    if event_time == 0:
        return ''
    return str(event_time).zfill(14) + '|' + event_id


def store_event_as_entry(event):
    dct = {}
    # cf1
    if "vehicle_id" in event:
        dct[b"cf1:vehicle_id"] = event["vehicle_id"].encode("ASCII")
    if "event_id" in event:
        dct[b"cf1:event_id"] = event["event_id"].encode("ASCII")
    if "event_time" in event:
        dct[b"cf1:event_time"] = int(event["event_time"]).to_bytes(32, "big")

    # cf2
    if "speed" in event:
        dct[b"cf2:speed"] = int(event["speed"]).to_bytes(4, "big")
    if "engine_temperature" in event:
        dct[b"cf2:engine_temperature"] = int(event["engine_temperature"]).to_bytes(4, "big")

    # cf3
    if "alarm" in event:
        dct[b"cf3:alarm"] = bool(event["alarm"]).to_bytes(1)

    return dct


def restore_event_from_entry(entry):
    event = {}
    # cf1
    if b"cf1:vehicle_id" in entry:
        event["vehicle_id"] = entry[b"cf1:vehicle_id"].decode("ASCII")
    if b"cf1:event_id" in entry:
        event["event_id"] = entry[b"cf1:event_id"].decode("ASCII")
    if b"cf1:event_time" in entry:
        event["event_time"] = int.from_bytes(entry[b"cf1:event_time"], "big")

    # cf2
    if b"cf2:speed" in entry:
        event["speed"] = int.from_bytes(entry[b"cf2:speed"], "big")
    if b"cf2:engine_temperature" in entry:
        event["engine_temperature"] = int.from_bytes(entry[b"cf2:engine_temperature"], "big")

    # cf3
    if b"cf3:alarm" in entry:
        event["alarm"] = bool(int.from_bytes(entry[b"cf3:alarm"]))

    return event


def unravel_scan_result(list_of_tuples, restored=False):
    if restored:
        list_of_dicts = [restore_event_from_entry(pair[1]) for pair in list_of_tuples]
    else:
        list_of_dicts = [pair[1] for pair in list_of_tuples]
    return list_of_dicts


def invert_event_id_order_inplace(data):
    n = len(data)
    i = 0
    j = 0
    while j < n:
        i = j
        et = data[i]["event_time"]
        j = i + 1
        while j < n and data[j]["event_time"] == et:
            j += 1

        l, r = i, j - 1
        while l < r:
            data[l], data[r] = data[r], data[l]
            l += 1
            r -= 1
    return i


def get_hash(some_value):
    """
    Выдаёт нужный str-формат для номера региона,
    или вычисляет хеш и выдаёт в нужном формате для всего остального

    @note hash() здесь можно использовать: мы никогда не будем искать конкретный event_id
    """
    return str(some_value).zfill(REGIONS_ZFILL) if type(some_value) is int and some_value < REGIONS \
        else str(hash(some_value) % REGIONS).zfill(REGIONS_ZFILL)


class Storage:
    def __init__(self, connection, distributed=False):
        self.connection = connection
        self.distributed = distributed

    def _create_rowkey_regional(self, vehicle_id, event_time, event_id):
        """Версия для учёта региональной соли без default аргументов"""
        added_hash = get_hash(event_id) if self.distributed else ''
        return create_rowkey(vehicle_id + added_hash, event_time, event_id)

    def create_schema(self):
        """Подготовить хранилище; distributed=True включает требования задания 2."""
        # raise NotImplementedError("Реализуйте создание хранилища")
        self.connection.create_table(name="all_events", families={
            "cf1": dict(max_versions=1, time_to_live=86400 * 30),  # event_id, event_time, vehicle_id
            "cf2": dict(max_versions=1, time_to_live=86400 * 30),  # speed_engine_temperature
            "cf3": dict(max_versions=1, time_to_live=86400 * 30)  # alarm
        })
        self.connection.create_table(name="alarm_events", families={
            "cf1": dict(max_versions=1, time_to_live=86400 * 30),  # event_id, event_time, vehicle_id
            "cf2": dict(max_versions=1, time_to_live=86400 * 30),  # speed_engine_temperature
            "cf3": dict(max_versions=1, time_to_live=86400 * 30)  # alarm
        })

    def load(self, events):
        """Загрузить последовательность словарей событий."""
        all_events_table = self.connection.table("all_events")
        alarm_events_table = self.connection.table("alarm_events")

        for input_batch in batched(events, BATCH_SIZE):
            for event_time, group in groupby(input_batch, lambda e: e["event_time"]):
                time_batch = all_events_table.batch(timestamp=event_time)
                for event in group:
                    row_key = self._create_rowkey_regional(event["vehicle_id"], event["event_time"], event["event_id"]).encode("ASCII")
                    table_entry = store_event_as_entry(event)
                    if "alarm" in event and event["alarm"] == True:
                        alarm_row_key = create_alarm_rowkey(event["event_time"], event["event_id"]).encode("ASCII")
                        alarm_events_table.put(alarm_row_key, table_entry)
                    time_batch.put(row_key, table_entry)
                time_batch.send()

    def get_trip(self, vehicle_id, time_from, time_to):
        """Вернуть события автомобиля за [time_from, time_to) по (event_time, event_id)."""
        all_events_table = self.connection.table("all_events")
        region_codes = [vehicle_id]
        if self.distributed:
            region_codes = []
            for i in range(REGIONS):
                region_codes.append(vehicle_id + get_hash(i))

        print(region_codes)
        results = []
        for r in region_codes:
            key_from = create_rowkey(r, int(time_from)).encode("ASCII")
            key_to = create_rowkey(r, int(time_to)).encode("ASCII")
            results.append(
                unravel_scan_result(all_events_table.scan(row_start=key_from, row_stop=key_to), restored=True))

        print(results)
        return merge(*results, key=lambda x: (x["event_time"], x["event_id"]))

    def get_latest(self, vehicle_id, limit=20):
        """Вернуть последние события: event_time убывает, event_id возрастает при равенстве."""
        all_events_table = self.connection.table("all_events")
        region_codes = [vehicle_id]
        if self.distributed:
            region_codes = []
            for i in range(REGIONS):
                region_codes.append(vehicle_id + get_hash(i))
        results_with_extra = []
        for r in region_codes:
            row_key = create_rowkey(r, 0).encode("ASCII")
            events = all_events_table.scan(row_prefix=row_key, reverse=True, limit=limit)
            events = unravel_scan_result(events, restored=True)
            invert_event_id_order_inplace(events)
            results_with_extra.append(events)
        print(results_with_extra, sep='\n')
        return islice(merge(*results_with_extra, key=lambda x: (-x["event_time"], x["event_id"])), limit)

    def get_alarms(self, time_from, time_to):
        """Вернуть все поля аварий за [time_from, time_to) по (event_time, event_id)."""
        all_alarms_table = self.connection.table("alarm_events")
        key_from = create_alarm_rowkey(int(time_from)).encode("ASCII")
        key_to = create_alarm_rowkey(int(time_to)).encode("ASCII")
        return unravel_scan_result(all_alarms_table.scan(row_start=key_from, row_stop=key_to), restored=True)

    def delete_schema(self):
        """Удобно для тестирования"""
        self.connection.delete_table(name="all_events", disable=True)
        self.connection.delete_table(name="alarm_events", disable=True)


def read_events(path):
    with path.open(encoding="utf-8") as source:
        for line in source:
            if line.strip():
                yield json.loads(line)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--distributed", action="store_true", help="Требования задания 2")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("schema", help="Создать хранилище")
    load = commands.add_parser("load", help="Загрузить JSON Lines")
    load.add_argument("file", type=Path)
    query = commands.add_parser("query", help="Выполнить запрос")
    queries = query.add_subparsers(dest="kind", required=True)
    trip = queries.add_parser("trip")
    trip.add_argument("--vehicle", required=True)
    latest = queries.add_parser("latest")
    latest.add_argument("--vehicle", required=True)
    latest.add_argument("--limit", type=int, default=20)
    alarms = queries.add_parser("alarms")
    for interval in (trip, alarms):
        interval.add_argument("--from", dest="start", type=int, required=True)
        interval.add_argument("--to", dest="stop", type=int, required=True)
    args = parser.parse_args()

    from hbase_client import connect

    connection = connect()
    try:
        storage = Storage(connection, distributed=args.distributed)
        if args.command == "schema":
            storage.create_schema()
        elif args.command == "load":
            storage.load(read_events(args.file))
        else:
            if args.kind == "trip":
                result = storage.get_trip(args.vehicle, args.start, args.stop)
            elif args.kind == "latest":
                result = storage.get_latest(args.vehicle, args.limit)
            else:
                result = storage.get_alarms(args.start, args.stop)
            print(json.dumps(result, ensure_ascii=False))
    finally:
        connection.close()


if __name__ == "__main__":
    main()
