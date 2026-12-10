"""Хранение и поиск телеметрии курьерского автопарка в HBase."""
import argparse
import json
from pathlib import Path


TTL_SECONDS = 30 * 24 * 60 * 60
MAX_TIME = 2**63 - 1
EVENT_COLUMN = b"d:event"


def vehicle_prefix(vehicle_id):
    encoded = vehicle_id.encode("utf-8")
    return len(encoded).to_bytes(4, "big") + encoded


def reverse_time(timestamp):
    return (MAX_TIME - timestamp).to_bytes(8, "big")


def scan_events(table, **bounds):
    return [json.loads(cells[EVENT_COLUMN]) for _, cells in table.scan(**bounds)]


class Storage:
    def __init__(self, connection, distributed=False):
        self.connection = connection
        self.distributed = distributed
        self.history = connection.table(b"events")

    def create_schema(self):
        if b"events" not in self.connection.tables():
            self.connection.create_table(
                b"events", {"d": {"time_to_live": TTL_SECONDS, "max_versions": 1}}
            )

    def load(self, events):
        for event in events:
            timestamp = event["event_time"]
            if timestamp < 0:  # До эпохи Unix срок хранения уже истёк.
                continue
            key = (
                vehicle_prefix(event["vehicle_id"])
                + reverse_time(timestamp)
                + event["event_id"].encode("utf-8")
            )
            value = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self.history.put(key, {EVENT_COLUMN: value}, timestamp=timestamp)

    def get_trip(self, vehicle_id, time_from, time_to):
        """Вернуть события автомобиля за [time_from, time_to) по (event_time, event_id)."""
        start = max(0, time_from)
        stop = min(time_to, MAX_TIME + 1)
        if start >= stop:
            return []

        prefix = vehicle_prefix(vehicle_id)
        # [start, stop) в прямом времени — [rev(stop - 1), rev(start - 1)) в ключе.
        events = scan_events(
            self.history,
            row_start=prefix + reverse_time(stop - 1),
            row_stop=prefix + reverse_time(start - 1),
        )
        return sorted(events, key=lambda event: (event["event_time"], event["event_id"]))

    def get_latest(self, vehicle_id, limit=20):
        """Вернуть последние события: event_time убывает, event_id возрастает при равенстве."""
        if limit <= 0:
            return []
        return scan_events(
            self.history, row_prefix=vehicle_prefix(vehicle_id), limit=limit, batch_size=min(limit, 1000)
        )

    def get_alarms(self, time_from, time_to):
        """Вернуть все поля аварий за [time_from, time_to) по (event_time, event_id)."""
        raise NotImplementedError("Реализуйте поиск аварий")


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
