import argparse
import json
from operator import itemgetter
from pathlib import Path
from zlib import crc32

TTL = 30 * 24 * 60 * 60
SHARDS = 4
TIME_END = 1 << 63
COLUMN = b'd:event'


def vehicle_prefix(vehicle_id):
    vehicle = vehicle_id.encode()
    return b'v' + len(vehicle).to_bytes(2, 'big') + vehicle


def time_key(value):
    return min(max(value, 0), TIME_END).to_bytes(8, 'big')


class Storage:
    def __init__(self, connection, distributed=False):
        self.connection = connection
        self.distributed = distributed
        self.names = [b'telemetry']
        if distributed:
            self.names = [f'telemetry_{i}'.encode() for i in range(SHARDS)]

    def create_schema(self):
        existing = self.connection.tables()
        families = {'d': {'time_to_live': TTL, 'max_versions': 1}}
        for name in self.names:
            if name not in existing:
                self.connection.create_table(name, families)

    def load(self, events):
        tables = [self.connection.table(name) for name in self.names]
        for event in events:
            event_id = event['event_id'].encode()
            timestamp = event['event_time']
            table = tables[crc32(event_id) % len(tables)]
            prefix = vehicle_prefix(event['vehicle_id'])
            key = prefix + time_key(TIME_END - 1 - timestamp) + event_id
            data = {COLUMN: json.dumps(event, ensure_ascii=False).encode()}
            with table.batch(timestamp=timestamp) as batch:
                batch.put(key, data)
                if event['alarm']:
                    batch.put(b'a' + time_key(timestamp) + event_id, data)

    def _scan(self, **kwargs):
        for name in self.names:
            table = self.connection.table(name)
            for _, row in table.scan(**kwargs):
                yield json.loads(row[COLUMN])

    def _interval(self, start, stop):
        if start >= stop:
            return []
        events = self._scan(row_start=start, row_stop=stop)
        return sorted(events, key=itemgetter('event_time', 'event_id'))

    def get_trip(self, vehicle_id, time_from, time_to):
        prefix = vehicle_prefix(vehicle_id)
        return self._interval(prefix + time_key(TIME_END - time_to),
                              prefix + time_key(TIME_END - time_from))

    def get_latest(self, vehicle_id, limit=20):
        if limit <= 0:
            return []
        events = self._scan(row_prefix=vehicle_prefix(vehicle_id),
                            limit=limit, batch_size=min(limit, 1000))
        return sorted(events, key=lambda e: (-e['event_time'], e['event_id']))[:limit]

    def get_alarms(self, time_from, time_to):
        return self._interval(b'a' + time_key(time_from), b'a' + time_key(time_to))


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
