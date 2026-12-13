import time
from uuid import uuid4

import happybase
import pytest

from hbase_client import connect
from solution import Storage, vehicle_prefix

DAY = 24 * 60 * 60 * 1000
NOW = int(time.time() * 1000)


def event(event_id, vehicle, timestamp, alarm=False):
    return {
        'event_id': event_id,
        'vehicle_id': vehicle,
        'event_time': timestamp,
        'speed': 55,
        'engine_temperature': 103,
        'alarm': alarm,
    }


@pytest.fixture(scope='module', params=[False, True], ids=['single', 'distributed'])
def storage(request):
    connection = connect()
    connection.table_prefix = ('test_' + uuid4().hex).encode()
    store = Storage(connection, distributed=request.param)
    try:
        store.create_schema()
        yield store
    finally:
        try:
            for name in connection.tables():
                connection.delete_table(name, disable=True)
        finally:
            connection.close()


def test_trip_and_latest(storage):
    t = NOW - 2 * DAY
    vehicle = 'авто:1'
    first = event('old', vehicle, t - 1)
    left = event('left', vehicle, t)
    late = event('late', vehicle, t + 1)
    a = event('a', vehicle, t + 2)
    b = event('b', vehicle, t + 2)
    other = event('other', vehicle + '0', t + 1)

    rows = [b, first, left, a, other, b.copy()]
    storage.load(iter(rows))
    storage.create_schema()
    assert storage.get_trip(vehicle, t, t + 2) == [left]
    storage.load(rows + [late])

    assert storage.get_trip(vehicle, t, t + 2) == [left, late]
    assert storage.get_trip(vehicle, t + 2, t + 3) == [a, b]
    assert storage.get_trip(vehicle, t, t) == []
    assert storage.get_latest(vehicle) == [a, b, late, left, first]
    assert storage.get_latest(vehicle, 1) == [a]
    assert storage.get_latest(vehicle, 0) == []
    assert storage.get_latest('missing') == []


def test_alarms(storage):
    t = NOW - DAY
    a = event('alarm-1', 'car-1', t, True)
    b = event('alarm-2', 'car-2', t, True)
    c = event('alarm-3', 'car-1', t + 1, True)
    storage.load([c, b, event('normal', 'car-1', t), a, a.copy(),
                  event('before', 'car-2', t - 1, True),
                  event('after', 'car-2', t + 2, True)])
    assert storage.get_alarms(t, t + 2) == [a, b, c]
    assert storage.get_alarms(t, t) == []


def test_ttl(storage):
    for name in storage.names:
        family = storage.connection.table(name).families()[b'd']
        assert family['time_to_live'] == 30 * 24 * 60 * 60
        assert family['max_versions'] == 1
    expired = event('expired', 'ttl', NOW - 31 * DAY, True)
    current = event('current', 'ttl', NOW - 29 * DAY, True)
    storage.load([expired, current, expired.copy()])
    assert storage.get_trip('ttl', 0, NOW) == [current]
    assert storage.get_latest('ttl') == [current]
    assert storage.get_alarms(0, NOW - 28 * DAY) == [current]


def test_regions(storage):
    t = NOW - 3 * DAY
    rows = [event(f'event-{i:08d}', 'hot', t + i // 2) for i in range(256)]
    storage.load(reversed(rows))
    counts = {}
    for name in storage.names:
        table = storage.connection.table(name)
        region, = table.regions()
        counts[region['name']] = sum(1 for _ in table.scan(row_prefix=vehicle_prefix('hot')))
    assert len(counts) == (4 if storage.distributed else 1)
    assert sum(counts.values()) == len(rows)
    if storage.distributed:
        assert all(48 <= count <= 80 for count in counts.values())
    assert storage.get_trip('hot', t, t + 128) == rows
    latest = sorted(rows, key=lambda e: (-e['event_time'], e['event_id']))
    assert storage.get_latest('hot') == latest[:20]
    assert storage.get_latest('hot', 7) == latest[:7]


def test_scan_sizes(storage, monkeypatch):
    t = NOW - 4 * DAY
    rows = [event(f'r-{i}', 'van', t + i, i % 4 == 0) for i in range(32)]
    storage.load(rows + [event('nearby', 'van-1', t + 5)])
    sizes = []
    scan = happybase.Table.scan

    def counted_scan(table, **kwargs):
        result = list(scan(table, **kwargs))
        sizes.append(len(result))
        return result

    monkeypatch.setattr(happybase.Table, 'scan', counted_scan)
    assert storage.get_trip('van', t + 4, t + 6) == rows[4:6]
    assert len(sizes) == len(storage.names) and sum(sizes) == 2
    sizes.clear()
    assert storage.get_alarms(t + 4, t + 8) == [rows[4]]
    assert len(sizes) == len(storage.names) and sum(sizes) == 1
    sizes.clear()
    assert storage.get_latest('van', 2) == [rows[-1], rows[-2]]
    assert len(sizes) == len(storage.names) and max(sizes) <= 2
