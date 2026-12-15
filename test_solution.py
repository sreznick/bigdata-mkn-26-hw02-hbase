import time
from solution import Storage, store_event_as_entry, restore_event_from_entry

def test_conversion():
    event = {"event_id": "01",
    "vehicle_id": "1", 
    "event_time": 10, 
    "speed": 114, 
    "engine_temperature": 95, 
    "alarm": False}

    assert restore_event_from_entry(store_event_as_entry(event)) == event


def wrap_in_try_block(func, distributed, *args, **kwargs):
    from hbase_client import connect
    connection = connect()
    timestamp = time.time_ns() // 1_000_000
    storage = Storage(connection, distributed)
    try:
        func(storage, timestamp, *args, **kwargs)
    finally:
        storage.delete_schema()
        connection.close()


def create_schema_simple(distributed):
    def body(storage, timestamp):
        storage.create_schema()
        event = {"event_id": "01",
        "vehicle_id": "1", 
        "event_time": timestamp, 
        "speed": 114, 
        "engine_temperature": 95, 
        "alarm": False}
        storage.load([event])

        row_key = storage._create_rowkey_regional(event["vehicle_id"], event["event_time"], event["event_id"])

        assert restore_event_from_entry(storage.connection.table("all_events").row(row_key)) == event

    wrap_in_try_block(body, distributed)


def load_simple(distributed):
    def body(storage, timestamp):
        storage.create_schema()
        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10} for i in range(0, 30)]
        print(len(events))
        storage.load(events)
        rk = storage._create_rowkey_regional(vehicle_id=events[0]["vehicle_id"], event_time=events[0]["event_time"], event_id=events[0]["event_id"]).encode("ASCII")
        assert restore_event_from_entry(storage.connection.table("all_events").row(rk)) == events[0]
        assert len(list(storage.connection.table("all_events").scan())) == 30

    wrap_in_try_block(body, distributed)


def get_trip_simple(distributed):
    def body(storage, timestamp):
        storage.create_schema()
        event = {"event_id": "01",
        "vehicle_id": "1",
        "event_time": timestamp,
        "speed": 114,
        "engine_temperature": 95,
        "alarm": False}
        storage.load([event])
        row_key = storage._create_rowkey_regional(event["vehicle_id"], event["event_time"], event["event_id"])

        # the event is in the table
        assert restore_event_from_entry(storage.connection.table("all_events").row(row_key)) == event

        result = list(storage.get_trip(vehicle_id=event["vehicle_id"], time_from=timestamp, time_to=timestamp + 1))

        # the get_trip is correct
        assert len(result) == 1
        print(result[0])
        assert result[0] == event

    wrap_in_try_block(body, distributed)


def get_trip_no_vehicle(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10} for i in range(0, 30)]

        storage.load(events)

        result = list(storage.get_trip(vehicle_id="2", time_from=timestamp, time_to=timestamp + 1))
        assert len(result) == 0

    wrap_in_try_block(body, distributed)


def get_trip_interval(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10} for i in range(0, 30)]

        storage.load(events)

        result = list(storage.get_trip(vehicle_id="1", time_from=timestamp, time_to=timestamp + 2))
        assert len(result) == 20
        for e, r in zip(events, result):
            assert e == r

    wrap_in_try_block(body, distributed)


def get_trip_strict_borders(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10} for i in range(0, 30)]

        storage.load(events)

        result = list(storage.get_trip(vehicle_id="1", time_from=timestamp+1, time_to=timestamp + 2))
        assert len(result) == 10
        for e, r in zip(events[10:], result):
            assert e == r

    wrap_in_try_block(body, distributed)


def get_latest_simple(distributed):
    def body(storage, timestamp):
        storage.create_schema()
        event = {"event_id": "01",
        "vehicle_id": "1", 
        "event_time": timestamp, 
        "speed": 114, 
        "engine_temperature": 95, 
        "alarm": False}
        storage.load([event])
        row_key = storage._create_rowkey_regional(event["vehicle_id"], event["event_time"], event["event_id"])

        # the event is in the table
        assert restore_event_from_entry(storage.connection.table("all_events").row(row_key)) == event

        result = list(storage.get_latest(vehicle_id=event["vehicle_id"], limit=1))

        # the get_trip is correct
        assert len(result) == 1
        print(result[0])
        assert result[0] == event

    wrap_in_try_block(body, distributed)


def get_latest_exact(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10} for i in range(0, 30)]

        storage.load(events)

        result = list(storage.get_latest(vehicle_id="1", limit=20))
        assert len(result) == 20
        print(result)
        for r in result[:10]:
            assert r["event_time"] == timestamp + 2
        for r in result[10:20]:
            assert r["event_time"] == timestamp + 1

        for r_prev, r_next in zip(result[:9], result[1:10]):
            assert r_prev["event_id"] < r_next["event_id"]
        for r_prev, r_next in zip(result[10:19], result[19:20]):
            assert r_prev["event_id"] < r_next["event_id"]

    wrap_in_try_block(body, distributed)


def get_latest_partial(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10} for i in range(0, 25)]

        storage.load(events)

        result = list(storage.get_latest(vehicle_id="1", limit=10))
        assert len(result) == 10
        print(*result, sep="\n")
        for r in result[:5]:
            assert r["event_time"] == timestamp + 2
        for r in result[5:10]:
            assert r["event_time"] == timestamp + 1

        for r_prev, r_next in zip(result[:4], result[1:5]):
            assert r_prev["event_id"] < r_next["event_id"]
        for r_prev, r_next in zip(result[5:9], result[6:10]):
            assert r_prev["event_id"] < r_next["event_id"]

    wrap_in_try_block(body, distributed)

def get_latest_partial_many(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10} for i in range(0, 30)]

        storage.load(events)

        result = list(storage.get_latest(vehicle_id="1", limit=15))
        assert len(result) == 15
        print(*[r for r in result], sep="\n")
        for r in result[:10]:
            assert r["event_time"] == timestamp + 2
        for r in result[10:15]:
            assert r["event_time"] == timestamp + 1

        for r_prev, r_next in zip(result[:9], result[1:10]):
            assert r_prev["event_id"] < r_next["event_id"]
        for r_prev, r_next in zip(result[10:14], result[11:15]):
            assert r_prev["event_id"] < r_next["event_id"]

    wrap_in_try_block(body, distributed)


def test_create_schema_simple():
    create_schema_simple(distributed=False)


def test_load_simple():
    load_simple(distributed=False)


def test_get_trip_simple():
    get_trip_simple(distributed=False)


def test_get_trip_no_vehicle():
    get_trip_no_vehicle(distributed=False)


def test_get_trip_interval():
    get_trip_interval(distributed=False)


def test_get_trip_strict_borders():
    get_trip_strict_borders(distributed=False)


def test_get_latest_simple():
    get_latest_simple(distributed=False)


def test_get_latest_exact():
    get_latest_exact(distributed=False)


def test_get_latest_partial():
    get_latest_partial(distributed=False)


def test_get_latest_partial_many():
    get_latest_partial_many(distributed=False)


def test_create_schema_simple_distributed():
    create_schema_simple(distributed=True)


def test_load_simple_distributed():
    load_simple(distributed=True)


def test_get_trip_simple_distributed():
    get_trip_simple(distributed=True)


def test_get_trip_no_vehicle_distributed():
    get_trip_no_vehicle(distributed=True)


def test_get_trip_interval_distributed():
    get_trip_interval(distributed=True)


def test_get_trip_strict_borders_distributed():
    get_trip_strict_borders(distributed=True)


def test_get_latest_simple_distributed():
    get_latest_simple(distributed=True)


def test_get_latest_exact_distributed():
    get_latest_exact(distributed=True)


def test_get_latest_partial_distributed():
    get_latest_partial(distributed=True)


def test_get_latest_partial_many_distributed():
    get_latest_partial_many(distributed=True)


def test_get_alarms_simple():
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10,
                   "alarm": ((i + 15) % 30 == 0)} for i in range(0, 30)]

        storage.load(events)

        result = list(storage.get_alarms(time_from=timestamp, time_to=timestamp+3))
        assert len(result) == 1
        assert result[0]["event_id"] == "15"
        assert result[0] == events[15]

    wrap_in_try_block(body, distributed=False)


def test_get_alarms_many():
    def body(storage, timestamp):
        storage.create_schema()

        events = [{"event_id": str(i).zfill(2), "vehicle_id":"1", "event_time": timestamp + i // 10,
                   "alarm": True} for i in range(0, 30)]

        storage.load(events)

        result = list(storage.get_alarms(time_from=timestamp, time_to=timestamp+3))
        assert len(result) == 30
        for e, r in zip(events, result):
            assert e == r
    wrap_in_try_block(body, distributed=False)


def stress_get_trip(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        from client.generate_data import generate
        events = generate(timestamp, seed=42)

        storage.load(events)

        result = list(storage.get_trip(vehicle_id="car-001", time_from=timestamp, time_to=timestamp+3))
        assert len(result) == 1

        result = list(storage.get_trip(vehicle_id="test-001", time_from=timestamp, time_to=timestamp+3))
        assert len(result) == 2

    wrap_in_try_block(body, distributed)


def test_stress_get_trip():
    stress_get_trip(distributed=False)


def test_stress_get_trip_distributed():
    stress_get_trip(distributed=True)


def stress_get_latest(distributed):
    def body(storage, timestamp):
        storage.create_schema()

        from client.generate_data import generate
        events = generate(timestamp, seed=42)

        storage.load(events)

        result = list(storage.get_latest(vehicle_id="car-001", limit=20))
        assert len(result) == 20
        assert result[-1]["event_id"] == "event-00020021"

        result = list(storage.get_trip(vehicle_id="test-001", limit=20))
        assert len(result) == 20
        assert result[-1]["event_id"] == "event-00019981"

    wrap_in_try_block(body, distributed)


def test_stress_get_latest():
    stress_get_trip(distributed=False)


def test_stress_get_latest_distributed():
    stress_get_trip(distributed=True)


def test_stress_get_alarms():
    def body(storage, timestamp):
        storage.create_schema()

        from client.generate_data import generate
        events = generate(timestamp, seed=42)

        storage.load(events)

        result = list(storage.get_latest(vehicle_id="car-001", limit=20))
        assert len(result) == 20
        assert result[-1]["event_id"] == "event-00020021"

        result = list(storage.get_trip(vehicle_id="test-001", limit=20))
        assert len(result) == 20
        assert result[-1]["event_id"] == "event-00019981"

    wrap_in_try_block(body, distributed=False)

