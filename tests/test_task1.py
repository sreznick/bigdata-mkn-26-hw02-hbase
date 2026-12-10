from solution import EVENT_COLUMN, TTL_SECONDS


def test_vehicle_history(storage, event, now):
    vehicle = "авто/7"
    first = event(vehicle, "раньше", now - 1000)
    a = event(vehicle, "a", now)
    ab = event(vehicle, "ab", now, alarm=True)
    last = event(vehicle, "a/я", now + 1)
    neighbor = event(vehicle + "\x00", "другая машина", now)

    deliveries = [ab, neighbor, last, a, ab, first]
    storage.load(iter(deliveries))
    storage.create_schema()
    storage.load(iter(deliveries))

    assert storage.get_trip(vehicle, now - 1000, now + 1) == [first, a, ab]
    assert storage.get_trip(vehicle, now, now + 1) == [a, ab]
    assert storage.get_trip(vehicle, -1, 2**64) == [first, a, ab, last]
    assert storage.get_trip(vehicle, now, now) == []
    assert storage.get_trip(vehicle, now + 2, now) == []
    assert storage.get_latest(vehicle, 2) == [last, a]
    assert storage.get_latest(vehicle) == [last, a, ab, first]
    assert storage.get_latest(vehicle, 0) == []
    assert storage.get_latest("нет такой машины") == []
    assert storage.get_latest(neighbor["vehicle_id"]) == [neighbor]


def test_retention_uses_event_time(storage, event, now):
    vehicle = "ttl"
    expired = event(vehicle, "старое", now - (TTL_SECONDS + 60) * 1000)
    recent = event(vehicle, "вчера", now - 86_400_000)
    storage.load([expired, recent, expired])
    assert storage.get_latest(vehicle) == [recent]
    assert storage.get_trip(vehicle, 0, now + 1) == [recent]
    timestamps = {
        cells[EVENT_COLUMN][1] for _, cells in storage.history.scan(include_timestamp=True)
    }
    assert recent["event_time"] in timestamps
