from solution import TTL_SECONDS


def test_alarms_search(storage, event, now):
    early = event("машина-1", "раньше", now - 1000, alarm=True)
    a = event("машина-1", "a", now, alarm=True)
    ab = event("машина-2", "ab", now, alarm=True)
    late = event("машина-3", "позже", now + 1, alarm=True)
    outside = event("машина-1", "вне", now + 2, alarm=True)
    normal = event("машина-1", "обычное", now)

    deliveries = [ab, late, normal, a, outside, early, ab]
    storage.load(iter(deliveries))
    storage.load(iter(deliveries))

    assert storage.get_alarms(now - 1000, now + 2) == [early, a, ab, late]
    assert storage.get_alarms(now, now + 1) == [a, ab]
    assert storage.get_alarms(0, 2**64) == [early, a, ab, late, outside]
    assert storage.get_alarms(now, now) == []
    assert storage.get_alarms(now + 2, now) == []
    assert storage.get_alarms(now + 3, now + 10) == []


def test_alarms_bounded_reads(storage, event, now, monkeypatch):
    alarms = [event("test-001", f"alarm-{i:04d}", now + i, alarm=True) for i in range(10)]
    storage.load(alarms)
    storage.load(event("test-001", f"normal-{i:06d}", now + i) for i in range(1000))
    storage.load(event("другая", f"other-{i:04d}", now + 100 + i, alarm=True) for i in range(50))

    scan = storage.alarms.scan
    reads = []

    def count_rows(**bounds):
        rows = list(scan(**bounds))
        reads.append(len(rows))
        return rows

    monkeypatch.setattr(storage.alarms, "scan", count_rows)
    assert storage.get_alarms(now + 2, now + 5) == alarms[2:5]
    assert len(reads) == 1
    assert sum(reads) == 3


def test_alarms_retention_uses_event_time(storage, event, now):
    expired = event("ttl", "старая", now - (TTL_SECONDS + 60) * 1000, alarm=True)
    recent = event("ttl", "свежая", now - 86_400_000, alarm=True)
    storage.load([expired, recent, expired])
    # Таблица общая для тестов модуля; окно отсекает аварии соседних тестов.
    assert storage.get_alarms(0, now - 86_400_000 + 1) == [recent]
