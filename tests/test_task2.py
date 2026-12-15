import pytest


@pytest.mark.parametrize("storage", [True], indirect=True, ids=["distributed"])
def test_regions_and_bounded_scans(storage, event, now, monkeypatch):
    vehicle = "test-001"
    events = [event(vehicle, f"event-{i:08d}", now + i // 10) for i in range(400)]
    storage.load(reversed(events))

    regions = sorted(storage.history.regions(), key=lambda r: r["start_key"])
    assert [r["start_key"] for r in regions] == [b"", b"\x01", b"\x02", b"\x03"]
    counts = [
        sum(1 for _ in storage.history.scan(row_start=r["start_key"], row_stop=r["end_key"] or None))
        for r in regions
    ]
    assert sum(counts) == len(events)
    assert all(75 <= count <= 125 for count in counts)

    storage.load([event(vehicle + "-other", "neighbor", now + 5)])
    scan = storage.history.scan
    reads = []

    def count_rows(**bounds):
        rows = list(scan(**bounds))
        reads.append(len(rows))
        return rows

    monkeypatch.setattr(storage.history, "scan", count_rows)
    assert storage.get_trip(vehicle, now + 5, now + 6) == events[50:60]
    assert len(reads) == 4
    assert sum(reads) == 10

    reads.clear()
    assert storage.get_latest(vehicle, 3) == events[390:393]
    assert len(reads) == 4
    assert max(reads) <= 3
