import time
import uuid

import pytest

from hbase_client import connect
from solution import Storage


@pytest.fixture(scope="module", params=[False, True], ids=["basic", "distributed"])
def storage(request):
    # HappyBase добавляет префикс к именам и ограничивает им connection.tables().
    prefix = f"test_hw02_{uuid.uuid4().hex}".encode()
    connection = connect(table_prefix=prefix)
    try:
        store = Storage(connection, distributed=request.param)
        store.create_schema()
        yield store
    finally:
        try:
            for name in connection.tables():
                connection.delete_table(name, disable=True)
        finally:
            connection.close()


@pytest.fixture
def now():
    return time.time_ns() // 1_000_000


@pytest.fixture
def event():
    def make(vehicle_id, event_id, timestamp, alarm=False):
        return {
            "vehicle_id": vehicle_id,
            "event_id": event_id,
            "event_time": timestamp,
            "speed": 53,
            "engine_temperature": 89,
            "alarm": alarm,
        }

    return make
