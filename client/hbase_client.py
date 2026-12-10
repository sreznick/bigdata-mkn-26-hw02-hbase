"""Connection helper; table design and queries belong to the student's solution."""
import os
import time

import happybase


def connect(wait_seconds=120, table_prefix=None):
    deadline = time.monotonic() + wait_seconds
    while True:
        connection = happybase.Connection(
            host=os.environ.get("HBASE_HOST", "hbase"),
            port=int(os.environ.get("HBASE_PORT", "9090")),
            timeout=10000,
            autoconnect=False,
            transport="buffered",
            protocol="binary",
            table_prefix=table_prefix,
        )
        try:
            connection.open()
            connection.tables()
            return connection
        except Exception:
            connection.close()
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)
