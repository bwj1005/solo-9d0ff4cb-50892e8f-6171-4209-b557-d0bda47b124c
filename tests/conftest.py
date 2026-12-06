import os
import sys
import tempfile

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.fixture()
def tmp_db(monkeypatch):
    tmp = tempfile.mkdtemp(prefix="drain-test-")
    path = os.path.join(tmp, "test.db")
    monkeypatch.setenv("DRAIN_DB_PATH", path)
    monkeypatch.setenv("MIGRATION_AUTOSTART", "0")
    from app import db
    db.init_db(path)
    yield path


@pytest.fixture()
def client(tmp_db):
    # Import after env vars are set; do not start the background worker.
    from app.main import app
    with TestClient(app) as c:
        yield c


V1_POLICY = {
    "apiVersion": "drain.platform.example.com/v1",
    "kind": "NodeDrainPolicy",
    "metadata": {"name": "p-v1", "labels": {"t": "1"}},
    "spec": {
        "nodeSelector": {"pool": "edge"},
        "maxWaitSeconds": 120,
        "drainConfig": {"gracePeriodSeconds": 15, "forceAfterGrace": True},
        "evictPVCs": False,
    },
}

V2_POLICY = {
    "apiVersion": "drain.platform.example.com/v2",
    "kind": "NodeDrainPolicy",
    "metadata": {"name": "p-v2"},
    "spec": {
        "nodeSelector": {"pool": "gpu"},
        "drainConfig": {
            "maxWaitSeconds": 240,
            "gracePeriodSeconds": 45,
            "forceAfterGrace": False,
        },
        "evictPVCs": True,
    },
}
