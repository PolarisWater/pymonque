"""Shared fixtures. Every test gets an empty database: in memory (mongomock), or on the server that
PYMONQUE_MONGO_URL names, such as the one scripts/test-mongo.sh starts."""

import os
import threading
from collections import OrderedDict

import bson
import pymongo
import pytest
from mongomock import MongoClient
from mongomock.collection import Collection
from pymongo.errors import DocumentTooLarge


REAL_MONGO = os.environ.get("PYMONQUE_MONGO_URL")

_findAndModify = threading.Lock()


@pytest.fixture(autouse=True)
def atomicFindAndModify(monkeypatch):
    """MongoDB finds and updates in one step, which claims are built on; mongomock in two."""

    original = Collection._find_and_modify

    def atomic(self, *args, **kwargs):
        with _findAndModify:
            return original(self, *args, **kwargs)

    monkeypatch.setattr(Collection, "_find_and_modify", atomic)


@pytest.fixture(autouse=True)
def partialUniqueIndexes(monkeypatch):
    """mongomock checks the documents already there against a new unique index without its
    partialFilterExpression, so finished tasks, whose activeKey is None, would clash. Here it checks none."""

    original = Collection.create_index

    def create_index(self, keys, **kwargs):
        if "partialFilterExpression" not in kwargs:
            return original(self, keys, **kwargs)

        documents, self._store._documents = self._store._documents, OrderedDict()

        try:
            return original(self, keys, **kwargs)
        finally:
            self._store._documents = documents

    monkeypatch.setattr(Collection, "create_index", create_index)


@pytest.fixture(autouse=True)
def updatesThatFailWhole(monkeypatch):
    """mongomock has set half the fields by the time it finds one it cannot store, and takes any size."""

    original = Collection._update

    def update(self, where, change, *args, **kwargs):
        if len(bson.encode({"change": change})) > 16 * 1024 * 1024:
            raise DocumentTooLarge("larger than 16 MB")

        return original(self, where, change, *args, **kwargs)

    monkeypatch.setattr(Collection, "_update", update)


@pytest.fixture(scope="session")
def client():
    if not REAL_MONGO:
        yield None
        return

    with pymongo.MongoClient(REAL_MONGO, serverSelectionTimeoutMS=5000) as real:
        yield real


@pytest.fixture
def db(client):
    if client:
        client.drop_database("pymonque_test")

    return (client or MongoClient())["pymonque_test"]


@pytest.fixture
def make(db):
    """Build an app on the test's database, and stop it when the test is over."""

    made = []

    def build(cls, db=db, **settings):
        made.append(cls(db, **{"pollInterval": 0.02, **settings}))

        return made[-1]

    yield build

    for app in made:
        app.stopWorkers(timeout=5)
