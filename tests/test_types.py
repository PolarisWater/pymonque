"""What a type checker sees of an app. `assert_type` does nothing when it runs, so this file is also given to
mypy, where that is installed: uv run --with mypy pytest"""

from typing import Any, assert_type

import pytest
from pydantic import BaseModel

from pymonque import BaseApp, Document, Item, Task, collection, pile, task


class Email(BaseModel):
    to: str


class Group(Document):
    name: str = ""


class App(BaseApp):
    groups = collection(Group)
    outbox = pile(Email)
    scraps = pile()

    @task
    def send(self) -> None: ...


def test_every_part_knows_what_it_stores(db) -> None:
    app = App(db)
    item = assert_type(app.outbox.add(to="a"), Item[Email])

    assert_type(item.data, Email)
    assert_type(app.scraps.claim(), Item[dict[str, Any]] | None)
    assert_type(app.groups.create(name="a"), Group)
    assert_type(app.groups.get("a"), Group | None)
    assert_type(app.task.schedule(App.send()), Task)


def test_a_type_checker_agrees():
    report, _, status = pytest.importorskip("mypy.api").run([__file__, "--cache-dir=/dev/null"])

    assert status == 0, report
