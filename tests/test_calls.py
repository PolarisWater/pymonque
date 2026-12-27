"""Calls stored as data: how one is built, what is refused, and what the function gets."""

import pytest
from pydantic import BaseModel, Field, PositiveInt, ValidationError

from pymonque import BaseApp, CallSpec, task

from tests.helpers import run


class Email(BaseModel):
    to:         str
    subject:    str = Field("hi", alias="Subject")


class App(BaseApp):
    @task
    def echo(self, email: Email, tags: tuple[str, ...] = ("new",)) -> str:
        return f"{type(email).__name__} {email.subject} {tags}"

    @task
    @staticmethod
    def double(n: PositiveInt) -> int:
        return n * 2

    @task
    @classmethod
    def whose(cls) -> str:
        return cls.__name__

    @task
    def loose(self, known: int, unknown, **more) -> list:
        return [known, unknown, more]

    @task
    def awkward(self, functionName: str, kwargs: int, model_config: int) -> list:
        return [functionName, kwargs, model_config]


@pytest.fixture
def app(make):
    return make(App)


def test_a_call_is_built_through_the_class_or_by_name_and_made_through_the_app(app):
    assert App.double(n=1) == app.task("double", n=1) == CallSpec(functionName="double", kwargs={"n": 1})
    assert (app.double(1), app.whose(), app.echo(Email(to="x"))) == (2, "App", "Email hi ('new',)")


@pytest.mark.parametrize("call", [
    CallSpec(functionName="nosuch"), App.double(), App.double(n="many"), App.double(n=0), App.double(n=1, m=1),
    App.loose(known="x", unknown=1),
], ids=repr)
def test_a_call_that_would_not_run_is_not_stored(app, call):
    with pytest.raises((LookupError, ValidationError)):
        app.task.schedule(call)

    assert app.task.count() == 0


def test_a_call_is_checked_again_when_it_runs(app):
    task = app.task.schedule(App.double(n=1))
    app.task.collection.update_one({"uid": task.uid}, {"$set": {"work.kwargs.n": "many"}})

    assert "ValidationError" in app.task.work().error


def test_the_function_gets_the_types_it_declares(app):
    assert run(app, App.echo(email={"to": "x", "Subject": "yo"}, tags=["a"])).result == "Email yo ('a',)"
    assert (run(app, App.double(n=2)).result, run(app, App.whose()).result) == (4, "App")


def test_a_model_argument_is_stored_by_field_name(app):
    assert run(app, App.echo(email=Email(to="x", Subject="yo"))).result == "Email yo ('new',)"
    assert app.task.collection.find_one()["work"]["kwargs"] == {"email": {"to": "x", "subject": "yo"}}


def test_arguments_may_have_any_name_and_kwargs_take_any_more(app):
    assert run(app, App.awkward(functionName="f", kwargs=1, model_config=2)).result == ["f", 1, 2]
    assert run(app, App.loose(known=1, unknown={"a": 1}, other=[2])).result == [1, {"a": 1}, {"other": [2]}]


def many(self, *numbers): ...
def positional(self, number, /): ...


@pytest.mark.parametrize("function", [many, positional])
def test_a_function_taking_arguments_by_position_is_refused(make, function):
    with pytest.raises(TypeError, match="by position"):
        make(type("Bad", (BaseApp,), {"bad": task(function)}))


def test_a_subclass_replaces_a_task_or_takes_it_away(make):
    class Sub(App):
        @task
        def double(self, n: int, by: int) -> int:
            return n * by

        def whose(self) -> str:
            return "mine"

    app = make(Sub)
    assert (run(app, Sub.double(n=2, by=3)).result, app.whose()) == (6, "mine")

    with pytest.raises(LookupError):
        app.task("whose")
