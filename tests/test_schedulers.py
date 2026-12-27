"""Schedulers: declaring one, its beats, beats nobody worked, and the distributions they draw from."""

import random
from datetime import timedelta

import pytest
from pydantic import BaseModel, Field, ValidationError, field_validator

from pymonque import BaseApp, BaseDistributions, CallSpec, schedulers, task, tasks, utc_now

from tests.helpers import ago, inThreads, waitFor


class Window(BaseModel):
    opens: int = Field(alias="from")

    @field_validator("opens")
    @classmethod
    def early(cls, opens):
        return opens if opens < 24 else None + 1        # a mistake: not a ValueError, but a TypeError


class Rhythms(BaseDistributions):
    meanwhile = None        # what another process does while an interval is drawn

    @staticmethod
    def between(span: tuple[int, int], window: Window) -> timedelta:
        return timedelta(seconds=span[0])

    @staticmethod
    def overtaken() -> timedelta:
        if Rhythms.meanwhile:
            Rhythms.meanwhile()

        return timedelta(hours=1)

    @staticmethod
    def dead() -> timedelta:
        return timedelta(0)

    @staticmethod
    def wrong() -> int:
        return 5


class App(BaseApp):
    distributions = Rhythms

    @task
    def greet(self, name: str = "Ada") -> str:
        return f"hello {name}"

    @task
    def open(self, window: Window): ...


@pytest.fixture
def app(make):
    return make(App)


def hourly(app):
    return app.distribution("constant", dailyFrequency=24)


def due(app, name="hi", **time):
    """Put the beat of a scheduler that long ago, a second if not said. Declares it if there is none."""

    uid = (app.scheduler.byName(name) or app.scheduler.ensure(name, App.greet(name=name), hourly(app))).uid
    deadline = ago(**time or {"seconds": 1})
    app.scheduler.collection.update_one({"uid": uid}, {"$set": {"deadline": deadline}})

    return deadline


# --- ensure ---

def test_the_first_beat_is_one_interval_from_now_and_ensuring_again_keeps_the_rhythm(app):
    made = app.scheduler.ensure("hi", App.greet(), hourly(app))
    assert timedelta(minutes=59) < made.deadline - utc_now() <= timedelta(hours=1)

    deadline = due(app)
    again = app.scheduler.ensure("hi", App.greet(name="Bob"), hourly(app))
    assert (again.uid, again.work, again.deadline) == (made.uid, App.greet(name="Bob"), deadline)

    restarted = app.scheduler.ensure("hi", App.greet(), app.distribution("constant", dailyFrequency=1))
    assert restarted.uid == made.uid and restarted.deadline > ago(hours=-23)

    assert app.scheduler.removeNamed("hi") is True
    assert app.scheduler.byName("hi") is None


def test_a_tuple_or_a_model_in_its_distribution_does_not_start_the_rhythm_over(app):
    rhythm = app.distribution("between", span=(3600, 7200), window=Window(**{"from": 9}))
    app.scheduler.ensure("hi", App.greet(), rhythm)
    deadline = due(app)

    assert app.scheduler.ensure("hi", App.greet(), rhythm).deadline == deadline


def test_whether_it_is_enabled_is_left_alone_until_told(app):
    told = [app.scheduler.ensure("hi", App.greet(), hourly(app), enabled).status for enabled in (None, False, None, True, None)]

    assert told == ["enabled", "disabled", "disabled", "enabled", "enabled"]


def test_nothing_that_would_not_work_is_stored(app):
    for work, rhythm, error in (
        (CallSpec(functionName="nosuch"), hourly(app), LookupError),
        (App.greet(name=5), hourly(app), ValidationError),
        (App.greet(), CallSpec(functionName="nosuch"), LookupError),
        (App.greet(), CallSpec(functionName="constant", kwargs={"dailyFrequency": 0}), ValidationError),
        (App.greet(), app.distribution("dead"), ValueError),
        (App.greet(), app.distribution("wrong"), ValueError),
    ):
        with pytest.raises(error):
            app.scheduler.ensure("hi", work, rhythm)

    assert app.scheduler.count() == 0


def test_processes_starting_together_make_one_scheduler(app):
    inThreads(8, lambda: app.scheduler.ensure("hi", App.greet(), hourly(app)))

    assert app.scheduler.count() == 1


# --- beats ---

def test_a_beat_becomes_a_task_and_the_next_one_is_an_interval_later(app):
    deadline = due(app)
    assert (app.scheduler.work().name, app.scheduler.work()) == ("hi", None)

    emitted = app.task.work()
    assert (emitted.result, emitted.deadline, emitted.factory.name) == ("hello hi", deadline, "hi")
    assert app.scheduler.byName("hi").deadline == deadline + timedelta(hours=1)


def test_every_schedulers_part_is_worked_and_emits_into_its_engine(make):
    app = make(type("Nightly", (App,), {"heavy": tasks(), "nightly": schedulers(emitsInto="heavy")}))
    due(app)
    made = app.nightly.ensure("hi", App.greet(name="Bob"), hourly(app))
    app.nightly.collection.update_one({}, {"$set": {"deadline": ago(seconds=1)}})
    app.startWorkers(schedulerWorkers=1)

    assert waitFor(lambda: app.task.count() and app.heavy.count())
    assert [each.work for each in (*app.task.find(), *app.heavy.find())] == [App.greet(name="hi"), App.greet(name="Bob")]
    assert app.heavy.collection.find_one()["factory"] == {"uid": made.uid, "name": "hi"}
    assert app.liveWorkers()[0]["workers"] == {"task": 0, "heavy": 0, "scheduler": 1, "nightly": 1}


def test_a_field_of_yours_on_a_scheduler_is_left_alone(app):
    due(app)
    app.scheduler.collection.update_one({}, {"$set": {"note": "mine"}})
    app.scheduler.work()
    app.scheduler.ensure("hi", App.greet(), app.distribution("constant", dailyFrequency=1))

    assert app.scheduler.collection.find_one()["note"] == "mine"


@pytest.mark.parametrize("missed, emitted", [("once", 1), ("skip", 0), ("replay", 4)])
def test_of_beats_that_nobody_worked_missed_says_how_many_run(make, missed, emitted):
    app = make(type("Missing", (App,), {"scheduler": schedulers(missed=missed)}))
    due(app, "behind", hours=3, seconds=1)
    due(app, "just due")

    while app.scheduler.work():
        pass

    assert [app.task.count({"factory.name": name}) for name in ("behind", "just due")] == [emitted, 1]
    assert app.scheduler.byName("behind").deadline > ago(minutes=-58)


def test_a_beat_is_one_task_whoever_works_it_and_whenever_one_dies(app):
    deadline = due(app)
    inThreads(8, app.scheduler.work)
    app.scheduler.collection.update_one({}, {"$set": {"deadline": deadline}})       # died before moving it on
    app.scheduler.work()

    assert app.task.count() == 1


def test_a_deadline_moved_meanwhile_is_left_alone(app, monkeypatch):
    app.scheduler.ensure("hi", App.greet(), app.distribution("overtaken"))
    due(app)
    monkeypatch.setattr(Rhythms, "meanwhile", lambda: due(app, days=-9))
    app.scheduler.work()

    assert app.scheduler.byName("hi").deadline > ago(days=-8)


@pytest.mark.parametrize("change", [{"status": "disabled"}, {"work.functionName": "gone"}], ids=repr)
def test_a_scheduler_that_is_disabled_or_cannot_run_moves_on_without_emitting(app, change):
    deadline = due(app)
    app.scheduler.collection.update_one({}, {"$set": change})
    app.scheduler.work()

    assert app.task.count() == 0
    assert app.scheduler.byName("hi").deadline == deadline + timedelta(hours=1)


@pytest.mark.parametrize("change", [
    {"distribution.functionName": "gone"}, {"status": "odd"}, {"distribution.kwargs.dailyFrequency": 1e-7},     # after year 9999
    {"work": {"functionName": "open", "kwargs": {"window": {"from": 99}}}},
], ids=repr)
def test_a_broken_scheduler_does_not_hold_up_the_others(app, change):
    due(app, "broken", minutes=9)
    app.scheduler.collection.update_one({}, {"$set": change})
    due(app, "fine")

    while app.scheduler.work():
        pass

    assert [each.factory.name for each in app.task.find()] == ["fine"]


@pytest.mark.parametrize("name, arguments, mean", [
    ("constant", {}, 60), ("normal", {"stdFraction": 0.2}, 60), ("lognormal", {"sigma": 1}, 60), ("exponential", {}, 60),
    ("normal", {"stdFraction": 5}, 152),        # half of it cut off at zero
])
def test_intervals_are_above_zero_and_their_mean_is_the_daily_frequency(app, name, arguments, mean):
    random.seed(1)
    rhythm = app.distribution(name, dailyFrequency=24, **arguments)
    minutes = [app.distribution.gen(rhythm) / timedelta(minutes=1) for _ in range(5000)]

    assert min(minutes) > 0
    assert sum(minutes) / 5000 == pytest.approx(mean, rel=0.1)
