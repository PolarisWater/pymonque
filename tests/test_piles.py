"""Piles: adding items, working them in a block, tries, and holding one by hand."""

from datetime import timedelta

import pytest
from pydantic import BaseModel, Field, ValidationError

from pymonque import BaseApp, Item, pile, utc_now

from tests.helpers import ago, workerDied


class Email(BaseModel):
    to:         str
    subject:    str = Field("hi", alias="Subject")


class App(BaseApp):
    outbox = pile(Email, maxAttempts=2)
    scraps = pile()


@pytest.fixture
def outbox(make):
    return make(App).outbox


def statuses(outbox) -> list[str]:
    return [each.status for each in outbox.find(sort=[("data.to", 1)])]


# --- adding ---

def test_the_data_of_an_item_is_given_as_a_model_a_dict_or_its_fields(outbox):
    outbox.add(Email(to="a")), outbox.add(data={"to": "a"}), outbox.add(to="a"), outbox.addMany([Email(to="a"), {"to": "a"}])

    assert [each.data for each in outbox.find()] == [Email(to="a")] * 5

    with pytest.raises(TypeError, match="not both"):
        outbox.add(Email(to="a"), to="b")

    with pytest.raises(ValidationError):
        outbox.addMany([{"to": "a"}, {"to": None}])

    assert (outbox.addMany([]), outbox.count()) == ([], 5)


@pytest.mark.parametrize("name", ["subject", "Subject"])
def test_data_is_stored_by_field_name_and_given_under_either_name(outbox, name):
    outbox.add(to="a", **{name: "yo"})

    assert outbox.collection.find_one()["data"] == {"to": "a", "subject": "yo"}
    assert outbox.claim().data.subject == "yo"


def test_an_untyped_pile_takes_any_dict_and_data_can_be_replaced(outbox):
    scraps = outbox.app.scraps
    item = scraps.add(anything=[1, {"a": 2}])
    assert scraps.get(item.uid).data == {"anything": [1, {"a": 2}]}

    scraps.update(item.uid, {"else": 1})
    assert (scraps.claim().data, scraps.update("nobody", {})) == ({"else": 1}, None)


def test_an_item_made_by_hand_can_take_the_place_of_one_that_ended(outbox):
    outbox.add(to="a")
    old = outbox.claim()
    old.fail("no")

    outbox.collection.replace_one({"uid": old.uid}, Item[Email](data=old.data).model_dump())

    assert (outbox.count(), outbox.claim().data) == (1, old.data)


# --- working ---

def test_an_item_is_done_at_the_end_of_the_block(outbox):
    outbox.add(to="a")

    with outbox.work() as item:
        assert (item.data.to, item.status, item.attempts) == ("a", "running", 1)

    assert statuses(outbox) == ["done"]

    with outbox.work() as nothing:
        assert nothing is None


@pytest.mark.parametrize("error", [RuntimeError("no"), SystemExit("no")], ids=repr)
def test_an_error_in_the_block_fails_the_item_and_goes_on(outbox, error):
    outbox.add(to="a")

    with pytest.raises(type(error)), outbox.work() as item:
        raise error

    assert outbox.get(item.uid).status == "failed" and f"{type(error).__name__}: no" in outbox.get(item.uid).error


@pytest.mark.parametrize("end, stored", [
    (lambda item: item.done({"id": 7}), ("done", {"id": 7}, None)),
    (lambda item: item.fail("refused"), ("failed", None, "refused")),
    (lambda item: item.release(), ("pending", None, None)),
], ids=["done", "fail", "release"])
def test_what_the_block_says_counts_whatever_comes_after(outbox, end, stored):
    outbox.add(to="a")

    with pytest.raises(RuntimeError, match="after"), outbox.work() as item:
        assert end(item) is True
        raise RuntimeError("after")

    ended = outbox.get(item.uid)
    assert (ended.status, ended.result, ended.error) == stored


def test_a_result_that_cannot_be_stored_is_dropped_and_the_item_is_done(outbox):
    outbox.add(to="a")

    with outbox.work() as item:
        item.done({1, 2})

    assert statuses(outbox) == ["done"] and "could not be stored" in outbox.get(item.uid).error


@pytest.mark.parametrize("interruption", [KeyboardInterrupt, GeneratorExit])
def test_ctrl_c_or_closing_the_generator_it_is_in_leaves_the_item_to_another_try(outbox, interruption):
    outbox.add(to="a")

    with pytest.raises(interruption), outbox.work() as item:
        raise interruption

    assert statuses(outbox) == ["running"]      # until its lease runs out
    workerDied(outbox, item.uid)
    assert outbox.claim().attempts == 2


# --- which item, and how often ---

def test_a_filter_narrows_what_is_claimed_and_never_widens_it(outbox):
    outbox.addMany([{"to": "a"}, {"to": "b"}])
    assert outbox.claim({"data.to": "b"}).data.to == "b"

    for where in {"data.to": "b"}, {"status": "running"}, {"leaseUntil": {"$gt": utc_now()}}:
        assert outbox.claim(where) is None      # somebody holds that one


def test_an_item_whose_worker_died_is_claimed_again_while_it_has_tries(outbox):
    item = outbox.add(to="a")

    for attempts in (1, 2):
        assert outbox.claim().attempts == attempts
        workerDied(outbox, item.uid)

    assert outbox.claim() is None
    assert statuses(outbox) == ["failed"] and "died" in outbox.get(item.uid).error


def test_releasing_gives_the_try_and_the_place_back_unless_it_is_delayed(outbox):
    outbox.addMany([{"to": "a"}, {"to": "b"}])
    outbox.collection.update_many({}, {"$set": {"createdAt": ago(minutes=1), "leaseUntil": ago(minutes=1)}})

    for _ in range(3):
        held = outbox.claim()
        assert (held.data.to, held.attempts, held.release()) == ("a", 1, True)

    outbox.claim().release(delay=60)
    assert (outbox.claim().data.to, outbox.claim()) == ("b", None)


# --- holding one by hand ---

def test_who_lost_an_item_writes_nothing(outbox):
    outbox.add(to="a")
    late = outbox.claim()
    workerDied(outbox, late.uid)
    holder = outbox.claim()

    assert late.model_copy().done("late") is late.model_copy().fail() is late.release() is False
    assert holder.done("in time") is True
    assert outbox.get(holder.uid).result == "in time"


def test_only_an_item_that_is_held_can_be_ended_and_only_once(outbox):
    item = outbox.add(to="a")
    held = outbox.claim()
    held.done()

    for end in item.done, item.fail, item.release, held.fail:
        with pytest.raises(ValueError, match="not held"):
            end()


def test_items_are_cancelled_counted_and_purged_unless_they_are_held(outbox):
    outbox.addMany([{"to": "a"}, {"to": "b"}, {"to": "c"}])
    held = outbox.claim()

    assert (outbox.cancel(held.uid), outbox.cancelMany({"data.to": "c"})) == (False, 1)
    assert statuses(outbox) == ["running", "pending", "canceled"]
    assert (outbox.count(status="pending"), outbox.count({"data.to": "a"}, status="pending")) == (1, 0)
    assert outbox.purge(olderThan=timedelta(seconds=-1)) == 1
    assert statuses(outbox) == ["running", "pending"]
