"""Documents: reading and writing them, their keys, aliases and times."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import BaseModel, Field, ValidationError, model_validator
from pymongo import IndexModel
from pymongo.errors import DuplicateKeyError

from pymonque import BaseApp, Document, UtcDatetime, collection, utc_now


class Member(BaseModel):
    name: str = Field(alias="Name")
    mail: str = Field("", serialization_alias="Mail")       # for what goes out only


class Group(Document):
    name:       str = ""
    members:    list[Member] = []
    closedAt:   UtcDatetime | None = None


class Account(Document):
    accountId:  int = Field(alias="account_id")
    low:        int = 0
    high:       int = 10

    @model_validator(mode="after")
    def ordered(self):
        assert self.low <= self.high, "low is above high"

        return self


class App(BaseApp):
    groups   = collection(Group, extraIndexes=[IndexModel("name", name="byName")])
    accounts = collection(Account, "old_accounts", key="accountId")


@pytest.fixture
def groups(make):
    return make(App).groups


@pytest.fixture
def accounts(make):
    return make(App).accounts


def test_documents_come_back_as_their_model(groups):
    groups.insertMany(Group(name=name) for name in "cab")
    first, second = groups.find({"name": {"$ne": "c"}}, sort=[("name", 1)])

    assert (first.name, second.name) == ("a", "b")
    assert groups.get(first.uid) == groups.findOne({"name": "a"}) == groups.find(sort=[("name", 1)], limit=1)[0] == first
    assert (groups.deleteMany({"name": "c"}), groups.count(), groups.insertMany([])) == (1, 2, [])
    assert groups.get("nobody") is groups.findOne({"name": "nobody"}) is groups.update("nobody", name="a") is None
    assert "byName" in groups.collection.index_information()


def test_a_document_saves_and_deletes_itself_and_so_does_a_copy(groups):
    group = groups.build(name="a")
    assert groups.count() == 0

    assert group.save() == groups.get(group.uid)
    group.name = "b"
    assert group.save() == groups.get(group.uid)

    assert deepcopy(group).delete() is True
    assert (group.delete(), groups.count()) == (False, 0)

    with pytest.raises(RuntimeError, match="insert"):
        Group().save()      # in which collection?


def test_a_model_inside_a_document_is_stored_by_field_name_and_read_under_either(groups):
    group = groups.create(members=[Member(Name="Ada", mail="a@b.c")])

    assert groups.collection.find_one()["members"] == [{"name": "Ada", "mail": "a@b.c"}]        # as 3.1 did
    assert groups.get(group.uid) == group

    groups.collection.update_one({}, {"$set": {"members": [{"Name": "Ada", "mail": "a@b.c"}]}})
    assert groups.get(group.uid) == group


def test_update_writes_the_fields_given_and_leaves_the_rest_alone(groups):
    group = groups.create(name="a", closedAt=utc_now())
    groups.collection.update_one({}, {"$set": {"ofANewerVersion": 1}})

    assert groups.update(group.uid, name="b", closedAt=None).name == "b"
    assert groups.collection.find_one({}, {"_id": 0}) == {
        "uid": group.uid, "name": "b", "members": [], "closedAt": None, "ofANewerVersion": 1,
    }


@pytest.mark.parametrize("fields, error", [({"name": 5}, ValidationError), ({"nmae": "b"}, TypeError)])
def test_a_bad_update_writes_nothing(groups, fields, error):
    group = groups.create(name="a")

    with pytest.raises(error):
        groups.update(group.uid, closedAt=utc_now(), **fields)

    assert groups.get(group.uid) == group


def test_update_checks_the_new_values_together(accounts):
    accounts.create(accountId=1, low=1, high=3)
    assert accounts.update(1, low=5, high=9).low == 5       # above the old high, below the new one

    with pytest.raises(ValidationError, match="low is above high"):
        accounts.update(1, high=2)


def test_a_key_of_your_own_is_unique_and_an_alias_its_name_in_the_database(accounts, db):
    accounts.create(accountId=1).save()

    with pytest.raises(DuplicateKeyError):
        accounts.create(accountId=1)

    assert accounts.update(1, accountId=2) == accounts.get(2)
    assert db["old_accounts"].find_one({"accountId": {"$exists": False}})["account_id"] == 2
    assert accounts.delete(2) is True

    with pytest.raises(ValueError, match="nosuch"):
        collection(Group, key="nosuch")


def test_a_time_is_kept_as_mongodb_does_in_naive_utc_and_milliseconds(groups):
    group = groups.create(closedAt=datetime(2026, 1, 1, 12, 0, 0, 1999, tzinfo=timezone(timedelta(hours=1))))

    assert group.closedAt == groups.get(group.uid).closedAt == datetime(2026, 1, 1, 11, 0, 0, 1000)
    assert groups.update(group.uid, closedAt=utc_now()).closedAt.microsecond % 1000 == 0
