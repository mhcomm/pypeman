
import shutil
from contextlib import ExitStack
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from re import error as ReError
from tempfile import TemporaryDirectory
from tempfile import NamedTemporaryFile
from typing import Any
from typing import Literal

import pytest
from dateutil.relativedelta import relativedelta

from pypeman import msgstore
from pypeman.exceptions import PypemanConfigError
from pypeman.message import Message
from pypeman.msgstore import MessageStore
from pypeman.msgstore import MessageStoreFactory

_NEEDS_TMPFILE = object()
_NEEDS_TMPDIR = object()

TESTED_STORE_FACTORIES = [
    # can't be tested generically, breaks too many invariants
    # (msgstore.NullMessageStoreFactory, ()),
    (msgstore.MemoryMessageStoreFactory, ()),
    (msgstore.FileMessageStoreFactory, (_NEEDS_TMPDIR,)),
    (msgstore.DatabaseMessageStoreFactory, (_NEEDS_TMPFILE,)),
]

TESTED_PERSISTENT_STORE_FACTORIES = [
    (msgstore.FileMessageStoreFactory, (_NEEDS_TMPDIR,)),
    (msgstore.DatabaseMessageStoreFactory, (_NEEDS_TMPFILE,)),
]


@pytest.fixture(scope="function", params=TESTED_STORE_FACTORIES, ids=lambda p: p[0])
async def factory(request: pytest.FixtureRequest):
    "Fixture that, when used in a test function, will test every store."
    current: tuple[type[MessageStoreFactory], tuple[object, ...]] = request.param
    cls, args = current

    exst = ExitStack()
    args = tuple(
        (
            # no `delete_on_close=False` until 3.12 makes this p much usless
            # TODO: swap it for this when that
            exst.enter_context(NamedTemporaryFile(delete=False)).name
            if a is _NEEDS_TMPFILE
            else (exst.enter_context(TemporaryDirectory()) if a is _NEEDS_TMPDIR else a)
        )
        for a in args
    )

    # this makes it possible to re-create a factory with the same arguments from within the test
    # (keyword arguments come on top of them: this is how a test gives a purge policy)
    def re(**kwargs: Any):
        nonlocal factory
        factory = cls(*args, **kwargs)
        setattr(factory, "_re_init_new_tg__testtest", re)
        return factory

    factory = cls(*args)
    setattr(factory, "_re_init_new_tg__testtest", re)
    with exst:
        yield factory
        await factory._delete_everything()


async def test_store_identity(factory: MessageStoreFactory):
    store_a = factory.get_store("a")
    store_b = factory.get_store("b")
    assert store_a is not store_b
    store_a_again = factory.get_store("a")
    assert store_a is store_a_again


async def test_store_retrieve(factory: MessageStoreFactory):
    """For a restored message, it ensures the following:
    * timestamp is a datetime and equal to original
    * uuid is a str and equal to original
    * payload
    * meta is a POPO (ie. json-compatible) dict
    * ctx is a plain dict of dicts with `'payload'` `'meta'`
    """
    store = factory.get_store("a")
    await store.start()

    msg = Message(
        payload="thingymabob",
        meta={
            "": "empty named meta",
            "meta that is a list": [1, 2, 3],
            "true": False,
            "queneni": None,
        },
    )
    msg.add_context("submsg", Message(payload="sulidae", meta={"boo": "by"}))
    id = await store.store(msg)
    assert type(id) is str

    entry = await store.get(id)
    assert entry["id"] == id

    remsg = entry["message"]
    assert remsg.timestamp == msg.timestamp
    assert remsg.uuid == msg.uuid
    assert remsg.payload == msg.payload
    assert remsg.meta == msg.meta
    assert remsg.ctx == msg.ctx


async def test_store_delete(factory: MessageStoreFactory):
    "Using an `id` after a call to :meth:`MessageStore.delete` fails."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())
    _ = await store.get(id)  # store successful, message exists
    await store.delete(id)

    # do it with both implementation methods directly because we want
    # to make sure both work (one might always shadow the other if eg the
    # meta is always used first in implementation of says `.get`)
    rose = None
    try:
        _ = await store._get_storemeta(id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose
    try:
        _ = await store._get_message(id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose


async def test_get_invalid(factory: MessageStoreFactory):
    "Using a wrong `id` fails."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())

    rose = None
    try:
        _ = await store._get_storemeta("nop!" + id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose
    try:
        _ = await store._get_message("nop!" + id)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, LookupError), rose


async def test_store_state_management(factory: MessageStoreFactory):
    "Updates to the state."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())
    assert await store.get_message_state(id) == Message.PENDING

    await store.change_message_state(id, Message.PROCESSING)
    assert await store.get_message_state(id) == Message.PROCESSING

    await store.change_message_state(id, Message.PROCESSED)
    assert await store.get_message_state(id) == Message.PROCESSED


async def test_update_message_meta_infos(factory: MessageStoreFactory):
    "Bulk meta write: one call for several keys, other keys survive."
    store = factory.get_store("a")
    await store.start()

    id = await store.store(Message())
    await store.update_message_meta_infos(id, {"process_time": 0.25, "input_size": 42})

    meta = await store.get_message_meta_infos(id)
    assert meta["process_time"] == 0.25
    assert meta["input_size"] == 42
    assert meta["state"] == Message.PENDING


async def test_double_store_message(factory: MessageStoreFactory):
    "By double store I mean twice the same, (same uuid)."
    store = factory.get_store("a")
    await store.start()

    msg = Message()
    _ = await store.store(msg)

    rose = None
    try:
        _ = await store.store(msg)
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, ValueError), rose


@pytest.mark.parametrize("factory", TESTED_PERSISTENT_STORE_FACTORIES, indirect=True, ids=lambda p: p[0])
async def test_store_persistence(factory: MessageStoreFactory):
    "Store, shutdown, reboot, expect messages to still be there."
    store = factory.get_store("a")
    await store.start()

    MSGS = [Message(payload=k, meta={"k": k}) for k in range(3)]
    META = "ABCD"
    # let's also make sure context and there meta are saved
    for msg in MSGS:
        for letter in META:
            msg.add_context(letter, Message(payload=letter, meta={"l": letter}))

    ids = [await store.store(msg) for msg in MSGS]

    # pypeman shutdown (only thing that matter is to re-new 'factory' with same params)
    await store.stop()
    del store

    # re-create a factory with the exact same arguments
    factory = getattr(factory, "_re_init_new_tg__testtest")()
    store = factory.get_store("a")
    await store.start()

    assert await store.total() == len(MSGS)
    for k, entry in enumerate(await store.get_many(ids)):
        msg = entry["message"]
        assert msg.payload == k
        assert msg.meta["k"] == k

        assert len(msg.ctx) == len(META)
        for letter in META:
            assert msg.ctx[letter]["payload"] == letter
            assert msg.ctx[letter]["meta"]["l"] == letter


@pytest.mark.parametrize("factory", TESTED_PERSISTENT_STORE_FACTORIES, indirect=True, ids=lambda p: p[0])
async def test_delete_persistence(factory: MessageStoreFactory):
    "Delete, shutdown, reboot: what was deleted is gone for good."
    store = factory.get_store("a")
    await store.start()

    ids = [await store.store(Message(payload=k)) for k in range(3)]
    await store.delete(ids[1])

    # pypeman shutdown (only thing that matter is to re-new 'factory' with same params)
    await store.stop()
    del store

    # re-create a factory with the exact same arguments
    factory = getattr(factory, "_re_init_new_tg__testtest")()
    store = factory.get_store("a")
    await store.start()

    assert await store.total() == 2
    with pytest.raises(LookupError):
        await store.get(ids[1])
    assert [entry["message"].payload for entry in await store.get_many([ids[0], ids[2]])] == [0, 2]


async def test_get_aliases_fake_coverage():
    """Things that might not be needed anymore but are kept for now:
    * get_preview_str
    * get_msg_content
    * get_payload_str
    * is_regex_in_msg
    * is_txt_in_msg
    """
    # same reasoning as for `search` tests; any store does it
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    id = await store.store(Message(payload={"banana": ["good"]}))

    assert (await store.get_preview_str(id)).payload == str({"banana": ["good"]})
    assert (await store.get_msg_content(id)).payload == {"banana": ["good"]}
    assert await store.get_payload_str(id) == str({"banana": ["good"]})

    assert await store.is_regex_in_msg(id, "b[an]+")
    assert not await store.is_regex_in_msg(id, "0")
    rose = None
    try:
        assert await store.is_regex_in_msg(id, ":)")
    except BaseException as exc:
        rose = exc
    assert isinstance(rose, ReError), rose

    assert await store.is_txt_in_msg(id, "oo")
    assert not await store.is_txt_in_msg(id, "xx")


async def test_span_select_many(factory: MessageStoreFactory):
    """Test span selection:
        * :meth:`MessageStore._span_select`
        * :meth:`MessageStore.get_many`

    As part of testing the search, stores must be able to provide
    all the ids of message within a given time span. `get_many`
    might be overriden so it is tested alongside.

    Reminders:
        we guarentee to `_span_select` implementations that:
            * `start_dt < end_dt`;
            * `self.total() != 0`.
        we guarentee to `get_many` reimplementations that:
            * `1 < len(ids)`;
            * `self.total() != 0`.
    """
    store = factory.get_store("a")
    await store.start()

    # make a bunch of messages with sorted timestamps and non-sorted payloads
    msgs = [Message(payload=char) for char in "123546798"]
    msg = msgs[0]
    first_dt = last_dt = msg.timestamp
    for msg in msgs[1:]:
        last_dt += timedelta(1)
        msg.timestamp = last_dt
    del msg

    # store these but not in timestamp order (notice char in list above)
    not_ts_sorted_msgs = sorted(msgs, key=lambda msg: msg.payload)
    not_ts_sorted_ids = [await store.store(msg) for msg in not_ts_sorted_msgs]
    # re-sort the ids by corresponding message timestamp
    ids = [
        id
        for id, msg in sorted(
            zip(not_ts_sorted_ids, not_ts_sorted_msgs),
            key=lambda pair: pair[1].timestamp,
        )
    ]
    # now `msgs` and `ids` are in correspondence; this whole bit above is to test
    # the store even when messages may not have been stored in timestamp order

    async def tester(start_dt: datetime | None, end_dt: datetime | None, expect: slice):
        "a tester walks into a bar- runs into a bar- crawls into a bar-"
        sel = await store._span_select(start_dt, end_dt)
        # this tests for both correct ids and correct ordering
        assert sel == ids[expect]
        # if enough elements, also test `get_many`
        if 1 < len(sel):
            many = await store.get_many(sel)
            # (explicit loop, not with :func:`all` for better reporting)
            for expected, actual in zip(msgs[expect], many):
                # (only match the payload, rest is not this test's responsibility)
                assert actual["message"].payload == expected.payload

    # span largely wide enough to select everything
    await tester(first_dt - timedelta(5), last_dt + timedelta(5), slice(9))
    # span outside before / outside after
    await tester(first_dt - timedelta(10), first_dt - timedelta(1), slice(0))
    await tester(last_dt + timedelta(1), last_dt + timedelta(10), slice(0))
    # span with start/end only (hshift excludes the first/last 2)
    await tester(first_dt + timedelta(1.5), None, slice(2, 9))
    await tester(None, last_dt - timedelta(1.5), slice(-2))
    # span with neither start nor end (should be everything)
    await tester(None, None, slice(9))
    # result should be start inclusive and end exclusive
    await tester(msgs[2].timestamp, msgs[4].timestamp, slice(2, 4))


async def test_get_message_metas(factory: MessageStoreFactory):
    """Meta-only span query :meth:`MessageStore.get_message_metas`:
    metas come back in timestamp order without deserializing messages.
    """
    store = factory.get_store("a")
    await store.start()

    # empty store short-circuits (contract: _span_select not called)
    assert await store.get_message_metas() == []

    msgs = [Message(payload=char) for char in "abc"]
    first_dt = msgs[0].timestamp
    for shift, msg in enumerate(msgs[1:], start=1):
        msg.timestamp = first_dt + timedelta(shift)
    ids = [await store.store(msg) for msg in msgs]
    await store.add_message_meta_infos(ids[1], "state", Message.ERROR)
    await store.add_message_meta_infos(ids[1], "process_time", 0.25)

    metas = await store.get_message_metas()
    assert len(metas) == 3
    assert [m["state"] for m in metas] == [Message.PENDING, Message.ERROR, Message.PENDING]
    assert metas[1]["process_time"] == 0.25

    # half-open and closed bounds (start inclusive, end exclusive)
    assert len(await store.get_message_metas(start_dt=msgs[1].timestamp)) == 2
    assert len(await store.get_message_metas(end_dt=msgs[1].timestamp)) == 1
    assert len(await store.get_message_metas(msgs[0].timestamp, msgs[2].timestamp)) == 2

    # empty or backward span is refused
    with pytest.raises(ValueError):
        await store.get_message_metas(msgs[1].timestamp, msgs[0].timestamp)
    with pytest.raises(ValueError):
        await store.get_message_metas(first_dt, first_dt)


# for every search tests: the tested function is in base :class:`MessageStore`
# which is abstract; :meth:`search` is not to be overriden, so we can pick any
# (lightweight and easily cleaned) concrete implementing class


async def test_search_dum_checks():
    "Collection of not that bright tests for search."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    # empty store
    assert await store.search() == [], "search without group_by should be a list"
    assert await store.search(group_by="state") == {}, "search with group_by should be a dict"

    await store.store(Message(payload=0))

    # still supported for now (this test is not contractual)
    await store.search(start_dt="2002-12")
    await store.search(end_dt="2002-123 17:42")

    # broken time spans
    try:
        await store.search(start_dt=datetime(5555, 1, 1), end_dt=datetime(5555, 1, 1))
    except BaseException:
        pass
    else:
        raise AssertionError("search should have not accepted parameters (same dt)")
    try:
        await store.search(start_dt=datetime(8888, 1, 1), end_dt=datetime(2222, 1, 1))
    except BaseException:
        pass
    else:
        raise AssertionError("search should have not accepted parameters (backward)")


async def test_search_hashtag_nofilter():
    "Searches with no params are expected to return everything."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    list_ids = [await store.store(Message(payload=char)) for char in "123546798"]
    ids = set(list_ids)
    # sanity check that shouldn't be necessary; but this invarient is crucial for the rest of the test
    assert len(ids) == 9, "sanity check oops; cannot test"
    # change a few messages' state
    await store.change_message_state(list_ids[3], Message.REJECTED)
    await store.change_message_state(list_ids[7], Message.ERROR)

    found = await store.search()
    assert isinstance(found, list), "search without group_by should be a list"
    assert {entry["id"] for entry in found} == ids, found

    # (remark: this is not a comprehensive `group_by` test! this test is
    # only concerned with the fact that every message stored is returned;
    # this is why we are fine with not caring about the actual groups)
    found = await store.search(group_by="state")
    assert isinstance(found, dict), "search with group_by should be a dict"
    assert {entry["id"] for group in found.values() for entry in group} == ids, found


async def test_search_count_and_start_id():
    "Tests `count` and `start_id`."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    # make a bunch of messages with increasing timestamps (because we'll be ordering by timestamp)
    msgs = [Message(payload=char) for char in "123546798"]
    msg = msgs[0]
    last_dt = msg.timestamp
    for msg in msgs[1:]:
        last_dt += timedelta(1)
        msg.timestamp = last_dt
    del msg
    ids = [await store.store(msg) for msg in msgs]

    async def tester(
        count: int,
        start_id: str | None,
        direction: Literal["+", "-"],  # easier to read at call site than True/False
        expect_or_except: slice | type[BaseException],
    ):
        "a tester walks into a bar- runs into a bar- crawls into a bar-"
        try:
            found = await store.search(
                count=count,
                start_id=start_id,
                order_by="-timestamp" if "-" == direction else "timestamp",
            )

        except BaseException as rose:
            if isinstance(expect_or_except, slice):
                raise  # were not expecting an exception
            assert isinstance(rose, expect_or_except), expect_or_except
            return

        assert isinstance(expect_or_except, slice)
        assert isinstance(found, list)  # (at this point, this is mostly for type hints)
        expect = ids[expect_or_except]
        if "-" == direction:
            expect.reverse()
        assert [entry["id"] for entry in found] == expect, found

    # big enough of a count should get all of them
    await tester(42, None, "+", slice(9))
    # count of zero
    await tester(0, None, "+", slice(0))
    # smaller count should return begining (resp. ending) if non reversed (resp. reversed)
    await tester(4, None, "+", slice(4))  # .    [----     ]
    await tester(4, None, "-", slice(5, 9))  # . [     ----]
    # same idea but starting at a message
    await tester(3, ids[3], "+", slice(4, 7))  # [    |--- ]
    await tester(3, ids[4], "-", slice(1, 4))  # [ ---|    ]
    # same again but with less results than count
    await tester(3, ids[6], "+", slice(7, 9))  # [      |--]
    await tester(3, ids[2], "-", slice(0, 2))  # [--|      ]
    # 'out of range' start_id should throw
    # (we use a made-up id which for this function acts the same as an existing but out of range id)
    await tester(3, "$#!@", "+", ValueError)  # |[         ]


async def test_search_count_with_filter():
    "Tests `count` when a filter drops entries: the scan goes on until `count` entries match."
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    # increasing timestamps (because we'll be ordering by timestamp); only the "o" ones match
    msgs = [Message(payload=char) for char in "-oo-oo-oo"]
    last_dt = msgs[0].timestamp
    for msg in msgs[1:]:
        last_dt += timedelta(1)
        msg.timestamp = last_dt
    ids = [await store.store(msg) for msg in msgs]

    async def found_ids(**search_kwargs: Any):
        found = await store.search(text="o", **search_kwargs)
        assert isinstance(found, list)  # (mostly for type hints)
        return [entry["id"] for entry in found]

    # the first entry of the span does not match
    assert await found_ids(count=1) == [ids[1]]
    # one entry is still missing after the first read
    assert await found_ids(count=3) == [ids[1], ids[2], ids[4]]
    assert await found_ids(count=3, start_id=ids[2]) == [ids[4], ids[5], ids[7]]
    # same, reversed: the first entry of the span matches and must not come back twice
    assert await found_ids(count=3, order_by="-timestamp") == [ids[8], ids[7], ids[5]]


async def test_search_filter_order_group():
    "Test all of filtering/ordering/grouping"
    store = msgstore.MemoryMessageStoreFactory().get_store("a")
    await store.start()

    bunch: list[tuple[datetime, Any, dict[str, Any]]] = [
        (
            datetime(2000, 1, 1),
            "ayo",
            {"state": Message.PROCESSED, "one": "one", "two": ["ononn", "uouii"], "num": ["42"]},
        ),
        (
            datetime(2000, 1, 2),
            0,
            {"state": Message.ERROR, "one": ["not", "today", "!"], "two": ["okiuki", "-"], "num": ["15"]},
        ),
        (
            datetime(2000, 2, 1),
            True,
            {"state": Message.ERROR, "one": ["yesterday", "?", "one"], "num": ["12", "72"]},
        ),
        (
            datetime(2001, 1, 2),
            {9: 3 / 4},
            {"state": Message.REJECTED, "one": [], "num": ["notnum.. sad"]},
        ),
        (
            datetime(2001, 2, 1),
            ["payload", "is", "a", "list"],
            {"state": Message.PENDING, "one": [], "two": "ononn", "num": 37},
        ),
    ]
    # with other tests covering for edge cases, this one can be way less ceremonious
    ids: list[str] = []
    for timestamp, payload, meta in bunch:
        msg = Message(payload=payload)
        msg.timestamp = timestamp
        ids.append(await store._store(msg, meta))
    store._cached_total = len(ids)

    async def tester_filter(text: str | None, rtext: str | None, meta: dict[str, str], expect: set[int]):
        "a-"
        found = await store.search(text=text, rtext=rtext, meta=meta)
        assert isinstance(found, list)  # (at this point, this is mostly for type hints)
        assert {it["id"] for it in found} == {ids[k] for k in expect}, found

    async def tester_order(order_by: str, expect: list[int]):
        "tester-"
        found = await store.search(order_by=order_by)
        assert isinstance(found, list)  # (at this point, this is mostly for type hints)
        assert [it["id"] for it in found] == [ids[k] for k in expect], found

    async def tester_group(group_by: str, expect: dict[str, set[int]]):
        "walks-"
        found = await store.search(group_by=group_by)
        assert isinstance(found, dict)  # (at this point, this is mostly for type hints)
        ex = {g: {ids[k] for k in s} for g, s in expect.items()}
        assert {g: {it["id"] for it in l} for g, l in found.items()} == ex, found

    await tester_filter("ay", None, {}, {0, 4})
    await tester_filter(None, "\\d", {}, {1, 3})
    await tester_filter(None, None, {"exact_one": "one"}, {0, 2})
    await tester_filter(None, None, {"text_one": "day"}, {1, 2})
    await tester_filter(None, None, {"rtext_two": "(.).{2}\\1"}, {0, 1, 4})
    # this start/end range is inclusive (idk y i did that...)
    await tester_filter(None, None, {"start_num": "17"}, {0, 2, 4})
    await tester_filter(None, None, {"end_num": "17"}, {1, 2})
    # multiple filters combine with logical 'and'
    await tester_filter(",", None, {"exact_one": "one"}, set())
    await tester_filter(None, None, {"text_one": "day", "start_num": "22"}, {2}),
    # filter on multiple meta values (a list) is an implicit logical 'or';
    # specifying a range via start+end, with the message having ['12', '72']:
    # * what you might be expecting:
    #     12  [40   60]  72   -> not in
    # * what it's actually doing:
    #     12  [40   60   72   -> yes above
    #     12   40   60]  72   -> yes below
    #                           `> yes in
    await tester_filter(None, None, {"start_num": "40", "end_num": "60"}, {0, 2}),

    await tester_order("timestamp", [0, 1, 2, 3, 4])
    # not that these are not sorted by severity but alphabetically
    # (then by timestamp because stable sort)
    await tester_order("state", [1, 2, 4, 0, 3])
    await tester_order("meta_one", [3, 4, 1, 0, 2])
    await tester_order("-meta_one", [2, 0, 1, 4, 3])

    await tester_group(
        "state",
        {
            Message.ERROR: {1, 2},
            Message.PENDING: {4},
            Message.PROCESSED: {0},
            Message.REJECTED: {3},
        },
    )
    await tester_group(
        "meta_two",
        {
            "": {2, 3},
            "ononn": {0, 4},
            "okiuki": {1},
        },
    )


# the search tests below are about days, which each store class handles
# its own way: they run on every one of them


async def _store_days(store: MessageStore, days: list[str]) -> list[str]:
    """Store one message per character (its payload), one string of
    `days` per day; an empty string leaves its day without any message.

    :return: The ids, in time order.
    """
    ids: list[str] = []
    for day, payloads in enumerate(days):
        for hour, payload in enumerate(payloads):
            msg = Message(payload=payload)
            # (the days run over the end of a month)
            msg.timestamp = datetime(2001, 2, 26, 8) + timedelta(days=day, hours=hour)
            ids.append(await store.store(msg))
    return ids


async def _search_ids(store: MessageStore, **search_kwargs: Any) -> list[str]:
    ":return: The ids of what a search without `group_by` finds, in order."
    found = await store.search(**search_kwargs)
    assert isinstance(found, list)  # (mostly for type hints)
    return [entry["id"] for entry in found]


async def test_search_pages_across_days(factory: MessageStoreFactory):
    "Paging with `count` and `start_id` goes through every day, in both directions."
    store = factory.get_store("a")
    await store.start()

    # 14 messages, none on the 4th day
    ids = await _store_days(store, ["abc", "de", "fghij", "", "k", "lmn"])

    async def pages(count: int, order_by: str) -> list[list[str]]:
        "the pages of a caller that goes on until one comes back short"
        got: list[list[str]] = []
        start_id = None
        # (no more pages than messages: a search that does not move on fails the test, it does not hang it)
        for _ in ids:
            page = await _search_ids(store, count=count, start_id=start_id, order_by=order_by)
            got.append(page)
            if len(page) < count:
                break
            start_id = page[-1]
        return got

    # pages end inside a day (4), with a day (5: the first one) or with the store (7)
    assert await pages(4, "timestamp") == [ids[0:4], ids[4:8], ids[8:12], ids[12:14]]
    assert await pages(5, "timestamp") == [ids[0:5], ids[5:10], ids[10:14]]
    assert await pages(7, "timestamp") == [ids[0:7], ids[7:14], []]
    # same, reversed (4: the first page ends with a day)
    ids.reverse()
    assert await pages(4, "-timestamp") == [ids[0:4], ids[4:8], ids[8:12], ids[12:14]]
    assert await pages(5, "-timestamp") == [ids[0:5], ids[5:10], ids[10:14]]
    assert await pages(7, "-timestamp") == [ids[0:7], ids[7:14], []]


async def test_search_start_id_inside_day(factory: MessageStoreFactory):
    "`start_id` may be anywhere in its day: the search goes on right after it."
    store = factory.get_store("a")
    await store.start()

    ids = await _store_days(store, ["abc", "defg", "h", "ij"])

    # the rest of its day, then the days after
    assert await _search_ids(store, start_id=ids[4]) == ids[5:]
    assert await _search_ids(store, start_id=ids[4], count=1) == ids[5:6]
    assert await _search_ids(store, start_id=ids[4], count=4) == ids[5:9]
    # reversed: what comes before it in its day, then the days before
    assert await _search_ids(store, start_id=ids[5], order_by="-timestamp") == ids[4::-1]
    assert await _search_ids(store, start_id=ids[5], order_by="-timestamp", count=3) == ids[4:1:-1]
    # the last one of its day (reversed: the first one): the next day comes
    assert await _search_ids(store, start_id=ids[6], count=2) == ids[7:9]
    assert await _search_ids(store, start_id=ids[3], order_by="-timestamp", count=2) == ids[2:0:-1]
    # nothing comes after the last one of the store, and nothing is found when nothing is asked
    assert await _search_ids(store, start_id=ids[9]) == []
    assert await _search_ids(store, start_id=ids[0], order_by="-timestamp") == []
    assert await _search_ids(store, start_id=ids[4], count=0) == []

    # an id that names no stored message throws, even when nothing is asked: one that
    # never was, one whose day keeps other messages, one whose day is left without any
    # (and the error tells which id)
    await store.delete(ids[4])
    await store.delete(ids[7])
    for gone in ("$#!@", ids[4], ids[7]):
        for count in (3, 0):
            with pytest.raises(ValueError) as refusal:
                await store.search(start_id=gone, count=count)
            assert gone in str(refusal.value)


async def test_search_filter_across_days(factory: MessageStoreFactory):
    "A filter that drops whole days still fills its page from the days after."
    store = factory.get_store("a")
    await store.start()

    # only the "o" ones match: none on the 2nd and 4th days
    ids = await _store_days(store, ["o-o", "---", "-o", "--", "oo-o"])
    matching = [ids[k] for k in (0, 2, 7, 10, 11, 13)]

    assert await _search_ids(store, text="o") == matching
    assert await _search_ids(store, text="o", count=4) == matching[:4]
    assert await _search_ids(store, text="o", count=2, start_id=matching[1]) == matching[2:4]
    # (`start_id` itself needs not match)
    assert await _search_ids(store, text="o", count=2, start_id=ids[4]) == matching[2:4]
    # same, reversed
    assert await _search_ids(store, text="o", count=4, order_by="-timestamp") == matching[:1:-1]
    assert await _search_ids(
        store, text="o", count=2, start_id=matching[3], order_by="-timestamp"
    ) == [matching[2], matching[1]]


async def test_search_count_then_order_across_days(factory: MessageStoreFactory):
    "`count` picks entries in time order through the days; only then are they sorted or grouped."
    store = factory.get_store("a")
    await store.start()

    ids = await _store_days(store, ["ab", "cd", "ef"])
    await store.change_message_state(ids[0], Message.PROCESSED)
    await store.change_message_state(ids[1], Message.ERROR)
    await store.change_message_state(ids[3], Message.ERROR)
    await store.change_message_state(ids[4], Message.REJECTED)

    # (states are sorted alphabetically; with the same state, the walk order is kept)
    assert await _search_ids(store, count=3, order_by="state") == [ids[1], ids[2], ids[0]]
    assert await _search_ids(store, count=5, order_by="state") == [ids[k] for k in (1, 3, 2, 0, 4)]
    assert await _search_ids(store, count=3, order_by="-state") == [ids[4], ids[5], ids[3]]
    assert await _search_ids(store, count=5, order_by="-state") == [ids[k] for k in (4, 5, 2, 3, 1)]

    found = await store.search(count=4, group_by="state")
    assert isinstance(found, dict)  # (mostly for type hints)
    assert {group: [entry["id"] for entry in entries] for group, entries in found.items()} == {
        Message.PROCESSED: [ids[0]],
        Message.ERROR: [ids[1], ids[3]],
        Message.PENDING: [ids[2]],
    }

    # a filter on a meta, from one day to another
    in_error = {"exact_state": Message.ERROR}
    assert await _search_ids(store, meta=in_error, count=1, start_id=ids[1]) == [ids[3]]
    assert await _search_ids(store, meta=in_error, count=1, order_by="-timestamp") == [ids[3]]


async def test_search_span_inside_days(factory: MessageStoreFactory):
    "`start_dt` and `end_dt` cut the first and the last day, whatever the direction."
    store = factory.get_store("a")
    await store.start()

    # each day: messages at 08:00, 09:00...
    ids = await _store_days(store, ["abc", "de", "fgh"])
    # from the 2nd message of the first day (bound included)
    # to the last message of the last day (bound excluded)
    span = {"start_dt": datetime(2001, 2, 26, 9), "end_dt": datetime(2001, 2, 28, 10)}

    assert await _search_ids(store, **span) == ids[1:7]
    assert await _search_ids(store, **span, order_by="-timestamp") == ids[6:0:-1]
    assert await _search_ids(store, **span, count=2) == ids[1:3]
    assert await _search_ids(store, **span, count=2, order_by="-timestamp") == ids[6:4:-1]
    assert await _search_ids(store, **span, start_id=ids[2]) == ids[3:7]
    assert await _search_ids(store, **span, start_id=ids[5], order_by="-timestamp") == ids[4:0:-1]
    # a single bound
    assert await _search_ids(store, start_dt=span["start_dt"]) == ids[1:]
    assert await _search_ids(store, end_dt=span["end_dt"], order_by="-timestamp") == ids[6::-1]
    # both bounds in the same day
    assert await _search_ids(store, start_dt=datetime(2001, 2, 28, 9), end_dt=span["end_dt"]) == [ids[6]]
    # bounds at midnight
    assert await _search_ids(store, start_dt=datetime(2001, 2, 27), end_dt=datetime(2001, 2, 28)) == ids[3:5]

    # a `start_id` out of the span throws, and the error tells
    # which id: left out of the first day, of the last day
    for start_id in (ids[0], ids[7]):
        with pytest.raises(ValueError) as refusal:
            await store.search(**span, start_id=start_id)
        assert start_id in str(refusal.value)
    # or in a day the span has nothing of
    with pytest.raises(ValueError) as refusal:
        await store.search(start_dt=datetime(2001, 2, 27), start_id=ids[0])
    assert ids[0] in str(refusal.value)


async def test_search_day_edges(factory: MessageStoreFactory):
    "A message at midnight is of the day that begins, the one right before it of the day that ends."
    store = factory.get_store("a")
    await store.start()

    midnights = [datetime(2001, 2, 27), datetime(2001, 2, 28), datetime(2001, 3, 1)]
    ids: list[str] = []
    for midnight in midnights:
        for timestamp in (midnight - timedelta(microseconds=1), midnight):
            msg = Message()
            msg.timestamp = timestamp
            ids.append(await store.store(msg))

    assert await _search_ids(store) == ids
    assert await _search_ids(store, order_by="-timestamp") == ids[::-1]
    # one day, from its midnight to the next one
    assert await _search_ids(store, start_dt=midnights[0], end_dt=midnights[1]) == ids[1:3]
    assert await _search_ids(store, start_dt=midnights[1], end_dt=midnights[2]) == ids[3:5]
    # from one day to the next, and back
    assert await _search_ids(store, start_id=ids[2], count=2) == ids[3:5]
    assert await _search_ids(store, start_id=ids[3], count=2, order_by="-timestamp") == ids[2:0:-1]


async def test_search_page_stays_in_its_days(monkeypatch: pytest.MonkeyPatch):
    """A page costs the days it takes entries from, not the whole span:
    the file store lists and reads no other day folder, and a search
    with `start_id` begins at the day of that id.
    """
    with TemporaryDirectory() as tmpdir:
        store = msgstore.FileMessageStoreFactory(tmpdir).get_store("a")
        await store.start()

        # 2 messages a day: 26, 27 and 28 of February, 1, 2 and 3 of March
        ids = await _store_days(store, ["ab", "cd", "ef", "gh", "ij", "kl"])

        listed: list[Path] = []  # the folders whose content was listed
        read: set[Path] = set()  # the folders a file was opened in
        path_iterdir = Path.iterdir
        path_open = Path.open

        def spy_iterdir(path: Path):
            listed.append(path)
            return path_iterdir(path)

        def spy_open(path: Path, *args: Any, **kwargs: Any):
            read.add(path.parent)
            return path_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "iterdir", spy_iterdir)
        monkeypatch.setattr(Path, "open", spy_open)

        async def tester(expect: list[str], expect_listed: list[str], expect_read: list[str], **search: Any):
            "a tester walks into a bar- runs into a bar- crawls into a bar-"
            listed.clear()
            read.clear()
            assert await _search_ids(store, **search) == expect
            assert listed == [store.base_path / day for day in expect_listed]
            assert read == {store.base_path / day for day in expect_read}

        # a page that ends inside the 2nd day
        await tester(ids[0:3], ["2001/02/26", "2001/02/27"], ["2001/02/26", "2001/02/27"], count=3)
        # a page that ends with the 2nd day: the 3rd one is not even listed
        await tester(ids[0:4], ["2001/02/26", "2001/02/27"], ["2001/02/26", "2001/02/27"], count=4)
        # reversed: from the last day down
        await tester(
            ids[:8:-1],
            ["2001/03/03", "2001/03/02"],
            ["2001/03/03", "2001/03/02"],
            count=3,
            order_by="-timestamp",
        )
        # after the last message of the 3rd day: that day is listed
        # to find the id in it, the days before it are left alone
        await tester(
            ids[6:9],
            ["2001/02/28", "2001/03/01", "2001/03/02"],
            ["2001/03/01", "2001/03/02"],
            count=3,
            start_id=ids[5],
        )
        # reversed: the days after the one of `start_id` are left alone
        await tester(
            ids[5:2:-1],
            ["2001/03/01", "2001/02/28", "2001/02/27"],
            ["2001/02/28", "2001/02/27"],
            count=3,
            start_id=ids[6],
            order_by="-timestamp",
        )
        # nothing asked: nothing listed, nothing read
        await tester([], [], [], count=0)


async def test_search_file_store_days_from_elsewhere(tmp_path: Path):
    """The file store keeps to the time of its first and of its last
    message, as it knows them, when a bound of the span is missing. Day
    folders that came from elsewhere (another process, a backup that was
    restored) out of these are searched as the others when the bounds
    given reach them.
    """
    store = msgstore.FileMessageStoreFactory(tmp_path).get_store("a")
    await store.start()
    # 27 and 28 of February, 1 of March
    ids = await _store_days(store, ["", "a", "b", "c"])

    # another process: 2 days before the ones the store knows of, 2 days after
    elsewhere = msgstore.FileMessageStoreFactory(tmp_path).get_store("a")
    await elsewhere.start()
    before_ids: list[str] = []
    after_ids: list[str] = []
    for timestamp in (datetime(2001, 2, 24, 8), datetime(2001, 2, 25, 8)):
        msg = Message()
        msg.timestamp = timestamp
        before_ids.append(await elsewhere.store(msg))
    for timestamp in (datetime(2001, 3, 3, 8), datetime(2001, 3, 4, 8)):
        msg = Message()
        msg.timestamp = timestamp
        after_ids.append(await elsewhere.store(msg))
    every = [*before_ids, *ids, *after_ids]

    span = {"start_dt": datetime(2001, 2, 20), "end_dt": datetime(2001, 3, 10)}
    assert await _search_ids(store, **span) == every
    assert await _search_ids(store, **span, order_by="-timestamp") == every[::-1]
    assert await _search_ids(store, **span, count=1) == every[:1]
    assert await _search_ids(store, **span, count=1, order_by="-timestamp") == every[-1:]
    assert await _search_ids(store, **span, count=3, start_id=every[0]) == every[1:4]
    reverse = {"order_by": "-timestamp"}
    assert await _search_ids(store, **span, count=3, start_id=every[6], **reverse) == every[5:2:-1]
    # a span that cuts the first and the last of these days
    assert await _search_ids(
        store, start_dt=datetime(2001, 2, 24, 9), end_dt=datetime(2001, 3, 4, 8)
    ) == every[1:6]
    # a missing bound is the first or the last message the store knows of
    assert await _search_ids(store, start_dt=span["start_dt"]) == [*before_ids, *ids]
    assert await _search_ids(store, end_dt=span["end_dt"]) == [*ids, *after_ids]
    assert await _search_ids(store) == ids
    # and a span that is all out of what the store knows of finds nothing
    assert await _search_ids(store, start_dt=datetime(2001, 3, 2), end_dt=span["end_dt"]) == []
    assert await _search_ids(store, start_dt=span["start_dt"], end_dt=datetime(2001, 2, 26)) == []


async def test_span_select_day_folder_gone_meanwhile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The file store lists a span one day folder after the other: one
    that is removed meanwhile has nothing to give, and does not fail the
    listing.
    """
    store = msgstore.FileMessageStoreFactory(tmp_path).get_store("a")
    await store.start()
    # 26, 27 and 28 of February
    ids = await _store_days(store, ["a", "b", "c"])
    await store.change_message_state(ids[2], Message.PROCESSED)

    path_iterdir = Path.iterdir

    def iterdir_then_purge(path: Path):
        listing = list(path_iterdir(path))
        # once the first day is listed, the second one goes
        if path == store.base_path / "2001/02/26":
            shutil.rmtree(store.base_path / "2001/02/27")
        return iter(listing)

    monkeypatch.setattr(Path, "iterdir", iterdir_then_purge)

    metas = await store.get_message_metas(datetime(2001, 2, 26), datetime(2001, 3, 1))

    assert [meta["state"] for meta in metas] == [Message.PENDING, Message.PROCESSED]
    assert not (store.base_path / "2001/02/27").exists()


async def test_get_message_metas_skips_corrupt_meta():
    """A lost or truncated `.meta` sidecar must not sink the whole span
    query (it would 500 every /metrics range query for that channel).
    """
    with TemporaryDirectory() as tmpdir:
        store = msgstore.FileMessageStoreFactory(tmpdir).get_store("a")
        await store.start()

        msgs = [Message(payload=char) for char in "abc"]
        first_dt = msgs[0].timestamp
        for shift, msg in enumerate(msgs[1:], start=1):
            msg.timestamp = first_dt + timedelta(shift)
        ids = [await store.store(msg) for msg in msgs]

        assert len(await store.get_message_metas()) == 3

        # a lost sidecar (LookupError) and a crash-truncated one (JSONDecodeError)
        store._id2file(ids[0]).with_suffix(".meta").unlink()
        store._id2file(ids[1]).with_suffix(".meta").write_text('{"state": "pen')

        metas = await store.get_message_metas()
        assert [m["state"] for m in metas] == [Message.PENDING]


_PURGE_KEEP = timedelta(days=2)


def _with_purge(factory: MessageStoreFactory, **kwargs: Any) -> MessageStoreFactory:
    ":return: The factory of the test built again, with a purge policy (see the `factory` fixture)."
    return getattr(factory, "_re_init_new_tg__testtest")(**kwargs)


def _tree(path: Path) -> list[str]:
    ":return: Everything under a folder."
    return sorted(child.relative_to(path).as_posix() for child in path.rglob("*"))


async def test_list_stores_on_disk(factory: MessageStoreFactory):
    "Every store the backing storage holds is listed, the ones of a previous run too."
    assert await factory.list_stores_on_disk() == []

    for store_id in ("b", "a"):
        store = factory.get_store(store_id)
        await store.start()
        await store.store(Message())

    # while stores are in use, and once they are not
    assert await factory.list_stores_on_disk() == ["a", "b"]
    for store_id in ("b", "a"):
        await factory.get_store(store_id).stop()
    assert await factory.list_stores_on_disk() == ["a", "b"]

    factory = _with_purge(factory)
    assert factory.list_store() == []
    # (what is in memory does not outlive its factory)
    in_memory = isinstance(factory, msgstore.MemoryMessageStoreFactory)
    assert await factory.list_stores_on_disk() == ([] if in_memory else ["a", "b"])


async def test_list_stores_on_disk_creates_nothing(tmp_path: Path):
    "Listing the stores of a backing storage that is not there yet does not bring it about."
    assert await msgstore.FileMessageStoreFactory(tmp_path / "store").list_stores_on_disk() == []
    assert await msgstore.DatabaseMessageStoreFactory(tmp_path / "db.sqlite").list_stores_on_disk() == []
    assert _tree(tmp_path) == []


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"purge": {"keep_message": _PURGE_KEEP}}, "^purge: unknown purge policy key 'keep_message'"),
        ({"purge_by_store": {"a": {"journal": ["finess"]}}}, r"^purge_by_store\['a'\]: unknown .* 'journal'"),
        ({"purge": {"keep_messages": 60}}, "^purge: keep_messages must be a timedelta or a relativedelta"),
        ({"purge_by_store": {"a": {"keep_journal": "5y"}}}, r"^purge_by_store\['a'\]: keep_journal must be"),
        # (the 60th day of the month, where 60 days were meant)
        ({"purge": {"keep_messages": relativedelta(day=60)}}, "^purge: keep_messages must be a duration"),
        # (a duration that goes forward: everything would be too old, the messages to come included)
        ({"purge": {"keep_messages": timedelta(days=-60)}}, "^purge: keep_messages must not be negative"),
        (
            {"purge": {"keep_messages": relativedelta(months=-2)}},
            "^purge: keep_messages must not be negative",
        ),
        (
            {"purge_by_store": {"a": {"keep_journal": relativedelta(years=1, months=-13)}}},
            r"^purge_by_store\['a'\]: keep_journal must not be negative",
        ),
        ({"journal_path": "j", "purge": {"journal_keys": "finess"}}, "^purge: journal_keys must be"),
        (
            {"journal_path": "j", "purge": {"journal_presence_keys": [1]}},
            "^purge: journal_presence_keys must be",
        ),
        ({"purge": {"journal_keys": ["finess"]}}, "^purge: journal keys need a journal_path"),
        (
            {"purge_by_store": {"a": {"journal_presence_keys": ["ins"]}}},
            r"^purge_by_store\['a'\]: journal keys need a journal_path",
        ),
    ],
)
def test_purge_policy_errors(factory: MessageStoreFactory, kwargs: dict[str, Any], error: str):
    "A policy the purge could not follow is refused when the factory is built."
    with pytest.raises(PypemanConfigError, match=error):
        _with_purge(factory, **kwargs)


@pytest.mark.parametrize("journal_path", ["store", "store/journal", "other/../store/journal", "."])
def test_file_store_journal_path_errors(tmp_path: Path, journal_path: str):
    "The journal and the file store are apart: neither folder is in the other."
    with pytest.raises(PypemanConfigError, match="journal_path"):
        msgstore.FileMessageStoreFactory(tmp_path / "store", journal_path=tmp_path / journal_path)

    # (a name that merely begins like the other one is fine)
    msgstore.FileMessageStoreFactory(tmp_path / "store", journal_path=tmp_path / "store_journal")
