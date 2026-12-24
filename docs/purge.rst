Purge and journal
=================

A message store keeps every message its channel handled, payload included: left
alone, it grows for ever. A *purge policy*, given to the message store factory,
tells how long the messages are kept, and the ``purge`` command deletes the ones
that are older.

Statistics often need a longer history than the payloads may be kept for. So a
store can be *journaled*: the purge then writes, for each message it deletes, one
small line to the journal of the store (the id, the timestamp, the state and a
few chosen store meta), and the journal is kept for its own, longer, time.

Purge policy
------------

The policy belongs to the stores, so it is held by the factory that makes them:
a default policy, the policy of specific stores by store id (the store of a
channel has the name of the channel), and the folder of the journals. No setting
and no command line argument carries it. ::

    from dateutil.relativedelta import relativedelta

    from pypeman import msgstore

    factory = msgstore.FileMessageStoreFactory(
        "/var/lib/myproject/store",
        journal_path="/var/lib/myproject/store_journal",
        purge={"keep_messages": relativedelta(days=60)},
        purge_by_store={
            "invoices": {
                "journal_keys": ["customer", "kind"],
                "journal_presence_keys": ["patient_id"],
                "keep_journal": relativedelta(years=5),
            },
        },
    )

A policy is a dict. The policy of a store is the default one (``purge``)
completed by its own (``purge_by_store``): a key that its own policy does not
have is inherited. The keys are:

``keep_messages``
    How long a message stays in the store. A store whose policy does not have
    it is never purged.

``journal_keys``
    Names of the store meta that the journal keeps of a purged message, with
    their values as stored. The store meta are the ones that the nodes publish
    with ``store_meta``, and the ones plugins add.

``journal_presence_keys``
    Names of the store meta of which the journal only tells the presence, never
    the value: ``["1"]`` when any stored value is not empty, ``[""]`` otherwise.
    This is for a value that must not outlive the message, while the statistics
    still need to know whether there was one.

``keep_journal``
    How long a line stays in the journal. Without it the journal is never
    expired.

Both durations are a ``datetime.timedelta`` or a
``dateutil.relativedelta.relativedelta`` (written with its plural arguments:
``relativedelta(days=60)``, ``relativedelta(years=5)``), and are not negative.

A store is journaled as soon as its policy has ``journal_keys`` or
``journal_presence_keys``, which need the factory to have a ``journal_path``.
With the file store, the journal folder and the store folder must not be one
inside the other.

A policy that could not be followed (an unknown key, a duration that is not
one or that is negative, journal keys without a ``journal_path``...) raises
``PypemanConfigError`` when the factory is built, that is when the project is
loaded.

What a purge does
-----------------

* It deletes by age only, whatever the state of the messages, and by whole
  days: a day goes when it is before the day of ``now - keep_messages``.
* In a journaled store, the journal file of a day is written first, and only
  then are the messages of that day deleted. The lines are made from the store
  meta and the timestamps: no payload is ever read.
* A message of a journaled store whose store meta cannot be read has no line to
  give: it is kept in the store and reported as an error. In a store that is
  not journaled it is deleted with the others.
* The file store loses the folder of a day once every message of that day is
  purged, then the folders of the month and of the year when they are empty.
  Before the first day that is kept, it also loses the day folders that hold
  no message and the month and year folders that are empty, whatever left
  them: a purge that died, another cleaner. From that day on, no folder is
  touched.
* Then the journal is expired, by whole months: the folder of a month is
  deleted when the last day of that month is before the day of
  ``now - keep_journal``. The dates are the ones the paths tell, never the
  ones of the files.

Two rules keep a change of configuration from silently losing data:

* A store whose journal folder exists, while its purge policy names no journal
  key (any more), is **not purged**, and this is reported as an error. Purging
  it would delete messages without writing them to the journal: a policy that
  lost its journal keys by mistake would leave a hole in the journal that
  nobody sees. To stop journaling a store on purpose, purge it with
  ``--force``.
* A journal folder that has neither a store nor a policy of its own (an entry
  in ``purge_by_store``) is **kept**, and reported as a warning: nothing tells
  how long it was meant to be kept. It is never deleted automatically:
  ``--force`` deletes it.

The ``purge`` command
---------------------

::

    pypeman purge [--dry-run] [--force] [STORE_ID ...]

The command (:class:`pypeman.plugins.purge.PurgePlugin`) runs in a process of
its own, beside the running pypeman, typically from a cron. It loads the
settings and the project to get at the factories of the channels, and starts
no channel and no endpoint.

It purges the stores that are named or, when none is, every store found on
disk: the ones left by channels that the project no longer has are purged too,
each by the policy the factory has for its id. Retry stores are never touched.

A project may have several factories, and give the same folder (or database)
to more than one: they all find the same stores there. The store of a channel
is then purged by the factory of that channel, and by no other. A store that
no channel uses is purged by the factory that finds it; when several do,
nothing tells whose policy is the one to follow: the store is **not purged**,
and this is reported as an error.

One line per store goes to the standard output::

    invoices: 1532 message(s) purged in 3 day(s) before 2026-10-16, journaled, 1 journal month(s) expired
    orders: 12 message(s) purged in 1 day(s) before 2026-10-16
    audit: not purged, no keep_messages in its purge policy

The date is the first day that is kept. With ``--dry-run`` nothing is written
nor deleted, and the command tells what it would do, with one more line per day
and per store::

    invoices: 2026-10-13: 512 message(s) would be purged
    invoices: 2026-10-14: 498 message(s) would be purged
    invoices: 2026-10-15: 522 message(s) would be purged
    invoices: 1532 message(s) would be purged in 3 day(s) before 2026-10-16, journaled, 1 journal month(s) would expire

Errors and warnings go to the standard error, one per line, beginning with
``error:`` or ``warning:``. A store with errors has their number at the end of
its line (``, 1 error(s)``). The exit code is 1 when a named store is not found
on disk or when anything was reported as an error (a store that was not
purged, a message that was kept, a purge that failed); the other stores are
purged all the same. It is 1 as well when the project has no message store at
all, which the command tells with the settings module it loaded: given the
settings of another project, it would otherwise purge nothing, run after run.
It is 0 otherwise, warnings included, and when no message was old enough.

``--force``
~~~~~~~~~~~

``--force`` deletes what a purge otherwise refuses to decide about (see
`What a purge does`_), among the stores that are named or, when none is, among
every store and every journal found on disk:

* the journal of a store whose policy names no journal key (any more) is
  deleted as a whole, then the store is purged as any store that is not
  journaled;
* a store that no channel uses is deleted as a whole: every message whatever
  its age, the folder (or the tables) of the store, and its journal. When
  several factories find it, it is deleted once: there is no policy to follow
  for that;
* a journal that is left without a store is deleted.

It changes nothing for the store of a channel that is journaled, or that has
no journal: such a store is purged as usual. The folder of the retry stores is
never deleted, wherever it stands.

What ``--force`` deletes cannot be brought back, and which stores "no channel
uses" is only told by the settings that are loaded: given the settings of
another project, or of another server, it deletes the stores and the journals
of every channel that these settings do not have. So it is meant to be run by
hand, never from a cron, and after a look at what ``--dry-run --force`` tells.
That is one line for each store and each journal that would be deleted, with
where it is, and nothing is deleted::

    old_orders: store would be deleted (1532 message(s)), no channel uses it: <FileMessageStore /var/lib/myproject/store/old_orders>
    old_orders: journal would be deleted (14 month(s)): /var/lib/myproject/store_journal/old_orders
    orders: journal would be deleted (3 month(s)): /var/lib/myproject/store_journal/orders
    old_invoices: journal would be deleted (60 month(s)), no store: /var/lib/myproject/store_journal/old_invoices

With ``--force`` the command also tells, on the standard error, which settings
module it loaded.

Journal format
--------------

The journal is a **public format**: other tools may read it, and what is
described here is meant to stay. A reader should just ignore the fields of
a line that it does not know.

There is one file per store and per day that had messages purged::

    <journal_path>/<store_id>/<yyyy>/<mm>/<dd>.jsonl.gz

The day of a message is the date of its timestamp. A file is a gzip-compressed
UTF-8 text made of one JSON object per line, one line per purged message,
sorted by timestamp::

    {"id": "20261013_081502123456_0f8fad5bd9cb469fa16570867728950e", "timestamp": "2026-10-13T08:15:02.123456Z", "state": "processed", "meta": {"customer": ["0123"], "kind": ["invoice"], "patient_id": ["1"]}}

``id``
    The id the message had in its store. It is unique in the journal of a
    store, and opaque: its form depends on the store class.

``timestamp``
    The timestamp of the message, as ``%Y-%m-%dT%H:%M:%S.%fZ``: the format of
    the admin API. Like every pypeman timestamp it is a local time, whatever
    the final ``Z`` suggests.

``state``
    The state the message was in when it was purged (``pending``,
    ``processing``, ``processed``, ``rejected``, ``error`` or ``wait_retry``):
    the purge does not wait for a message to be done with.

``meta``
    Of the store meta, the ``journal_keys`` that the message had, as they were
    stored (usually a list of strings), and every ``journal_presence_keys``
    as ``["1"]`` or ``[""]``.

What a reader may rely on:

* A file is written under another name (``<dd>.jsonl.gz.<pid>.tmp``, to be
  ignored: a purge that was killed may leave one behind) and takes its name
  once it is whole and on disk: a file is never seen half written.
* A file may be replaced by a more complete one: when a purge that died half
  way is run again, or when messages were stored late in a day that was
  already purged. An id has at most one line in the file.
* Files are never deleted one by one: the journal only loses whole month
  folders, when they expire.
* A message whose day has a file may still be in the store for a while (the
  purge died between writing the file and deleting the messages, and was not
  run again yet).

Reading the journal through pypeman
-----------------------------------

The purged messages are also found the way the stored ones are, when asked for:

* :meth:`pypeman.msgstore.MessageStore.search` takes ``journal=True``;
* the admin API takes ``journal=1`` (or ``true``):
  ``GET /channels/<name>/messages?journal=1``;
* so does the ``list`` command of the remote admin shell: ``list journal=1``.

A purged message is then listed like a stored one, under the id it had, with its
timestamp, its state and the meta the journal kept; it is counted, ordered,
grouped and filtered on its meta the same way, and a page may start from it
(``start_id``). It has no payload: ``text`` and ``rtext`` never match it. The
``total`` of the admin API answer remains the number of messages in the store.
A message that is in the store and in the journal is listed once, as stored.

What tells a purged message from a stored one is ``purged``: every entry of a
search and every message of the admin API listing has it, true for a purged
message and false for a stored one.

Without ``journal``, nothing is read from the journal and the listing is the one
of the store. Reading is done day by day: a page only costs the journal files of
the days it takes messages from. (The memory and database stores, whose ids do
not tell the day of a message, first read the journal from the beginning of the
time span to find the purged message a page starts from.)

A purged message cannot be replayed, viewed nor previewed. With the file store,
whose ids tell the day of a message, the error says so: it is a
``pypeman.exceptions.MessagePurged`` (a ``LookupError``), and the admin API
answers ``410 Gone``, where an id that never was gets ``404 Not Found``. The
memory and database stores cannot tell: for them a purged message is not found,
as any unknown id.
