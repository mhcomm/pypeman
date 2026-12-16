"""Tests for the `purge` command, run the way it is meant to be: a
project in its folder, and `pypeman purge` in a process of its own.
"""

import gzip
import json
import os
import subprocess
import sys
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import pytest

from pypeman.message import Message
from pypeman.msgstore import FileMessageStoreFactory
from pypeman.retry import RetryFileMsgStore

REPO_DIR = Path(__file__).parents[3]

SETTINGS = '''
from pathlib import Path

from pypeman.default_settings import *  # noqa: F401, F403

# the channels make their retry stores themselves, here right among the message stores
RETRY_STORE_PATH = str(Path(__file__).parent / "store")
'''

PROJECT = '''
from datetime import timedelta
from pathlib import Path

from dateutil.relativedelta import relativedelta

from pypeman import channels
from pypeman import endpoints
from pypeman.msgstore import FileMessageStoreFactory

HERE = Path(__file__).parent

factory = FileMessageStoreFactory(
    HERE / "store",
    journal_path=HERE / "journal",
    purge={"keep_messages": timedelta(days=60)},
    purge_by_store={
        "journaled": {
            "journal_keys": ["finess"],
            "journal_presence_keys": ["ins"],
            "keep_journal": relativedelta(years=1),
        },
    },
)


class TellTaleChannel(channels.BaseChannel):
    async def start(self):
        (HERE / "started").touch()
        await super().start()


class TellTaleEndpoint(endpoints.BaseEndpoint):
    async def start(self):
        (HERE / "started").touch()


TellTaleEndpoint()
plain = TellTaleChannel(name="plain", message_store_factory=factory)
journaled = TellTaleChannel(name="journaled", message_store_factory=factory)
# the factory comes up more than once, and some channels have no store
journaled.fork(name="sub", message_store_factory=factory)
plain.fork(name="storeless")
TellTaleChannel(name="storeless_too")
# another factory, which has no purge policy
TellTaleChannel(name="unkept", message_store_factory=FileMessageStoreFactory(HERE / "unkept_store"))
'''

# another project for the same folder: its channels share the store folder through two factories
TWO_FACTORIES_PROJECT = '''
from datetime import timedelta
from pathlib import Path

from pypeman import channels
from pypeman.msgstore import FileMessageStoreFactory

HERE = Path(__file__).parent

short = FileMessageStoreFactory(HERE / "store", purge={"keep_messages": timedelta(days=60)})
long = FileMessageStoreFactory(
    HERE / "store",
    journal_path=HERE / "journal",
    purge_by_store={"journaled": {"keep_messages": timedelta(days=60), "journal_keys": ["finess"]}},
)

channels.BaseChannel(name="other", message_store_factory=short)
channels.BaseChannel(name="plain", message_store_factory=long)
channels.BaseChannel(name="journaled", message_store_factory=long)
'''

# the settings of yet another project, which has no message store at all
STORELESS_SETTINGS = '''
from pypeman.default_settings import *  # noqa: F401, F403

PROJECT_MODULE = "storeless_project"
'''

STORELESS_PROJECT = '''
from pypeman import channels

channels.BaseChannel(name="storeless").fork(name="storeless_too")
'''

# the command purges from the current time: the messages are dated from it
# (at noon: a day does not end between two messages meant for the same one)
NOON = datetime.now().replace(hour=12, minute=0, second=0, microsecond=0)
OLD = NOON - timedelta(days=100)
RECENT = NOON - timedelta(days=1)
# what `run_purge` gives for the first day the command keeps, 60 days before its own time
BEFORE = "<60 days ago>"


def tree(path: Path) -> list[str]:
    ":return: Every file under a folder."
    return sorted(child.relative_to(path).as_posix() for child in path.rglob("*") if child.is_file())


def run_purge(
    project: Path, *args: str, settings_module: str | None = None
) -> "subprocess.CompletedProcess[str]":
    """Run `pypeman purge` in the folder of the project (as `tests_bin.py`
    does for the other commands).

    :param settings_module: (optional) What `$PYPEMAN_SETTINGS_MODULE`
        is to tell; unset, the settings are the ones of `settings.py`.
    :return: The process, with `BEFORE` in its output for the first day
        that a policy of 60 days keeps.
    """
    env = {**os.environ, "PYTHONPATH": str(REPO_DIR)}
    env.pop("PYPEMAN_SETTINGS_MODULE", None)
    if settings_module is not None:
        env["PYPEMAN_SETTINGS_MODULE"] = settings_module
    started = datetime.now()
    done = subprocess.run(
        [sys.executable, str(REPO_DIR / "pypeman" / "commands.py"), "purge", *args],
        cwd=project,
        env=env,
        capture_output=True,
        text=True,
    )
    # the command reads the time itself, somewhere between these two:
    # when midnight comes meanwhile, either day may be the one it tells
    for now in (started, datetime.now()):
        done.stdout = done.stdout.replace(f"before {(now - timedelta(days=60)).date()}", f"before {BEFORE}")
    return done


@pytest.fixture
async def project(tmp_path: Path):
    """A project folder whose stores hold old and recent messages:
        * `plain` and `journaled`, each one the store of a channel;
        * `old_channel`, left by a channel the project has no more;
        * the retry store of `plain`;
        * `unkept`, the store of a channel, in a folder of its own.
    """
    (tmp_path / "settings.py").write_text(SETTINGS)
    (tmp_path / "project.py").write_text(PROJECT)

    for store_dir, store_id, timestamps in (
        ("store", "plain", [OLD, RECENT]),
        ("store", "journaled", [OLD, OLD + timedelta(seconds=1), RECENT]),
        ("store", "old_channel", [OLD - timedelta(days=100)]),
        ("unkept_store", "unkept", [OLD]),
    ):
        store = FileMessageStoreFactory(tmp_path / store_dir).get_store(store_id)
        await store.start()
        for timestamp in timestamps:
            msg = Message(payload="a document")
            msg.timestamp = timestamp
            id = await store.store(msg)
            await store.update_message_meta_infos(
                id, {"state": Message.PROCESSED, "finess": ["0123"], "ins": ["1234567890"], "ipp": ["77"]}
            )
        await store.stop()

    retry_store = RetryFileMsgStore(path=tmp_path / "store", store_id="plain", channel=None)
    await retry_store.start()
    msg = Message(payload="to be retried")
    msg.timestamp = OLD
    await retry_store.store(msg)

    return tmp_path


def test_purge_command(project: Path):
    """`pypeman purge` purges every store found on disk, each by its
    policy, tells of each in a line, and starts nothing of the project.
    """
    old_day = f"{OLD:%Y/%m/%d}"
    recent_day = f"{RECENT:%Y/%m/%d}"
    old_journal_month = project / "journal" / "journaled" / f"{OLD.year - 3}" / "06"
    old_journal_month.mkdir(parents=True)
    (old_journal_month / "15.jsonl.gz").write_bytes(gzip.compress(b""))
    # a journal that nothing accounts for
    (project / "journal" / "gone" / "2001" / "01").mkdir(parents=True)
    (project / "journal" / "gone" / "2001" / "01" / "01.jsonl.gz").write_bytes(gzip.compress(b""))
    retry_files = [file for file in tree(project / "store") if file.startswith("retry_store/plain/")]
    assert len(retry_files) == 2

    done = run_purge(project)

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        f"journaled: 2 message(s) purged in 1 day(s) before {BEFORE}, journaled, 1 journal month(s) expired",
        f"old_channel: 1 message(s) purged in 1 day(s) before {BEFORE}",
        f"plain: 1 message(s) purged in 1 day(s) before {BEFORE}",
        # (the folder of the retry stores stands where a store would: it holds no message of a store)
        f"retry_store: 0 message(s) purged in 0 day(s) before {BEFORE}",
        "unkept: not purged, no keep_messages in its purge policy",
    ]
    assert "warning: journal of 'gone' kept: no store, no purge policy" in done.stderr
    assert "error" not in done.stderr

    # only the recent messages are left, and the retry store as it was
    left = tree(project / "store")
    assert [file for file in left if file.startswith("retry_store/")] == retry_files
    assert [file.rpartition("/")[0] for file in left if not file.startswith("retry_store/")] == [
        f"journaled/{recent_day}",
        f"journaled/{recent_day}",
        f"plain/{recent_day}",
        f"plain/{recent_day}",
    ]
    # the journal: the day of the store that has one, less the month that was too old
    assert tree(project / "journal") == ["gone/2001/01/01.jsonl.gz", f"journaled/{old_day}.jsonl.gz"]
    with gzip.open(project / "journal" / "journaled" / f"{old_day}.jsonl.gz", "rt") as f:
        lines = [json.loads(line) for line in f]
    assert [(line["timestamp"], line["state"], line["meta"]) for line in lines] == [
        (f"{OLD:%Y-%m-%dT%H:%M:%S.%fZ}", "processed", {"finess": ["0123"], "ins": ["1"]}),
        (f"{OLD:%Y-%m-%dT%H:%M}:01.000000Z", "processed", {"finess": ["0123"], "ins": ["1"]}),
    ]
    assert len(tree(project / "unkept_store")) == 2
    assert not (project / "started").exists()

    # nothing more to purge
    done = run_purge(project)

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        f"journaled: 0 message(s) purged in 0 day(s) before {BEFORE}, journaled",
        f"old_channel: 0 message(s) purged in 0 day(s) before {BEFORE}",
        f"plain: 0 message(s) purged in 0 day(s) before {BEFORE}",
        f"retry_store: 0 message(s) purged in 0 day(s) before {BEFORE}",
        "unkept: not purged, no keep_messages in its purge policy",
    ]


def test_purge_command_dry_run(project: Path):
    "`--dry-run` tells day by day what would be purged, and changes nothing."
    files = tree(project / "store")
    old_journal_month = project / "journal" / "journaled" / f"{OLD.year - 3}" / "06"
    old_journal_month.mkdir(parents=True)
    (old_journal_month / "15.jsonl.gz").write_bytes(gzip.compress(b""))

    done = run_purge(project, "--dry-run")

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        f"journaled: {OLD:%Y-%m-%d}: 2 message(s) would be purged",
        f"journaled: 2 message(s) would be purged in 1 day(s) before {BEFORE}, journaled,"
        + " 1 journal month(s) would expire",
        f"old_channel: {OLD - timedelta(days=100):%Y-%m-%d}: 1 message(s) would be purged",
        f"old_channel: 1 message(s) would be purged in 1 day(s) before {BEFORE}",
        f"plain: {OLD:%Y-%m-%d}: 1 message(s) would be purged",
        f"plain: 1 message(s) would be purged in 1 day(s) before {BEFORE}",
        f"retry_store: 0 message(s) would be purged in 0 day(s) before {BEFORE}",
        "unkept: not purged, no keep_messages in its purge policy",
    ]
    assert tree(project / "store") == files
    assert tree(project / "journal") == [f"journaled/{OLD.year - 3}/06/15.jsonl.gz"]
    assert not (project / "started").exists()


def test_purge_command_named_stores(project: Path):
    "Only the stores that are named are purged; one that is not on disk makes the command fail."
    files = tree(project / "store")
    # (a journal that nothing accounts for: only told of when every store is purged)
    (project / "journal" / "gone" / "2001" / "01").mkdir(parents=True)

    done = run_purge(project, "plain", "nowhere")

    assert done.returncode == 1
    assert done.stdout.splitlines() == [f"plain: 1 message(s) purged in 1 day(s) before {BEFORE}"]
    assert "error: no store named 'nowhere'" in done.stderr
    assert "warning" not in done.stderr
    left = tree(project / "store")
    assert [file for file in files if file not in left] == [
        file for file in files if file.startswith(f"plain/{OLD:%Y/%m/%d}/")
    ]

    # the same without the unknown one
    done = run_purge(project, "plain", "old_channel")

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        f"plain: 0 message(s) purged in 0 day(s) before {BEFORE}",
        f"old_channel: 1 message(s) purged in 1 day(s) before {BEFORE}",
    ]


def test_purge_command_reports_errors(project: Path):
    """What a purge reports as an error makes the command fail, once
    every store is done with.
    """
    files = tree(project / "store")
    # `plain` has a journal that its policy does not feed
    (project / "journal" / "plain" / "2001" / "01").mkdir(parents=True)
    # `journaled` has a message whose meta is lost: no line to give
    lost_meta = next(file for file in files if file.startswith("journaled/") and file.endswith(".meta"))
    (project / "store" / lost_meta).unlink()

    done = run_purge(project)

    assert done.returncode == 1
    assert done.stdout.splitlines() == [
        f"journaled: 1 message(s) purged in 1 day(s) before {BEFORE}, journaled, 1 error(s)",
        f"old_channel: 1 message(s) purged in 1 day(s) before {BEFORE}",
        "plain: not purged, 1 error(s)",
        f"retry_store: 0 message(s) purged in 0 day(s) before {BEFORE}",
        "unkept: not purged, no keep_messages in its purge policy",
    ]
    errors = [line for line in done.stderr.splitlines() if line.startswith("error: ")]
    assert len(errors) == 2
    assert errors[0].startswith(f"error: journaled: message {Path(lost_meta).stem} kept: ")
    assert errors[1].startswith("error: plain: not purged: it has a journal")
    left = tree(project / "store")
    assert [file for file in left if file.startswith("plain/")] == [
        file for file in files if file.startswith("plain/")
    ]
    assert lost_meta.removesuffix(".meta") in left


async def test_purge_command_force(project: Path):
    """`--force` deletes what a purge refuses to decide about: the
    journal that the policy of a store does not feed (the store is then
    purged), a store that no channel uses, as a whole and with its
    journal, and the journals that are left without a store. For the
    stores that are named, or for all of them. `--dry-run` tells where
    each of these is, and deletes nothing.
    """
    # `old_channel`, which no channel uses, also holds a message that is not old
    store = FileMessageStoreFactory(project / "store").get_store("old_channel")
    await store.start()
    msg = Message(payload="a document")
    msg.timestamp = RECENT
    await store.store(msg)
    await store.stop()
    # `plain` and `old_channel` have a journal that no policy feeds; `gone` and `lost` have no store
    for store_id in ("plain", "old_channel", "gone", "lost"):
        (project / "journal" / store_id / "2001" / "01").mkdir(parents=True)
        (project / "journal" / store_id / "2001" / "01" / "01.jsonl.gz").write_bytes(gzip.compress(b""))
    files = tree(project / "store")
    journal_files = tree(project / "journal")
    retry_files = [file for file in files if file.startswith("retry_store/")]
    assert len(retry_files) == 2
    old_channel = f"<FileMessageStore {project / 'store' / 'old_channel'}>"
    journal = project / "journal"

    # what would go, and where it is
    done = run_purge(project, "--dry-run", "--force")

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        f"journaled: {OLD:%Y-%m-%d}: 2 message(s) would be purged",
        f"journaled: 2 message(s) would be purged in 1 day(s) before {BEFORE}, journaled",
        f"old_channel: store would be deleted (2 message(s)), no channel uses it: {old_channel}",
        f"old_channel: journal would be deleted (1 month(s)): {journal / 'old_channel'}",
        f"plain: journal would be deleted (1 month(s)): {journal / 'plain'}",
        f"plain: {OLD:%Y-%m-%d}: 1 message(s) would be purged",
        f"plain: 1 message(s) would be purged in 1 day(s) before {BEFORE}",
        # (the folder of the retry stores is no store that no channel uses)
        f"retry_store: 0 message(s) would be purged in 0 day(s) before {BEFORE}",
        "unkept: not purged, no keep_messages in its purge policy",
        f"gone: journal would be deleted (1 month(s)), no store: {journal / 'gone'}",
        f"lost: journal would be deleted (1 month(s)), no store: {journal / 'lost'}",
    ]
    assert "--force: deleting the stores and the journals" in done.stderr
    assert "(settings module: 'settings')" in done.stderr
    assert "error" not in done.stderr
    assert tree(project / "store") == files
    assert tree(project / "journal") == journal_files

    # by name: these and no other
    done = run_purge(project, "--force", "old_channel", "gone", "nowhere")

    assert done.returncode == 1
    assert done.stdout.splitlines() == [
        f"old_channel: store deleted (2 message(s)), no channel uses it: {old_channel}",
        f"old_channel: journal deleted (1 month(s)): {journal / 'old_channel'}",
        f"gone: journal deleted (1 month(s)), no store: {journal / 'gone'}",
    ]
    assert [line for line in done.stderr.splitlines() if line.startswith("error: ")] == [
        "error: no store named 'nowhere'",
    ]
    assert not (project / "store" / "old_channel").exists()
    assert tree(project / "store") == [file for file in files if not file.startswith("old_channel/")]
    assert tree(project / "journal") == ["lost/2001/01/01.jsonl.gz", "plain/2001/01/01.jsonl.gz"]

    # all of them
    done = run_purge(project, "--force")

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        f"journaled: 2 message(s) purged in 1 day(s) before {BEFORE}, journaled",
        f"plain: journal deleted (1 month(s)): {journal / 'plain'}",
        f"plain: 1 message(s) purged in 1 day(s) before {BEFORE}",
        f"retry_store: 0 message(s) purged in 0 day(s) before {BEFORE}",
        "unkept: not purged, no keep_messages in its purge policy",
        f"lost: journal deleted (1 month(s)), no store: {journal / 'lost'}",
    ]
    left = tree(project / "store")
    assert [file for file in left if file.startswith("retry_store/")] == retry_files
    assert [file.rpartition("/")[0] for file in left if not file.startswith("retry_store/")] == [
        f"journaled/{RECENT:%Y/%m/%d}",
        f"journaled/{RECENT:%Y/%m/%d}",
        f"plain/{RECENT:%Y/%m/%d}",
        f"plain/{RECENT:%Y/%m/%d}",
    ]
    assert tree(project / "journal") == [f"journaled/{OLD:%Y/%m/%d}.jsonl.gz"]
    assert len(tree(project / "unkept_store")) == 2

    # nothing is left to decide about
    done = run_purge(project)

    assert done.returncode == 0, done.stderr
    assert "warning" not in done.stderr
    assert "error" not in done.stderr


def test_purge_command_force_two_factories_one_folder(project: Path):
    """A store that no channel uses and that several factories find is
    deleted once by `--force`: no policy is to be followed for that.
    """
    (project / "project.py").write_text(TWO_FACTORIES_PROJECT)

    done = run_purge(project, "--force", "old_channel")

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        "old_channel: store deleted (1 message(s)), no channel uses it:"
        + f" <FileMessageStore {project / 'store' / 'old_channel'}>",
    ]
    assert not (project / "store" / "old_channel").exists()


def test_purge_command_goes_on_after_failure(project: Path):
    "A store whose purge fails altogether makes the command fail, once the other stores are done with."
    # a folder that cannot be a store: the factory refuses its name
    (project / "store" / "a:b").mkdir()

    done = run_purge(project)

    assert done.returncode == 1
    assert done.stdout.splitlines() == [
        f"journaled: 2 message(s) purged in 1 day(s) before {BEFORE}, journaled",
        f"old_channel: 1 message(s) purged in 1 day(s) before {BEFORE}",
        f"plain: 1 message(s) purged in 1 day(s) before {BEFORE}",
        f"retry_store: 0 message(s) purged in 0 day(s) before {BEFORE}",
        "unkept: not purged, no keep_messages in its purge policy",
    ]
    errors = [line for line in done.stderr.splitlines() if line.startswith("error: ")]
    assert len(errors) == 1
    assert errors[0].startswith("error: a:b: ValueError(")


def test_purge_command_two_factories_one_folder(project: Path):
    """When several factories find the same store on disk, it is purged
    by the factory of the channel that uses it, and by that one only;
    a store that no channel uses is then nobody's to purge, which is an
    error.
    """
    (project / "project.py").write_text(TWO_FACTORIES_PROJECT)
    files = tree(project / "store")

    done = run_purge(project)

    assert done.returncode == 1
    assert done.stdout.splitlines() == [
        f"journaled: 2 message(s) purged in 1 day(s) before {BEFORE}, journaled",
        "plain: not purged, no keep_messages in its purge policy",
        "old_channel: not purged, 1 error(s)",
        # (the folder of the retry stores stands where a store would, for both factories)
        "retry_store: not purged, 1 error(s)",
    ]
    assert [line for line in done.stderr.splitlines() if line.startswith("error: ")] == [
        "error: old_channel: not purged: 2 message store factories find it, and no channel tells whose it is",
        "error: retry_store: not purged: 2 message store factories find it, and no channel tells whose it is",
    ]
    # `short`, the first factory, did not purge the stores of the other one by its own policy:
    # `plain` is whole, and what `journaled` lost has its lines in the journal
    left = tree(project / "store")
    assert [file for file in files if file not in left] == [
        file for file in files if file.startswith(f"journaled/{OLD:%Y/%m/%d}/")
    ]
    with gzip.open(project / "journal" / "journaled" / f"{OLD:%Y/%m/%d}.jsonl.gz", "rt") as f:
        assert len(f.readlines()) == 2

    # a store that is nobody's fails the command when it is among the ones to purge, not otherwise
    done = run_purge(project, "old_channel", "plain")

    assert done.returncode == 1
    assert done.stdout.splitlines() == [
        "plain: not purged, no keep_messages in its purge policy",
        "old_channel: not purged, 1 error(s)",
    ]
    assert [line for line in done.stderr.splitlines() if line.startswith("error: ")] == [
        "error: old_channel: not purged: 2 message store factories find it, and no channel tells whose it is",
    ]

    done = run_purge(project, "journaled", "plain")

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        f"journaled: 0 message(s) purged in 0 day(s) before {BEFORE}, journaled",
        "plain: not purged, no keep_messages in its purge policy",
    ]
    assert tree(project / "store") == left


def test_purge_command_without_any_store(project: Path):
    """A project that has no message store leaves nothing to purge: when
    the command is given the settings of the wrong project, it fails and
    names them, where it would otherwise do nothing for ever.
    """
    (project / "other_settings.py").write_text(STORELESS_SETTINGS)
    (project / "storeless_project.py").write_text(STORELESS_PROJECT)
    files = tree(project / "store")

    for args in ((), ("--dry-run",), ("plain",)):
        done = run_purge(project, *args, settings_module="other_settings")

        assert done.returncode == 1
        assert done.stdout == ""
        assert [line for line in done.stderr.splitlines() if line.startswith("error: ")] == [
            "error: the project has no message store to purge (settings module: 'other_settings')",
        ]
    assert tree(project / "store") == files

    # (the same folder, with the settings of the project that has stores)
    done = run_purge(project, "plain")

    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [f"plain: 1 message(s) purged in 1 day(s) before {BEFORE}"]
