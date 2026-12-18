"""Provides :class:`PurgePlugin`.

The `purge` command deletes the old messages of the message stores of
the project, each store by its purge policy; the policies are held by
the message store factories (see
:class:`pypeman.msgstore.MessageStoreFactory`).

It is meant to run on its own, typically from a cron, beside the
running pypeman: it loads the project to get at the factories of the
channels, and starts none of the channels or endpoints.

Without a store named, every store the factories find on disk is
purged: also the ones left by channels that are no more.

Factories that were given the same storage find the same stores. The
store of a channel is then purged by the factory of that channel only;
a store that no channel uses and that several factories find is not
purged, which is an error: nothing tells whose policy it is to follow.

`--force` deletes what a purge refuses to decide about, among the
stores that are named or among all of them: the journal of a store
whose policy names no journal key (any more), which is then purged; a
store that no channel uses, as a whole and with its journal; a journal
that is left without a store. Which stores no channel uses depends on
the settings that are loaded: it is meant to be run by hand, after a
look at what `--dry-run --force` tells, and never from a cron.

One line per store goes to the standard output (with `--dry-run`: one
per day and per store first), and one for each store and each journal
that `--force` deletes, with where it is; errors and warnings go to the
standard error. The exit code is 1 when a store named is not found or
when anything went wrong in a store; the other stores are purged
anyhow. It is 1 as well when the project has no message store at all:
the settings are likely the ones of another project.
"""

import os
import sys
from argparse import ArgumentParser
from argparse import Namespace
from collections import Counter
from logging import getLogger
from pathlib import Path

from pypeman.channels import all_channels
from pypeman.conf import settings
from pypeman.msgstore import FileMessageStoreFactory
from pypeman.plugins.base import BasePlugin
from pypeman.plugins.base import CommandPluginMixin
from pypeman.project import load_project
from pypeman.retry import RetryFileMsgStore

logger = getLogger(__name__)


class PurgePlugin(BasePlugin, CommandPluginMixin):
    """Provides the `purge` command."""

    @classmethod
    def command_parse(cls, parser: ArgumentParser):
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="tell what would be purged, day by day, and change nothing",
        )
        parser.add_argument(
            "--force",
            action="store_true",
            help="delete the stores that no channel uses, the journal of a store whose purge policy"
            + " names no journal key and the journals left without a store; see --dry-run --force first",
        )
        parser.add_argument(
            "store_ids",
            nargs="*",
            metavar="STORE_ID",
            help="purge only these stores, instead of every store found on disk",
        )

    async def command(self, options: Namespace):
        load_project()

        # a factory is shared by many channels: each one once, the null ones left out
        factories = []
        # the store of a channel has the name of the channel, and is purged by its factory
        channel_factories = {}
        for chan in all_channels:
            if chan.has_message_store:
                channel_factories[chan.name] = chan.message_store_factory
                if chan.message_store_factory not in factories:
                    factories.append(chan.message_store_factory)

        # nothing to look at is no success: given the settings of the wrong
        # project, the command would purge nothing, run after run, unnoticed
        if not factories:
            print(
                "error: the project has no message store to purge"
                + f" (settings module: {settings.SETTINGS_MODULE!r})",
                file=sys.stderr,
            )
            raise SystemExit(1)

        if options.force:
            # which stores no channel uses is told by the settings that were loaded
            print(
                "--force: deleting the stores and the journals that the channels of the project do"
                + f" not account for (settings module: {settings.SETTINGS_MODULE!r})",
                file=sys.stderr,
            )
        # the folder of the retry stores may stand among the message stores, where it
        # looks like the store of no channel: it is none, and `--force` leaves it alone
        retry_stores_dir = None
        if settings.RETRY_STORE_PATH is not None:
            retry_stores_dir = Path(os.path.abspath(settings.RETRY_STORE_PATH)) / RetryFileMsgStore.DIR_NAME

        # factories that were given the same storage find the same stores in it
        stores_on_disk = [await factory.list_stores_on_disk() for factory in factories]
        found_by = Counter(store_id for store_ids in stores_on_disk for store_id in store_ids)

        purged = "would be purged" if options.dry_run else "purged"
        expired = "would expire" if options.dry_run else "expired"
        deleted = "would be deleted" if options.dry_run else "deleted"
        failed = False
        found: set[str] = set()
        disputed: set[str] = set()

        for factory, store_ids in zip(factories, stores_on_disk):
            if options.store_ids:
                store_ids = [store_id for store_id in options.store_ids if store_id in store_ids]

            for store_id in store_ids:
                # the store of a channel is left to the factory of that channel
                if store_id in channel_factories and channel_factories[store_id] is not factory:
                    continue
                is_retry_stores_dir = (
                    isinstance(factory, FileMessageStoreFactory)
                    and Path(os.path.abspath(factory.base_path)) / store_id == retry_stores_dir
                )
                # with `--force`, a store that no channel uses is deleted as a whole, by
                # the first factory that finds it: there is no policy to follow for that
                doomed = options.force and store_id not in channel_factories and not is_retry_stores_dir
                if doomed and store_id in found:
                    continue
                found.add(store_id)
                # otherwise it goes by the policy of the factory that finds it, when no other
                # factory does: nothing tells which of their policies would be its own
                if not doomed and store_id not in channel_factories and 1 < found_by[store_id]:
                    disputed.add(store_id)
                    continue

                try:
                    store = factory.get_store(store_id)
                    await store.start()
                    try:
                        if doomed:
                            total = await store.total()
                        else:
                            report = await store.purge(dry_run=options.dry_run, force=options.force)
                    finally:
                        await store.stop()
                    if doomed:
                        if not options.dry_run:
                            await factory.delete_store(store_id)
                        print(
                            f"{store_id}: store {deleted} ({total} message(s)), no channel uses it: {store}"
                        )
                        if store.journal is not None and store.journal.path.exists():
                            journal_dir = store.journal.path
                            months = store.journal.delete(options.dry_run)
                            print(f"{store_id}: journal {deleted} ({len(months)} month(s)): {journal_dir}")
                        continue
                # whatever happens to a store, the next ones are still to be purged
                except Exception as exc:
                    logger.exception("purge of store %s failed", store_id)
                    print(f"error: {store_id}: {exc!r}", file=sys.stderr)
                    failed = True
                    continue

                if report["journal_deleted"] is not None:
                    months = report["journal_deleted"]
                    print(f"{store_id}: journal {deleted} ({len(months)} month(s)): {store.journal.path}")
                if options.dry_run:
                    for day, count in report["purged"].items():
                        print(f"{store_id}: {day}: {count} message(s) {purged}")

                if report["before"] is not None:
                    count = sum(report["purged"].values())
                    days = len(report["purged"])
                    summary = f"{count} message(s) {purged} in {days} day(s) before {report['before']}"
                # (a store left alone: for the error that is told below, or for want of a policy)
                elif report["errors"]:
                    summary = "not purged"
                else:
                    summary = "not purged, no keep_messages in its purge policy"
                if report["journaled"]:
                    summary += ", journaled"
                if report["journal_expired"]:
                    summary += f", {len(report['journal_expired'])} journal month(s) {expired}"
                if report["errors"]:
                    summary += f", {len(report['errors'])} error(s)"
                    failed = True
                print(f"{store_id}: {summary}")
                for error in report["errors"]:
                    print(f"error: {store_id}: {error}", file=sys.stderr)

            if not options.store_ids and not options.force:
                for store_id in await factory.list_orphan_journals():
                    print(
                        f"warning: journal of {store_id!r} kept: no store, no purge policy"
                        + f" (in {factory.journal_path})",
                        file=sys.stderr,
                    )

        # the journals that are left without a store: `--force` deletes the ones that are named or,
        # without a name, all of them (once: factories that were given the same journal_path all
        # find them; and none that has the name of a store that was just dealt with)
        if options.force:
            for factory in factories:
                wanted = options.store_ids or await factory.list_orphan_journals()
                wanted = [store_id for store_id in wanted if store_id not in found]
                orphans = await factory.delete_orphan_journals(wanted, options.dry_run)
                for store_id, months in orphans.items():
                    found.add(store_id)
                    journal_dir = factory.journal_path / store_id
                    print(f"{store_id}: journal {deleted} ({len(months)} month(s)), no store: {journal_dir}")

        for store_id in sorted(disputed):
            print(f"{store_id}: not purged, 1 error(s)")
            print(
                f"error: {store_id}: not purged: {found_by[store_id]} message store factories find it,"
                + " and no channel tells whose it is",
                file=sys.stderr,
            )
            failed = True

        for store_id in options.store_ids:
            if store_id not in found:
                print(f"error: no store named {store_id!r}", file=sys.stderr)
                failed = True

        if failed:
            raise SystemExit(1)
