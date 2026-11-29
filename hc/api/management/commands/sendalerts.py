from __future__ import annotations

import logging
import signal
import time
from argparse import ArgumentParser
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import timedelta as td
from threading import BoundedSemaphore
from types import FrameType
from typing import Any

from django.conf import settings
from django.core.management.base import BaseCommand
from django.db import close_old_connections, connection
from django.db.models import Exists, OuterRef, Q
from django.utils.timezone import now

from hc.api.models import Channel, Check, Flip, FlipDelivery
from hc.lib.statsd import statsd

logger = logging.getLogger("hc")

DELIVERY_TIMEOUT = td(minutes=5)


def notify(flip: Flip, channel: Channel | None = None) -> str | None:
    # This is run via ThreadPoolExecutor. The thread may already have an open
    # db connection. If notify has not run recently then the db connection may have
    # timed out. We call close_old_connections() to make sure we have a working db
    # connection. The if condition makes sure this does not run during tests.
    if not connection.in_atomic_block:
        close_old_connections()

    # Set or clear dates for followup nags
    check = flip.owner
    check.project.update_next_nag_dates()
    channels = [channel] if channel is not None else flip.select_channels()
    if not channels:
        return None

    send_start = now()
    logs = [f"{check.code} goes {flip.new_status}"]
    for ch in channels:
        notify_start = time.time()
        error = ch.notify(flip)
        secs = time.time() - notify_start
        code8 = str(ch.code)[:8]
        if error:
            logs.append(f"  {code8} ({ch.kind}) Error in {secs:.1f}s: {error}")
            statsd.incr(f"hc.notifications.{ch.kind}.fail")
        else:
            logs.append(f"  {code8} ({ch.kind}) OK in {secs:.1f}s")
            statsd.incr(f"hc.notifications.{ch.kind}.success")

    statsd.timing("hc.sendalerts.dwellTime", send_start - flip.created)
    statsd.timing("hc.sendalerts.sendTime", now() - send_start)
    return "\n".join(logs)


class Command(BaseCommand):
    help = "Sends UP/DOWN email alerts"

    def __init__(self, *args: Any, **kwargs: Any):
        super().__init__(*args, **kwargs)
        self.executor = ThreadPoolExecutor(max_workers=10)
        self.seats = BoundedSemaphore(10)
        self.inflight: set[int] = set()
        self.shutdown = False

    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument(
            "--num-workers",
            type=int,
            default=1,
            help="The number of concurrent worker processes to use",
        )

        parser.add_argument(
            "--pool",
            action="store_true",
            help="Use DB connection pool (PostgreSQL-only)",
        )

    def on_notify_done(self, future: Future[str | None], delivery_id: int) -> None:
        self.seats.release()
        self.inflight.discard(delivery_id)

        try:
            if logs := future.result():
                self.stdout.write(logs)
        except BaseException as exc:
            logger.error("Exception in notify", exc_info=exc)

    def ensure_deliveries(self, flip: Flip) -> bool:
        """Create missing delivery records for flip's channels.

        Return True if this is the first time we see this flip.
        """

        is_new = not FlipDelivery.objects.filter(flip=flip).exists()
        channels = flip.select_channels()
        if channels:
            deliveries = [FlipDelivery(flip=flip, channel=ch) for ch in channels]
            FlipDelivery.objects.bulk_create(deliveries, ignore_conflicts=True)
        return is_new

    def next_delivery(self) -> FlipDelivery | None:
        """Return a delivery that is ready to be sent."""

        stale_before = now() - DELIVERY_TIMEOUT
        q = FlipDelivery.objects.filter(processed=None)
        q = q.filter(Q(started=None) | Q(started__lt=stale_before))
        if self.inflight:
            q = q.exclude(id__in=self.inflight)
        q = q.select_related("flip", "channel").order_by("flip__created", "id")
        return q.first()

    def finalize_flip(self, flip_id: int) -> None:
        """Mark flip as processed if none of its deliveries are pending."""

        if FlipDelivery.objects.filter(flip_id=flip_id, processed=None).exists():
            return

        Flip.objects.filter(id=flip_id, processed=None).update(processed=now())

    def notify_delivery(self, delivery_id: int) -> str | None:
        """Claim one delivery and notify its channel."""

        if not connection.in_atomic_block:
            close_old_connections()

        stale_before = now() - DELIVERY_TIMEOUT
        q = FlipDelivery.objects.filter(id=delivery_id, processed=None)
        q = q.filter(Q(started=None) | Q(started__lt=stale_before))
        num_updated = q.update(started=now())
        if num_updated != 1:
            # Another sendalerts process has claimed this delivery.
            return None

        delivery = (
            FlipDelivery.objects.select_related("flip", "channel")
            .filter(id=delivery_id)
            .first()
        )
        if delivery is None:
            return None

        try:
            logs = notify(delivery.flip, delivery.channel)
        except BaseException:
            # Let another worker retry this delivery right away.
            FlipDelivery.objects.filter(id=delivery_id, processed=None).update(
                started=None
            )
            raise

        FlipDelivery.objects.filter(id=delivery_id).update(processed=now())
        self.finalize_flip(delivery.flip_id)
        return logs

    def process_one_flip(self) -> bool:
        """Find one unsent channel delivery, send it.

        Return True if the main loop should continue right away.

        Return False if the main loop should  wait a bit before continuing.
        (because either all workers are currently busy or there are currently no
        unprocessed flips in the database).

        """

        if not self.seats.acquire(timeout=1):
            return False  # Workers busy, main thread should wait a bit

        delivery = self.next_delivery()
        flip = None
        if delivery is None:
            # Skip flips with a delivery that is currently being attempted.
            # Otherwise one stuck channel would hide all other work behind it.
            pending = FlipDelivery.objects.filter(
                flip_id=OuterRef("pk"), processed=None
            )
            q = Flip.objects.filter(processed=None)
            q = q.annotate(has_pending=Exists(pending)).filter(has_pending=False)
            flip = q.order_by("created", "id").first()
            if flip is not None:
                if self.ensure_deliveries(flip):
                    statsd.incr("hc.sendalerts.processFlip")
                delivery = self.next_delivery()

        if delivery is not None:
            self.inflight.add(delivery.id)
            f = self.executor.submit(self.notify_delivery, delivery.id)
            f.add_done_callback(
                lambda future: self.on_notify_done(future, delivery.id)
            )
            return True

        if flip is None:
            self.seats.release()
            return False  # No work found, main thread should wait a bit

        # This flip has no deliveries: either it has no channels, or all of
        # its deliveries are already complete. Run notify() only in the first
        # case, so completed channels are never sent again.
        has_deliveries = FlipDelivery.objects.filter(flip=flip).exists()
        if not has_deliveries:
            if logs := notify(flip):
                self.stdout.write(logs)
        self.finalize_flip(flip.id)
        self.seats.release()
        return True

    def handle_going_down(self) -> bool:
        """Process a single check going down.

        1. Find a check with alert_after in the past, and status other than "down".
        2. Calculate its current status.
        3. If calculation throws an exception, push alert_after forward and re-raise.
        4. If the current status is not "down", update alert_after and return.
        5. Update the check's status in the database to "down".
        6. If exactly 1 row gets updated, create a Flip object.

        """

        q = Check.objects.filter(alert_after__lt=now()).exclude(status="down")
        # Sort by alert_after, to avoid unnecessary sorting by id:
        check = q.order_by("alert_after").first()
        if check is None:
            return False

        old_status = check.status
        q = Check.objects.filter(id=check.id, status=old_status)

        try:
            status = check.get_status()
        except Exception:
            # Make sure we don't trip on this check again for an hour:
            # Otherwise sendalerts may end up in a crash loop.
            q.update(alert_after=now() + td(hours=1))
            # Then re-raise the exception:
            raise

        if status != "down":
            # It is not down yet. Update alert_after
            q.update(alert_after=check.going_down_after())
            return True

        flip_time = check.going_down_after()
        # In theory, going_down_after() can return None, but:
        # get_status() just reported status "down", so "going_down_after()"
        # must be able to calculate precisely when the check's state flipped.
        assert flip_time

        # Atomically update status
        num_updated = q.update(alert_after=None, status="down")
        if num_updated != 1:
            # Nothing got updated: another worker process got there first.
            return True

        flip = Flip(owner=check)
        flip.created = flip_time
        flip.old_status = old_status
        flip.new_status = "down"
        flip.reason = "timeout"
        flip.save()

        return True

    def on_signal(self, signum: int, frame: FrameType | None) -> None:
        desc = signal.Signals(signum).name
        self.stdout.write(f"sendalerts was sent {desc}!\n")
        self.shutdown = True

    def handle(self, num_workers: int, pool: bool, **options: Any) -> str:
        db = settings.DATABASES["default"]
        if "OPTIONS" in db and "application_name" in db["OPTIONS"]:
            db["OPTIONS"]["application_name"] = "sendalerts"

        if pool:
            self.stdout.write(
                "WARNING: The --pool argument is not supported any more and will be ignored.\n"
            )

        self.seats = BoundedSemaphore(num_workers)
        self.executor = ThreadPoolExecutor(max_workers=num_workers)

        signal.signal(signal.SIGTERM, self.on_signal)
        signal.signal(signal.SIGINT, self.on_signal)

        self.stdout.write("sendalerts is now running\n")
        while not self.shutdown:
            # Create flips for any checks going down
            while self.handle_going_down() and not self.shutdown:
                pass

            # Submit unprocessed flips to the self.executor
            while self.process_one_flip() and not self.shutdown:
                pass

            # Either all workers are busy or there are no unprocessed flips.
            # Wait a bit:
            if not self.shutdown:
                time.sleep(2)

        self.executor.shutdown(wait=True)
        return "sendalerts stopped"
