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
from django.db.models import F, Q
from django.utils.timezone import now

from hc.api.models import (
    CHANNEL_BACKOFF_BASE,
    Channel,
    Check,
    Flip,
    FlipDelivery,
)
from hc.lib.statsd import statsd

logger = logging.getLogger("hc")

DELIVERY_LEASE = td(minutes=2)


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
        self.inflight_channels: set[int] = set()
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

    def on_notify_done(
        self, future: Future[str | None], delivery_id: int, channel_id: int
    ) -> None:
        self.seats.release()
        self.inflight.discard(delivery_id)
        self.inflight_channels.discard(channel_id)

        try:
            if logs := future.result():
                self.stdout.write(logs)
        except Exception as exc:
            logger.error("Exception in notify", exc_info=exc)

    def ensure_deliveries(self, flip: Flip) -> bool:
        """Create missing delivery records for the flip's channels."""

        is_new = not FlipDelivery.objects.filter(flip=flip).exists()
        channels = flip.select_channels()
        if channels:
            deliveries = [FlipDelivery(flip=flip, channel=ch) for ch in channels]
            FlipDelivery.objects.bulk_create(deliveries, ignore_conflicts=True)
        return is_new

    def next_delivery(self) -> FlipDelivery | None:
        """Return the oldest delivery that is ready to be attempted."""

        at = now()
        stale_before = at - DELIVERY_LEASE
        q = FlipDelivery.objects.filter(
            processed=None,
            channel__disabled=False,
            state__in=(FlipDelivery.PENDING, FlipDelivery.IN_PROGRESS),
        )
        q = q.filter(Q(started=None) | Q(started__lt=stale_before))
        q = q.filter(
            Q(channel__next_attempt_at=None) | Q(channel__next_attempt_at__lte=at)
        )
        if self.inflight:
            q = q.exclude(id__in=self.inflight)
        if self.inflight_channels:
            q = q.exclude(channel_id__in=self.inflight_channels)

        q = q.select_related("flip", "channel").order_by(
            "flip__created", "flip__id", "id"
        )
        return q.first()

    def finalize_flip(self, flip_id: int) -> None:
        """Mark a flip as processed when no deliveries are left pending."""

        if FlipDelivery.objects.filter(flip_id=flip_id, processed=None).exists():
            return

        Flip.objects.filter(id=flip_id, processed=None).update(processed=now())

    def fail_disabled_deliveries(self) -> None:
        """Finish pending deliveries for channels that are now disabled."""

        q = FlipDelivery.objects.filter(processed=None, channel__disabled=True)
        flip_ids = list(q.values_list("flip_id", flat=True).distinct())
        if not flip_ids:
            return

        q.update(
            state=FlipDelivery.FAILED,
            processed=now(),
            started=None,
            error="Channel is disabled",
        )
        for flip_id in flip_ids:
            self.finalize_flip(flip_id)

    def mark_delivery_delivered(self, delivery_id: int) -> None:
        at = now()
        FlipDelivery.objects.filter(id=delivery_id).update(
            state=FlipDelivery.DELIVERED,
            processed=at,
            delivered=at,
            started=None,
            error="",
        )

    def mark_delivery_failed(self, delivery_id: int, error: str) -> None:
        FlipDelivery.objects.filter(id=delivery_id).update(
            state=FlipDelivery.FAILED,
            processed=now(),
            started=None,
            error=error[:200],
        )

    def notify_delivery(self, delivery_id: int) -> str | None:
        """Claim and attempt one delivery."""

        if not connection.in_atomic_block:
            close_old_connections()

        at = now()
        lease_until = at + DELIVERY_LEASE
        delivery = (
            FlipDelivery.objects.select_related("flip", "channel")
            .filter(id=delivery_id, processed=None)
            .first()
        )
        if delivery is None:
            return None

        # A channel is attempted by at most one worker at a time. Holding this
        # lease also prevents multiple processes from replaying a channel's
        # pending deliveries out of order.
        num_updated = (
            Channel.objects.filter(id=delivery.channel_id, disabled=False)
            .filter(Q(next_attempt_at=None) | Q(next_attempt_at__lte=at))
            .update(next_attempt_at=lease_until)
        )
        if num_updated != 1:
            return None

        stale_before = at - DELIVERY_LEASE
        q = FlipDelivery.objects.filter(id=delivery_id, processed=None)
        q = q.filter(Q(started=None) | Q(started__lt=stale_before))
        num_updated = q.update(
            state=FlipDelivery.IN_PROGRESS,
            started=at,
            attempts=F("attempts") + 1,
            error="",
        )
        if num_updated != 1:
            Channel.objects.filter(
                id=delivery.channel_id, next_attempt_at=lease_until
            ).update(next_attempt_at=None)
            return None

        delivery.refresh_from_db()
        try:
            logs = notify(delivery.flip, delivery.channel)
        except BaseException as exc:
            FlipDelivery.objects.filter(
                id=delivery_id, state=FlipDelivery.IN_PROGRESS
            ).update(
                state=FlipDelivery.PENDING,
                started=None,
                error=str(exc)[:200],
            )
            Channel.objects.filter(
                id=delivery.channel_id, next_attempt_at=lease_until
            ).update(
                consecutive_failures=F("consecutive_failures") + 1,
                next_attempt_at=now() + CHANNEL_BACKOFF_BASE,
            )
            raise

        channel = delivery.channel
        error = getattr(channel, "last_delivery_error", "")
        permanent = getattr(channel, "last_delivery_permanent", False)
        if not error:
            self.mark_delivery_delivered(delivery.id)
            Channel.objects.filter(id=channel.id).update(
                consecutive_failures=0, next_attempt_at=None
            )
            self.finalize_flip(delivery.flip_id)
            return logs

        if permanent or channel.disabled:
            self.mark_delivery_failed(delivery.id, error)
            Channel.objects.filter(id=channel.id).update(next_attempt_at=None)

            # Deliveries that were skipped while this channel was backing off
            # cannot be sent after the channel becomes permanently disabled.
            # Finish them as failed, not as successfully delivered.
            remaining = FlipDelivery.objects.filter(
                channel_id=channel.id, processed=None
            ).exclude(id=delivery.id)
            flip_ids = list(remaining.values_list("flip_id", flat=True).distinct())
            remaining.update(
                state=FlipDelivery.FAILED,
                processed=now(),
                started=None,
                error=error[:200],
            )
            for flip_id in flip_ids:
                self.finalize_flip(flip_id)
            self.finalize_flip(delivery.flip_id)
            return logs

        # The transport failure left this delivery pending. Channel.notify()
        # has already set the channel's next_attempt_at backoff date.
        FlipDelivery.objects.filter(id=delivery.id).update(
            state=FlipDelivery.PENDING,
            started=None,
            error=error,
        )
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

        self.fail_disabled_deliveries()

        delivery = self.next_delivery()
        flip = None
        if delivery is None:
            # Only initialize flips that do not have a delivery queue yet.
            # Flips whose channels are backing off stay out of the way, and
            # their pending deliveries are not mistaken for completed work.
            flip = (
                Flip.objects.filter(processed=None, deliveries__isnull=True)
                .order_by("created", "id")
                .first()
            )
            if flip is not None:
                if self.ensure_deliveries(flip):
                    statsd.incr("hc.sendalerts.processFlip")
                delivery = self.next_delivery()

                if (
                    delivery is None
                    and not FlipDelivery.objects.filter(flip=flip).exists()
                ):
                    if logs := notify(flip):
                        self.stdout.write(logs)
                    self.finalize_flip(flip.id)

        if delivery is None:
            self.seats.release()
            return flip is not None

        self.inflight.add(delivery.id)
        self.inflight_channels.add(delivery.channel_id)
        f = self.executor.submit(self.notify_delivery, delivery.id)
        f.add_done_callback(
            lambda future: self.on_notify_done(future, delivery.id, delivery.channel_id)
        )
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
