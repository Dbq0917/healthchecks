from __future__ import annotations

from concurrent.futures import Future
from datetime import timedelta as td
from unittest.mock import Mock, call, patch

from django.utils.timezone import now

from hc.api.management.commands.sendalerts import Command, notify
from hc.api.models import Channel, Check, Flip, FlipDelivery
from hc.api.transports import TransportError
from hc.test import BaseTestCase


class SendAlertsTestCase(BaseTestCase):
    def test_it_handles_grace_period(self) -> None:
        check = Check(project=self.project, status="up")
        # 1 day 30 minutes after ping the check is in grace period:
        check.last_ping = now() - td(days=1, minutes=30)
        check.alert_after = check.last_ping + td(days=1, hours=1)
        check.save()

        Command().handle_going_down()

        check.refresh_from_db()
        self.assertEqual(check.status, "up")
        self.assertEqual(Flip.objects.count(), 0)

    def test_it_creates_a_flip_when_check_goes_down(self) -> None:
        check = Check(project=self.project, status="up")
        check.last_ping = now() - td(days=2)
        check.alert_after = check.last_ping + td(days=1, hours=1)
        check.save()

        result = Command().handle_going_down()

        # If it finds work, it should return True
        self.assertTrue(result)

        # It should create a flip object
        flip = Flip.objects.get()
        self.assertEqual(flip.owner_id, check.id)
        self.assertEqual(flip.created, check.alert_after)
        self.assertEqual(flip.new_status, "down")
        self.assertEqual(flip.reason, "timeout")

        # It should change stored status to "down", and clear out alert_after
        check.refresh_from_db()
        self.assertEqual(check.status, "down")
        self.assertEqual(check.alert_after, None)

    @patch("hc.api.management.commands.sendalerts.statsd")
    @patch("hc.api.management.commands.sendalerts.notify")
    def test_it_processes_flip(self, mock_notify: Mock, statsd: Mock) -> None:
        check = Check(project=self.project, status="up")
        check.last_ping = now()
        check.alert_after = check.last_ping + td(days=1, hours=1)
        check.save()

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "down"
        flip.new_status = "up"
        flip.save()

        mock_notify.return_value = "all is well"
        result = Command(stdout=Mock()).process_one_flip()

        # If it finds work, it should return True
        self.assertTrue(result)

        # It should call `notify`
        mock_notify.assert_called_once()

        # It should set the processed date
        flip.refresh_from_db()
        self.assertTrue(flip.processed)

        # It should increase a statsd counter
        statsd.incr.assert_called_once()

    @patch("hc.api.management.commands.sendalerts.notify")
    def test_it_keeps_flip_unprocessed_until_delivery_starts(
        self, mock_notify: Mock
    ) -> None:
        check = Check(project=self.project, status="up")
        check.last_ping = now()
        check.save()
        channel = Channel.objects.create(project=self.project, kind="webhook")
        channel.checks.add(check)

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "down"
        flip.new_status = "up"
        flip.save()

        cmd = Command(stdout=Mock())
        cmd.executor = Mock()
        cmd.executor.submit.return_value = Future()

        with patch("hc.api.models.Channel.transport") as Webhook:
            Webhook.is_noop.return_value = False
            self.assertTrue(cmd.process_one_flip())

        # The future never ran. The flip and its delivery must remain retryable.
        flip.refresh_from_db()
        self.assertIsNone(flip.processed)

        delivery = FlipDelivery.objects.get(flip=flip)
        self.assertIsNone(delivery.started)
        self.assertIsNone(delivery.processed)
        mock_notify.assert_not_called()

        # A new sendalerts process can pick the delivery up right away.
        mock_notify.return_value = "all is well"
        cmd = Command(stdout=Mock())
        cmd.notify_delivery(delivery.id)

        flip.refresh_from_db()
        self.assertIsNotNone(flip.processed)
        delivery.refresh_from_db()
        self.assertIsNotNone(delivery.processed)

    @patch("hc.api.management.commands.sendalerts.notify")
    def test_it_does_not_resend_completed_channel(self, mock_notify: Mock) -> None:
        check = Check(project=self.project, status="up")
        check.last_ping = now()
        check.save()

        c1 = Channel.objects.create(project=self.project, kind="webhook")
        c1.checks.add(check)
        c2 = Channel.objects.create(project=self.project, kind="webhook")
        c2.checks.add(check)

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "down"
        flip.new_status = "up"
        flip.save()

        with patch("hc.api.models.Channel.transport") as Webhook:
            Webhook.is_noop.return_value = False
            cmd = Command(stdout=Mock())
            cmd.executor = Mock()
            cmd.executor.submit.return_value = Future()
            self.assertTrue(cmd.process_one_flip())

            delivery = FlipDelivery.objects.filter(processed=None).first()
            assert delivery
            mock_notify.return_value = "first channel sent"
            cmd.notify_delivery(delivery.id)

            cmd = Command(stdout=Mock())
            cmd.executor = Mock()
            cmd.executor.submit.return_value = Future()
            self.assertTrue(cmd.process_one_flip())

            delivery = FlipDelivery.objects.filter(processed=None).first()
            assert delivery
            mock_notify.return_value = "second channel sent"
            cmd.notify_delivery(delivery.id)

        # Each channel was attempted exactly once.
        self.assertEqual(mock_notify.call_count, 2)
        self.assertFalse(FlipDelivery.objects.filter(processed=None).exists())

        flip.refresh_from_db()
        self.assertIsNotNone(flip.processed)

        cmd = Command(stdout=Mock())
        self.assertFalse(cmd.process_one_flip())
        self.assertEqual(mock_notify.call_count, 2)

    @patch("hc.api.management.commands.sendalerts.notify")
    def test_stuck_delivery_does_not_block_others(self, mock_notify: Mock) -> None:
        check = Check(project=self.project, status="up")
        check.last_ping = now()
        check.save()
        channel = Channel.objects.create(project=self.project, kind="webhook")
        channel.checks.add(check)

        flip1 = Flip(owner=check, created=check.last_ping)
        flip1.old_status = "down"
        flip1.new_status = "up"
        flip1.save()

        flip2 = Flip(owner=check, created=check.last_ping)
        flip2.old_status = "down"
        flip2.new_status = "up"
        flip2.save()

        with patch("hc.api.models.Channel.transport") as Webhook:
            Webhook.is_noop.return_value = False
            cmd = Command(stdout=Mock())
            cmd.executor = Mock()
            cmd.executor.submit.return_value = Future()
            self.assertTrue(cmd.process_one_flip())

            # Simulate a worker that claimed the first delivery and got stuck.
            first = FlipDelivery.objects.get(flip=flip1)
            first.started = now()
            first.save()

            cmd = Command(stdout=Mock())
            cmd.executor = Mock()
            cmd.executor.submit.return_value = Future()
            self.assertTrue(cmd.process_one_flip())

            scheduled_id = cmd.executor.submit.call_args.args[1]
            self.assertEqual(scheduled_id, FlipDelivery.objects.get(flip=flip2).id)

        mock_notify.assert_not_called()

    @patch("hc.api.management.commands.sendalerts.notify")
    def test_it_updates_alert_after(self, mock_notify: Mock) -> None:
        check = Check(project=self.project, status="up")
        check.last_ping = now() - td(hours=1)
        check.alert_after = check.last_ping
        check.save()

        result = Command().handle_going_down()

        # If it finds work, it should return True
        self.assertTrue(result)

        # alert_after should have been increased
        expected_aa = check.last_ping + td(days=1, hours=1)
        check.refresh_from_db()
        self.assertEqual(check.alert_after, expected_aa)

        # a flip should have not been created
        self.assertEqual(Flip.objects.count(), 0)

    def test_it_sets_next_nag_date(self) -> None:
        self.profile.nag_period = td(hours=1)
        self.profile.save()

        self.bobs_profile.nag_period = td(hours=1)
        self.bobs_profile.save()

        check = Check(project=self.project, status="down")
        check.last_ping = now() - td(days=2)
        check.save()

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "up"
        flip.new_status = "down"
        flip.save()

        notify(flip)

        # next_nag_gate should now be set for the project's owner
        self.profile.refresh_from_db()
        self.assertIsNotNone(self.profile.next_nag_date)

        # next_nag_gate should now be set for the project's members
        self.bobs_profile.refresh_from_db()
        self.assertIsNotNone(self.bobs_profile.next_nag_date)

    def test_it_clears_next_nag_date(self) -> None:
        self.profile.nag_period = td(hours=1)
        self.profile.next_nag_date = now() - td(minutes=30)
        self.profile.save()

        self.bobs_profile.nag_period = td(hours=1)
        self.bobs_profile.next_nag_date = now() - td(minutes=30)
        self.bobs_profile.save()

        check = Check(project=self.project, status="up")
        check.last_ping = now()
        check.save()

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "down"
        flip.new_status = "up"
        flip.save()

        notify(flip)

        # next_nag_gate should now be cleared out for the project's owner
        self.profile.refresh_from_db()
        self.assertIsNone(self.profile.next_nag_date)

        # next_nag_gate should now be cleared out for the project's members
        self.bobs_profile.refresh_from_db()
        self.assertIsNone(self.bobs_profile.next_nag_date)

    def test_it_does_not_touch_already_set_next_nag_dates(self) -> None:
        original_nag_date = now() - td(minutes=30)
        self.profile.nag_period = td(hours=1)
        self.profile.next_nag_date = original_nag_date
        self.profile.save()

        check = Check(project=self.project, status="down")
        check.last_ping = now() - td(days=2)
        check.save()

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "up"
        flip.new_status = "down"
        flip.save()

        notify(flip)

        self.profile.refresh_from_db()
        self.assertEqual(self.profile.next_nag_date, original_nag_date)

    @patch("hc.api.management.commands.sendalerts.statsd")
    def test_it_does_not_clobber_check_status(self, statsd: Mock) -> None:
        check = Check(project=self.project, status="down")
        check.last_ping = now() - td(days=2)
        check.save()

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "up"
        flip.new_status = "down"
        flip.save()

        channel = Channel.objects.create(project=self.project, kind="webhook")
        channel.checks.add(check)

        with patch("hc.api.models.Channel.transport") as Webhook:
            Webhook.is_noop.return_value = False
            notify(flip)

            args = Webhook.notify.call_args.args
            # Before sending a notification, we used to set flip.owner.status value
            # to "IF_YOU_SEE_THIS_WE_HAVE_A_BUG". The idea was to use it as 0xDEADBEEF:
            # if it surfaces anywhere in notification contents we know we have a bug.
            # Problem is, webhooks have a $JSON placeholder, which calls
            # Check.get_status(), which reads Check.status. So we *must not*
            # clobber flip.owner.status.
            self.assertEqual(args[0].owner.status, "down")

    @patch("hc.api.management.commands.sendalerts.statsd")
    def test_it_increases_statsd_success_counter(self, statsd: Mock) -> None:
        check = Check(project=self.project, status="down")
        check.last_ping = now() - td(days=2)
        check.save()

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "up"
        flip.new_status = "down"
        flip.save()

        channel = Channel.objects.create(project=self.project, kind="webhook")
        channel.checks.add(check)

        with patch("hc.api.models.Channel.transport") as Webhook:
            Webhook.is_noop.return_value = False
            notify(flip)

        self.assertEqual(
            statsd.incr.mock_calls, [call("hc.notifications.webhook.success")]
        )

    @patch("hc.api.management.commands.sendalerts.statsd")
    def test_it_increases_statsd_fail_counter(self, statsd: Mock) -> None:
        check = Check(project=self.project, status="down")
        check.last_ping = now() - td(days=2)
        check.save()

        flip = Flip(owner=check, created=check.last_ping)
        flip.old_status = "up"
        flip.new_status = "down"
        flip.save()

        channel = Channel.objects.create(project=self.project, kind="webhook")
        channel.checks.add(check)

        with patch("hc.api.models.Channel.transport") as Webhook:
            Webhook.is_noop.return_value = False
            # Rig Webhook.notify() to raise a TransportError.
            # This should cause sendalerts to increase a statsd "fail" counter.
            Webhook.notify.side_effect = TransportError("Test error message")
            notify(flip)

        self.assertEqual(
            statsd.incr.mock_calls, [call("hc.notifications.webhook.fail")]
        )
