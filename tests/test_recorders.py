import threading
from typing import override
from unittest import TestCase
from uuid import uuid4

from eventsourcing.dcb.api import DcbEvent, DcbSequencedEvent
from eventsourcing.dcb.tests import DcbRecorderTestCase
from eventsourcing.persistence import Tracking
from umadb.testing import umadb_test_client

from eventsourcing_umadb.recorders import UmaDbDcbRecorder


class WithUmaDb(TestCase):
    @override
    def setUp(self) -> None:
        self.umadb = self.enterContext(umadb_test_client())


class TestUmaDbDcbRecorder(DcbRecorderTestCase, WithUmaDb):
    def test_append_read(self) -> None:
        recorder = UmaDbDcbRecorder(self.umadb)
        self._test_append_read(recorder, self.umadb.head() or 0)

        # Also check event IDs and metadata are preserved.

        initial_position = recorder.umadb.head()

        # Append one event.
        event1 = DcbEvent(
            type="type1",
            data=b"data1",
            tags=["tagX"],
            event_id=uuid4(),
            metadata={"correlation_id": str(uuid4())},
        )
        recorder.append(events=[event1])

        # Read all, expect one event.
        read_response = recorder.read(after=initial_position)
        result = list(read_response)
        self.assertEqual(1, len(result))
        self.assertEqual(event1.event_id, result[0].event.event_id)
        self.assertEqual(event1.metadata, result[0].event.metadata)

    def test_append_subscribe(self) -> None:
        recorder = UmaDbDcbRecorder(self.umadb)
        self._test_append_subscribe(recorder, self.umadb.head() or 0)

        # Also check event IDs and metadata are preserved.

        initial_position = recorder.umadb.head()

        # Start subscription.
        received: list[DcbSequencedEvent] = []
        has_received = threading.Event()

        def subscribe() -> None:
            with recorder.subscribe(after=initial_position) as subscription:
                evt = next(subscription)
                received.append(evt)
                has_received.set()

        thread = threading.Thread(target=subscribe)
        thread.start()

        # Append one event.
        event1 = DcbEvent(
            type="type1",
            data=b"data1",
            tags=["tagX"],
            event_id=uuid4(),
            metadata={"correlation_id": str(uuid4())},
        )
        recorder.append(events=[event1])
        self.assertTrue(has_received.wait(timeout=5))
        self.assertEqual(event1.event_id, received[0].event.event_id)
        self.assertEqual(event1.metadata, received[0].event.metadata)

    def test_insert_tracking(self) -> None:
        recorder = UmaDbDcbRecorder(self.umadb)
        max_tracking_id = recorder.max_tracking_id("some-context")
        self.assertIsNone(max_tracking_id)
        recorder.insert_tracking(
            Tracking(context_name="some-context", notification_id=2)
        )
        max_tracking_id = recorder.max_tracking_id("some-context")
        self.assertEqual(2, max_tracking_id)
