import threading
import time
from typing import Any, override
from unittest import TestCase

from eventsourcing.decorator import event
from eventsourcing.domain import Tagged
from eventsourcing.errors import CancelledByUserError
from eventsourcing.persistence.common import TrackingInfo
from eventsourcing.popo import POPOTrackingRecorder
from eventsourcing.projection import TrackingRecorderPolicy
from eventsourcing.pydantic import DcbApplication, Decision, EnduringObject
from eventsourcing.utils import get_topic
from umadb.testing import umadb_server_url


class TrainingSchool(DcbApplication):
    default_context_name = "dog_school"

    def register(self, name: str) -> str:
        dog = Dog(name=name)
        self.repository.save(dog)
        return dog.id

    def add_trick(self, dog_id: str, trick: str) -> None:
        dog = self.repository.get(dog_id, Dog)
        dog.add_trick(trick)
        self.repository.save(dog)

    def get_dog(self, dog_id: str) -> dict[str, Any]:
        dog = self.repository.get(dog_id, Dog)
        return {"name": dog.name, "tricks": tuple(dog.tricks)}


class Dog(EnduringObject):
    class Registered(Decision):
        dog_id: str
        name: str

    class TrickAdded(Decision):
        dog_id: str
        trick: str

    @event(Registered)
    def __init__(self, *, name: str) -> None:
        self.name = name
        self.tricks: list[str] = []

    @event(TrickAdded)
    def add_trick(self, trick: str) -> None:
        self.tricks.append(trick)


class TestDcbApplication(TestCase):
    @override
    def setUp(self) -> None:
        self.url = self.enterContext(umadb_server_url())
        self.dog_school_env: dict[str, str] = {
            "DOG_SCHOOL_PERSISTENCE_MODULE": "eventsourcing_umadb",
            "DOG_SCHOOL_UMADB_URL": self.url,
        }

    def test_app(self) -> None:
        app = TrainingSchool(env=self.dog_school_env)
        # Register dog.
        dog_id = app.register("Fido")

        # Add tricks.
        app.add_trick(dog_id, "roll over")
        app.add_trick(dog_id, "play dead")

        # Get details.
        dog = app.get_dog(dog_id)
        assert dog["name"] == "Fido"
        assert dog["tricks"] == ("roll over", "play dead")

        # Iterate before entering context manager.
        subscription1 = app.application_subscription(topics=[get_topic(Dog.TrickAdded)])
        envelope, _ = next(subscription1)
        self.assertIsInstance(envelope, Tagged)
        subscription1.stop()

        # Stop before entering context manager, then iterate.
        subscription2 = app.application_subscription(topics=[get_topic(Dog.TrickAdded)])
        subscription2.stop()
        with self.assertRaises(CancelledByUserError):
            next(subscription2)

        # Close app but don't close subscription.
        with app:
            subscription3 = app.application_subscription(
                topics=[get_topic(Dog.TrickAdded)]
            )
        # TODO: Write a test case in the eventsourcing library which
        #   which checks subscriptions raise like this in all apps.
        # TODO: Will need to do something with POPO and Postgres too.
        with self.assertRaises(CancelledByUserError):
            next(subscription3)

        # Break from inside iterator.
        subscription4 = app.application_subscription(topics=[get_topic(Dog.TrickAdded)])
        for _ in subscription4:
            break
        subscription4.stop()

        # Break from iterator after entering context manager (exit does not raise).
        subscription4 = app.application_subscription(topics=[get_topic(Dog.TrickAdded)])
        with subscription4:
            for _ in subscription4:
                break
        subscription4.stop()

    def test_event_processor_works_with_umadb_dcb_subscriptions(self) -> None:
        projection_is_running = threading.Event()

        class MyView(POPOTrackingRecorder):
            pass

        class MyPolicy(TrackingRecorderPolicy[Tagged[Decision], MyView]):
            name = "projection"
            topics = (get_topic(Dog.TrickAdded),)

            def process_event(
                self, envelope: Tagged[Decision], tracking: TrackingInfo
            ) -> None:
                projection_is_running.set()
                # Just return to other threads so this test isn't delayed.
                time.sleep(0.01)

        processor = MyPolicy.construct(
            read_model_class=MyView,
            env=self.dog_school_env,
        ).process(TrainingSchool(env=self.dog_school_env))

        # This shouldn't hang (on exiting from the runner context manager).

        with processor:
            dog_id = processor.upstream.register("Fido")
            processor.upstream.add_trick(dog_id, "roll over")
            self.assertTrue(projection_is_running.wait(timeout=1))

        # This shouldn't hang either (the runner should have been interrupted).
        with self.assertRaises(CancelledByUserError):
            processor.run_forever()
