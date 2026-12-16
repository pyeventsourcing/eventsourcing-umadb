from typing import override

from eventsourcing.persistence.common import TrackingInfo
from eventsourcing.popo import POPOTrackingRecorder
from eventsourcing.tests.projection import (
    DcbToDcbReadModelTestCase,
    DcbToReadModelTestCase,
    StudentAnalyticsReadModel,
    StudentAnalyticsReadModelPolicy,
)
from umadb.testing import umadb_server_url


class StudentAnalyticsReadModelWithPOPO(
    POPOTrackingRecorder, StudentAnalyticsReadModel
):
    def __init__(self) -> None:
        super().__init__()
        self._created_event_counter = 0
        self._subsequent_event_counter = 0

    @override
    def get_student_registered_counter(self) -> int:
        return self._created_event_counter

    @override
    def get_student_name_changed_counter(self) -> int:
        return self._subsequent_event_counter

    @override
    def incr_student_registered_counter(self, tracking: TrackingInfo) -> None:
        with self._database_lock:
            self._assert_tracking_uniqueness(tracking)
            self._insert_tracking_info(tracking)
            self._created_event_counter += 1

    @override
    def incr_student_name_changed_counter(self, tracking: TrackingInfo) -> None:
        with self._database_lock:
            self._assert_tracking_uniqueness(tracking)
            self._insert_tracking_info(tracking)
            self._subsequent_event_counter += 1


class TestDcbToReadModelWithUmaDB(DcbToReadModelTestCase):
    read_model_class: type[StudentAnalyticsReadModel] = (
        StudentAnalyticsReadModelWithPOPO
    )

    @override
    def setUp(self) -> None:
        self.url = self.enterContext(umadb_server_url())
        super().setUp()

    @override
    def build_env(self) -> dict[str, str]:
        return {
            "PERSISTENCE_MODULE": "eventsourcing_umadb",
            "UMADB_URL": self.url,
            f"{StudentAnalyticsReadModelPolicy.default_context_name.upper()}_PERSISTENCE_MODULE": (
                "eventsourcing.popo"
            ),
        }


class TestDcbToDcbReadModelWithUmaDB(DcbToDcbReadModelTestCase):
    @override
    def setUp(self) -> None:
        self.upstream_url = self.enterContext(umadb_server_url())
        self.downstream_url = self.enterContext(umadb_server_url())
        super().setUp()

    @override
    def build_env(self) -> dict[str, str]:
        return {
            "PERSISTENCE_MODULE": "eventsourcing_umadb",
            "UPSTREAM_UMADB_URL": self.upstream_url,
            "COUNTERS_UMADB_URL": self.downstream_url,
        }


del DcbToReadModelTestCase
