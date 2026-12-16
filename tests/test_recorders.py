from typing import override
from unittest import TestCase

from eventsourcing.tests.dcb import TestDcbRecorder
from umadb.testing import umadb_client

from eventsourcing_umadb.recorders import UmaDBRecorder


class WithUmaDb(TestCase):
    @override
    def setUp(self) -> None:
        self.umadb = self.enterContext(umadb_client())
        super().setUp()


class TestUmaDbDcbRecorder(TestDcbRecorder, WithUmaDb):
    @override
    def construct_recorder(self) -> UmaDBRecorder:
        return UmaDBRecorder(self.umadb)


del TestDcbRecorder
