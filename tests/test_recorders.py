from typing import override
from unittest import TestCase

from eventsourcing.tests.dcb import DcbRecorderTestCase
from umadb.testing import umadb_client

from eventsourcing_umadb.recorders import UmaDBRecorder


class WithUmaDb(TestCase):
    @override
    def setUp(self) -> None:
        self.umadb = self.enterContext(umadb_client())
        self.recorder = UmaDBRecorder(self.umadb)


class TestUmaDbDcbRecorder(DcbRecorderTestCase[UmaDBRecorder], WithUmaDb):
    pass


del DcbRecorderTestCase
