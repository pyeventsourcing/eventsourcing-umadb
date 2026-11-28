from typing import override
from unittest import TestCase

from eventsourcing.dcb.tests import DcbRecorderTestCase
from umadb.testing import umadb_client

from eventsourcing_umadb.recorders import UmaDbDcbRecorder


class WithUmaDb(TestCase):
    @override
    def setUp(self) -> None:
        self.umadb = self.enterContext(umadb_client())
        self.recorder = UmaDbDcbRecorder(self.umadb)


class TestUmaDbDcbRecorder(DcbRecorderTestCase[UmaDbDcbRecorder], WithUmaDb):
    pass


del DcbRecorderTestCase
