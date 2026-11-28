from typing import override
from unittest import TestCase

from eventsourcing.dcb.persistence import DcbInfrastructureFactory
from eventsourcing.utils import Environment
from umadb import TransportError
from umadb.testing import umadb_server_url

from eventsourcing_umadb.recorders import UmaDbDcbRecorder


class TestDcbFactory(TestCase):
    @override
    def setUp(self) -> None:
        self.url = self.enterContext(umadb_server_url())
        self.good_env = Environment(
            env={
                "PERSISTENCE_MODULE": "eventsourcing_umadb",
                "UMADB_URL": self.url,
            }
        )
        self.bad_env_missing_uri = Environment(
            env={
                "PERSISTENCE_MODULE": "eventsourcing_umadb",
            }
        )
        self.bad_env_wrong_uri = Environment(
            env={
                "PERSISTENCE_MODULE": "eventsourcing_umadb",
                "UMADB_URL": self.url + "000",
            }
        )

    def test_construct_factory(self) -> None:
        factory = DcbInfrastructureFactory.construct(self.good_env)
        recorder = factory.dcb_recorder()
        self.assertIsInstance(recorder, UmaDbDcbRecorder)

        with self.assertRaises(EnvironmentError) as cm1:
            factory = DcbInfrastructureFactory.construct(self.bad_env_missing_uri)
        self.assertIn("'UMADB_URL' not found in environment", str(cm1.exception))

        with self.assertRaises(TransportError) as cm2:
            DcbInfrastructureFactory.construct(self.bad_env_wrong_uri)
        self.assertIn(
            "transport error: tcp connect error: Connection refused", str(cm2.exception)
        )
