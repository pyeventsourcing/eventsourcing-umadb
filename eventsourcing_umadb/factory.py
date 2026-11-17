import contextlib
from typing import override

from eventsourcing.dcb.api import DcbRecorder
from eventsourcing.dcb.persistence import DcbInfrastructureFactory
from eventsourcing.persistence import BaseInfrastructureFactory
from eventsourcing.utils import Environment
from umadb import Client

from eventsourcing_umadb.recorders import UmaDbDcbRecorder


class BaseUmaDbFactory(BaseInfrastructureFactory):
    UMADB_URI = "UMADB_URI"

    def __init__(self, env: Environment):
        super().__init__(env)
        uri = self.env.get(self.UMADB_URI)
        if uri is None:
            raise OSError(
                f"'{self.UMADB_URI}' not found "
                "in environment with keys: "
                f"'{', '.join(self.env.create_keys(self.UMADB_URI))}'"
            )
        self.umadb = Client(url=uri)

    @override
    def close(self) -> None:
        with contextlib.suppress(AttributeError):
            self.umadb.close()


class DcbFactory(BaseUmaDbFactory, DcbInfrastructureFactory):
    def dcb_recorder(self) -> DcbRecorder:
        return UmaDbDcbRecorder(self.umadb)
