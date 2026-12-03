import contextlib
from typing import override

from eventsourcing.persistence.dcb import DcbInfrastructureFactory, DcbRecorder
from eventsourcing.utils import Environment
from umadb import Client

from eventsourcing_umadb.recorders import UmaDbDcbRecorder


class DcbFactory(DcbInfrastructureFactory):
    UMADB_URL = "UMADB_URL"

    def __init__(self, env: Environment):
        super().__init__(env)
        uri = self.env.get(self.UMADB_URL)
        if uri is None:
            raise OSError(
                f"'{self.UMADB_URL}' not found "
                "in environment with keys: "
                f"'{', '.join(self.env.create_keys(self.UMADB_URL))}'"
            )
        self.umadb = Client(url=uri)

    @override
    def close(self) -> None:
        with contextlib.suppress(AttributeError):
            self.umadb.close()

    def dcb_recorder(self) -> DcbRecorder:
        return UmaDbDcbRecorder(self.umadb)
