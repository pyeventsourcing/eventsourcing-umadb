import datetime
import os
import unittest
from typing import override
from unittest import skipIf
from uuid import uuid4

from umadb import (
    AppendCondition,
    Event,
    Query,
    QueryItem,
)
from umadb.testing import umadb_client


class TestUmaDbClient(unittest.TestCase):
    def _generate_tagged_event(self, tag: str) -> Event:
        return Event(
            uuid=uuid4(),
            event_type="OrderCreated",
            data=b"12345",
            tags=[tag],
        )

    def _generate_tag(self) -> str:
        return "foo" + str(uuid4()) + ":" + "bar"

    @override
    def setUp(self) -> None:
        self.client = self.enterContext(umadb_client())

    @skipIf("TEST_BENCHMARK_NUM_ITERS" not in os.environ, "Running locally")
    def test_benchmark_dcb_append(self) -> None:
        print()
        num_iters = int(os.environ.get("TEST_BENCHMARK_NUM_ITERS", "3"))
        for i in range(num_iters):
            start = datetime.datetime.now()
            num_per_iter = 1000
            for j in range(num_per_iter):
                tag1 = self._generate_tag()
                self.client.append(
                    events=[self._generate_tagged_event(tag1)],
                    condition=AppendCondition(
                        fail_if_events_match=Query(
                            items=[
                                QueryItem(
                                    tags=[tag1],
                                    types=["OrderCreated"],
                                )
                            ]
                        ),
                        after=0,
                    ),
                )
            duration = datetime.datetime.now() - start
            rate = num_per_iter / duration.total_seconds()
            print(f"After {(i + 1) * num_per_iter}: events, rate: {rate:.0f} events/s")
