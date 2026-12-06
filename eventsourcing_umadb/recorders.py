from __future__ import annotations

from collections.abc import Sequence
from typing import override
from uuid import uuid4

import umadb
from eventsourcing.domain import NIL_UUID
from eventsourcing.errors import IntegrityError
from eventsourcing.persistence.common import TrackingInfo
from eventsourcing.persistence.dcb import (
    AbstractDcbReadResponse,
    AbstractDcbRecorder,
    AbstractDcbSubscription,
    DcbAppendCondition,
    DcbEvent,
    DcbQuery,
    DcbSequencedEvent,
)


class UmaDBRecorder(AbstractDcbRecorder):
    """
    :class:`~eventsourcing.dcb.api.DcbRecorder` backed by a :class:`umadb.Client`
    gRPC connection.
    """

    def __init__(self, umadb: umadb.Client):
        self.umadb = umadb

    def append(
        self,
        events: Sequence[DcbEvent],
        condition: DcbAppendCondition | None = None,
        tracking: TrackingInfo | None = None,
    ) -> int:
        try:
            return self.umadb.append(
                events=[
                    umadb.Event(
                        event_type=e.type,
                        data=e.data,
                        tags=e.tags,
                        uuid=e.event_id if e.event_id else uuid4(),
                        metadata=e.metadata,
                    )
                    for e in events
                ],
                condition=(
                    umadb.AppendCondition(
                        fail_if_events_match=umadb.Query(
                            items=[
                                umadb.QueryItem(
                                    types=qi.types,
                                    tags=qi.tags,
                                )
                                for qi in condition.fail_if_events_match.items
                            ],
                        ),
                        after=condition.after,
                    )
                    if condition
                    else None
                ),
                tracking_info=(
                    None
                    if tracking is None
                    else umadb.TrackingInfo(
                        source=tracking.context_name, position=tracking.notification_id
                    )
                ),
            )
        except umadb.IntegrityError as exc:
            raise IntegrityError(exc)

    def head(self) -> int | None:
        return self.umadb.head()

    def read(
        self,
        query: DcbQuery | None = None,
        *,
        backwards: bool = False,
        after: int | None = None,
        limit: int | None = None,
    ) -> UmaDBReadResponse:
        r = self.umadb.read(
            (
                umadb.Query(
                    items=[
                        umadb.QueryItem(
                            types=qi.types,
                            tags=qi.tags,
                        )
                        for qi in query.items
                    ],
                )
                if query
                else None
            ),
            backwards=backwards,
            after=after,
            limit=limit,
        )
        return UmaDBReadResponse(r)

    def subscribe(
        self,
        query: DcbQuery | None = None,
        *,
        after: int | None = None,
    ) -> UmaDBSubscription:
        return UmaDBSubscription(
            recorder=self,
            query=query,
            after=after,
        )

    def insert_tracking(self, tracking: TrackingInfo) -> None:
        self.umadb.append(
            events=[],
            tracking_info=umadb.TrackingInfo(
                source=tracking.context_name, position=tracking.notification_id
            ),
        )

    def max_tracking_id(self, context_name: str) -> int | None:
        return self.umadb.get_tracking_info(source=context_name)


class UmaDBReadResponse(AbstractDcbReadResponse):
    def __init__(self, read_response: umadb.ReadResponse) -> None:
        self.read_response = read_response

    @property
    def head(self) -> int | None:
        return self.read_response.head()

    def __next__(self) -> DcbSequencedEvent:
        sequenced = next(self.read_response)
        return DcbSequencedEvent(
            position=sequenced.position,
            event=DcbEvent(
                type=sequenced.event.event_type,
                data=sequenced.event.data,
                tags=sequenced.event.tags,
                event_id=sequenced.event.uuid or NIL_UUID,
                metadata=sequenced.event.metadata,
            ),
        )


class UmaDBSubscription(AbstractDcbSubscription[UmaDBRecorder]):
    def __init__(
        self,
        recorder: UmaDBRecorder,
        query: DcbQuery | None = None,
        after: int | None = None,
    ) -> None:
        super().__init__(
            recorder=recorder,
            query=query,
            after=after,
        )
        self._subscription = self._recorder.umadb.subscribe(
            query=(
                umadb.Query(
                    items=[
                        umadb.QueryItem(
                            types=qi.types,
                            tags=qi.tags,
                        )
                        for qi in query.items
                    ],
                )
                if query
                else None
            ),
            after=after,
        )

    def __next__(self) -> DcbSequencedEvent:
        try:
            sequenced = next(self._subscription)
        except umadb.CancelledByUserError:
            if self._has_been_stopped:
                raise StopIteration
            raise
        else:
            return DcbSequencedEvent(
                position=sequenced.position,
                event=DcbEvent(
                    type=sequenced.event.event_type,
                    data=sequenced.event.data,
                    tags=sequenced.event.tags,
                    event_id=sequenced.event.uuid or NIL_UUID,
                    metadata=sequenced.event.metadata,
                ),
            )

    @override
    def stop(self) -> None:
        super().stop()
        self._subscription.cancel()
