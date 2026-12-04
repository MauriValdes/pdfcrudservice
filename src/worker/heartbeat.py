"""Lease heartbeat supervision for a claimed document operation."""

import asyncio
import logging
import math
from dataclasses import dataclass
from numbers import Real
from typing import Awaitable, Callable, TypeVar

from bson import ObjectId
from pymongo import timeout as pymongo_timeout
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    PyMongoError,
    ServerSelectionTimeoutError,
)

from src.core.exceptions import DatabaseUnavailableError
from src.core.request_correlation import correlation_id_hash
from src.models.document import DocumentModel
from src.repository.processing_repository import ProcessingRepository
from src.worker.exceptions import ProcessingLeaseLostError

T = TypeVar("T")
logger = logging.getLogger(__name__)

_DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 15.0
_PROCESSING_LEASE_SECONDS = 60.0
_RENEWAL_CSOT_SECONDS = 5.0

_DEFERRED_RENEWAL_ERRORS = (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    ServerSelectionTimeoutError,
    DatabaseUnavailableError,
)


@dataclass(frozen=True)
class _TransitionSnapshot:
    transition_started: bool
    transition_in_progress: bool
    ownership_rejected: bool
    renewal_error: BaseException | None

    @property
    def ownership_uncertain(self) -> bool:
        return self.ownership_rejected or self.renewal_error is not None


class _TransitionCoordinator:
    """Coordinate one acquisition's heartbeat and transition phase."""

    def __init__(self) -> None:
        self._transition_started = False
        self._transition_in_progress = False
        self._ownership_rejected = False
        self._renewal_error: BaseException | None = None
        self._renewal_in_flight = False
        self._renewal_finished = asyncio.Event()
        self._renewal_finished.set()
        self._transition_finished = asyncio.Event()
        self._transition_finished.set()

    @property
    def transition_in_progress(self) -> bool:
        return self._transition_in_progress

    def snapshot(self) -> _TransitionSnapshot:
        return _TransitionSnapshot(
            transition_started=self._transition_started,
            transition_in_progress=self._transition_in_progress,
            ownership_rejected=self._ownership_rejected,
            renewal_error=self._renewal_error,
        )

    def try_begin_renewal(self) -> bool:
        if (
            self._transition_started
            or self._ownership_rejected
            or self._renewal_error is not None
            or self._renewal_in_flight
        ):
            return False
        self._renewal_in_flight = True
        self._renewal_finished.clear()
        return True

    def finish_renewal(self, outcome: bool | BaseException) -> None:
        self._renewal_in_flight = False
        if outcome is False:
            self._ownership_rejected = True
        elif isinstance(outcome, BaseException):
            self._renewal_error = outcome
        self._renewal_finished.set()

    def begin_transition(self) -> bool:
        if self.snapshot().ownership_uncertain:
            return False
        if self._transition_in_progress:
            raise RuntimeError("A transition is already in progress")
        self._transition_started = True
        self._transition_in_progress = True
        self._transition_finished.clear()
        return True

    async def finish_transition(self) -> _TransitionSnapshot:
        try:
            if self._renewal_in_flight:
                await self._renewal_finished.wait()
        finally:
            self._transition_in_progress = False
            self._transition_finished.set()
        return self.snapshot()

    async def wait_for_transition(self) -> _TransitionSnapshot:
        if self._transition_in_progress:
            await self._transition_finished.wait()
        return self.snapshot()


def _is_deferred_renewal_error(error: BaseException) -> bool:
    if isinstance(error, _DEFERRED_RENEWAL_ERRORS):
        return True
    return isinstance(error, PyMongoError) and error.timeout is True


def _log_deferred_renewal_error(error: BaseException) -> None:
    import logging

    logging.getLogger(__name__).warning(
        "Heartbeat renewal connectivity error deferred during transition",
        extra={
            "heartbeat_error_deferred": True,
            "exception_type": type(error).__name__,
        },
    )


async def run_with_heartbeat(
    document: DocumentModel,
    *,
    processing_repository: ProcessingRepository,
    operation: Callable[[], Awaitable[T]],
    heartbeat_interval_seconds: float = _DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
) -> T:
    """Run one operation while renewing its claimed document lease.

    Cancelling the local operation does not prove that remote effects or writes
    were not applied. Operations must cooperate with cancellation; this
    supervisor cannot guarantee a bounded shutdown for one that suppresses it.
    """
    document_id = getattr(document, "id", None)
    worker_id = getattr(document, "worker_id", None)
    fencing_token = getattr(document, "fencing_token", None)
    processing_cycle_id = getattr(document, "processing_cycle_id", None)

    def log_lease_event(event: str, *, error: BaseException | None = None) -> None:
        fields = {
            "event": event,
            "correlation_id_hash": correlation_id_hash(),
            "document_id": document_id,
            "processing_cycle_id": processing_cycle_id,
            "worker_id": worker_id,
        }
        if error is not None:
            fields["error_code"] = type(error).__name__
        logger.info("Processing lease event", extra=fields)

    if not isinstance(document_id, str):
        raise TypeError("document.id must be a string")
    if not ObjectId.is_valid(document_id):
        raise ValueError("document.id must be a valid ObjectId")
    if not isinstance(worker_id, str):
        raise TypeError("document.worker_id must be a string")
    if not worker_id:
        raise ValueError("document.worker_id must not be empty")
    if not isinstance(fencing_token, str):
        raise TypeError("document.fencing_token must be a string")
    if not fencing_token:
        raise ValueError("document.fencing_token must not be empty")

    if isinstance(heartbeat_interval_seconds, bool) or not isinstance(
        heartbeat_interval_seconds, Real
    ):
        raise TypeError("heartbeat interval must be a real number")
    try:
        interval = float(heartbeat_interval_seconds)
    except OverflowError as error:
        raise ValueError("heartbeat interval must be finite") from error
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("heartbeat interval must be finite and positive")
    if interval >= _PROCESSING_LEASE_SECONDS:
        raise ValueError("heartbeat interval must be shorter than the lease")

    # The processor attaches its private coordinator to the operation so this
    # supervisor and its resolve_transition closure share the exact instance.
    coordinator = getattr(operation, "_transition_coordinator", None)
    if coordinator is None:
        coordinator = _TransitionCoordinator()

    async def renew_lease() -> bool:
        if not coordinator.try_begin_renewal():
            return False
        try:
            with pymongo_timeout(_RENEWAL_CSOT_SECONDS):
                result = await processing_repository.renew_processing_lease(
                    document_id,
                    worker_id,
                    fencing_token,
                )
        except BaseException as error:
            coordinator.finish_renewal(error)
            log_lease_event("worker.lease.renewal_failed", error=error)
            raise
        coordinator.finish_renewal(result)
        if result:
            log_lease_event("worker.lease.renewed")
        else:
            log_lease_event("worker.lease.lost")
        return result

    is_current_owner = await renew_lease()
    if not is_current_owner:
        raise ProcessingLeaseLostError(
            f"Processing lease lost for document {document_id}"
        )

    operation_task: asyncio.Task[T] | None = None

    async def heartbeat() -> None:
        while True:
            await asyncio.sleep(interval)
            if not coordinator.try_begin_renewal():
                snapshot = coordinator.snapshot()
                if snapshot.ownership_rejected:
                    raise ProcessingLeaseLostError(
                        f"Processing lease lost for document {document_id}"
                    )
                if snapshot.renewal_error is not None:
                    raise snapshot.renewal_error
                if snapshot.transition_started:
                    assert operation_task is not None
                    await coordinator.wait_for_transition()
                    await operation_task
                    return
                continue

            try:
                with pymongo_timeout(_RENEWAL_CSOT_SECONDS):
                    is_current_owner = (
                        await processing_repository.renew_processing_lease(
                            document_id,
                            worker_id,
                            fencing_token,
                        )
                    )
            except asyncio.CancelledError as error:
                coordinator.finish_renewal(error)
                raise
            except Exception as error:
                coordinator.finish_renewal(error)
                log_lease_event("worker.lease.renewal_failed", error=error)
                if (
                    coordinator.transition_in_progress
                    and _is_deferred_renewal_error(error)
                ):
                    _log_deferred_renewal_error(error)
                    assert operation_task is not None
                    await coordinator.wait_for_transition()
                    await operation_task
                    return
                raise
            except BaseException as error:
                coordinator.finish_renewal(error)
                raise

            coordinator.finish_renewal(is_current_owner)
            if is_current_owner:
                log_lease_event("worker.lease.renewed")
            else:
                log_lease_event("worker.lease.lost")
            if not is_current_owner:
                if coordinator.transition_in_progress:
                    assert operation_task is not None
                    await coordinator.wait_for_transition()
                    await operation_task
                    return
                raise ProcessingLeaseLostError(
                    f"Processing lease lost for document {document_id}"
                )

    async def invoke_operation() -> T:
        return await operation()

    operation_task = asyncio.create_task(invoke_operation())
    heartbeat_task = asyncio.create_task(heartbeat())
    tasks = (operation_task, heartbeat_task)
    completion_order: list[asyncio.Task] = []

    def record_first_completion(task: asyncio.Task) -> None:
        if not completion_order:
            completion_order.append(task)

    # asyncio.wait(FIRST_COMPLETED) may resume after both tasks have finished.
    # Record completion callbacks before asyncio.wait registers its own, so
    # callback scheduling preserves which task actually completed first.
    for task in tasks:
        task.add_done_callback(record_first_completion)

    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

        # Prefer the operation only if it was the first task to complete.
        if completion_order[0] is operation_task:
            return await operation_task

        # A normally-returning heartbeat is unexpected: it must supervise
        # until cancelled. Awaiting it also propagates its original exception.
        await heartbeat_task
        raise RuntimeError("Heartbeat stopped while the operation was active")
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()

        # return_exceptions retrieves failures from both completed and
        # cancelled tasks without replacing the active result/error.
        await asyncio.gather(*tasks, return_exceptions=True)
