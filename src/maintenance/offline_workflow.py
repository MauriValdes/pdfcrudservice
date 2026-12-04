"""Individually approved offline inventory/reconciliation workflow."""

from __future__ import annotations

import inspect
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

from src.maintenance.offline_maintenance import Phase, ProtocolError
from src.maintenance.offline_reconciliation import (
    ActionResult,
    AnomalyClass,
    InventoryItem,
    InventoryReport,
    OfflineAction,
)


_ACTION_FOR_CLASSIFICATION = {
    AnomalyClass.COMPLETE_RECOVERABLE: OfflineAction.ASSOCIATE_COMPLETE,
    AnomalyClass.IDENTIFIABLE_PARTIAL: OfflineAction.DELETE_PARTIAL,
    AnomalyClass.COMPLETED_CLEANUP_PENDING: OfflineAction.CLEAN_COMPLETED_ORIGINAL,
}


@dataclass(frozen=True)
class OfflineWorkflowResult:
    inventory: dict[str, Any]
    actions: tuple[dict[str, str], ...]
    decisions: tuple[dict[str, str], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "inventory": self.inventory,
            "actions": list(self.actions),
            "decisions": list(self.decisions),
        }


def build_offline_reconciliation_executor(
    *,
    present: Callable[[dict[str, Any]], Awaitable[None]],
    approve: Callable[[str, dict[str, str], str], Awaitable[bool]],
    max_inventory_items: int,
    association_lease_seconds: int,
) -> Callable[[Any], Awaitable[OfflineWorkflowResult]]:
    """Build the executor to inject into ``build_offline_runtime``.

    The presenter receives the complete redacted report. The approval callback
    is invoked once for each actionable candidate and must return a strict
    boolean; each invocation authorizes at most its one candidate/action.
    """
    if not callable(present) or not callable(approve):
        raise TypeError("present and approve callbacks must be callable")
    if (
        isinstance(max_inventory_items, bool)
        or not isinstance(max_inventory_items, int)
        or max_inventory_items <= 0
    ):
        raise ValueError("max_inventory_items must be a positive integer")
    if (
        isinstance(association_lease_seconds, bool)
        or not isinstance(association_lease_seconds, int)
        or association_lease_seconds <= 0
    ):
        raise ValueError("association_lease_seconds must be a positive integer")

    async def execute(context):
        window = context.window
        try:
            await window.assert_active()
            report = await context.scanner.scan_all(
                max_items=max_inventory_items
            )
            if not isinstance(report, InventoryReport):
                raise ProtocolError("offline scanner returned an invalid report")
            await _append(
                context,
                "offline_inventory_completed",
                report_id=report.report_id,
                scanned_documents=report.scanned_documents,
                scanned_files=report.scanned_files,
                scanned_chunks=report.scanned_chunks,
                candidate_count=len(report.items),
            )
            public_report = report.to_dict()
            public_items = []
            for candidate in report.items:
                permitted = _ACTION_FOR_CLASSIFICATION.get(candidate.classification)
                public_items.append(
                    {
                        **candidate.to_dict(),
                        "permitted_action": permitted.value if permitted else None,
                    }
                )
            public_report["items"] = public_items
            await _invoke(present, public_report, label="present")

            actions: list[dict[str, str]] = []
            decisions: list[dict[str, str]] = []
            for candidate in report.items:
                action = _ACTION_FOR_CLASSIFICATION.get(candidate.classification)
                if action is None:
                    await _append(
                        context,
                        "candidate_preserved",
                        report_id=report.report_id,
                        candidate_id=candidate.candidate_id,
                        candidate_hash=candidate.identity_hash,
                        classification=candidate.classification.value,
                        reason="no offline action is defined for this classification",
                    )
                    decisions.append(
                        {
                            "candidate_id": candidate.candidate_id,
                            "outcome": "preserved",
                            "reason": "no action is defined",
                        }
                    )
                    continue

                await window.assert_active()
                await _append(
                    context,
                    "candidate_approval_requested",
                    report_id=report.report_id,
                    candidate_id=candidate.candidate_id,
                    candidate_hash=candidate.identity_hash,
                    action=action.value,
                )
                approval = await _invoke(
                    approve,
                    report.report_id,
                    candidate.to_dict(),
                    action.value,
                    label="approve",
                )
                if type(approval) is not bool:
                    raise ValueError("approval callback must return a strict boolean")
                await window.assert_active()
                if not approval:
                    await _append(
                        context,
                        "candidate_approval_declined",
                        report_id=report.report_id,
                        candidate_id=candidate.candidate_id,
                        candidate_hash=candidate.identity_hash,
                        action=action.value,
                    )
                    decisions.append(
                        {
                            "candidate_id": candidate.candidate_id,
                            "outcome": "declined",
                            "action": action.value,
                        }
                    )
                    continue

                await _append(
                    context,
                    "candidate_approval_granted",
                    report_id=report.report_id,
                    candidate_id=candidate.candidate_id,
                    candidate_hash=candidate.identity_hash,
                    action=action.value,
                )
                await window.assert_active()
                lease_until = None
                if action is OfflineAction.ASSOCIATE_COMPLETE:
                    lease_until = datetime.now(timezone.utc) + timedelta(
                        seconds=association_lease_seconds
                    )
                result = await context.reconciler.execute(
                    candidate,
                    action,
                    lease_until=lease_until,
                )
                if (
                    not isinstance(result, ActionResult)
                    or result.candidate_id != candidate.candidate_id
                    or result.action is not action
                ):
                    raise ProtocolError(
                        "offline reconciler returned an unbound action result"
                    )
                action_result = {
                    "candidate_id": result.candidate_id,
                    "action": result.action.value,
                    "outcome": result.outcome,
                    "reason": result.reason,
                }
                actions.append(action_result)
                if "ambiguous" in result.outcome.lower():
                    await window.revoke(
                        "workflow observed an ambiguous reconciliation result"
                    )
                    raise ProtocolError(
                        "offline reconciliation returned an ambiguous result"
                    )
                await window.assert_active()

            return OfflineWorkflowResult(
                inventory=public_report,
                actions=tuple(actions),
                decisions=tuple(decisions),
            )
        except BaseException as error:
            await _revoke_without_masking(
                window, f"offline workflow failed: {type(error).__name__}", error
            )
            raise

    return execute


async def _invoke(callback, *args, label: str):
    result = callback(*args)
    if not inspect.isawaitable(result):
        raise TypeError(f"offline {label} callback must return an awaitable")
    return await result


async def _append(context, event: str, **fields) -> None:
    try:
        context.window.journal.append(
            context.window.run_id,
            Phase.RECONCILE,
            event,
            **fields,
        )
    except BaseException as error:
        await _revoke_without_masking(
            context.window, "offline workflow journal failure", error
        )
        raise


async def _revoke_without_masking(window, reason: str, original_error) -> None:
    revoke = getattr(window, "revoke", None)
    if not callable(revoke):
        return
    try:
        await revoke(reason)
    except BaseException as revoke_error:
        raise revoke_error from original_error
