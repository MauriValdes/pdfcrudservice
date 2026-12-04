"""Internal administrative endpoints; never intended for public gateways."""

import hashlib
import hmac
import json
import logging
import re
from dataclasses import dataclass

from fastapi import APIRouter, Depends, Header, HTTPException, status
from pydantic import BaseModel
from bson import ObjectId

from src.config.config import settings
from src.core.exceptions import DatabaseUnavailableError
from src.core.request_correlation import correlation_id_hash, get_correlation_id
from src.database.mongodb import db_connection
from src.repository.cycle_history import ProcessingCycleHistoryTooLargeError
from src.repository.processing_repository import (
    ManualRetryAcknowledgement,
    ManualRetryResolution,
    ProcessingRepository,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/admin", tags=["internal-admin"])
_TOKEN_PATTERN = re.compile(r"[A-Za-z0-9._~-]{32,256}\Z", re.ASCII)
_PRINCIPAL_PATTERN = re.compile(r"[A-Za-z0-9._:-]{1,128}\Z", re.ASCII)
_RETRY_PERMISSION = "documents:retry"


@dataclass(frozen=True)
class AdminPrincipal:
    principal_id: str
    permissions: frozenset[str]


class RetryAccepted(BaseModel):
    document_id: str
    status: str
    processing_cycle_id: str


def _configured_credentials() -> tuple[tuple[str, AdminPrincipal], ...] | None:
    raw = settings.admin_retry_credentials_json
    if raw is None:
        return None
    raw = raw.get_secret_value()
    if not raw.strip():
        return None
    try:
        entries = json.loads(raw)
        if not isinstance(entries, list) or not entries:
            return None
        credentials = []
        seen_tokens = set()
        for entry in entries:
            if not isinstance(entry, dict) or set(entry) != {
                "token", "principal_id", "permissions"
            }:
                return None
            token = entry["token"]
            principal_id = entry["principal_id"]
            permissions = entry["permissions"]
            if (
                not isinstance(token, str)
                or _TOKEN_PATTERN.fullmatch(token) is None
                or token in seen_tokens
                or not isinstance(principal_id, str)
                or _PRINCIPAL_PATTERN.fullmatch(principal_id) is None
                or not isinstance(permissions, list)
                or any(not isinstance(permission, str) for permission in permissions)
            ):
                return None
            seen_tokens.add(token)
            credentials.append(
                (token, AdminPrincipal(principal_id, frozenset(permissions)))
            )
        return tuple(credentials)
    except (TypeError, ValueError):
        return None


def authenticate_admin(authorization: str | None = Header(default=None)) -> AdminPrincipal:
    scheme, separator, supplied_token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not separator:
        supplied_token = ""
    if not supplied_token:
        logger.warning(
            "Administrative authentication denied",
            extra={
                "event": "admin_auth_denied",
                "operation": "documents:retry",
                "correlation_id_hash": correlation_id_hash(),
                "outcome": "denied",
                "reason": "missing_credentials",
            },
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Credenciales administrativas inválidas",
            headers={"WWW-Authenticate": "Bearer"},
        )
    credentials = _configured_credentials()
    if credentials is None:
        logger.warning(
            "Administrative authentication unavailable",
            extra={
                "event": "admin_auth_denied",
                "operation": "documents:retry",
                "correlation_id_hash": correlation_id_hash(),
                "outcome": "denied",
                "reason": "credentials_not_configured",
            },
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Administración no configurada",
        )
    supplied_digest = hashlib.sha256(supplied_token.encode()).digest()
    matched_principal = None
    # Compare fixed-size digests and never short-circuit on a match.
    for configured_token, principal in credentials:
        configured_digest = hashlib.sha256(configured_token.encode()).digest()
        if hmac.compare_digest(configured_digest, supplied_digest):
            matched_principal = principal
    if matched_principal is None:
        logger.warning(
            "Administrative authentication denied",
            extra={
                "event": "admin_auth_denied",
                "operation": "documents:retry",
                "correlation_id_hash": correlation_id_hash(),
                "outcome": "denied",
                "reason": "invalid_credentials",
            },
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Credenciales administrativas inválidas",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return matched_principal


def require_retry_permission(
    principal: AdminPrincipal = Depends(authenticate_admin),
) -> AdminPrincipal:
    if _RETRY_PERMISSION not in principal.permissions:
        logger.warning(
            "Administrative authorization denied",
            extra={
                "event": "admin_auth_denied",
                "principal_id": principal.principal_id,
                "operation": "documents:retry",
                "correlation_id_hash": correlation_id_hash(),
                "outcome": "denied",
                "reason": "permission_denied",
            },
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Permiso administrativo insuficiente",
        )
    return principal


def _audit(principal: AdminPrincipal, document_id: str, outcome: str, reason: str) -> None:
    correlation = get_correlation_id()
    logger.info(
        "Administrative document retry",
        extra={
            "event": "admin_document_retry",
            "principal_id": principal.principal_id,
            "operation": "documents:retry",
            "document_id": document_id,
            "correlation_id_hash": correlation_id_hash(correlation),
            "outcome": outcome,
            "reason": reason,
        },
    )


@router.post(
    "/documents/{document_id}/retry",
    response_model=RetryAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
async def retry_document(
    document_id: str,
    principal: AdminPrincipal = Depends(require_retry_permission),
):
    if not ObjectId.is_valid(document_id):
        _audit(principal, "invalid", "rejected", "invalid_document_id")
        raise HTTPException(status_code=404, detail="Documento no encontrado")
    db = db_connection.db
    if db is None:
        _audit(principal, document_id, "unavailable", "mongo_unavailable")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Base de datos no disponible",
        )
    try:
        resolution = await ProcessingRepository(db).retry_failed_document(
            document_id, get_correlation_id() or ""
        )
    except ProcessingCycleHistoryTooLargeError:
        _audit(principal, document_id, "rejected", "history_limit_rejected")
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="No se puede preservar el historial del documento",
        ) from None
    except DatabaseUnavailableError:
        _audit(principal, document_id, "unavailable", "mongo_unavailable")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Base de datos no disponible",
        ) from None
    except Exception:
        _audit(principal, document_id, "error", "repository_error")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="No se pudo procesar el reintento",
        ) from None
    if isinstance(resolution, ManualRetryAcknowledgement):
        _audit(principal, document_id, "acknowledged", "retry_scheduled")
        return RetryAccepted(
            document_id=document_id,
            status="pending",
            processing_cycle_id=resolution.processing_cycle_id,
        )
    if resolution is ManualRetryResolution.GUARD_REJECTED:
        try:
            exists = await db[settings.mongo_collection].find_one(
                {"_id": ObjectId(document_id)}, {"_id": 1}
            )
        except DatabaseUnavailableError:
            _audit(principal, document_id, "unavailable", "mongo_unavailable")
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Base de datos no disponible",
            ) from None
        except Exception:
            _audit(principal, document_id, "unavailable", "mongo_unavailable")
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Base de datos no disponible",
            ) from None
        if exists is None:
            _audit(principal, document_id, "rejected", "not_found")
            raise HTTPException(status_code=404, detail="Documento no encontrado")
        _audit(principal, document_id, "rejected", "not_eligible_or_concurrent")
        raise HTTPException(status_code=409, detail="Documento no elegible o modificado")
    if resolution is ManualRetryResolution.OBSERVED_UNCONFIRMED:
        reason = "observed_without_ack"
    else:
        reason = "write_outcome_unknown"
    _audit(principal, document_id, "uncertain", reason)
    raise HTTPException(status_code=503, detail="No se pudo confirmar el resultado")
