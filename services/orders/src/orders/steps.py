"""Executes saga commands over HTTP and maps the response to a saga input.

Mapping (ruling T11): 2xx -> StepSucceeded (ids from the body); 400/404/409/422 and other
plain 4xx -> StepFailed(retryable=False); 5xx, 408, 429, timeouts, connection errors and
401/403 (after the client's single token refresh) -> StepFailed(retryable=True). An
idempotency "in progress" 409 (it carries Retry-After) is retryable. A 2xx body without the
id the saga needs is treated as a retryable failure (never send "None" downstream).
"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

import httpx
import structlog

from orders.domain.saga import (
    Command,
    FailureReason,
    SagaState,
    Step,
    StepFailed,
    StepSucceeded,
)

log = structlog.get_logger("orders.steps")

type StepResult = StepSucceeded | StepFailed

_NON_RETRYABLE = frozenset({400, 404, 409, 422})
_RETRYABLE_4XX = frozenset({401, 403, 408, 429})
_RESERVATION_ACTION = {Step.COMMIT: "commit", Step.RELEASE: "release", Step.RETURN_STOCK: "return"}


@dataclass(frozen=True)
class OrderData:
    user_id: UUID
    lines: list[tuple[UUID, int]]
    lat: float
    lon: float


class _Retryable(Exception):
    def __init__(self, why: str) -> None:
        super().__init__(why)
        self.why = why


class _Permanent(Exception):
    def __init__(self, why: str) -> None:
        super().__init__(why)
        self.why = why


def _detail(resp: httpx.Response) -> str | None:
    try:
        body = resp.json()
    except ValueError:
        return None
    return body.get("detail") if isinstance(body, dict) else None


def _failure(step: Step, resp: httpx.Response) -> StepFailed:
    status = resp.status_code
    if status == 409 and "retry-after" in resp.headers:
        return StepFailed(step, retryable=True)  # same key still in progress downstream
    if status in _NON_RETRYABLE or (400 <= status < 500 and status not in _RETRYABLE_4XX):
        reason: str | None = None
        if step is Step.RESERVE and _detail(resp) == "insufficient_stock":
            reason = FailureReason.INSUFFICIENT_STOCK
        elif step is Step.AUTHORIZE:
            reason = FailureReason.PAYMENT_DECLINED
        return StepFailed(step, retryable=False, reason=reason)
    return StepFailed(step, retryable=True)


def _require(value: UUID | None, what: str) -> UUID:
    if value is None:
        raise _Retryable(f"missing_{what}")
    return value


def _body_id(resp: httpx.Response, key: str) -> UUID:
    try:
        return UUID(str(resp.json()[key]))
    except (ValueError, KeyError, TypeError):
        raise _Retryable(f"response_without_{key}") from None


class StepExecutor:
    def __init__(self, catalog: httpx.AsyncClient, payments: httpx.AsyncClient) -> None:
        self.catalog = catalog
        self.payments = payments

    async def execute(
        self, cmd: Command, state: SagaState, order: OrderData
    ) -> tuple[StepResult, dict[str, Any]]:
        """Run ``cmd``; returns the saga input and a detail dict for the saga_steps row."""
        headers = {"Idempotency-Key": cmd.idempotency_key}
        detail: dict[str, Any] = {"idempotency_key": cmd.idempotency_key}
        try:
            resp, success = await self._call(cmd.step, state, order, headers)
            detail["http_status"] = resp.status_code
            if not resp.is_success:
                failure = _failure(cmd.step, resp)
                detail["response_detail"] = _detail(resp)
                return failure, detail
            return success(resp), detail
        except _Retryable as exc:
            log.error("saga_step_invalid", order_id=str(state.order_id), step=cmd.step, why=exc.why)
            detail["error"] = exc.why
            return StepFailed(cmd.step, retryable=True), detail
        except _Permanent as exc:
            log.warning(
                "saga_step_refused", order_id=str(state.order_id), step=cmd.step, why=exc.why
            )
            detail["error"] = exc.why
            return StepFailed(cmd.step, retryable=False), detail
        except httpx.HTTPError as exc:
            detail["error"] = f"{type(exc).__name__}: {exc}"[:500]
            return StepFailed(cmd.step, retryable=True), detail
        except Exception as exc:  # noqa: BLE001 - never crash the runner on one saga
            log.error(
                "saga_step_crashed", order_id=str(state.order_id), step=cmd.step, exc_info=True
            )
            detail["error"] = f"{type(exc).__name__}: {exc}"[:500]
            return StepFailed(cmd.step, retryable=True), detail

    async def _call(
        self, step: Step, state: SagaState, order: OrderData, headers: dict[str, str]
    ) -> tuple[httpx.Response, Any]:
        oid = str(state.order_id)
        match step:
            case Step.RESERVE:
                body: dict[str, Any] = {
                    "order_id": oid,
                    "lines": [{"product_id": str(p), "qty": q} for p, q in order.lines],
                    "customer_location": {"lat": order.lat, "lon": order.lon},
                }
                resp = await self.catalog.post("/internal/reservations", json=body, headers=headers)
                return resp, lambda r: StepSucceeded(
                    step, reservation_id=_body_id(r, "reservation_id")
                )
            case Step.COMMIT | Step.RELEASE | Step.RETURN_STOCK:
                rid = _require(state.reservation_id, "reservation_id")
                path = f"/internal/reservations/{rid}/{_RESERVATION_ACTION[step]}"
                return await self.catalog.post(path, headers=headers), _ok(step)
            case Step.AUTHORIZE:
                if state.amount_cents <= 0:
                    raise _Permanent("amount_not_positive")
                body = {"order_id": oid, "amount_cents": state.amount_cents}
                resp = await self.payments.post("/payments/authorize", json=body, headers=headers)
                return resp, lambda r: StepSucceeded(step, payment_id=_body_id(r, "payment_id"))
            case Step.CAPTURE:
                pid = _require(state.payment_id, "payment_id")
                resp = await self.payments.post(
                    f"/payments/{pid}/capture",
                    json={"amount_cents": state.amount_cents},
                    headers=headers,
                )
                return resp, _ok(step)
            case Step.VOID:
                resp = await self.payments.post(f"/payments/by-order/{oid}/void", headers=headers)
                return resp, _ok(step)
            case Step.REFUND:
                pid = state.payment_id or await self._payment_id_for(state.order_id)
                resp = await self.payments.post(
                    f"/payments/{pid}/refund",
                    json={"amount_cents": state.amount_cents},
                    headers=headers,
                )
                return resp, _ok(step)
            case _:
                raise ValueError(f"step {step} is not an HTTP step")

    async def _payment_id_for(self, order_id: UUID) -> UUID:
        resp = await self.payments.get("/payments", params={"order_id": str(order_id)})
        if resp.status_code == 404:
            raise _Permanent("no_payment_for_order")
        if not resp.is_success:
            raise _Retryable(f"payment_lookup_{resp.status_code}")
        return _body_id(resp, "id")


def _ok(step: Step) -> Any:
    return lambda _r: StepSucceeded(step)
