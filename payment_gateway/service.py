"""Business logic: payment state machine + webhook event log.

    CREATED --authorize--> AUTHORIZED --capture--> CAPTURED --refund--> PARTIALLY_REFUNDED / REFUNDED
                               \\--void--> VOIDED
Amounts are integers in minor units (e.g. cents) to avoid float errors.
"""
import uuid
from datetime import datetime, timezone


class PaymentError(Exception):
    status = 400


class ValidationError(PaymentError):
    status = 400


class NotFound(PaymentError):
    status = 404


class InvalidTransition(PaymentError):
    status = 409


def _now():
    return datetime.now(timezone.utc).isoformat()


class PaymentService:
    def __init__(self, store):
        self.store = store

    # ---- helpers -------------------------------------------------------
    def _get(self, payment_id):
        try:
            return self.store.data["payments"][payment_id]
        except KeyError:
            raise NotFound(f"payment {payment_id} not found")

    def _emit(self, event_type, payment):
        self.store.data["events"].append({
            "id": "evt_" + uuid.uuid4().hex[:12],
            "type": event_type,
            "payment_id": payment["id"],
            "status": payment["status"],
            "timestamp": _now(),
        })

    def _require(self, payment, allowed, action):
        if payment["status"] not in allowed:
            raise InvalidTransition(f"cannot {action} a payment in status {payment['status']}")

    @staticmethod
    def _amount(value, name="amount"):
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ValidationError(f"{name} must be a positive integer (minor units)")
        return value

    # ---- operations ----------------------------------------------------
    def create(self, amount, currency="USD", description=""):
        self._amount(amount)
        if not isinstance(currency, str) or len(currency) != 3:
            raise ValidationError("currency must be a 3-letter code")
        with self.store.lock:
            p = {"id": "pay_" + uuid.uuid4().hex[:12], "amount": amount, "currency": currency.upper(),
                 "description": description, "status": "CREATED", "captured_amount": 0,
                 "refunded_amount": 0, "created_at": _now(), "updated_at": _now()}
            self.store.data["payments"][p["id"]] = p
            self._emit("payment.created", p)
            self.store.save()
            return dict(p)

    def authorize(self, payment_id):
        with self.store.lock:
            p = self._get(payment_id)
            self._require(p, {"CREATED"}, "authorize")
            return self._commit(p, "AUTHORIZED", "payment.authorized")

    def capture(self, payment_id, amount=None):
        with self.store.lock:
            p = self._get(payment_id)
            self._require(p, {"AUTHORIZED"}, "capture")
            amount = p["amount"] if amount is None else self._amount(amount)
            if amount > p["amount"]:
                raise ValidationError("capture amount exceeds authorized amount")
            p["captured_amount"] = amount
            return self._commit(p, "CAPTURED", "payment.captured")

    def void(self, payment_id):
        with self.store.lock:
            p = self._get(payment_id)
            self._require(p, {"AUTHORIZED"}, "void")
            return self._commit(p, "VOIDED", "payment.voided")

    def refund(self, payment_id, amount=None):
        with self.store.lock:
            p = self._get(payment_id)
            self._require(p, {"CAPTURED", "PARTIALLY_REFUNDED"}, "refund")
            refundable = p["captured_amount"] - p["refunded_amount"]
            amount = refundable if amount is None else self._amount(amount)
            if amount > refundable:
                raise ValidationError(f"refund exceeds refundable amount ({refundable})")
            p["refunded_amount"] += amount
            done = p["refunded_amount"] == p["captured_amount"]
            return self._commit(p, "REFUNDED" if done else "PARTIALLY_REFUNDED", "payment.refunded")

    def _commit(self, p, status, event):
        p["status"] = status
        p["updated_at"] = _now()
        self._emit(event, p)
        self.store.save()
        return dict(p)

    # ---- queries -------------------------------------------------------
    def get(self, payment_id):
        with self.store.lock:
            return dict(self._get(payment_id))

    def list(self):
        with self.store.lock:
            return [dict(p) for p in self.store.data["payments"].values()]

    def events(self, payment_id=None):
        with self.store.lock:
            return [dict(e) for e in self.store.data["events"]
                    if payment_id is None or e["payment_id"] == payment_id]
