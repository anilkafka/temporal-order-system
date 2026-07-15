"""
activities.py
=============
All Temporal activity definitions for the order processing workflow.

Activities are the individual steps — each one is a unit of work that:
  - Can be retried independently
  - Runs outside the workflow sandbox (can do I/O, network calls, DB writes)
  - Is the right place for all side effects

In production each activity would call a real service/database.
Simulated here with print statements and realistic logic.
"""

from dataclasses import dataclass
from datetime import datetime
from temporalio import activity


# ─────────────────────────────────────────────────────────────
# INPUT DATACLASS
# Docs strongly recommend dataclass over dict so individual
# fields can change without breaking the workflow signature
# ─────────────────────────────────────────────────────────────
@dataclass
class OrderInput:
    order_id:           str
    sku:                str
    qty:                int
    email:              str
    phone:              str
    shipping_address:   str
    card_last4:         str  = "4242"
    force_fail_payment: bool = False


# ─────────────────────────────────────────────────────────────
# SIMULATED DATA STORES
# In production: real DB queries / API calls
# ─────────────────────────────────────────────────────────────
INVENTORY_DB = {
    "sku_999": 100,
    "sku_888": 3,
}


# ─────────────────────────────────────────────────────────────
# ACTIVITIES
# ─────────────────────────────────────────────────────────────

@activity.defn
async def check_inventory(order: OrderInput) -> dict:
    """
    Step 1 — Verify stock is available before charging the customer.
    In production: query inventory DB or microservice.
    Raises ValueError (non-retryable) if stock is insufficient.
    """
    logger = activity.logger
    logger.info(f"Checking inventory for {order.sku} qty={order.qty}")

    available = INVENTORY_DB.get(order.sku, 0)

    if available < order.qty:
        raise ValueError(
            f"Insufficient stock for {order.sku}: "
            f"have {available}, need {order.qty}"
        )

    INVENTORY_DB[order.sku] -= order.qty
    remaining = INVENTORY_DB[order.sku]
    logger.info(f"Inventory reserved: {order.sku} remaining={remaining}")

    return {
        "status":          "ok",
        "sku":             order.sku,
        "qty_reserved":    order.qty,
        "remaining_stock": remaining
    }


@activity.defn
async def generate_invoice(order: OrderInput) -> dict:
    """
    Step 2 — Generate invoice before charging.
    In production: call billing service, store in DB.
    """
    logger = activity.logger
    unit_price = 49.99
    total      = round(order.qty * unit_price, 2)
    invoice_id = f"INV-{order.order_id}"

    logger.info(f"Invoice generated: {invoice_id} — ${total}")

    return {
        "invoice_id": invoice_id,
        "order_id":   order.order_id,
        "sku":        order.sku,
        "qty":        order.qty,
        "unit_price": unit_price,
        "total":      total,
        "currency":   "USD"
    }


@activity.defn
async def process_payment(order: OrderInput) -> dict:
    """
    Step 3 — Charge the customer.
    In production: call Stripe/payment gateway.
    Raises ValueError (non-retryable) if payment is declined.
    """
    logger = activity.logger
    amount = round(order.qty * 49.99, 2)

    logger.info(
        f"Processing payment ${amount} "
        f"on card ending {order.card_last4}"
    )

    # Simulate payment failure for demo
    if order.force_fail_payment:
        raise ValueError(
            f"Payment declined for {order.order_id} — "
            f"insufficient funds"
        )

    transaction_id = f"TXN-{order.order_id}"
    logger.info(f"Payment approved: {transaction_id}")

    return {
        "status":         "approved",
        "transaction_id": transaction_id,
        "amount":         amount,
        "card_last4":     order.card_last4
    }


@activity.defn
async def restock_inventory(order: OrderInput) -> dict:
    """
    Compensation activity — runs ONLY if payment fails.
    Reverses the inventory reservation from Step 1.
    This is the saga pattern — undo what was done.
    In production: call inventory service to release reserved stock.
    """
    logger = activity.logger
    logger.warning(
        f"COMPENSATION: Restocking {order.qty} units of {order.sku} "
        f"for cancelled order {order.order_id}"
    )

    INVENTORY_DB[order.sku] = INVENTORY_DB.get(order.sku, 0) + order.qty
    logger.warning(
        f"Inventory restored: {order.sku} "
        f"now={INVENTORY_DB[order.sku]}"
    )

    return {
        "status":       "restocked",
        "sku":          order.sku,
        "qty_returned": order.qty
    }


@activity.defn
async def notify_warehouse(order: OrderInput) -> dict:
    """
    Step 4 — Tell warehouse to pick, pack, ship.
    In production: call WMS (Warehouse Management System).
    """
    logger = activity.logger
    fulfillment_id = f"FUL-{order.order_id}"

    logger.info(
        f"Warehouse notified: {fulfillment_id} — "
        f"ship {order.qty}x {order.sku} to {order.shipping_address}"
    )

    return {
        "status":         "fulfillment_requested",
        "fulfillment_id": fulfillment_id,
        "estimated_ship": "2 business days"
    }


# ── Parallel notification activities ──────────────────────────
# These three run simultaneously via asyncio.gather
# Independent steps — output doesn't affect each other

@activity.defn
async def send_email_confirmation(order: OrderInput) -> str:
    activity.logger.info(
        f"Email sent to {order.email} — "
        f"order {order.order_id} confirmed"
    )
    return "email_sent"


@activity.defn
async def send_sms_update(order: OrderInput) -> str:
    activity.logger.info(
        f"SMS sent to {order.phone} — "
        f"order {order.order_id} ships in 2 days"
    )
    return "sms_sent"


@activity.defn
async def update_finance_report(order: OrderInput) -> str:
    """
    Separate from operational DB — same pattern as Henry Schein
    where we separated operational and analytical workloads.
    In production: write to data lake / finance reporting DB.
    """
    amount = round(order.qty * 49.99, 2)
    activity.logger.info(
        f"Finance updated: ${amount} revenue "
        f"for order {order.order_id}"
    )
    return "finance_updated"


# ── Export all activities for worker registration ─────────────
ALL_ACTIVITIES = [
    check_inventory,
    generate_invoice,
    process_payment,
    restock_inventory,
    notify_warehouse,
    send_email_confirmation,
    send_sms_update,
    update_finance_report,
]
