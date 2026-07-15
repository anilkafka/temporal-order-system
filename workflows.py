"""
workflows.py
============
OrderWorkflow — durable execution for e-commerce order processing.

Improvements over v1 based on Temporal Python SDK docs:
  1. @workflow.init — constructor receives same input as run()
  2. @workflow.query — query current status/step from outside
  3. @workflow.signal — cancel order mid-flight gracefully
  4. workflow.logger — suppressed during replay (no duplicate logs)
  5. @dataclass input — strongly typed vs loose dict
  6. Cancellation handling — cleanup on asyncio.CancelledError
  7. Smart compensation — only restock if inventory was reserved

Architecture:
    Order Placed
        │
        ▼
    check_inventory ──── fail ──► ValueError (non-retryable) → cancelled
        │
        ▼
    generate_invoice
        │
        ▼
    process_payment ──── fail ──► compensation: restock_inventory
        │
        ▼
    notify_warehouse
        │
        ▼
    ┌───┴───────────────────────┐
    │  asyncio.gather parallel  │
    │  email + sms + finance    │
    └───────────────────────────┘
        │
        ▼
    completed
"""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from activities import (
        OrderInput,
        check_inventory,
        generate_invoice,
        process_payment,
        restock_inventory,
        notify_warehouse,
        send_email_confirmation,
        send_sms_update,
        update_finance_report,
    )


@workflow.defn(name="OrderWorkflow")
class OrderWorkflow:

    # ── Constructor ───────────────────────────────────────────
    # @workflow.init lets __init__ receive the same input as run()
    # Needed for signals and queries to access order data
    @workflow.init
    def __init__(self, order_input: OrderInput) -> None:
        self._order_id               = order_input.order_id
        self._status                 = "started"
        self._current_step           = ""
        self._inventory_reserved     = False
        self._payment_charged        = False
        self._cancellation_requested = False

    # ── Queries — read current state from outside ─────────────
    # Can be called anytime without affecting workflow execution
    @workflow.query
    def get_status(self) -> str:
        """Current workflow status"""
        return self._status

    @workflow.query
    def get_current_step(self) -> str:
        """Which step the workflow is currently on"""
        return self._current_step

    # ── Signals — send events into running workflow ───────────
    # Used to cancel order mid-flight gracefully
    @workflow.signal
    async def cancel_order(self) -> None:
        """Signal to cancel the order between steps"""
        workflow.logger.warning(
            f"Cancellation signal received for order {self._order_id}"
        )
        self._cancellation_requested = True
        self._status = "cancellation_requested"

    # ── Main workflow logic ───────────────────────────────────
    @workflow.run
    async def run(self, order_input: OrderInput) -> dict:

        # Retry policy for activities
        # ValueError = business error (out of stock, payment declined)
        # Don't retry these — retrying won't fix a business problem
        retry_policy = RetryPolicy(
            maximum_attempts=3,
            non_retryable_error_types=["ValueError"]
        )
        timeout = timedelta(seconds=30)

        workflow.logger.info(
            f"Workflow started for order {self._order_id}"
        )

        try:

            # ── Check cancellation before each step ──────────
            if self._cancellation_requested:
                return await self._handle_cancellation(
                    order_input, "cancelled before start"
                )

            # ── Step 1: Check inventory ───────────────────────
            self._current_step = "check_inventory"
            workflow.logger.info("Step 1: checking inventory")

            inv = await workflow.execute_activity(
                check_inventory,
                order_input,
                start_to_close_timeout=timeout,
                retry_policy=retry_policy
            )
            self._inventory_reserved = True
            workflow.logger.info(
                f"Step 1 complete: {inv['status']} "
                f"remaining={inv['remaining_stock']}"
            )

            if self._cancellation_requested:
                return await self._handle_cancellation(
                    order_input, "cancelled after inventory"
                )

            # ── Step 2: Generate invoice ──────────────────────
            self._current_step = "generate_invoice"
            workflow.logger.info("Step 2: generating invoice")

            invoice = await workflow.execute_activity(
                generate_invoice,
                order_input,
                start_to_close_timeout=timeout,
                retry_policy=retry_policy
            )
            workflow.logger.info(
                f"Step 2 complete: {invoice['invoice_id']} "
                f"total=${invoice['total']}"
            )

            if self._cancellation_requested:
                return await self._handle_cancellation(
                    order_input, "cancelled after invoice"
                )

            # ── Step 3: Process payment ───────────────────────
            self._current_step = "process_payment"
            workflow.logger.info("Step 3: processing payment")

            try:
                payment = await workflow.execute_activity(
                    process_payment,
                    order_input,
                    start_to_close_timeout=timeout,
                    retry_policy=retry_policy
                )
                self._payment_charged = True
                workflow.logger.info(
                    f"Step 3 complete: {payment['transaction_id']} "
                    f"amount=${payment['amount']}"
                )

            except ActivityError as e:
                # Payment failed — run saga compensation
                # Only restock if inventory was actually reserved
                workflow.logger.warning(
                    f"Payment failed for {self._order_id}: {e}"
                )
                if self._inventory_reserved:
                    workflow.logger.warning(
                        "Running compensation — restocking inventory"
                    )
                    await workflow.execute_activity(
                        restock_inventory,
                        order_input,
                        start_to_close_timeout=timeout,
                    )
                self._status = "cancelled"
                return {
                    "status":   self._status,
                    "order_id": self._order_id,
                    "reason":   "payment_failed"
                }

            if self._cancellation_requested:
                return await self._handle_cancellation(
                    order_input, "cancelled after payment"
                )

            # ── Step 4: Notify warehouse ──────────────────────
            self._current_step = "notify_warehouse"
            workflow.logger.info("Step 4: notifying warehouse")

            warehouse = await workflow.execute_activity(
                notify_warehouse,
                order_input,
                start_to_close_timeout=timeout,
                retry_policy=retry_policy
            )
            workflow.logger.info(
                f"Step 4 complete: {warehouse['fulfillment_id']}"
            )

            # ── Step 5: Parallel notifications ───────────────
            # Email, SMS, finance are independent — run simultaneously
            self._current_step = "notifications"
            workflow.logger.info(
                "Step 5: parallel notifications via asyncio.gather"
            )

            email, sms, finance = await asyncio.gather(
                workflow.execute_activity(
                    send_email_confirmation, order_input,
                    start_to_close_timeout=timeout
                ),
                workflow.execute_activity(
                    send_sms_update, order_input,
                    start_to_close_timeout=timeout
                ),
                workflow.execute_activity(
                    update_finance_report, order_input,
                    start_to_close_timeout=timeout
                ),
            )
            workflow.logger.info(
                f"Step 5 complete: {email}, {sms}, {finance}"
            )

            # ── Complete ──────────────────────────────────────
            self._status = "completed"
            workflow.logger.info(
                f"Workflow complete for order {self._order_id}"
            )

            return {
                "status":         self._status,
                "order_id":       self._order_id,
                "invoice":        invoice["invoice_id"],
                "transaction_id": payment["transaction_id"],
                "fulfillment_id": warehouse["fulfillment_id"],
                "notifications":  [email, sms, finance]
            }

        except asyncio.CancelledError:
            # Temporal cancelled this workflow externally
            # via client.get_workflow_handle(...).cancel()
            workflow.logger.warning(
                f"Workflow externally cancelled for {self._order_id}"
            )
            # Run compensation if needed
            if self._inventory_reserved and not self._payment_charged:
                await workflow.execute_activity(
                    restock_inventory, order_input,
                    start_to_close_timeout=timeout,
                )
            self._status = "cancelled"
            raise  # must re-raise so Temporal records correct state

    # ── Compensation helper ───────────────────────────────────
    async def _handle_cancellation(
        self,
        order_input: OrderInput,
        reason: str
    ) -> dict:
        """
        Handle cancellation signal between steps.
        Restocks inventory if it was reserved but payment not yet charged.
        """
        workflow.logger.warning(
            f"Order {self._order_id} cancelled: {reason}"
        )
        if self._inventory_reserved and not self._payment_charged:
            await workflow.execute_activity(
                restock_inventory, order_input,
                start_to_close_timeout=timedelta(seconds=30),
            )
        self._status = "cancelled"
        return {
            "status":   self._status,
            "order_id": self._order_id,
            "reason":   reason
        }
