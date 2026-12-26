# PAY-1: "Take payment" button

A customer can pay for one order in several parts. The cashier opens the order, types the amount that the customer just handed over, and clicks **Take payment**.

- Save one payment in the `payments` table.
- The amount must be more than 0.
- Never take more than the customer still owes.

The button calls `recordPayment` in `src/payment.ts`.
