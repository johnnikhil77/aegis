# FIN-POL-2026-04: VIP Fulfillment Protection Policy (demo, fictional)

**Scope:** Enterprise VIP customers (`cust_tier_cd = 1`, the highest tier).

1. **When to intervene.** A VIP checkout cart is at risk when its assigned
   warehouse has a stockout risk for the cart's product category, or its
   assigned carrier is on `TIER_1_BREACH_WATCH` in that region.
2. **Allowed intervention.** Reroute to the cart's pre-approved fallback
   warehouse (stockout) and/or fallback carrier (breach watch), with a priority
   air upgrade. No other changes to the order are permitted.
3. **Approval.** Every reroute requires explicit human approval of the exact
   cart. Approvals expire and are single-use.
4. **Record keeping.** Each reroute is recorded once in the append-only
   intervention ledger with the approving run and approval id.
5. **Not covered.** Non-VIP carts, carts already rerouted, and carts whose
   guard result is `PROCEED_NORMAL` must not be rerouted.
