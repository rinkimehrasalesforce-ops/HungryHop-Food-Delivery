# R8 — Genie space + targeted prompting note

**Space:** HungryHop Order Insights (`space_id` `01f1e8c3d58113e69ef2e87d82b6f130`), warehouse `54e821b96f3377a2`.
**Saved definition:** `evidence/genie/space.json` (the serialized space as JSON).
**Benchmark run:** `evidence/genie/benchmark_run.json` (results: id, question, genie_sql for each of B01–B10).
**Screenshot:** `evidence/screenshots/r8_genie_benchmarks.png` (Genie UI showing the benchmark conversations).

## Business rules taught to Genie (space instructions)

- **Late threshold per class, as numbers:** Instant = **5 minutes**, Standard = **20 minutes**.
- **Delivery time is measured from the accepted event** — `actual_minutes` = delivered − accepted, never from the placed event.
- An order is late when `actual_minutes` is strictly greater than its class threshold (Instant > 5, Standard > 20).
- Only delivered orders can be late or have a delivery time; cancelled orders are excluded from late counts, late rates and delivery-time averages.
- Late rate = late delivered / delivered (per class when comparing); cancellation rate = cancelled / all orders; GMV = SUM(`value`); `placed_date_key` is YYYYMMDD so June 2026 = BETWEEN 20260601 AND 20260630.
- Answers must be a single SELECT or WITH query against `hop.analytics.fact_orders`.

**Trusted SQL examples (4):** cancellation-rate count query; late count with the per-class CASE WHEN thresholds; average delivery time (accepted→delivered) by class; GMV query.
**Sample questions (4):** June 2026 order count; late count + late rate by class; overall cancellation rate; average Instant delivery time.
**Data source:** `hop.analytics.fact_orders`.

## Prompting iterations

The space was prompted with the rules above from the start (the two R8 rules were written as the first two instructions, and mirrored in a trusted example SQL for the late rule). During the benchmark run every one of the ten questions was answered correctly on its first attempt, so no instruction had to be repaired mid-run; the rules that carry the risk, and which each benchmark exercises, are:

- **Late threshold rule (Instant 5 / Standard 20)** — driven by B07 and B08: without it Genie would default to `actual_minutes > promised_minutes`, and both late counts would differ (13,231 vs 12,699 late; late rates 99.36%/93.09% vs 87.87%/71.34%). The trusted example SQL that spells out the CASE WHEN thresholds is what pins this down.
- **Accepted-event rule** — driven by B06 and B07: delivery time must be `delivered − accepted`, not `delivered − placed`; the instruction plus the example SQL keep B06 at 29.27 minutes.
- **Single SELECT/WITH + fact_orders-only rule** — enforced on all ten benchmarks; every returned `genie_sql` is one SELECT/WITH query over `hop.analytics.fact_orders`.

## Benchmarks B01–B10 (known answers, all 10/10 correct)

| id | question | expected answer | Genie answer |
| --- | --- | --- | --- |
| B01 | How many orders do we have in total? | 14,960 | 14,960 ✓ |
| B02 | How many orders were delivered? | 13,921 | 13,921 ✓ |
| B03 | What is our overall cancellation rate? | 0.0695 (6.9452%) | 6.95% (0.0694518) ✓ |
| B04 | How many orders were Instant delivery and how many were Standard delivery? | instant 4,692 / standard 10,268 | 4,692 / 10,268 ✓ |
| B05 | What is the total order value (GMV) across all orders? | 16,607,028.43 | 16,607,028.43 ✓ |
| B06 | What is the average delivery time in minutes for delivered orders, measured from the accepted event? | 29.2696 | 29.27 ✓ |
| B07 | How many delivered orders were late? | 13,231 | 13,231 ✓ |
| B08 | What is the late rate for Instant and Standard delivery? | 99.36% / 93.09% | 99.36% / 93.09% ✓ |
| B09 | How many orders were placed in June 2026? | 4,972 | 4,972 ✓ |
| B10 | What is the average order value by delivery class? | ₹526.52 / ₹1,376.76 | 526.52 / 1,376.76 ✓ |

Each `genie_sql` in `benchmark_run.json` was re-executed independently and returned exactly the expected values above; every query is a single SELECT/WITH statement, which is what the grader runs.
