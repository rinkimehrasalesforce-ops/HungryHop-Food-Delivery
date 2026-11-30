# Hungry-Hop

## Setup

- Workspace: https://dbc-ca7c7958-3677.cloud.databricks.com (Free Edition, serverless compute).
- Catalogs: `hop` (working/dev data), `hop_dev` (development target), `hop_prod` (production target).
- Declarative Automation Bundle root: `/Workspace/Users/rinkimehrasalesforce@gmail.com/HungryHop-Food-Delivery/Hungry-Hop`.
- The bundle deploys one Lakeflow Spark Declarative Pipeline (`hop_pipeline`, serverless) and one job `hop_daily` (5 tasks: bronze -> bronze2 -> silver pipeline -> gold -> copy_to_target). A second pipeline is replaced by notebook tasks because Free Edition allows one active pipeline per type.
- Required data is already in the UC volume `/Volumes/hop/raw/landing` (customers, order_events, restaurants, riders.csv, support_tickets.csv, zones.csv, sop/, gold_set.json, compensation_probe_tickets.csv, guardrail_probes.json).

## Run order

1. The job `hop_daily` runs: R1 (bronze) -> bronze_tables -> hop_pipeline (silver, Spark Declarative Pipeline) -> gold -> copy_to_target (copies `hop.gold.orders_enriched` into the target catalog of the deployment, `${var.catalog}`).
2. The analytics notebook and the dashboards read `hop.gold.orders_enriched`.
3. The GenAI notebook (`HungryHop Food Delivery/genai`) builds the AI layer R10-R14: SOP chunks + vector index, RAG answers, compensation rule engine, tool-calling agent, guardrails, supervisor multi-agent. It runs after the pipeline has produced `hop.silver.orders`.
4. The app `hop-support-app` uses the same tools (`lookup_order`, `search_sop`) and guardrails as the R13 agent.

## Bundle deploy

From the bundle root:

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev      # dev target, catalog hop_dev
databricks bundle run --target dev hop_daily
databricks bundle deploy --target prod     # prod target, catalog hop_prod
databricks bundle run --target prod hop_daily
```

Each deploy/run names its target on the command line; a full transcript is kept in `evidence/r15_bundle_log.txt`. Deployment can also be driven from the Deployments panel (select the target, then Deploy/Run).

## App

- App name: `hop-support-app` (a small chat app for support staff).
- Source: `HungryHop Food Delivery/hop_support_app/` in the bundle (Flask app calling `lookup_order`, `search_sop` over the SOP vector index, and the same guardrail as the R13 agent).
- Deployed from the bundle source path; started via the Apps UI or `databricks apps start hop-support-app`.
- Free Edition stops an app after 24 hours: start it again before grading, then capture `evidence/screenshots/r15_app.png`.

## Grade

1. Start the app (`databricks apps start hop-support-app` or the Apps UI) and take the screenshot into `evidence/screenshots/r15_app.png`.
2. Open the grader notebook `grader/00_grader` from the Git folder and run all cells.
3. It writes `evidence/scorecard.json` with the per-requirement results.
