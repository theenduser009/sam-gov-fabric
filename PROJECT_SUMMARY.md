# Load SAM.gov Contract Awards and IDVs into Microsoft Fabric

## Description

Load public SAM.gov Contract Awards and Indefinite Delivery Vehicles (IDVs) signed **November 20, 2025 through November 19, 2026**, inclusive, into a Microsoft Fabric Lakehouse. Preserve the raw files, make contract actions queryable as Delta tables, and reconcile the backfill against the SAM.gov Data Bank Award/IDV Information Report.

## What we did

- Built a Fabric PySpark notebook that loads paged Contract Awards API results for both record types and writes the original JSON to Lakehouse Files. It supports signed-date backfills, checkpoints, request budgets, and run receipts. The incremental refresh uses SAM.gov public-update dates to catch changes and newly disclosed actions.
- Verified an authenticated API batch in Fabric. It landed **10 JSON files containing 500 Awards and 500 IDVs**. Also verified a one-day Data Bank CSV export containing **24,984 rows and 44 columns**, establishing a separate backfill route. The pilot CSV still needs an explicit Award/IDV classification for reconciliation.
- Implemented `sam_contract_actions`, a Delta table with one row per contract action, and `sam_contract_actions_flat`, which exposes nested JSON fields as columns. The key preserves separate modifications and transactions. The table job merges repeated copies and keeps the source JSON. Local Spark tests covered repeat merges, stale records, and field expansion. The base table was reported visible in Fabric.
- Tested asynchronous JSON and CSV bulk requests. Both returned HTTP 400 at submission. Paged API access is verified, while bulk access and the reason for those responses still need confirmation.
