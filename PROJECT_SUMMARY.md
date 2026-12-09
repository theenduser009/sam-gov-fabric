# Load SAM.gov Contract Awards and IDVs into Microsoft Fabric

**Jira status** · Pilot ingestion validated. Full-year backfill, reporting table refresh, and daily scheduling are open.

## Objective

Load public SAM.gov Contract Awards and Indefinite Delivery Vehicles (IDVs) signed **November 20, 2025 through November 19, 2026**, inclusive, into a Microsoft Fabric Lakehouse. Preserve the raw files, make contract actions queryable as Delta tables, and reconcile the backfill against the SAM.gov Data Bank Award/IDV Information Report.

## Work completed

- Built a Fabric PySpark notebook that loads paged Contract Awards API results for both record types and writes the original JSON to Lakehouse Files. It supports signed-date backfills, checkpoints, request budgets, and run receipts. The incremental refresh uses SAM.gov public-update dates to catch changes and newly disclosed actions. [Download notebook](sam-contract-awards.ipynb)
- Verified an authenticated API batch in Fabric. It landed **10 JSON files containing 500 Awards and 500 IDVs**. Also verified a one-day Data Bank CSV export containing **24,984 rows and 44 columns**, establishing a separate backfill route. The pilot CSV still needs an explicit Award/IDV classification for reconciliation. [Ingestion runbook](README.md)
- Implemented `sam_contract_actions`, a Delta table with one row per contract action, and `sam_contract_actions_flat`, which exposes nested JSON fields as columns. The key preserves separate modifications and transactions. The table job merges repeated copies and keeps the source JSON. Local Spark tests covered repeat merges, stale records, and field expansion. The base table was reported visible in Fabric. [Table load and validation](TABLE_LOAD.md)
- Tested asynchronous JSON and CSV bulk requests. Both returned HTTP 400 at submission. Paged API access is verified, while bulk access and the reason for those responses still need confirmation. [GSA response codes](https://open.gsa.gov/api/contract-awards/#http-response-codes)

## Remaining work and acceptance criteria

1. **Complete the historical backfill.** Use Data Bank CSV exports in bounded signed-date windows or the bulk API once access is verified. Record the source count and landed count for each Award and IDV window, including zero-row windows. The year is complete when every date is accounted for and both record types reconcile.
2. **Verify the Fabric tables.** Run the table load and flat refresh in Fabric. Confirm one row per full action key, matching base and flat action counts, and the fields required by the reference report. Confirm a rerun preserves the counts.
3. **Verify the daily refresh.** Bind and test the Fabric job, then confirm a scheduled run produces the expected receipt and updates the reporting table. Verify a paused run resumes its last unfinished window.
4. **Verify bulk entitlement for automation.** Confirm the non-federal system account permission and Fabric outbound IP requirements with SAM.gov support. Complete one small Award extract and one small IDV extract from the intended Fabric runtime before relying on bulk downloads. [GSA system account requirements](https://open.gsa.gov/api/contract-awards/#system-accounts)
