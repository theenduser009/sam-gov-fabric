**Subject: SAM.gov data in Fabric and how the refresh works**

Hi Nelli,

The SAM.gov workflow is in production in Fabric. Here’s what we’ve captured, how the refresh works, and what we’re doing to catch up after the missed runs.

### What we captured

1. **Contract Awards.** These are federal contract and order actions, including modifications and transactions returned by SAM.gov. During initial validation, we saved **500 Award records** in Fabric.
2. **Indefinite Delivery Vehicles (IDVs).** These are contract vehicles under which agencies can place orders. We saved **500 IDV records** during the same validation. When an order references a parent IDV, we keep that reference so the two can be linked.
3. **Data Bank Award/IDV report.** We exported and verified **24,984 rows across 44 columns** for actions signed on **November 20, 2025**. The CSV includes contract identifiers, dates, and contract details. That export needs an explicit Award/IDV classification before we can reconcile counts by record type.

The initial API validation saved 500 Awards and 500 IDVs in **10 JSON files** in the Fabric Lakehouse. These were contract actions. One contract can have multiple rows for its original action and subsequent modifications.

### How the data gets into Fabric

1. **Download.** The notebook requests Awards and IDVs separately. The historical backfill uses the signed date for **November 20, 2025 through November 19, 2026**. The production refresh uses SAM.gov’s public update date. That lets it pick up an older action when SAM.gov changes it or makes it public.
2. **Save and resume.** The notebook saves the original responses in Lakehouse Files and records its progress by date, record type, and page. Each run starts at the oldest unfinished date and works through the last completed day in UTC. The job advances to the next date after it finishes both Awards and IDVs.
3. **Load the base table.** The table job inserts new actions and applies newer versions of existing actions. Its key uses the record type, contracting subtier, contract number, modification number, transaction number, and referenced IDV where applicable. That preserves distinct modifications and avoids duplicate rows on reruns.
4. **Refresh the flat table.** The flat-table step expands nested SAM.gov fields into columns for reporting. The original JSON remains available in the base table for tracing values to the source.

### What’s in the reporting tables

**`sam_contract_actions`** has one row per contract action. The fields include Award or IDV classification, action type, contracting subtier code, contract number (PIID), modification and transaction numbers, referenced IDV number, subtier and modification number, signed date, vendor name, vendor UEI, action obligation in dollars, and the SAM.gov last-modified timestamp. For traceability, it also keeps the action key, ingestion time, source filename, source row, and original action JSON.

**`sam_contract_actions_flat`** has the same action rows and reporting fields, plus columns for the nested fields present in the loaded records. Contract number, modification number, and signed date are examples of expanded fields. Repeating groups stay together so each action stays on one row.

### Catch-up and Monday schedule

We’ll run the refresh **once a day for the next seven days** using the existing checkpoints. If a run hits its request limit, it saves its progress and reports the next unfinished date. We’ll use the run receipts to confirm the backlog is clear and check that both reporting tables reflect the latest load.

We’ll return to the **weekly Monday schedule** once we confirm that the deployed API allowance and notebook request budget can handle a full week. A week takes at least **14 requests** for both record types, and the checked-in notebook defaults to **10 requests per run**. The initial download and Data Bank export were verified. We’ll use the production catch-up runs to check that the download and both table steps work together. The full-year backfill reconciliation is a separate check.

Thanks,  
Binod
