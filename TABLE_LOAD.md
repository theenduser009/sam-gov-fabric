# Load the saved SAM.gov pages into a Fabric table

The table `sam_contract_actions` contains one row per SAM.gov contract action. It includes Award and IDV records from the paged JSON already saved in the Lakehouse.

## Run the table job

1. Import [sam-contract-actions-table.ipynb](sam-contract-actions-table.ipynb) to Fabric. You can also paste the [complete Python cell](cells/load-contract-actions-table.py) into a PySpark notebook.
2. Attach the same default Lakehouse that contains `Files/raw/sam/contract-awards/`. Leave `ingested_date` blank for all saved pages, including signed-date backfill and public-update pages. To load one ingestion day, enter the UTC date shown in the raw file path in `YYYY-MM-DD` format.
3. Run the table notebook. It expands `awardSummary` from each saved page, writes the Delta table, and prints the job counts. The table job uses the files already in OneLake and makes zero API calls.
4. In the Lakehouse explorer, refresh **Tables** and open **sam_contract_actions**. Run the same notebook against later ingestion dates to merge additional records. [Fabric Lakehouse and Delta tables](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-and-delta-tables)

## How we identify a unique action

The contract number is the **PIID**. A base award and a modification can have the same PIID. Some orders also use the parent IDV to distinguish contracts. FPDS describes action identity with the PIID, modification, transaction, and referenced PIID where applicable. SAM.gov exposes these in `contractId` along with the subtiers. [FPDS data validation rules](https://www.fpds.gov/downloads/FPDS_V1.5_Data_Validation_rules_document.pdf#page=15) · [SAM.gov response fields](https://open.gsa.gov/api/contract-awards/#api-description)

The table's `action_key` combines these fields in order.

| Component | Source |
| --- | --- |
| Award or IDV | Raw path `record_type`, checked against `coreData.awardOrIDV` when present |
| Contract subtier code | `contractId.subtier.code` |
| Contract number | `contractId.piid` |
| Modification number | `contractId.modificationNumber` |
| Transaction number | `contractId.transactionNumber` |
| Referenced IDV subtier code | `contractId.referencedIDVSubtier.code` |
| Referenced IDV contract number | `contractId.referencedIDVPiid` |

The identifiers stay as strings to preserve values such as `0001`. The job uses `0` for an omitted transaction sequence, the default sequence in the SAM.gov examples. The referenced IDV modification number is retained as an attribute. A correction to it can update the existing action. The original record remains available as `raw_action_json`.

For example, contract `ORDER01` with modification `0` and contract `ORDER01` with modification `P00001` are two actions. Two copies of `ORDER01` with the same full key reconcile to one row. The job ranks copies by SAM.gov's transaction last-modified time, then the ingestion timestamp. A stable file path and row position break ties. Rerunning the same input preserves the row count.

## Expand the full JSON into columns

1. After loading `sam_contract_actions`, paste the [JSON expansion cell](cells/expand-contract-action-json.py) into the same PySpark notebook and run it. The cell reads `raw_action_json` from the table you already loaded.
2. Refresh **Tables** and open **sam_contract_actions_flat**. The job keeps the same action keys and turns the JSON fields found across the source rows into named columns.

| JSON path | Table column |
| --- | --- |
| `contractId.piid` | `json_contract_id__piid` |
| `contractId.subtier.code` | `json_contract_id__subtier__code` |
| `contractId.modificationNumber` | `json_contract_id__modification_number` |
| `awardDetails.dates.dateSigned` | `json_award_details__dates__date_signed` |

The original action keys and typed columns carry over. The expanded scalar fields are text, which preserves identifier formatting. A field that is absent from an action becomes null. Arrays stay in their own JSON-text columns so each source action still produces one row. The base table retains the complete `raw_action_json` for reference.

The job prints the output row count, unique action count, and number of JSON columns. The output row and unique action counts must equal the source action count. Run the cell again after loading another batch to refresh the derived table, including fields found in the new records. The refresh uses a single Delta table replacement so readers see a complete version. [Microsoft Fabric Delta table replacement](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-replace#replace-a-table-with-create-or-replace)

## Job notes and checks

- The raw download and table load are separate steps. The table reflects the pages available when it runs. Check the download's completion receipt and signed-date coverage before calling the full-year backfill complete.
- Run one writer for this Delta table at a time. The job checks the existing schema and action keys before merging and verifies the table's key counts after writing. A missing contract identity or a malformed page stops the job before the merge and reports the source file for investigation.
- The notebook prints `input_page_files`, `input_rows` and `distinct_input_actions` by type, `repeat_copies_in_input`, and `verified_table_rows` by type. Save that output with the Fabric run ID and the ingestion date scope. The final table count includes previous loads. Use the input counts to reconcile the files selected for this run.
- Use the Delta table history to inspect the write. A regular paged search reflects observed records. Changes to the identity itself and deletions need separate reconciliation against SAM.gov's old-ID and deleted-record information. [Inspect Delta table history](https://learn.microsoft.com/en-us/fabric/data-engineering/delta-lake-describe) · [SAM.gov deleted-record guidance](https://open.gsa.gov/api/contract-awards/#deleted-contracts)

Run this query in Spark SQL to check the totals.

```sql
SELECT record_type,
       COUNT(*) AS row_count,
       COUNT(DISTINCT action_key) AS unique_actions
FROM sam_contract_actions
GROUP BY record_type
ORDER BY record_type
```

The two counts should match for each type. To investigate any duplicate key directly, run this query. A clean table returns no rows.

```sql
SELECT action_key, COUNT(*) AS copies
FROM sam_contract_actions
GROUP BY action_key
HAVING COUNT(*) > 1
```
