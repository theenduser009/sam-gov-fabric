# Query SAM.gov data in Microsoft Fabric

Use this guide to read the SAM.gov reporting tables in a Fabric notebook or in the Lakehouse SQL analytics endpoint. Both methods query data already loaded into the Lakehouse. You can run these examples without starting the ingestion notebook or pipeline.

## Find the Lakehouse and tables

1. Sign in to Microsoft Fabric with your work account and open the `WS_BD_ANALYTICS` workspace.
2. Open the `LH_SAM_GOV` Lakehouse. In the Lakehouse explorer, expand **Tables → dbo**.
3. Confirm you can see `sam_contract_actions` and `sam_contract_actions_flat`. If you can open the workspace but cannot see or query the tables, ask the workspace owner for read access through the method you plan to use. Notebook access and SQL endpoint access can be granted separately.

| Table | Use it for |
| --- | --- |
| `dbo.sam_contract_actions_flat` | Start here for reporting. It contains one row per contract action, the standard reporting columns, and additional columns expanded from the source JSON. |
| `dbo.sam_contract_actions` | Use this for the same contract actions with the standard reporting columns and the original record in `raw_action_json`. |
| `dbo.sam_award_idv` | This table also appears in the Lakehouse. Inspect its columns and confirm its source and row definition with the data owner before combining its results with the action tables. |

## Option 1. Run Spark SQL in a Fabric notebook

1. In `WS_BD_ANALYTICS`, select **New item → Notebook**. You can also open an existing notebook you use for analysis.
2. Open **Data items** on the left and select **Add data items → Existing data sources**. Select the `LH_SAM_GOV` Lakehouse. If it is already attached, use the existing entry. Set it as the **default Lakehouse** using the pin or Lakehouse menu.
3. Confirm the notebook explorer shows **LH_SAM_GOV → Tables → dbo → sam_contract_actions_flat**. If you changed the default Lakehouse and the running session still points to the previous one, restart the Spark session before querying.
4. In a **PySpark** notebook, add a code cell with `%%sql` as the first line. Paste one example per cell and select **Run cell**. If the cell language is already **Spark SQL**, paste just the SQL below the `%%sql` line.

### Preview the latest signed actions

```sql
%%sql
SELECT
    record_type,
    piid,
    modification_number,
    transaction_number,
    signed_date,
    vendor_name,
    vendor_uei,
    action_obligation_usd,
    referenced_idv_piid
FROM LH_SAM_GOV.dbo.sam_contract_actions_flat
ORDER BY signed_date DESC, piid, modification_number, transaction_number
LIMIT 25;
```

### Count Awards and IDVs and check the newest loaded rows

```sql
%%sql
SELECT
    record_type,
    COUNT(*) AS action_rows,
    COUNT(DISTINCT action_key) AS unique_actions,
    MIN(signed_date) AS first_signed_date,
    MAX(signed_date) AS latest_signed_date,
    MAX(source_ingested_at) AS latest_source_ingested_at
FROM LH_SAM_GOV.dbo.sam_contract_actions_flat
GROUP BY record_type
ORDER BY record_type;
```

### See all available columns

```sql
%%sql
DESCRIBE TABLE LH_SAM_GOV.dbo.sam_contract_actions_flat;
```

Use the column list to identify additional fields from the JSON. For example, the expansion job can produce `json_contract_id__piid` and `json_award_details__dates__date_signed`. For filtering or calculations, start with the standard typed columns such as `signed_date` and `action_obligation_usd`.

## Option 2. Run T-SQL in the SQL analytics endpoint

1. In `WS_BD_ANALYTICS`, open the **SQL analytics endpoint** named `LH_SAM_GOV`. It is the SQL item beneath the Lakehouse in the workspace view. If you are already in the Lakehouse, switch from **Lakehouse** to **SQL analytics endpoint** from the item view selector.
2. In the endpoint explorer, confirm you are in `LH_SAM_GOV` and expand **Schemas → dbo → Tables**. Select **New SQL query**.
3. Paste one example into the query editor and select **Run**. Results appear below the editor. The endpoint uses T-SQL, so use `TOP` for a preview and omit the notebook’s `%%sql` line.

### Preview the latest signed actions

```sql
SELECT TOP (25)
    record_type,
    piid,
    modification_number,
    transaction_number,
    signed_date,
    vendor_name,
    vendor_uei,
    action_obligation_usd,
    referenced_idv_piid
FROM dbo.sam_contract_actions_flat
ORDER BY signed_date DESC, piid, modification_number, transaction_number;
```

### Count Awards and IDVs for a signed-date range

This example uses the project’s historical window. Change the two dates for a different period.

```sql
SELECT
    record_type,
    COUNT_BIG(*) AS action_rows,
    MIN(signed_date) AS first_signed_date,
    MAX(signed_date) AS latest_signed_date,
    MAX(source_ingested_at) AS latest_source_ingested_at
FROM dbo.sam_contract_actions_flat
WHERE signed_date >= DATEFROMPARTS(2025, 11, 20)
  AND signed_date <= DATEFROMPARTS(2026, 11, 19)
GROUP BY record_type
ORDER BY record_type;
```

### See all available columns

```sql
SELECT
    ORDINAL_POSITION,
    COLUMN_NAME,
    DATA_TYPE
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = 'dbo'
  AND TABLE_NAME = 'sam_contract_actions_flat'
ORDER BY ORDINAL_POSITION;
```

## Read the results

- `record_type` is `AWARD` or `IDV`. `piid` is the contract number. The same contract number can appear on multiple rows because separate modifications and transactions are separate actions.
- `signed_date` is when the action was signed. `source_ingested_at` is the UTC time of the source download. A newly loaded update may have an older signed date. The newest timestamp shows the most recent loaded row in the query, while the ingestion receipt shows whether the download caught up.
- `action_obligation_usd` is the obligation for that action. Filter to the record type and signed-date range you intend to report before calculating an obligation total.
- If a new load is visible in the notebook but the endpoint still shows older results, give the endpoint time to synchronize and rerun the same query. If the base table is current but the flat table is older in both tools, check with the owner that the flat-table refresh ran.
