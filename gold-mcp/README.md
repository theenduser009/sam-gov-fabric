# SourceAmerica Data MCP

## Gold Warehouse server

`gold_server.py` is the SourceAmerica-owned MCP service for Data Services. It queries approved Fabric Gold Warehouse views using the signed-in user's Entra permissions.

| Tool | What it does |
| --- | --- |
| `list_gold_datasets` | Lists the datasets Data Services has configured for MCP. |
| `describe_gold_dataset` | Shows the source view, what one row represents, the count definition, and approved groupings. |
| `count_gold_entities` | Counts distinct entities for a snapshot, with optional grouping and as-of date. Returns the effective snapshot date and indicates when grouped results were truncated. |

### Configure the first view

Copy this folder to your work computer. Keep the filled-in Warehouse settings in your local project configuration.

1. Install Python 3.12, Microsoft ODBC Driver 18 for SQL Server, and the packages in `requirements.txt` in a virtual environment. Allow TCP 1433 from the service to the Warehouse.
2. Copy `gold_datasets.example.json` and replace the sample with the approved Gold view. Enter the exact schema, view, and column names. Use an entity identifier and a snapshot column of SQL type `DATE`. The view applies any approved inclusion rules, such as active producing status. Add only valid grouping keys.
3. Give the test users permission to connect to the Warehouse and `SELECT` on that view. Find a known SQL result to compare and test with another user whose access differs.

| Setting | Value |
| --- | --- |
| `GOLD_TENANT_ID` | SourceAmerica's Microsoft Entra tenant ID. |
| `GOLD_SQL_HOST` | Host from the Warehouse SQL connection string, ending in `.datawarehouse.fabric.microsoft.com`. |
| `GOLD_SQL_DATABASE` | Exact Warehouse database name for the SQL connection. |
| `GOLD_DATASETS_FILE` | Absolute path to the approved view configuration file. |

### Verify one Gold view from your work computer

In the Gold Warehouse SQL editor, use your SourceAmerica account to get the latest snapshot date and distinct count. Substitute your approved view and column names.

```sql
SELECT [SnapshotDate], COUNT_BIG(DISTINCT [EntityID]) AS entity_count
FROM [schema_name].[view_name]
WHERE [SnapshotDate] = (SELECT MAX([SnapshotDate]) FROM [schema_name].[view_name])
GROUP BY [SnapshotDate];
```

Open PowerShell in this project folder. Install Azure CLI and the x64 ODBC driver for x64 Python if your work computer needs them. Copy the example configuration and edit it with the same view and columns. Choose a dataset key that matches the data, or keep `active_npas` for an NPA dataset.

```powershell
Copy-Item .\gold_datasets.example.json .\gold_datasets.json
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:GOLD_TENANT_ID = '<SourceAmerica tenant GUID>'
$env:GOLD_SQL_HOST = '<Gold Warehouse SQL hostname>'
$env:GOLD_SQL_DATABASE = '<exact Warehouse database name>'
$env:GOLD_DATASETS_FILE = (Resolve-Path .\gold_datasets.json).Path
az login --tenant $env:GOLD_TENANT_ID --allow-no-subscriptions
.\.venv\Scripts\python.exe .\gold_server.py --check active_npas
```

The check passes when it reports `ok` and the source view, snapshot date, and count match your SQL result. A `no_snapshot` result means the user has no visible snapshot. For connection errors, confirm the same work account can query the view in Fabric and use `Test-NetConnection $env:GOLD_SQL_HOST -Port 1433` to check network access from the computer.

### Connect a local MCP client

Set the client's stdio command to the virtual environment's Python interpreter and pass the absolute path to `gold_server.py` as its argument. Pass the same four environment settings to that process. Ask the client to list datasets, then count entities in the approved dataset. Compare its result and snapshot date with the command-line check.

### Host for Data Services

Run `python gold_server.py --remote` on an approved SourceAmerica-managed HTTPS host with the same ODBC driver and settings. Route `/mcp` and its OAuth discovery path to the application. Its internal port defaults to `8765`. Preserve the public host and forward the `Authorization` header. Use a registered Entra MCP API app and a preregistered OAuth client.

1. Set the MCP API app to issue v2 access tokens and expose the delegated scope `api://<mcp-app-id>/gold.read`. Grant the approved client access to that scope. Require Enterprise application assignment and assign the Data Services group.
2. Add **Azure SQL Database** delegated `user_impersonation` permission to the MCP API app and grant consent. The server exchanges the caller's MCP API token for a delegated SQL token so Gold Warehouse applies that user's permissions.
3. Set `GOLD_MCP_PUBLIC_URL` to the full HTTPS `/mcp` endpoint, `GOLD_MCP_APP_ID` to the API app ID, and `GOLD_MCP_CLIENT_ID` to the OAuth client's app ID. Supply `GOLD_MCP_APP_SECRET` through the host's secret settings. Set `GOLD_MCP_PORT` if the host expects a different internal port.
4. Verify a supported client can authenticate with the approved Entra registration. Test discovery, an authorized Gold read, and a denied Gold read against the deployed endpoint before sharing it with the team.

[Warehouse SQL connectivity](https://learn.microsoft.com/fabric/data-warehouse/connectivity) · [SQL permissions](https://learn.microsoft.com/fabric/data-warehouse/sql-granular-permissions) · [Delegated Warehouse authentication](https://learn.microsoft.com/fabric/workload-development-kit/fabric-data-plane)

