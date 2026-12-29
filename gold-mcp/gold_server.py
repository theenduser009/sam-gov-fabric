"""SourceAmerica-owned, read-only MCP server for approved Fabric Gold Warehouse views."""

import argparse
import asyncio
import json
import logging
import os
import re
import struct
from contextlib import closing
from datetime import date
from pathlib import Path
from typing import Annotated, Callable
from uuid import UUID

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, TypeAdapter


log = logging.getLogger("sourceamerica.gold")
Identifier = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z_][a-zA-Z_0-9]{0,127}$")]
Labels = Annotated[str, StringConstraints(min_length=1, max_length=500)]
Limit = Annotated[int, Field(ge=1, le=100)]
SQL_SCOPE = "https://database.windows.net/.default"
FABRIC_SQL_HOST = re.compile(r"[a-zA-Z0-9.-]+\.datawarehouse\.fabric\.microsoft\.com\Z")


class Dataset(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: Labels
    grain: Labels
    count_description: Labels
    schema_name: Identifier
    view_name: Identifier
    entity_key: Identifier
    snapshot_column: Identifier
    dimensions: dict[Identifier, Identifier] = Field(default_factory=dict)

    @property
    def source(self) -> str:
        return f"{self.schema_name}.{self.view_name}"


def load_datasets(path: Path) -> dict[str, Dataset]:
    datasets = TypeAdapter(dict[Identifier, Dataset]).validate_json(path.read_bytes())
    if not datasets:
        raise ValueError("Configure at least one approved Gold Warehouse view.")
    return datasets


def warehouse_connection(host: str, database: str, access_token: Callable[[], str]) -> Callable:
    """Build a connection factory that authenticates each call independently."""
    import pyodbc

    if not FABRIC_SQL_HOST.fullmatch(host):
        raise ValueError("Use the Fabric Warehouse SQL hostname from its SQL connection string.")
    if not database or not database.isprintable():
        raise ValueError("Set the exact Fabric Warehouse database name.")
    pyodbc.pooling = False
    database_value = "{" + database.replace("}", "}}") + "}"
    connection_string = (
        f"Driver={{ODBC Driver 18 for SQL Server}};Server=tcp:{host},1433;"
        f"Database={database_value};Encrypt=yes;TrustServerCertificate=no;"
    )

    def connect():
        token_bytes = access_token().encode("utf-16-le")
        token = struct.pack("<I", len(token_bytes)) + token_bytes
        connection = pyodbc.connect(connection_string, attrs_before={1256: token}, timeout=10)
        connection.timeout = 30
        return connection

    return connect


def read_count(connection, dataset: Dataset, group_by: str | None, as_of: date | None, limit: int) -> dict:
    view = f"[{dataset.schema_name}].[{dataset.view_name}]"
    snapshot = f"[{dataset.snapshot_column}]"
    key = f"[{dataset.entity_key}]"
    # All SQL identifiers come from validated server configuration. Tool input dates are parameters.
    snapshot_sql = f"SELECT MAX({snapshot}) FROM {view}"
    if as_of is not None:
        snapshot_sql += f" WHERE {snapshot} <= ?"

    with closing(connection.cursor()) as cursor:
        selected = cursor.execute(snapshot_sql, *((as_of,) if as_of else ())).fetchone()[0]
        if selected is None:
            return {"snapshot_date": None, "status": "no_snapshot", "rows": [], "truncated": False}

        if group_by is None:
            sql = f"SELECT COUNT_BIG(DISTINCT {key}) FROM {view} WHERE {snapshot} = ?"
            count = int(cursor.execute(sql, selected).fetchone()[0])
            rows = [{"count": count}]
        else:
            dimension = f"[{dataset.dimensions[group_by]}]"
            sql = (
                f"SELECT TOP ({limit + 1}) {dimension}, COUNT_BIG(DISTINCT {key}) AS [entity_count] "
                f"FROM {view} WHERE {snapshot} = ? GROUP BY {dimension} "
                f"ORDER BY [entity_count] DESC, {dimension} ASC"
            )
            rows = [
                {"group": None if row[0] is None else str(row[0]), "count": int(row[1])}
                for row in cursor.execute(sql, selected).fetchall()
            ]

    return {
        "snapshot_date": selected.isoformat(),
        "status": "ok",
        "rows": rows[:limit],
        "truncated": len(rows) > limit,
    }


def create_server(datasets: dict[str, Dataset], connect: Callable, **settings) -> FastMCP:
    mcp = FastMCP(
        "SourceAmerica Gold Warehouse",
        instructions=(
            "Read-only access to approved Gold Warehouse datasets. Use the dataset metadata to explain "
            "what each count means. Report the effective snapshot date and whether results are truncated. "
            "Grouped distinct counts can overlap when one entity is in multiple groups."
        ),
        json_response=True,
        stateless_http=True,
        **settings,
    )
    readonly = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)

    def resolve(dataset: str) -> Dataset:
        if dataset not in datasets:
            raise ToolError("Unknown dataset. Use list_gold_datasets to discover the approved datasets.")
        return datasets[dataset]

    def query_count(item: Dataset, group_by: str | None, as_of: date | None, limit: int) -> dict:
        with closing(connect()) as connection:
            return read_count(connection, item, group_by, as_of, limit)

    @mcp.tool(annotations=readonly)
    def list_gold_datasets() -> dict[str, object]:
        """List datasets available through this Gold Warehouse connection."""
        return {"datasets": [{"id": key, "description": item.description} for key, item in datasets.items()]}

    @mcp.tool(annotations=readonly)
    def describe_gold_dataset(dataset: str) -> dict[str, object]:
        """Describe an approved dataset's source view, grain, distinct count, and grouping options."""
        item = resolve(dataset)
        return {
            "dataset": dataset,
            "source": item.source,
            "description": item.description,
            "grain": item.grain,
            "count_description": item.count_description,
            "grouping_options": sorted(item.dimensions),
        }

    @mcp.tool(annotations=readonly)
    async def count_gold_entities(
        dataset: str,
        group_by: str | None = None,
        as_of: date | None = None,
        limit: Limit = 50,
    ) -> dict[str, object]:
        """Count distinct entities for the latest snapshot on or before as_of, optionally grouped."""
        item = resolve(dataset)
        if group_by is not None and group_by not in item.dimensions:
            raise ToolError("Unsupported grouping. Use describe_gold_dataset to see the approved options.")
        try:
            result = await asyncio.to_thread(query_count, item, group_by, as_of, limit)
        except Exception as error:
            log.warning("Gold read failed for dataset %s (%s)", dataset, type(error).__name__)
            raise ToolError("The Gold query failed. Check your Warehouse access and contact Data Services if it persists.") from None
        log.info("Gold read completed for dataset %s with status %s", dataset, result["status"])
        return {
            "dataset": dataset,
            "source": item.source,
            "count_description": item.count_description,
            "as_of": as_of.isoformat() if as_of else None,
            "group_by": group_by,
            **result,
        }

    return mcp


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--remote", action="store_true", help="Require Entra OAuth and serve Streamable HTTP.")
    mode.add_argument("--check", metavar="DATASET", help="Check one configured dataset using your Azure CLI sign-in.")
    args = parser.parse_args()
    datasets = load_datasets(Path(os.environ["GOLD_DATASETS_FILE"]))
    if args.check is not None and args.check not in datasets:
        parser.error("--check requires a dataset key from GOLD_DATASETS_FILE")
    tenant = str(UUID(os.environ["GOLD_TENANT_ID"]))
    if args.remote:
        from gold_entra import remote_auth

        get_token, settings = remote_auth(tenant)
    else:
        from azure.identity import AzureCliCredential

        credential = AzureCliCredential(tenant_id=tenant)

        def get_token():
            return credential.get_token(SQL_SCOPE).token

        settings = {}

    connect = warehouse_connection(os.environ["GOLD_SQL_HOST"], os.environ["GOLD_SQL_DATABASE"], get_token)
    if args.check is not None:
        item = datasets[args.check]
        try:
            with closing(connect()) as connection:
                result = read_count(connection, item, group_by=None, as_of=None, limit=1)
        except Exception as error:
            detail = type(error).__name__
            code = str(error.args[0]) if error.args else ""
            if re.fullmatch(r"[0-9A-Z]{5}", code):
                detail += f" {code}"
            parser.exit(1, f"Gold check failed ({detail}). Verify the Azure CLI sign-in, SQL settings, and view access.\n")
        print(json.dumps({"dataset": args.check, "source": item.source, **result}, indent=2))
        raise SystemExit(0 if result["status"] == "ok" else 2)

    server = create_server(datasets, connect, **settings)
    server.run(transport="streamable-http" if args.remote else "stdio")


if __name__ == "__main__":
    main()
