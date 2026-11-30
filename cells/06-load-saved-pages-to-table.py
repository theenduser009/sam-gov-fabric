# Run this cell in the PySpark notebook with the target Lakehouse attached as default.
import json
from datetime import date
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

table_name = "sam_award_idv"
# Blank selects the newest ingestion date with pages, as in the preview cell.
ingested_date = globals().get("preview_ingested_date", "")
files_root = Path("/lakehouse/default/Files")


def read_saved_records(files_root, ingested_date):
    root = files_root / "raw/sam/contract-awards"
    if ingested_date:
        selected_date = date.fromisoformat(ingested_date)
        folders = [root / f"ingested_date={selected_date.isoformat()}"]
    else:
        folders = sorted(root.glob("ingested_date=*"), reverse=True)

    for folder in folders:
        pages = sorted(folder.glob(
            "run=*/source=json_search/record_type=*/signed_from=*/signed_to=*/page-*.json"
        ))
        if pages:
            break
    else:
        raise ValueError("No saved SAM.gov pages found for that ingestion date in the default Lakehouse.")

    loaded_date = date.fromisoformat(folder.name.split("=", 1)[1])
    records = []
    for page in pages:
        source_file = page.relative_to(files_root).as_posix()
        record_type = page.parents[2].name.split("=", 1)[1].upper()
        page_records = json.loads(page.read_text(encoding="utf-8")).get("awardSummary")
        if record_type not in ("AWARD", "IDV") or not isinstance(page_records, list):
            raise ValueError(f"Unexpected SAM.gov page format in {source_file}")
        for index, record in enumerate(page_records):
            if not isinstance(record, dict):
                raise ValueError(f"Expected a SAM.gov record object in {source_file} at index {index}")
            records.append((loaded_date, record_type, source_file, index, json.dumps(record, ensure_ascii=False)))
    if not records:
        raise ValueError("The matching SAM.gov pages contain no Award or IDV rows.")
    return records, pages


records, pages = read_saved_records(files_root, ingested_date)
source = spark.createDataFrame(records, """
    ingested_date DATE, record_type STRING, source_file STRING,
    source_row_index INT, record_json STRING
""")
source = source.select(
    "record_type",
    F.get_json_object("record_json", "$.contractId.piid").alias("contract_number"),
    F.expr("try_cast(get_json_object(record_json, '$.awardDetails.dates.dateSigned') AS DATE)").alias("signed_date"),
    F.get_json_object("record_json", "$.awardeeData.awardeeHeader.legalBusinessName").alias("vendor"),
    F.expr("try_cast(get_json_object(record_json, '$.awardDetails.dollars.actionObligation') AS DECIMAL(38,2))")
     .alias("obligated_usd"),
    "ingested_date", "source_file", "source_row_index", "record_json",
)

key_columns = ["source_file", "source_row_index"]
if spark.catalog.tableExists(table_name):
    target = DeltaTable.forName(spark, table_name)
    existing = target.toDF()
    changed = existing.alias("t").join(source.alias("s"), key_columns).where(
        ~F.col("t.record_json").eqNullSafe(F.col("s.record_json"))
    ).limit(1).count()
    if changed:
        raise ValueError("A previously loaded source page changed at the same path. Review the page before reloading.")

    (target.alias("t").merge(source.alias("s"),
        "t.source_file = s.source_file AND t.source_row_index = s.source_row_index")
        .whenNotMatchedInsertAll().execute())
else:
    source.write.format("delta").mode("errorifexists").saveAsTable(table_name)

loaded = spark.table(table_name).join(source.select(*key_columns), key_columns, "left_semi")
counts = loaded.groupBy("record_type").count().orderBy("record_type").collect()
if sum(row["count"] for row in counts) != len(records):
    raise RuntimeError("The table count for the selected source rows differs from the saved file count.")

print(f"{table_name} | {records[0][0]} | {len(pages)} files | {len(records)} verified rows")
for row in counts:
    print(f"{row['record_type']}: {row['count']:,}")
