import json

from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F

# Leave this blank to load all saved pages. Set a UTC date to load one ingestion day.
ingested_date = ""
table_name = "sam_contract_actions"

RAW_FILES = "Files/raw/sam/contract-awards"
KEY_FIELDS = (
    "record_type",
    "contract_subtier_code",
    "piid",
    "modification_number",
    "transaction_number",
    "referenced_idv_subtier_code",
    "referenced_idv_piid",
)
VERSION_FIELDS = (
    "sam_last_modified_at",
    "source_ingested_at",
    "source_file",
    "source_row",
)


def action_key():
    # A JSON array keeps the component boundaries and nulls unambiguous.
    return F.to_json(F.array(*KEY_FIELDS))


def action_rows(pages):
    def text_at(path):
        value = F.trim(F.get_json_object("raw_action_json", path))
        return F.when(value != "", value)

    rows = pages.select(
        "source_file",
        F.posexplode("actions").alias("source_row", "raw_action_json"),
    )
    run_timestamp = F.regexp_extract("source_file", r"/run=(\d{8}T\d{6}Z)-", 1)
    return (
        rows.select(
            F.upper(F.regexp_extract("source_file", r"/record_type=(award|idv)/", 1)).alias("record_type"),
            F.upper(text_at("$.coreData.awardOrIDV")).alias("payload_type"),
            text_at("$.contractId.subtier.code").alias("contract_subtier_code"),
            text_at("$.contractId.piid").alias("piid"),
            text_at("$.contractId.modificationNumber").alias("modification_number"),
            F.coalesce(text_at("$.contractId.transactionNumber"), F.lit("0")).alias("transaction_number"),
            text_at("$.contractId.referencedIDVSubtier.code").alias("referenced_idv_subtier_code"),
            text_at("$.contractId.referencedIDVPiid").alias("referenced_idv_piid"),
            text_at("$.contractId.referencedIDVModificationNumber").alias("referenced_idv_modification_number"),
            text_at("$.coreData.awardOrIDVType.name").alias("action_type"),
            text_at("$.awardDetails.dates.dateSigned").alias("signed_date_text"),
            F.coalesce(
                text_at("$.awardDetails.awardeeData.awardeeHeader.awardeeName"),
                text_at("$.awardDetails.awardeeData.awardeeHeader.legalBusinessName"),
            ).alias("vendor_name"),
            text_at("$.awardDetails.awardeeData.awardeeUEIInformation.uniqueEntityId").alias("vendor_uei"),
            text_at("$.awardDetails.dollars.actionObligation").alias("obligation_text"),
            text_at("$.awardDetails.transactionData.lastModifiedDate").alias("modified_text"),
            F.try_to_timestamp(run_timestamp, F.lit("yyyyMMdd'T'HHmmssX")).alias("source_ingested_at"),
            "source_file",
            "source_row",
            "raw_action_json",
        )
        .withColumn("action_key", action_key())
        .withColumn("signed_date", F.expr("try_cast(substr(signed_date_text, 1, 10) as date)"))
        .withColumn("action_obligation_usd", F.expr("try_cast(obligation_text as decimal(38, 6))"))
        .withColumn("sam_last_modified_at", F.expr("try_cast(modified_text as timestamp)"))
        .drop("signed_date_text", "obligation_text", "modified_text")
    )


def checked_table_counts(table):
    counts = table.groupBy("record_type").agg(
        F.count("*").alias("rows"),
        F.countDistinct("action_key").alias("keys"),
        F.count(F.when(~F.col("action_key").eqNullSafe(action_key()), 1)).alias("invalid_keys"),
    ).collect()
    if any(
        row.record_type not in ("AWARD", "IDV") or row.rows != row.keys or row.invalid_keys
        for row in counts
    ):
        raise RuntimeError("The Delta table contains duplicate or invalid action keys.")
    return {row.record_type: row.rows for row in counts}


def load_contract_actions(spark, files_root=RAW_FILES, ingestion_day="", target="sam_contract_actions"):
    day = ingestion_day or "*"
    page_path = (
        f"{files_root}/ingested_date={day}/run=*/source=json_search/"
        "record_type=*/signed_from=*/signed_to=*/page-*.json"
    )
    pages = spark.read.text(page_path, wholetext=True).select(
        F.input_file_name().alias("source_file"),
        F.from_json("value", "struct<awardSummary:array<string>>").getField("awardSummary").alias("actions"),
    ).persist()

    actions = action_rows(pages).persist()
    by_version = Window.partitionBy("action_key").orderBy(F.struct(*VERSION_FIELDS).desc())
    winners = (
        actions.withColumn("version_rank", F.row_number().over(by_version))
        .where(F.col("version_rank") == 1)
        .drop("version_rank", "payload_type")
        .persist()
    )

    try:
        malformed = pages.where(F.col("actions").isNull()).select("source_file").take(1)
        if malformed:
            raise RuntimeError(f"Expected an awardSummary array in {malformed[0].source_file}.")

        invalid = actions.where(
            ~F.col("record_type").isin("AWARD", "IDV")
            | (F.col("payload_type").isNotNull() & (F.col("payload_type") != F.col("record_type")))
            | F.col("contract_subtier_code").isNull()
            | F.col("piid").isNull()
            | F.col("modification_number").isNull()
            | F.col("source_ingested_at").isNull()
        ).select("source_file", "source_row", "record_type", "contract_subtier_code", "piid", "modification_number").take(1)
        if invalid:
            raise RuntimeError(f"Invalid contract action or source path: {invalid[0].asDict()}")

        raw_counts = {row.record_type: row["count"] for row in actions.groupBy("record_type").count().collect()}
        if not raw_counts:
            raise RuntimeError("The saved API pages contain no contract actions.")
        distinct_counts = {
            row.record_type: row["count"] for row in winners.groupBy("record_type").count().collect()
        }

        if spark.catalog.tableExists(target):
            existing = spark.table(target)
            expected = {field.name: field.dataType for field in winners.schema}
            actual = {field.name: field.dataType for field in existing.schema}
            if actual != expected:
                raise RuntimeError(f"{target} has a different schema. Use a new action table or review its schema.")
            checked_table_counts(existing)

            incoming_version = F.struct(*(F.col(f"incoming.{field}") for field in VERSION_FIELDS))
            existing_version = F.struct(*(F.col(f"existing.{field}") for field in VERSION_FIELDS))
            (
                DeltaTable.forName(spark, target).alias("existing")
                .merge(winners.alias("incoming"), "existing.action_key = incoming.action_key")
                .whenMatchedUpdateAll(condition=incoming_version > existing_version)
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            winners.write.format("delta").mode("errorifexists").saveAsTable(target)

        notes = {
            "table": target,
            "ingestion_date_filter": ingestion_day or "all",
            "input_page_files": pages.count(),
            "input_rows": raw_counts,
            "distinct_input_actions": distinct_counts,
            "repeat_copies_in_input": sum(raw_counts.values()) - sum(distinct_counts.values()),
            "verified_table_rows": checked_table_counts(spark.table(target)),
        }
        print(json.dumps(notes, indent=2, sort_keys=True))
        return notes
    finally:
        winners.unpersist()
        actions.unpersist()
        pages.unpersist()


if __name__ == "__main__":
    load_contract_actions(spark, ingestion_day=ingested_date, target=table_name)
