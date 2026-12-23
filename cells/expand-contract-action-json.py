import hashlib
import json
import re
from collections import Counter
from uuid import uuid4

from pyspark.sql import functions as F, types as T

source_table = "sam_contract_actions"
flat_table = "sam_contract_actions_flat"


def text_leaf_schema(schema):
    # Parse arrays as complete JSON strings to preserve their elements and order.
    return T.StructType([
        T.StructField(
            field.name,
            text_leaf_schema(field.dataType)
            if isinstance(field.dataType, T.StructType) and field.dataType.fields
            else T.StringType(),
        )
        for field in schema
    ])


def json_leaves(schema, parent, path=()):
    for field in schema:
        field_path = (*path, field.name)
        field_value = parent.getField(field.name)
        if isinstance(field.dataType, T.StructType):
            yield from json_leaves(field.dataType, field_value, field_path)
        else:
            yield field_path, field_value


def json_column_name(path):
    def snake_case(name):
        name = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
        name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
        return re.sub(r"[^a-zA-Z0-9]+", "_", name).strip("_").lower() or "field"

    return "json_" + "__".join(snake_case(part) for part in path)


def expand_contract_json(spark, source="sam_contract_actions", target="sam_contract_actions_flat"):
    if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (source, target)):
        raise ValueError("Use simple Lakehouse table names for source and target.")
    if source.lower() == target.lower():
        raise ValueError("Use a separate target table for the expanded JSON columns.")

    ddl = "CREATE TABLE"
    if spark.catalog.tableExists(target):
        owned = spark.sql(f"SHOW TBLPROPERTIES {target}").where(
            (F.col("key") == "samgov.flattened_from") & (F.col("value") == source)
        ).take(1)
        if not owned:
            raise RuntimeError(f"{target} exists. Choose a name for a new JSON detail table.")
        ddl = "CREATE OR REPLACE TABLE"

    base = spark.table(source)
    raw = next((name for name in ("raw_action_json", "record_json") if name in base.columns), None)
    if raw is None or "action_key" not in base.columns:
        raise ValueError(f"{source} needs action_key and the raw action JSON column.")

    stage = f"sam_json_columns_{uuid4().hex}"
    case_sensitive = spark.conf.get("spark.sql.caseSensitive")
    base = base.persist()
    try:
        audit = base.agg(
            F.count("*").alias("rows"),
            F.countDistinct("action_key").alias("keys"),
            F.count(F.when(F.col(raw).isNull() | (F.trim(F.col(raw)) == ""), 1)).alias("missing_json"),
        ).first()
        if not audit.rows or audit.rows != audit.keys or audit.missing_json:
            raise RuntimeError(f"Check for empty records or duplicate action keys in {source}: {audit.asDict()}.")

        # SAM.gov can send keys that differ only by case in the same object.
        # Resolve their exact names before assigning unique Delta column names.
        spark.conf.set("spark.sql.caseSensitive", "true")
        json_strings = base.select(raw).rdd.map(lambda row: row[0])
        detected = spark.read.option("mode", "FAILFAST").option("primitivesAsString", True).json(json_strings)
        schema = text_leaf_schema(detected.schema)
        if not schema.fields:
            raise RuntimeError(f"No JSON fields were found in {source}.{raw}.")

        retained = [name for name in base.columns if name != raw]
        parsed = base.select(
            *retained,
            F.from_json(F.col(raw), schema, {"mode": "FAILFAST"}).alias("_sam_json"),
        )
        leaves = list(json_leaves(schema, F.col("_sam_json")))
        names = [json_column_name(path) for path, _ in leaves]
        frequencies = Counter(names)
        used = {name.lower() for name in retained}
        expanded = []
        for (path, value), name in zip(leaves, names):
            if frequencies[name] > 1 or name in used or len(name) > 128:
                digest = hashlib.sha256(json.dumps(path).encode("utf-8")).hexdigest()[:12]
                name = f"{name[:114]}__{digest}"
            if name in used:
                raise RuntimeError(f"Could not assign a unique column name to {path}.")
            used.add(name)
            expanded.append(value.alias(name, metadata={"samgov_json_path": ".".join(path)}))

        parsed.select(*retained, *expanded).createOrReplaceTempView(stage)
        spark.sql(
            f"{ddl} {target} USING DELTA "
            f"TBLPROPERTIES ('samgov.flattened_from' = '{source}') AS SELECT * FROM {stage}"
        )

        result = spark.table(target).agg(
            F.count("*").alias("rows"),
            F.countDistinct("action_key").alias("keys"),
        ).first()
        if result.rows != audit.rows or result.keys != audit.keys:
            raise RuntimeError(f"Reconcile the row and key counts for {target}: {result.asDict()}.")
        notes = {"table": target, "rows": result.rows, "unique_actions": result.keys, "json_columns": len(expanded)}
        print(json.dumps(notes, indent=2))
        return notes
    finally:
        spark.conf.set("spark.sql.caseSensitive", case_sensitive)
        spark.catalog.dropTempView(stage)
        base.unpersist()


if __name__ == "__main__":
    expand_contract_json(spark, source=source_table, target=flat_table)
