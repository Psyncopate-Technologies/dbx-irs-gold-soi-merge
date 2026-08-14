# Checks whether the lineage table contains any BRONZE_COMPLETE records not yet
# processed by the silver pipeline (silver_status IS NULL).  Sets the DAB task value
# "pending_silver" to True or False so the downstream condition gate can decide
# whether to trigger the silver job.
#
# Pass --config-path /Volumes/.../config.yaml as the only argument (same
# convention as the other bronze tasks).

import os
import sys
import re

from pyspark.sql import SparkSession

try:
    _script_dir = os.path.dirname(os.path.abspath(__file__))
except NameError:
    import inspect
    _script_dir = os.path.dirname(os.path.abspath(
        inspect.getfile(inspect.currentframe())
    ))
sys.path.insert(0, _script_dir)


def _load_lineage_table() -> str:
    import argparse
    import yaml
    p = argparse.ArgumentParser(add_help=False)
    p.add_argument("--config-path", required=True)
    args, _ = p.parse_known_args()

    with open(args.config_path) as f:
        content = f.read()
    m = re.search(r"hfhi-irs-([^/.]+)", args.config_path)
    if m:
        content = content.replace("{env}", m.group(1))
    cfg = yaml.safe_load(content) or {}
    table = cfg.get("lineage_table")
    if not table:
        raise ValueError("lineage_table not set in config.yaml")
    table_clean = str(table).replace("`", "")
    if "." not in table_clean:
        return table_clean
    catalog, rest = table_clean.split(".", 1)
    return f"`{catalog}`.{rest}"


def _set_task_value(spark, key: str, value) -> None:
    try:
        from pyspark.dbutils import DBUtils as _DBUtils
        _DBUtils(spark).jobs.taskValues.set(key=key, value=value)
    except Exception:
        pass


def main():
    lineage_table = _load_lineage_table()
    spark = SparkSession.builder.getOrCreate()

    try:
        pending = (
            spark.table(lineage_table)
            .filter("bronze_status = 'BRONZE_COMPLETE' AND silver_status IS NULL")
            .limit(1)
            .count()
        )
    except Exception as exc:
        # Treat a missing or unreadable table as "nothing pending" — silver
        # running on an empty/absent lineage table would be a no-op anyway.
        print(f"WARNING: could not read {lineage_table.replace('`', '')}: {exc}. Assuming no pending records.")
        pending = 0

    has_pending = pending > 0
    print(f"Pending silver records: {'yes' if has_pending else 'none'}")
    _set_task_value(spark, "pending_silver", "true" if has_pending else "false")


if __name__ == "__main__":
    main()
