"""Iceberg compaction and snapshot-retention utility. Run only when stream is stopped."""
from __future__ import annotations
import argparse
import os
from datetime import datetime, timedelta, timezone
from spark_common import create_spark, ensure_tables, table_names


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--compact", action="store_true", help="Rewrite small data files")
    parser.add_argument("--expire-days", type=int, default=7, help="Retain snapshots newer than this many days")
    args = parser.parse_args()
    if not args.compact and args.expire_days < 1:
        parser.error("Use --compact or set --expire-days to a positive integer")

    spark = create_spark("fastag-iceberg-maintenance")
    try:
        ensure_tables(spark)
        names = table_names()
        db = os.getenv("GLUE_DATABASE", "fastag_lakehouse")
        for key in ("bronze", "silver", "gold_toll", "quarantine"):
            full_name = names[key]
            short_name = f"{db}.{full_name.rsplit('.', 1)[-1]}"
            if args.compact:
                print(f"Compacting {short_name}")
                spark.sql(
                    f"CALL glue_catalog.system.rewrite_data_files(" 
                    f"table => '{short_name}', options => map('target-file-size-bytes','67108864'))"
                )
            cutoff = (datetime.now(timezone.utc) - timedelta(days=args.expire_days)).replace(tzinfo=None)
            cutoff_literal = cutoff.strftime("%Y-%m-%d %H:%M:%S")
            print(f"Expiring snapshots for {short_name} older than {cutoff_literal} UTC")
            spark.sql(
                f"CALL glue_catalog.system.expire_snapshots(" 
                f"table => '{short_name}', older_than => TIMESTAMP '{cutoff_literal}')"
            )
        print("Iceberg maintenance completed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
