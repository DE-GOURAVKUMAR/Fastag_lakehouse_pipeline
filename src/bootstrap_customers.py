"""Create the synthetic customer dimension used by the enrichment step."""
from spark_common import create_spark, ensure_tables, ensure_customer_dimension, table_names

if __name__ == "__main__":
    spark = create_spark("fastag-bootstrap-customers")
    try:
        ensure_tables(spark)
        ensure_customer_dimension(spark, force_reload=True)
        count = spark.table(table_names()["customers"]).count()
        print(f"dim_customers ready: {count} synthetic profiles")
    finally:
        spark.stop()
