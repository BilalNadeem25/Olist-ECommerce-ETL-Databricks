from pyspark import pipelines as p
from pyspark.sql import functions as f

# Bronze layer
@p.table(name="orders_raw")
def orders_raw():
    return(
        spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", "json") \
            .load("/Volumes/workspace/olist-landing/raw/incoming/orders/") \
                .select(
                    "*",
                    f.col("_metadata.file_path").alias("source_path"),
                    f.current_timestamp().alias("ingestion_timestamp")
                )
    )

# Silver layer
@p.table(name="orders_clean")
@p.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@p.expect("delivered_after_purchase",
          "order_delivered_customer_date IS NULL "
          "OR order_delivered_customer_date >= order_purchase_timestamp"
)
def orders_clean():
    return(
        spark.readStream.table("orders_raw") \
            .select(
                "order_id",
                "customer_id",
                "order_status",
                f.col("order_purchase_timestamp").cast("timestamp").alias("order_purchase_timestamp"),
                f.col("order_approved_at").cast("timestamp").alias("order_approved_at"),
                f.col("order_delivered_carrier_date").cast("timestamp").alias("order_delivered_carrier_date"),
                f.col("order_delivered_customer_date").cast("timestamp").alias("order_delivered_customer_date"),
                f.col("order_estimated_delivery_date").cast("timestamp").alias("order_estimated_delivery_date"),
                "record_type",
                "source_path",
                "ingestion_timestamp"
            )
    )

# AUTO CDC (silver MERGE equivalent)
@p.temporary_view(name="order_changes")
def order_changes():
    return(
        spark.readStream.table("orders_clean") \
            .withColumn("record_seq",
                        f.when(f.col("record_type") == 'update', 1).otherwise(0))
    )

p.create_streaming_table(name="latest_orders")

p.create_auto_cdc_flow(
    target="latest_orders",
    source="order_changes",
    keys=["order_id"],
    sequence_by=f.struct("record_seq","ingestion_timestamp"),
    except_column_list=["record_type", "record_seq", "source_path", "ingestion_timestamp"],
    stored_as_scd_type=1
)

# Gold layer
@p.materialized_view(name="orders_by_status")
def orders_by_status():
    return(
        spark.read.table("latest_orders")
            .groupBy("order_status")
                .agg(f.count("order_id").alias("order_count")
            )
    )

                


    
                