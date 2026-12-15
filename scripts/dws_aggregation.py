import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, date_format

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    logger.info(">>> 开始执行 DWS 层轻度汇总...")
    spark = SparkSession.builder.appName("DWS_Aggregation").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    dwd_df = spark.table("log_dw.dwd_log_detail")
    dwd_df = dwd_df.withColumn("log_hour", date_format(col("timestamp"), "HH"))

    dws_df = dwd_df.groupBy("log_hour", "thread", "log_level").agg(
        count("*").alias("log_count")
    ).withColumn(
        "is_error_level",
        when(col("log_level").isin("ERROR", "FATAL"), 1).otherwise(0)
    )

    dws_df.show(5, truncate=False)
    dws_df.write.mode("overwrite").saveAsTable("log_dw.dws_log_summary")
    dws_df.write.mode("overwrite").parquet("hdfs:///data/logs/dws/log_summary")
    logger.info("✅ DWS 层宽表构建完成！")
    spark.stop()

if __name__ == "__main__":
    main()

