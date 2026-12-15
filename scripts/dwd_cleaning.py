import json
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, length
import sys, os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.parser import parse_logs

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    logger.info(">>> 开始执行 DWD 层清洗解析...")
    spark = SparkSession.builder.appName("DWD_Cleaning").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    with open('configs/pipeline_config.json', 'r', encoding='utf-8-sig') as f:
        config = json.load(f)

    ods_df = spark.sql("SELECT value FROM log_dw.ods_log_raw WHERE dt='2024-01-12'")
    ods_df = ods_df.withColumn("value", trim(col("value"))).filter(length(col("value")) > 0)

    dwd_df = parse_logs(ods_df, config['dwd']['log_regex'])
    dwd_df = dwd_df.dropna(subset=["timestamp"]) \
                   .fillna({"log_level": "UNKNOWN", "thread": "UNKNOWN", "message": "EMPTY"})

    dwd_df.show(5, truncate=False)
    dwd_df.write.mode("overwrite").saveAsTable("log_dw.dwd_log_detail")
    dwd_df.write.mode("overwrite").parquet("hdfs:///data/logs/dwd/log_detail")
    logger.info("✅ DWD 层高质量明细数据构建完成！")
    spark.stop()

if __name__ == "__main__":
    main()


