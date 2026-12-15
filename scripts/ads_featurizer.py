import logging
from pyspark.sql import SparkSession
import sys, os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.featurizer import build_features

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    logger.info(">>> 开始执行 ADS 层特征工程...")
    spark = SparkSession.builder.appName("ADS_Featurizer").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    dwd_df = spark.table("log_dw.dwd_log_detail")
    ads_df = build_features(dwd_df)
    ads_df.show(5, truncate=False)
    
    output_path = "hdfs:///data/logs/ads/ml_features"
    ads_df.write.mode("overwrite").parquet(output_path)
    logger.info("✅ ADS 层特征数据集输出完成！")
    spark.stop()

if __name__ == "__main__":
    main()

