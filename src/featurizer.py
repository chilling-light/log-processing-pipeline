from pyspark.sql.functions import col, length, when, regexp_extract
from pyspark.ml.feature import StringIndexer, VectorAssembler

def build_features(dwd_df):
    feat_df = dwd_df.withColumn("is_error", when(col("message").rlike("(?i)Failed|Exception|ERROR|timed out"), 1).otherwise(0))
    feat_df = feat_df.withColumn("duration_ms", regexp_extract(col("message"), r"(?:in|after)\s+(\d+)\s*ms", 1))
    feat_df = feat_df.withColumn("duration_ms", when(col("duration_ms") == "", "0").otherwise(col("duration_ms")).cast("int"))
    feat_df = feat_df.withColumn("msg_length", length(regexp_extract(col("message"), r"([a-zA-Z\s]+)", 1)))
    feat_df = feat_df.withColumn("has_meta_sync", when(col("message").contains("PipeMetaSync") | col("message").contains("CreateRegionGroups"), 1).otherwise(0))

    level_indexer = StringIndexer(inputCol="log_level", outputCol="level_idx", handleInvalid="keep")
    thread_indexer = StringIndexer(inputCol="thread", outputCol="thread_idx", handleInvalid="keep")
    indexed_df = level_indexer.fit(feat_df).transform(feat_df)
    indexed_df = thread_indexer.fit(indexed_df).transform(indexed_df)

    assembler = VectorAssembler(
        inputCols=["level_idx", "thread_idx", "is_error", "duration_ms", "msg_length", "has_meta_sync"],
        outputCol="features"
    )
    return assembler.transform(indexed_df).select("timestamp", "log_level", "thread", "is_error", "duration_ms", "has_meta_sync", "features")
