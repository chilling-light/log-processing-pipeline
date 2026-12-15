from pyspark.sql.functions import col, count

def clean_and_aggregate(dwd_df):
    valid_df = dwd_df.fillna({
        "log_level": "UNKNOWN",
        "thread": "UNKNOWN",
        "message": "EMPTY"
    })
    dws_df = valid_df.groupBy("thread", "log_level").agg(
        count("*").alias("log_count")
    )
    return dws_df
