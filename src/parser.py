from pyspark.sql.functions import regexp_extract, col

def parse_logs(ods_df, regex_pattern):
    dwd_df = ods_df.select(
        regexp_extract('value', regex_pattern, 1).alias('timestamp'),
        regexp_extract('value', regex_pattern, 2).alias('thread'),
        regexp_extract('value', regex_pattern, 3).alias('log_level'),
        regexp_extract('value', regex_pattern, 4).alias('class_info'),
        regexp_extract('value', regex_pattern, 5).alias('message')
    )
    return dwd_df.filter(col("timestamp") != "")
