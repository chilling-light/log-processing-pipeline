-- ODS 层：构建 Hive 外部表映射，保持数据原貌
CREATE DATABASE IF NOT EXISTS log_dw LOCATION '/user/hive/warehouse/log_dw.db';
USE log_dw;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_log_raw (
    value STRING COMMENT '原始日志单行文本'
)
COMMENT 'ODS层：IoTDB原始日志'
PARTITIONED BY (dt STRING COMMENT '日期分区')
ROW FORMAT DELIMITED 
FIELDS TERMINATED BY '\n' 
STORED AS TEXTFILE 
LOCATION '/data/logs/ods/raw/';

ALTER TABLE ods_log_raw ADD IF NOT EXISTS PARTITION (dt='2024-01-12') LOCATION '/data/logs/ods/raw/dt=2024-01-12/';
