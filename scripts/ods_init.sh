#!/bin/bash
set -e
echo ">>> [1/2] ?????? HDFS..."
hdfs dfs -mkdir -p /data/logs/ods/raw/dt=2024-01-12
hdfs dfs -put -f /root/label3.log /data/logs/ods/raw/dt=2024-01-12/
echo ">>> [2/2] ?? Hive ?????..."
hive -f sql/ods_create_table.sql
echo "? ODS ??????"
