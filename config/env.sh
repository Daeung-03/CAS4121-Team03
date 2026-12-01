#!/usr/bin/env bash
export TPCX_PROJECT_HOME="${TPCX_PROJECT_HOME:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
export JAVA_HOME="$TPCX_PROJECT_HOME/runtime/java8"
export HADOOP_HOME="$TPCX_PROJECT_HOME/runtime/hadoop"
export HADOOP_CONF_DIR="$TPCX_PROJECT_HOME/config/hadoop"
export HADOOP_HEAPSIZE_MAX=512m
export YARN_CONF_DIR="$HADOOP_CONF_DIR"
export SPARK_HOME="$TPCX_PROJECT_HOME/runtime/spark"
export HADOOP_LOG_DIR="$TPCX_PROJECT_HOME/data/system/hadoop-logs"
export YARN_LOG_DIR="$TPCX_PROJECT_HOME/data/system/yarn-logs"
export HADOOP_PID_DIR="$TPCX_PROJECT_HOME/data/system/pids"
export YARN_PID_DIR="$HADOOP_PID_DIR"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH"
