#!/bin/bash

set -o pipefail -e
export PRELAUNCH_OUT="/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/prelaunch.out"
exec >"${PRELAUNCH_OUT}"
export PRELAUNCH_ERR="/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/prelaunch.err"
exec 2>"${PRELAUNCH_ERR}"
echo "Setting up env variables"
export JAVA_HOME=${JAVA_HOME:-"/home/ung0704/tpcx-ai-team3/runtime/java8"}
export HADOOP_COMMON_HOME=${HADOOP_COMMON_HOME:-"/home/ung0704/tpcx-ai-team3/runtime/hadoop"}
export HADOOP_HDFS_HOME=${HADOOP_HDFS_HOME:-"/home/ung0704/tpcx-ai-team3/runtime/hadoop"}
export HADOOP_CONF_DIR=${HADOOP_CONF_DIR:-"/home/ung0704/tpcx-ai-team3/config/hadoop"}
export HADOOP_YARN_HOME=${HADOOP_YARN_HOME:-"/home/ung0704/tpcx-ai-team3/runtime/hadoop"}
export HADOOP_HOME=${HADOOP_HOME:-"/home/ung0704/tpcx-ai-team3/runtime/hadoop"}
export PATH=${PATH:-"/home/ung0704/tpcx-ai-team3/runtime/java8/bin:/home/ung0704/tpcx-ai-team3/runtime/hadoop/bin:/home/ung0704/tpcx-ai-team3/runtime/hadoop/sbin:/home/ung0704/tpcx-ai-team3/runtime/spark/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games:/usr/local/games:/snap/bin"}
export LANG=${LANG:-"en_US.UTF-8"}
export HADOOP_MAPRED_HOME=${HADOOP_MAPRED_HOME:-"/home/ung0704/tpcx-ai-team3/runtime/hadoop"}
export HADOOP_TOKEN_FILE_LOCATION="/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/appcache/application_1796041929846_0010/container_1796041929846_0010_01_000002/container_tokens"
export CONTAINER_ID="container_1796041929846_0010_01_000002"
export NM_PORT="38931"
export NM_HOST="daeung0704"
export NM_HTTP_PORT="8042"
export LOCAL_DIRS="/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/appcache/application_1796041929846_0010"
export LOCAL_USER_DIRS="/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/"
export LOG_DIRS="/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002"
export USER="ung0704"
export LOGNAME="ung0704"
export HOME="/home/"
export PWD="/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/appcache/application_1796041929846_0010/container_1796041929846_0010_01_000002"
export LOCALIZATION_COUNTERS="0,351115647,0,11,1"
export JVM_PID="$$"
export NM_AUX_SERVICE_mapreduce_shuffle="AAA0+gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
export SPARK_YARN_STAGING_DIR="hdfs://localhost:9000/user/ung0704/.sparkStaging/application_1796041929846_0010"
export PYTHONPATH="$PWD/pyspark.zip:$PWD/py4j-0.10.9.7-src.zip"
export NUMBA_CACHE_DIR="/tmp"
export SPARK_PREFER_IPV6="false"
export CLASSPATH="$PWD:$PWD/__spark_conf__:$PWD/__spark_libs__/*:$PWD/__spark_conf__/__hadoop_conf__"
export SPARK_USER="ung0704"
export MALLOC_ARENA_MAX="4"
echo "Setting up job resources"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/105/py4j-0.10.9.7-src.zip" "py4j-0.10.9.7-src.zip"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/96/sparkts_2.12-0.4.1.jar" "sparkts_2.12-0.4.1.jar"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/101/xgboost4j_2.12-1.5.0.jar" "xgboost4j_2.12-1.5.0.jar"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/103/config-1.4.2.jar" "config-1.4.2.jar"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/104/threeten-extra-0.9.jar" "threeten-extra-0.9.jar"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/97/scallop_2.12-4.1.0.jar" "scallop_2.12-4.1.0.jar"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/99/__spark_conf__.zip" "__spark_conf__"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/98/__spark_libs__7801950900394768775.zip" "__spark_libs__"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/102/akka-actor_2.12-2.5.32.jar" "akka-actor_2.12-2.5.32.jar"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/95/pyspark.zip" "pyspark.zip"
ln -sf -- "/home/ung0704/tpcx-ai-team3/data/yarn/local/usercache/ung0704/filecache/100/xgboost4j-spark_2.12-1.5.0.jar" "xgboost4j-spark_2.12-1.5.0.jar"
echo "Copying debugging information"
# Creating copy of launch script
cp "launch_container.sh" "/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/launch_container.sh"
chmod 640 "/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/launch_container.sh"
# Determining directory contents
echo "ls -l:" 1>"/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/directory.info"
ls -l 1>>"/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/directory.info"
echo "find -L . -maxdepth 5 -ls:" 1>>"/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/directory.info"
find -L . -maxdepth 5 -ls 1>>"/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/directory.info"
echo "broken symlinks(find -L . -maxdepth 5 -type l -ls):" 1>>"/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/directory.info"
find -L . -maxdepth 5 -type l -ls 1>>"/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/directory.info"
echo "Launching container"
exec /bin/bash -c "$JAVA_HOME/bin/java -server -Xmx6144m '-Djava.net.preferIPv6Addresses=false' '-XX:+IgnoreUnrecognizedVMOptions' '--add-opens=java.base/java.lang=ALL-UNNAMED' '--add-opens=java.base/java.lang.invoke=ALL-UNNAMED' '--add-opens=java.base/java.lang.reflect=ALL-UNNAMED' '--add-opens=java.base/java.io=ALL-UNNAMED' '--add-opens=java.base/java.net=ALL-UNNAMED' '--add-opens=java.base/java.nio=ALL-UNNAMED' '--add-opens=java.base/java.util=ALL-UNNAMED' '--add-opens=java.base/java.util.concurrent=ALL-UNNAMED' '--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED' '--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED' '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED' '--add-opens=java.base/sun.nio.cs=ALL-UNNAMED' '--add-opens=java.base/sun.security.action=ALL-UNNAMED' '--add-opens=java.base/sun.util.calendar=ALL-UNNAMED' '--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED' '-Djdk.reflect.useDirectMethodHandle=false' '-Xss128m' -Djava.io.tmpdir=$PWD/tmp '-Dspark.driver.port=39973' '-Dspark.rpc.message.maxSize=1024' -Dspark.yarn.app.container.log.dir=/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002 -XX:OnOutOfMemoryError='kill %p' org.apache.spark.executor.YarnCoarseGrainedExecutorBackend --driver-url spark://CoarseGrainedScheduler@192.168.64.2:39973 --executor-id 1 --hostname daeung0704 --cores 1 --app-id application_1796041929846_0010 --resourceProfileId 0 1>/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/stdout 2>/home/ung0704/tpcx-ai-team3/data/yarn/log/application_1796041929846_0010/container_1796041929846_0010_01_000002/stderr"
