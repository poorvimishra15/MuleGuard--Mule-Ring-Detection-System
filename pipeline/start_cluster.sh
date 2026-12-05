#!/usr/bin/env bash
# start_cluster.sh -- bring up every service this machine can run.
#
#   bash pipeline/start_cluster.sh          # everything available
#   bash pipeline/start_cluster.sh hive     # just Hive (needs no downloads)
#   bash pipeline/start_cluster.sh kafka    # just Kafka (needs Docker)
#   bash pipeline/start_cluster.sh hdfs     # just HDFS (needs Hadoop installed)
#   bash pipeline/start_cluster.sh stop     # shut everything down
#
# Hive is the interesting one: the Metastore and HiveServer2 jars ship inside
# PySpark, so a real Hive service needs no Hive download at all.

set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
ROOT="$PWD"
WAREHOUSE="$ROOT/warehouse"
LOGS="$ROOT/warehouse/_logs"
mkdir -p "$LOGS"

SPARK_HOME_PY="$(python3 -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))' 2>/dev/null)"
[ -z "$SPARK_HOME_PY" ] && { echo "pyspark not installed: pip install -r requirements-pipeline.txt"; exit 1; }

port_open() { python3 -c "
import socket,sys
s=socket.socket(); s.settimeout(1)
sys.exit(0 if s.connect_ex(('127.0.0.1',$1))==0 else 1)"; }

wait_port() {  # wait_port <port> <seconds> <label>
  for _ in $(seq 1 "$2"); do
    port_open "$1" && { echo "   OK  $3 is listening on :$1"; return 0; }
    sleep 1
  done
  echo "   XX  $3 did not come up on :$1 -- see $LOGS"
  return 1
}

# --------------------------------------------------------------------------- #
start_hive() {
  echo "-> Hive Metastore (:9083) + HiveServer2 (:10000)"

  # The metastore config carries absolute paths, so generate it for this
  # checkout rather than shipping one with someone else's home directory.
  mkdir -p pipeline/hive-conf
  cat > pipeline/hive-conf/hive-site.xml <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:derby:;databaseName=$WAREHOUSE/hms_db;create=true</value></property>
  <property><name>javax.jdo.option.ConnectionDriverName</name>
    <value>org.apache.derby.jdbc.EmbeddedDriver</value></property>
  <property><name>hive.metastore.warehouse.dir</name>
    <value>$WAREHOUSE/hive</value></property>
  <property><name>datanucleus.schema.autoCreateAll</name><value>true</value></property>
  <property><name>hive.metastore.schema.verification</name><value>false</value></property>
  <property><name>hive.metastore.event.db.notification.api.auth</name><value>false</value></property>
</configuration>
XML

  if port_open 9083; then
    echo "   -- :9083 already in use, assuming the Metastore is up"
  else
    # -Dlog4j2.contextSelector: Hive's bundled log4j2 config asks for async
    # loggers, whose disruptor jar is not in PySpark. Force the sync selector.
    nohup java \
      -Dderby.system.home="$WAREHOUSE" \
      -Dlog4j2.contextSelector=org.apache.logging.log4j.core.selector.ClassLoaderContextSelector \
      -cp "pipeline/hive-conf:$SPARK_HOME_PY/jars/*" \
      org.apache.hadoop.hive.metastore.HiveMetaStore -p 9083 \
      > "$LOGS/metastore.log" 2>&1 &
    wait_port 9083 90 "Hive Metastore"
  fi

  if port_open 10000; then
    echo "   -- :10000 already in use, assuming HiveServer2 is up"
  else
    nohup "$SPARK_HOME_PY/bin/spark-submit" --master 'local[2]' \
      --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 \
      --conf spark.hadoop.hive.metastore.uris=thrift://localhost:9083 \
      --conf spark.sql.warehouse.dir="$WAREHOUSE/hive" \
      --conf spark.sql.hive.thriftServer.singleSession=true \
      --conf spark.ui.enabled=false \
      spark-internal > "$LOGS/thriftserver.log" 2>&1 &
    wait_port 10000 120 "HiveServer2"
  fi

  echo "   Register the tables into it:"
  echo "     python pipeline/spark_batch.py --skip-warehouse --metastore-uri thrift://localhost:9083"
  echo "   Then query from outside Spark:"
  echo "     $SPARK_HOME_PY/bin/beeline -u jdbc:hive2://localhost:10000 -e 'SHOW TABLES IN muleguard;'"
}

start_kafka() {
  echo "-> Apache Kafka (:9092)"
  if ! command -v docker >/dev/null 2>&1; then
    echo "   XX  docker not found. Install Docker, then re-run. See RUNBOOK.md Gap 1."
    return 1
  fi
  ( cd pipeline && docker compose up -d ) || return 1
  wait_port 9092 90 "Kafka broker"
  ( cd pipeline && docker compose logs init-topics 2>/dev/null | tail -4 )
}

start_hdfs() {
  echo "-> Hadoop HDFS (:9000 / :9870)"
  if ! command -v hdfs >/dev/null 2>&1; then
    echo "   XX  hdfs not on PATH. Install Hadoop 3.3.6. See RUNBOOK.md Gap 2."
    return 1
  fi
  if port_open 9000; then
    echo "   -- :9000 already in use, assuming HDFS is up"
  else
    start-dfs.sh || return 1
    wait_port 9000 60 "NameNode RPC"
  fi
  hdfs dfs -mkdir -p /muleguard/raw /muleguard/warehouse 2>/dev/null
  echo "   NameNode UI: http://localhost:9870"
  echo "   Load the ledger and rebuild onto HDFS:"
  echo "     hdfs dfs -put -f data/raw/unified_banking_transactions.csv.gz /muleguard/raw/"
  echo "     python pipeline/spark_batch.py \\"
  echo "       --input hdfs://localhost:9000/muleguard/raw/unified_banking_transactions.csv.gz \\"
  echo "       --warehouse hdfs://localhost:9000/muleguard/warehouse"
}

stop_all() {
  echo "-> stopping"
  pkill -f "org.apache.hadoop.hive.metastore.HiveMetaStore" 2>/dev/null && echo "   Metastore stopped"
  pkill -f "HiveThriftServer2" 2>/dev/null && echo "   HiveServer2 stopped"
  ( cd pipeline && docker compose down 2>/dev/null ) && echo "   Kafka stopped"
  command -v stop-dfs.sh >/dev/null 2>&1 && stop-dfs.sh
  echo "   done"
}

# --------------------------------------------------------------------------- #
case "${1:-all}" in
  hive)  start_hive ;;
  kafka) start_kafka ;;
  hdfs)  start_hdfs ;;
  stop)  stop_all ;;
  all)
    start_hive
    echo; start_kafka
    echo; start_hdfs
    echo
    echo "-> capture the evidence for the Cluster page:"
    echo "     python verify_cluster.py"
    echo "-> then open the site:  python app.py  ->  http://localhost:5000/cluster"
    ;;
  *) echo "usage: bash pipeline/start_cluster.sh [all|hive|kafka|hdfs|stop]"; exit 1 ;;
esac
