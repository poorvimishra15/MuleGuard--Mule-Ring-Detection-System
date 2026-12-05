# Closing the synopsis gaps — runbook

Three gaps between the synopsis and the build, in the order you should close
them. Gap 1 is half an hour. Gap 2 is the long one. Gap 3 is optional but it is
the difference between "Hive SQL" and "Hive".

The website has a **Cluster** page that probes all five technologies live and shows which are running, so you can watch rows go green as you work through this. `bash pipeline/start_cluster.sh` starts everything your machine can run; `python verify_cluster.py` captures the deep evidence the page displays.

Nothing here changes the detection logic. Every command below is deployment
work: the same code reads a different URI or talks to a real broker.

| Gap | Synopsis claim | Fix | Time |
|---|---|---|---|
| 1 | Apache Kafka | Start the broker, run the producer and consumer against it | ~30 min |
| 2 | Hadoop HDFS | Single-node HDFS, point `--warehouse` at it | ~45–60 min |
| 3 | Hive | Metastore service + HiveServer2 | **done** — `start_cluster.sh hive` |
| 4 | Wording | Three sentences to soften in the report | ~5 min |

**Do this on Linux or WSL2, not native Windows.** Kafka-in-Docker is fine on
Windows, but Hadoop on native Windows needs `winutils.exe` and a patched
`hadoop.dll`, and it fails in ways that waste an evening. On Windows:

```powershell
wsl --install -d Ubuntu
```

Then work inside that Ubuntu shell for everything below.

---

## Gap 1 — Make Kafka real

The producer and the Structured Streaming consumer are already written against
a real broker. They have never had one to talk to. That is the whole gap.

### 1.1 Install Docker

Windows: Docker Desktop, then Settings → Resources → WSL integration → enable
for Ubuntu. Linux:

```bash
sudo apt update && sudo apt install -y docker.io docker-compose-v2
sudo usermod -aG docker $USER      # then log out and back in
docker run --rm hello-world        # must succeed before continuing
```

### 1.2 Start the broker

```bash
cd ~/muleguard/pipeline
docker compose up -d
docker compose ps                  # kafka must be "healthy", not "starting"
docker compose logs init-topics    # should list both topics
```

You are looking for this in the `init-topics` output:

```
--- topics ---
aml-containment-actions
aml-transactions
```

If `kafka` sits in `starting` for more than a minute, `docker compose logs kafka`
and read the tail. The usual cause is port 9092 already taken.

### 1.3 Install the pipeline dependencies

```bash
cd ~/muleguard
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt -r requirements-pipeline.txt
java -version                      # need JDK 8, 11 or 17
```

No Java:

```bash
sudo apt install -y openjdk-17-jdk
```

### 1.4 Run it — three terminals

**Terminal 1** — the consumer. First run downloads the Kafka connector jar from
Maven, so it needs internet and takes a minute:

```bash
cd ~/muleguard && source .venv/bin/activate
python pipeline/spark_stream.py --console
```

Wait for `[stream] baseline loaded: ... bank accounts, ... dormant` before
starting the producer. Until that line appears the consumer is not subscribed,
and anything the producer sends is missed (the default is
`--starting-offsets latest`; pass `earliest` if you want to replay).

**Terminal 2** — the producer, with an attack spliced in 30 seconds in:

```bash
cd ~/muleguard && source .venv/bin/activate
python pipeline/kafka_producer.py --speed 10 --inject-at 30
```

**Terminal 3** — proof that freeze tokens reach the output topic. This is the
screenshot worth having:

```bash
docker compose -f ~/muleguard/pipeline/docker-compose.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic aml-containment-actions --from-beginning
```

### 1.5 What success looks like

- Terminal 1 prints micro-batch decisions and `FROZEN` accounts.
- Terminal 3 prints a JSON freeze token per frozen account, straight off the
  broker — not from the Flask console, not from a simulation.
- Consumer group offsets advance:

```bash
docker compose -f ~/muleguard/pipeline/docker-compose.yml exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --all-groups
```

Stop the broker when you are done: `docker compose down` (add `-v` to wipe the
log).

---

## Gap 2 — Make HDFS real

Right now the Parquet warehouse is a directory. After this it is a filesystem
with a NameNode and a DataNode, and the batch job writes to `hdfs://`.

### 2.1 Install Hadoop

Use 3.3.6. The PySpark wheel bundles a Hadoop 3.3.4 client, and matching the
major/minor avoids protocol surprises.

```bash
cd ~
wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xzf hadoop-3.3.6.tar.gz
```

Add to `~/.bashrc`, then `source ~/.bashrc`:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=$HOME/hadoop-3.3.6
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
```

Check `JAVA_HOME` is right for your machine:

```bash
dirname $(dirname $(readlink -f $(which java)))
```

Hadoop's own scripts do not inherit your shell's `JAVA_HOME`, so set it in its
config too:

```bash
echo "export JAVA_HOME=$JAVA_HOME" >> $HADOOP_CONF_DIR/hadoop-env.sh
```

### 2.2 Configure a single node

`$HADOOP_CONF_DIR/core-site.xml`:

```xml
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://localhost:9000</value>
  </property>
</configuration>
```

`$HADOOP_CONF_DIR/hdfs-site.xml` — replace `YOUR_USER` with `echo $USER`:

```xml
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>file:///home/YOUR_USER/hdfs/name</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>file:///home/YOUR_USER/hdfs/data</value>
  </property>
</configuration>
```

### 2.3 Passwordless SSH to localhost

`start-dfs.sh` starts daemons over SSH, even to the local machine.

```bash
sudo apt install -y openssh-server
sudo service ssh start
ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
ssh localhost exit        # must return with no password prompt
```

### 2.4 Format and start

Format once, on a first install only. **Running this again wipes HDFS.**

```bash
hdfs namenode -format
start-dfs.sh
jps
```

`jps` must show three processes: `NameNode`, `DataNode`, `SecondaryNameNode`.
Any missing one is explained in `$HADOOP_HOME/logs/`. Then:

```bash
hdfs dfs -mkdir -p /muleguard/raw
hdfs dfs -ls /
hdfs dfsadmin -report | head -20
```

The NameNode web UI is at **http://localhost:9870** — Utilities → Browse the
file system. That browser view is the single best piece of evidence for this
gap.

### 2.5 Put the historical ledger on HDFS

The synopsis says HDFS stores the historical ledger, so put it there rather
than reading from local disk:

```bash
hdfs dfs -put ~/muleguard/data/raw/unified_banking_transactions.csv.gz \
  /muleguard/raw/
hdfs dfs -du -h /muleguard/raw
```

### 2.6 Run the batch layer against HDFS

```bash
cd ~/muleguard && source .venv/bin/activate
python pipeline/spark_batch.py \
  --input hdfs://localhost:9000/muleguard/raw/unified_banking_transactions.csv.gz \
  --warehouse hdfs://localhost:9000/muleguard/warehouse \
  --master 'local[4]'
```

The second line of output is your confirmation:

```
[batch] warehouse: hdfs://localhost:9000/muleguard/warehouse  (storage=hdfs, metastore=embedded_derby)
```

Then check the written files are genuinely on HDFS:

```bash
hdfs dfs -ls -R /muleguard/warehouse | head -20
hdfs dfs -du -h /muleguard/warehouse
```

The Pipeline page in the website now reads **Storage: HDFS** with the URI,
straight out of `run_manifest.json`. It was showing "local filesystem" before.

### 2.7 Point the speed layer at the same warehouse

```bash
python pipeline/spark_stream.py --console \
  --warehouse hdfs://localhost:9000/muleguard/warehouse
```

That is now a literal stream-batch join: Kafka events in memory, baseline read
out of HDFS. Which is the sentence the synopsis actually makes.

Shut down with `stop-dfs.sh`. On WSL2 you must re-run `sudo service ssh start`
and `start-dfs.sh` after each Windows reboot.

---

## Gap 3 — Make Hive real (no download needed)

Already done in the shipped build, and it needs nothing from the internet.
The Hive Metastore, HiveServer2 and beeline jars all ship **inside PySpark**,
so a real Hive service is one command:

```bash
bash pipeline/start_cluster.sh hive
```

That starts two services:

- **Hive Metastore** on `:9083` — `org.apache.hadoop.hive.metastore.HiveMetaStore`,
  a standalone Thrift service, Derby-backed, schema auto-created on first run.
- **HiveServer2** on `:10000` — Spark's Thrift Server, pointed at that metastore.

Then register the tables into it and query them from outside Spark:

```bash
python pipeline/spark_batch.py --skip-warehouse \
  --metastore-uri thrift://localhost:9083

SPARK=$(python3 -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')
$SPARK/bin/beeline -u jdbc:hive2://localhost:10000 --silent=true \
  -e "SHOW TABLES IN muleguard; SELECT COUNT(*) FROM muleguard.transactions;"
```

Verified output on this build:

```
| account_baseline  |
| ring_catalogue    |
| transactions      |
| 1876129           |
```

Three tables and 1.88M rows, returned over JDBC by a process that is not your
Spark job. That is the difference between "we used Hive SQL" and "we ran Hive".

**One trap, already fixed in the code.** `transactions` is partitioned by
`data_source/event_date`. An external table starts with zero partitions
registered, so `SELECT COUNT(*)` through Hive returns **0** even though the
Parquet is right there. `spark_batch.py` now runs
`ALTER TABLE ... RECOVER PARTITIONS` after creating it. If you ever see a count
of zero through beeline, that is the cause.

Two gotchas if you start the Metastore by hand instead of via the script:

- Hive's bundled log4j2 config asks for async loggers, and the LMAX disruptor
  jar is not in PySpark. Pass
  `-Dlog4j2.contextSelector=org.apache.logging.log4j.core.selector.ClassLoaderContextSelector`
  or it dies with `NoClassDefFoundError: com/lmax/disruptor/EventTranslatorVararg`.
- Set `-Dderby.system.home` or Derby litters `derby.log` into your working
  directory.

## Gap 4 — Fix the three overclaims in the report

These are wording, not code, and they cost nothing to fix. Leaving them in
invites questions you cannot win.

| Currently claims | Reality | Write instead |
|---|---|---|
| "sub-second latency" | 2-second processing-time trigger | "low-latency (2-second micro-batch trigger), against the EOD batch baseline of up to 24 hours" |
| "multi-gigabyte historical ledgers" | 1.88M rows, 97 MB gzipped | "1.88 million transactions across two source schemas, on a storage layer that scales horizontally" |
| "graph cycle detection" by Spark | bounded DFS in the driver, inside `foreachBatch` | "bounded depth-first cycle search over a recent-edge window, evaluated per micro-batch" |

Why the third one matters: if you say GraphX and someone asks which GraphX API
you used, there is no good answer. If you say bounded DFS over a recent-edge
window, you can defend the design — a full graph traversal per event would not
hold a 2-second trigger, and the ring you are hunting is at most 4 hops.

---

## Evidence to capture for the viva

Screenshots, in this order. Together they close the gaps on the record:

1. `docker compose ps` — broker healthy
2. `kafka-topics.sh --list` — both topics, `aml-containment-actions` included
3. The consumer terminal printing `FROZEN` accounts
4. `kafka-console-consumer.sh` on the containment topic showing freeze tokens
5. `jps` — NameNode, DataNode, SecondaryNameNode
6. **http://localhost:9870** browsing `/muleguard/warehouse`
7. `hdfs dfs -du -h /muleguard/warehouse`
8. The `[batch] warehouse: hdfs://... (storage=hdfs)` line
9. The website's Pipeline page reading **Storage: HDFS**
10. `beeline -e "SHOW TABLES IN muleguard;"` (if you did Gap 3)

## If you run out of time

Do Gap 1 and Gap 4. Kafka is half an hour and closes a claim that is currently
untested code; the wording fixes are five minutes and remove the three
questions most likely to be asked. Gap 2 is the most impressive and the most
likely to eat an evening — start it only with time to spare, and know that
`stop-dfs.sh` plus a local `--warehouse` puts you back exactly where you are
now.
