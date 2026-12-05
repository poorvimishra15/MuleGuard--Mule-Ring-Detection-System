"""
spark_batch.py — BATCH LAYER (Apache Spark + Hive SQL, HDFS-style Parquet warehouse)
====================================================================================
Synopsis Phase 2: "Pre-processing Historical Data & Computing Baseline Profiles in
Hive/HDFS".

This is a real Spark job, not a simulation of one. It reads the unified
1.88M-row transaction file, cleans and conforms two very different source
schemas, writes a partitioned Parquet warehouse, registers Hive tables over it,
and computes the per-account dormancy baseline the speed layer joins against.

What it produces
----------------
    warehouse/transactions/          Parquet, partitioned by data_source + event_date
    warehouse/account_baseline/      Parquet, one row per account
    warehouse/ring_catalogue/        Parquet, the labelled mule rings
    data/derived/*.json              Compact aggregates the web app serves
    data/derived/run_manifest.json   Proof of the run: timings, row counts, Spark version

Why the web app does not run Spark
----------------------------------
A batch layer exists precisely so the serving layer does not have to re-read
history. Spark writes Parquet and JSON here; Flask reads the output. That split
is the Lambda architecture, not a shortcut around it. Re-run this job whenever
the source data changes.

Run:
    python pipeline/spark_batch.py
    python pipeline/spark_batch.py --input /path/to/unified_banking_transactions.csv.gz
    python pipeline/spark_batch.py --master "local[4]" --driver-memory 6g
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import time
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAREHOUSE = os.path.join(BASE_DIR, "warehouse")
DERIVED = os.path.join(BASE_DIR, "data", "derived")


# The warehouse can live on the local filesystem or on HDFS. Spark writes
# through Hadoop's FileSystem API either way, so the only thing that changes
# is the URI scheme -- but Python's own os.path / os.walk cannot see hdfs://,
# so every path operation has to pick a side first.
def is_uri(path: str) -> bool:
    return "://" in path


def pjoin(base: str, *parts: str) -> str:
    """os.path.join for local paths, plain '/' joining for URIs."""
    if is_uri(base):
        return "/".join([base.rstrip("/")] + [p.strip("/") for p in parts])
    return os.path.join(base, *parts)


def hadoop_du(spark, path: str) -> int:
    """Recursive byte count for a path, via the JVM's Hadoop FileSystem."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    jpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = jpath.getFileSystem(hconf)
    if not fs.exists(jpath):
        return 0
    return int(fs.getContentSummary(jpath).getLength())


def wipe(spark, path: str) -> None:
    """Delete a warehouse subtree, local or HDFS, before an overwrite."""
    if is_uri(path):
        jvm = spark._jvm
        jpath = jvm.org.apache.hadoop.fs.Path(path)
        fs = jpath.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(jpath):
            fs.delete(jpath, True)
    elif os.path.exists(path):
        shutil.rmtree(path)

# PaySim rows carry an integer hour index (`source_time_step`, 0-143) rather than
# a wall-clock timestamp. To place both sources on one timeline we anchor step 0
# here, which lands the six days of mobile-money traffic in the week leading up
# to the bank live-stream window. This is a DERIVED timestamp and is flagged as
# such in the warehouse via the `timestamp_origin` column.
PAYSIM_EPOCH = "2026-10-10 00:00:00"

DORMANCY_DAYS = 90


# --------------------------------------------------------------------------- #
# Session
# --------------------------------------------------------------------------- #

def build_spark(master: str, driver_memory: str, shuffle_partitions: int,
                warehouse: str, metastore_uri: str = "") -> SparkSession:
    """
    Two switches here decide whether the batch layer is a toy or the real
    thing, and both are deployment config rather than code:

      warehouse      local directory OR hdfs://host:port/path. Spark writes
                     Parquet through Hadoop's FileSystem API either way, so
                     the scheme is the only difference.
      metastore_uri  empty  -> embedded Derby metastore (single process, no
                               Hive service, fine for a laptop run)
                     thrift://host:9083 -> a real Hive Metastore service, so
                               the tables are visible to beeline/Hive too.
    """
    # Derby is a local JDBC database; it cannot live on HDFS even when the
    # data does. Park it next to the project, not inside an hdfs:// warehouse.
    local_meta = WAREHOUSE if is_uri(warehouse) else warehouse

    b = (
        SparkSession.builder
        .appName("MuleGuard-BatchLayer")
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.warehouse.dir", pjoin(warehouse, "hive"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
    )
    if metastore_uri:
        b = b.config("spark.hadoop.hive.metastore.uris", metastore_uri)
    else:
        # Keep the embedded Derby metastore inside warehouse/ instead of
        # littering metastore_db/ and derby.log into the project root.
        os.makedirs(local_meta, exist_ok=True)
        b = (b.config("javax.jdo.option.ConnectionURL",
                      f"jdbc:derby:;databaseName="
                      f"{os.path.join(local_meta, 'metastore_db')};create=true")
               .config("spark.driver.extraJavaOptions",
                       f"-Dderby.system.home={local_meta}"))
    return b.enableHiveSupport().getOrCreate()


# --------------------------------------------------------------------------- #
# Ingest + conform
# --------------------------------------------------------------------------- #

RAW_SCHEMA = T.StructType([
    T.StructField("transaction_id", T.StringType()),
    T.StructField("data_source", T.StringType()),
    T.StructField("source_row_id", T.StringType()),
    T.StructField("is_synthetic", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("source_time_step", T.StringType()),
    T.StructField("source_account", T.StringType()),
    T.StructField("target_account", T.StringType()),
    T.StructField("account_namespace", T.StringType()),
    T.StructField("source_account_key", T.StringType()),
    T.StructField("target_account_key", T.StringType()),
    T.StructField("source_entity_type", T.StringType()),
    T.StructField("target_entity_type", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("channel", T.StringType()),
    T.StructField("transaction_type", T.StringType()),
    T.StructField("sender_balance_before", T.DoubleType()),
    T.StructField("sender_balance_after", T.DoubleType()),
    T.StructField("receiver_balance_before", T.DoubleType()),
    T.StructField("receiver_balance_after", T.DoubleType()),
    T.StructField("sender_balance_status", T.StringType()),
    T.StructField("receiver_balance_status", T.StringType()),
    T.StructField("is_fraud", T.StringType()),
    T.StructField("is_laundering", T.StringType()),
    T.StructField("ring_id", T.StringType()),
    T.StructField("original_initiator", T.StringType()),
    T.StructField("original_recipient", T.StringType()),
    T.StructField("direction_normalized", T.StringType()),
    T.StructField("quality_flags", T.StringType()),
    T.StructField("has_quality_flag", T.StringType()),
])


def load_and_conform(spark: SparkSession, path: str) -> DataFrame:
    """
    Read the unified CSV and put both source schemas on common footing.

    The two sources disagree on almost everything that matters:
      * bank rows have a real `timestamp`; PaySim rows have an hour index
      * bank rows have a `channel`; PaySim rows have a `transaction_type`
      * PaySim rows carry real balances; bank rows carry none
      * each source labels fraud in its own column
    Rather than null-fill one into the other, each is mapped onto a shared set
    of columns with an explicit provenance flag, so nothing downstream has to
    guess which source a row came from.
    """
    raw = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(RAW_SCHEMA)
        .csv(path)
    )

    step = F.col("source_time_step").cast("int")

    # Spread rows deterministically inside their PaySim hour so the stream has a
    # stable order; without this every row in an hour shares one timestamp.
    within_hour = (
        F.row_number().over(Window.partitionBy("source_time_step").orderBy("transaction_id")) - 1
    )

    derived_ts = F.from_unixtime(
        F.unix_timestamp(F.lit(PAYSIM_EPOCH)) + step * 3600 + (within_hour % 3600)
    ).cast("timestamp")

    df = raw.withColumn(
        "event_time",
        F.when(F.col("timestamp").isNotNull(), F.to_timestamp("timestamp"))
         .otherwise(derived_ts),
    ).withColumn(
        "timestamp_origin",
        F.when(F.col("timestamp").isNotNull(), F.lit("source"))
         .otherwise(F.lit("derived_from_step")),
    )

    df = (
        df
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("src_key", F.coalesce("source_account_key", "source_account"))
        .withColumn("dst_key", F.coalesce("target_account_key", "target_account"))
        # One fraud flag across both label systems, plus the original two kept intact.
        .withColumn("fraud_label",
                    F.when(F.col("is_fraud") == "1", F.lit(1))
                     .when(F.col("is_laundering") == "1", F.lit(1))
                     .otherwise(F.lit(0)))
        .withColumn("label_kind",
                    F.when(F.col("is_fraud").isNotNull(), F.lit("paysim_is_fraud"))
                     .when(F.col("is_laundering").isNotNull(), F.lit("bank_is_laundering"))
                     .otherwise(F.lit("unlabelled")))
        # A single human-readable rail for charting across both sources.
        .withColumn("rail", F.coalesce(F.col("channel"), F.col("transaction_type"), F.lit("UNKNOWN")))
        .withColumn("has_quality_flag_b", F.col("has_quality_flag") == "True")
        .withColumn("balance_available", F.col("sender_balance_before").isNotNull())
    )

    return df


# --------------------------------------------------------------------------- #
# Baseline profiles (the thing the speed layer joins against)
# --------------------------------------------------------------------------- #

# The batch layer must not see the window the speed layer is about to score.
# Including bank_live_stream would reset every ring hub's last_activity to the
# day of the attack, so dormancy_days would read 0, is_dormant would be false,
# and condition 1 could never fire. That is temporal leakage, and it silently
# turns the detector off rather than throwing an error.
BASELINE_EXCLUDE_SOURCES = ("bank_live_stream",)


def compute_baseline(spark: SparkSession, df: DataFrame, as_of: datetime) -> DataFrame:
    """
    Per-account dormancy and balance profile, computed with Spark SQL over
    HISTORY ONLY (see BASELINE_EXCLUDE_SOURCES).

    `median_balance` prefers a real observed balance where the source provides
    one (PaySim) and falls back to the median amount received (bank rows, which
    carry no balance column). `balance_basis` records which was used, because a
    threshold expressed as a multiple of the two is not measuring the same thing.

    Dormancy is measured as of `as_of` — the latest moment in the whole dataset
    — against the last activity seen in history. "It is now this date, and this
    account has not moved since then."
    """
    history = df.filter(~F.col("data_source").isin(list(BASELINE_EXCLUDE_SOURCES)))
    history.createOrReplaceTempView("txn")
    spark.conf.set("spark.sql.legacy.allowNonEmptyLocationInCTAS", "true")

    sent = spark.sql("""
        SELECT src_key AS account_key,
               COUNT(*)                         AS n_sent,
               SUM(amount)                      AS total_sent,
               MAX(event_time)                  AS last_sent,
               MIN(event_time)                  AS first_sent,
               percentile_approx(sender_balance_before, 0.5) AS median_real_balance,
               SUM(CASE WHEN fraud_label = 1 THEN 1 ELSE 0 END) AS fraud_sent
        FROM txn GROUP BY src_key
    """)

    received = spark.sql("""
        SELECT dst_key AS account_key,
               COUNT(*)                         AS n_received,
               SUM(amount)                      AS total_received,
               MAX(event_time)                  AS last_received,
               MIN(event_time)                  AS first_received,
               percentile_approx(amount, 0.5)   AS median_amount_received,
               SUM(CASE WHEN fraud_label = 1 THEN 1 ELSE 0 END) AS fraud_received
        FROM txn GROUP BY dst_key
    """)

    meta = spark.sql("""
        SELECT account_key,
               MAX(namespace)   AS account_namespace,
               MAX(entity_type) AS entity_type
        FROM (
            SELECT src_key AS account_key, account_namespace AS namespace,
                   source_entity_type AS entity_type FROM txn
            UNION ALL
            SELECT dst_key AS account_key, account_namespace AS namespace,
                   target_entity_type AS entity_type FROM txn
        ) GROUP BY account_key
    """)

    base = (
        meta
        .join(sent, "account_key", "left")
        .join(received, "account_key", "left")
        .fillna(0, ["n_sent", "n_received", "total_sent", "total_received",
                    "fraud_sent", "fraud_received"])
    )

    last_activity = F.greatest(
        F.coalesce(F.col("last_sent"), F.lit("1970-01-01").cast("timestamp")),
        F.coalesce(F.col("last_received"), F.lit("1970-01-01").cast("timestamp")),
    )
    first_activity = F.least(
        F.coalesce(F.col("first_sent"), F.lit("2999-01-01").cast("timestamp")),
        F.coalesce(F.col("first_received"), F.lit("2999-01-01").cast("timestamp")),
    )

    base = (
        base
        .withColumn("last_activity", last_activity)
        .withColumn("first_activity", first_activity)
        .withColumn("txn_count", F.col("n_sent") + F.col("n_received"))
        .withColumn("fraud_count", F.col("fraud_sent") + F.col("fraud_received"))
        .withColumn("dormancy_days",
                    F.datediff(F.lit(as_of.strftime("%Y-%m-%d")), F.col("last_activity")))
        .withColumn("balance_basis",
                    F.when(F.col("median_real_balance").isNotNull(), F.lit("observed_balance"))
                     .otherwise(F.lit("median_amount_received")))
        .withColumn("median_balance",
                    F.coalesce(F.col("median_real_balance"),
                               F.col("median_amount_received"),
                               F.lit(0.0)))
        .withColumn("is_dormant", F.col("dormancy_days") >= F.lit(DORMANCY_DAYS))
        .drop("median_real_balance")
    )

    return base


# --------------------------------------------------------------------------- #
# Derived aggregates for the serving layer
# --------------------------------------------------------------------------- #

def rows_to_dicts(df: DataFrame, limit: int | None = None) -> list[dict]:
    rows = df.limit(limit).collect() if limit else df.collect()
    out = []
    for r in rows:
        d = r.asDict()
        for k, v in d.items():
            if isinstance(v, datetime):
                d[k] = v.strftime("%Y-%m-%d %H:%M:%S")
            elif hasattr(v, "isoformat"):
                d[k] = v.isoformat()
            elif isinstance(v, float):
                d[k] = round(v, 2)
        out.append(d)
    return out


def build_derived(spark: SparkSession, df: DataFrame, base: DataFrame,
                  as_of: datetime) -> dict:
    df.createOrReplaceTempView("txn")
    base.createOrReplaceTempView("baseline")

    log = {}

    # ---- overview by source -------------------------------------------------
    log["sources"] = rows_to_dicts(spark.sql("""
        SELECT data_source,
               COUNT(*)                     AS rows,
               COUNT(DISTINCT src_key)      AS senders,
               ROUND(SUM(amount), 2)        AS total_value,
               ROUND(AVG(amount), 2)        AS mean_amount,
               ROUND(percentile_approx(amount, 0.5), 2) AS median_amount,
               ROUND(MAX(amount), 2)        AS max_amount,
               SUM(fraud_label)             AS fraud_rows,
               MIN(event_time)              AS first_event,
               MAX(event_time)              AS last_event,
               MAX(timestamp_origin)        AS timestamp_origin
        FROM txn GROUP BY data_source ORDER BY rows DESC
    """))

    # ---- daily volume -------------------------------------------------------
    log["daily"] = rows_to_dicts(spark.sql("""
        SELECT CAST(event_date AS STRING) AS day, data_source,
               COUNT(*) AS n, ROUND(SUM(amount),2) AS value, SUM(fraud_label) AS fraud
        FROM txn GROUP BY event_date, data_source ORDER BY day
    """))

    # ---- monthly volume -----------------------------------------------------
    log["monthly"] = rows_to_dicts(spark.sql("""
        SELECT date_format(event_time, 'yyyy-MM') AS month, data_source,
               COUNT(*) AS n, ROUND(SUM(amount),2) AS value, SUM(fraud_label) AS fraud
        FROM txn GROUP BY date_format(event_time, 'yyyy-MM'), data_source ORDER BY month
    """))

    # ---- rails (channel for bank, transaction_type for mobile money) --------
    log["rails"] = rows_to_dicts(spark.sql("""
        SELECT rail, data_source, COUNT(*) AS n,
               ROUND(SUM(amount),2) AS value,
               SUM(fraud_label) AS fraud,
               ROUND(SUM(fraud_label) / COUNT(*) * 100, 3) AS fraud_rate
        FROM txn GROUP BY rail, data_source ORDER BY n DESC
    """))

    # ---- fraud profile ------------------------------------------------------
    log["fraud_by_type"] = rows_to_dicts(spark.sql("""
        SELECT transaction_type AS txn_type, COUNT(*) AS n, SUM(fraud_label) AS fraud,
               ROUND(SUM(fraud_label)/COUNT(*)*100, 3) AS fraud_rate,
               ROUND(AVG(CASE WHEN fraud_label=1 THEN amount END), 2) AS fraud_mean_amount,
               ROUND(AVG(CASE WHEN fraud_label=0 THEN amount END), 2) AS clean_mean_amount
        FROM txn WHERE transaction_type IS NOT NULL
        GROUP BY transaction_type ORDER BY fraud DESC
    """))

    log["fraud_by_entity"] = rows_to_dicts(spark.sql("""
        SELECT source_entity_type AS entity, COUNT(*) AS n, SUM(fraud_label) AS fraud,
               ROUND(SUM(fraud_label)/COUNT(*)*100, 3) AS fraud_rate
        FROM txn GROUP BY source_entity_type ORDER BY n DESC
    """))

    # ---- amount distribution, log bins, split by label ----------------------
    log["amount_hist"] = rows_to_dicts(spark.sql("""
        SELECT ROUND(LOG10(GREATEST(amount, 0.01)), 1) AS log_bin,
               fraud_label, COUNT(*) AS n
        FROM txn GROUP BY ROUND(LOG10(GREATEST(amount, 0.01)), 1), fraud_label
        ORDER BY log_bin
    """))

    # ---- hour / weekday -----------------------------------------------------
    log["hourly"] = rows_to_dicts(spark.sql("""
        SELECT HOUR(event_time) AS hour, COUNT(*) AS n, SUM(fraud_label) AS fraud
        FROM txn GROUP BY HOUR(event_time) ORDER BY hour
    """))
    log["weekday"] = rows_to_dicts(spark.sql("""
        SELECT date_format(event_time, 'E') AS day, COUNT(*) AS n, SUM(fraud_label) AS fraud
        FROM txn GROUP BY date_format(event_time, 'E'), dayofweek(event_time)
        ORDER BY dayofweek(event_time)
    """))

    # ---- data quality -------------------------------------------------------
    log["balance_status"] = rows_to_dicts(spark.sql("""
        SELECT sender_balance_status AS status, COUNT(*) AS n,
               ROUND(COUNT(*)/(SELECT COUNT(*) FROM txn)*100, 2) AS pct
        FROM txn GROUP BY sender_balance_status ORDER BY n DESC
    """))
    log["quality_flags"] = rows_to_dicts(spark.sql("""
        SELECT quality_flags AS flag, COUNT(*) AS n
        FROM txn WHERE quality_flags IS NOT NULL
        GROUP BY quality_flags ORDER BY n DESC LIMIT 20
    """))
    log["quality_summary"] = rows_to_dicts(spark.sql("""
        SELECT SUM(CASE WHEN has_quality_flag_b THEN 1 ELSE 0 END) AS flagged,
               COUNT(*) AS total,
               ROUND(SUM(CASE WHEN has_quality_flag_b THEN 1 ELSE 0 END)/COUNT(*)*100,2) AS pct,
               SUM(CASE WHEN balance_available THEN 1 ELSE 0 END) AS with_balance,
               SUM(CASE WHEN timestamp_origin='derived_from_step' THEN 1 ELSE 0 END) AS derived_ts
        FROM txn
    """))[0]

    # ---- accounts / dormancy ------------------------------------------------
    # No cross-namespace balance comparison here on purpose. Bank accounts have
    # no balance column so their `median_balance` is a median-amount-received
    # proxy, while mobile-money accounts carry an observed balance. Comparing
    # "dormant" (all bank) against "active" (mostly mobile money) would be
    # comparing two different quantities and would read as a 200x gap that is
    # pure units. The fair comparison is split by namespace, below.
    log["account_summary"] = rows_to_dicts(spark.sql("""
        SELECT COUNT(*) AS accounts,
               SUM(CASE WHEN is_dormant THEN 1 ELSE 0 END) AS dormant,
               ROUND(SUM(CASE WHEN is_dormant THEN 1 ELSE 0 END)/COUNT(*)*100,2) AS dormant_pct,
               SUM(CASE WHEN balance_basis='observed_balance' THEN 1 ELSE 0 END) AS with_observed_balance,
               SUM(CASE WHEN balance_basis='median_amount_received' THEN 1 ELSE 0 END) AS with_proxy_balance
        FROM baseline
    """))[0]

    log["balance_by_namespace"] = rows_to_dicts(spark.sql("""
        SELECT account_namespace AS namespace, is_dormant, MAX(balance_basis) AS basis,
               COUNT(*) AS accounts,
               ROUND(percentile_approx(median_balance, 0.25),2) AS p25,
               ROUND(percentile_approx(median_balance, 0.5),2) AS median,
               ROUND(percentile_approx(median_balance, 0.75),2) AS p75
        FROM baseline GROUP BY account_namespace, is_dormant
        ORDER BY account_namespace, is_dormant
    """))

    # Does a data-quality flag predict fraud? Mostly no - worth showing rather
    # than assuming, because the raw counts invite the opposite conclusion.
    log["quality_vs_fraud"] = rows_to_dicts(spark.sql("""
        SELECT COALESCE(quality_flags, 'none') AS flag, COUNT(*) AS n,
               SUM(fraud_label) AS fraud,
               ROUND(SUM(fraud_label)/COUNT(*)*100,2) AS fraud_rate
        FROM txn WHERE data_source = 'mobile_money'
        GROUP BY quality_flags ORDER BY n DESC LIMIT 10
    """))

    log["quality_headline"] = rows_to_dicts(spark.sql("""
        SELECT has_quality_flag_b AS flagged, COUNT(*) AS n, SUM(fraud_label) AS fraud,
               ROUND(SUM(fraud_label)/COUNT(*)*100,2) AS fraud_rate
        FROM txn WHERE data_source = 'mobile_money' GROUP BY has_quality_flag_b
    """))

    log["accounts_by_namespace"] = rows_to_dicts(spark.sql("""
        SELECT account_namespace AS namespace, entity_type, COUNT(*) AS accounts,
               SUM(CASE WHEN is_dormant THEN 1 ELSE 0 END) AS dormant,
               ROUND(percentile_approx(median_balance, 0.5),2) AS median_balance
        FROM baseline GROUP BY account_namespace, entity_type ORDER BY accounts DESC
    """))

    log["dormancy_hist"] = rows_to_dicts(spark.sql("""
        SELECT CAST(FLOOR(dormancy_days/30)*30 AS INT) AS bucket, COUNT(*) AS n
        FROM baseline WHERE dormancy_days >= 0
        GROUP BY FLOOR(dormancy_days/30)*30 ORDER BY bucket
    """))

    log["balance_scatter"] = rows_to_dicts(spark.sql("""
        SELECT dormancy_days, ROUND(median_balance,2) AS median_balance, is_dormant
        FROM baseline WHERE median_balance > 0 AND dormancy_days >= 0
        ORDER BY RAND(42) LIMIT 2500
    """))

    # ---- highest-risk accounts ---------------------------------------------
    log["top_fraud_accounts"] = rows_to_dicts(spark.sql("""
        SELECT account_key, account_namespace, entity_type, txn_count, fraud_count,
               ROUND(median_balance,2) AS median_balance, dormancy_days, is_dormant
        FROM baseline WHERE fraud_count > 0
        ORDER BY fraud_count DESC, txn_count DESC LIMIT 40
    """))

    # ---- mule rings ---------------------------------------------------------
    log["rings"] = rows_to_dicts(spark.sql("""
        SELECT ring_id, COUNT(*) AS legs, ROUND(SUM(amount),2) AS value,
               MIN(event_time) AS started, MAX(event_time) AS ended,
               COUNT(DISTINCT dst_key) AS distinct_targets
        FROM txn WHERE ring_id IS NOT NULL
        GROUP BY ring_id ORDER BY ring_id
    """))

    log["as_of"] = as_of.strftime("%Y-%m-%d %H:%M:%S")
    log["dormancy_threshold_days"] = DORMANCY_DAYS
    log["paysim_epoch"] = PAYSIM_EPOCH
    return log


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default=os.path.join(BASE_DIR, "data", "raw",
                                                    "unified_banking_transactions.csv.gz"))
    ap.add_argument("--master", default="local[*]")
    ap.add_argument("--driver-memory", default="4g")
    ap.add_argument("--shuffle-partitions", type=int, default=16)
    ap.add_argument("--skip-warehouse", action="store_true",
                    help="recompute aggregates only, leave the Parquet warehouse alone")
    ap.add_argument("--warehouse", default=WAREHOUSE,
                    help="local dir (default) or hdfs://host:port/path for the "
                         "Parquet warehouse -- this is the HDFS switch")
    ap.add_argument("--metastore-uri", default="",
                    help="thrift://host:9083 to use a real Hive Metastore "
                         "service instead of the embedded Derby one")
    args = ap.parse_args()
    wh = args.warehouse

    # An hdfs:// input is invisible to os.path; let Spark report it instead.
    if not is_uri(args.input) and not os.path.exists(args.input):
        raise SystemExit(
            f"Input not found: {args.input}\n"
            "Pass --input /path/to/unified_banking_transactions.csv(.gz)\n"
            "or an HDFS URI, e.g. "
            "--input hdfs://localhost:9000/muleguard/raw/unified_banking_transactions.csv.gz"
        )

    os.makedirs(DERIVED, exist_ok=True)
    if not is_uri(wh):
        os.makedirs(wh, exist_ok=True)

    t_start = time.time()
    spark = build_spark(args.master, args.driver_memory, args.shuffle_partitions,
                        wh, args.metastore_uri)
    spark.sparkContext.setLogLevel("ERROR")
    storage = "hdfs" if wh.startswith("hdfs://") else (
        "uri" if is_uri(wh) else "local_fs")
    metastore = "hive_metastore_service" if args.metastore_uri else "embedded_derby"
    print(f"[batch] Spark {spark.version} on {args.master}")
    print(f"[batch] warehouse: {wh}  (storage={storage}, metastore={metastore})")

    timings: dict[str, float] = {}

    t = time.time()
    df = load_and_conform(spark, args.input)
    df = df.cache()
    total_rows = df.count()
    timings["ingest_conform"] = round(time.time() - t, 1)
    print(f"[batch] ingested {total_rows:,} rows in {timings['ingest_conform']}s")

    as_of = df.agg(F.max("event_time")).collect()[0][0]
    print(f"[batch] baseline as-of {as_of}")

    if not args.skip_warehouse:
        t = time.time()
        out = pjoin(wh, "transactions")
        wipe(spark, out)
        (df.select(
            "transaction_id", "data_source", "event_time", "event_date", "timestamp_origin",
            "src_key", "dst_key", "source_account", "target_account", "account_namespace",
            "source_entity_type", "target_entity_type", "amount", "rail", "channel",
            "transaction_type", "sender_balance_before", "sender_balance_after",
            "receiver_balance_before", "receiver_balance_after", "sender_balance_status",
            "fraud_label", "label_kind", "ring_id", "has_quality_flag_b", "quality_flags")
         .repartition("data_source")
         .write.mode("overwrite")
         .partitionBy("data_source", "event_date")
         .parquet(out))
        timings["write_warehouse"] = round(time.time() - t, 1)
        print(f"[batch] wrote Parquet warehouse in {timings['write_warehouse']}s")

    t = time.time()
    base = compute_baseline(spark, df, as_of).cache()
    n_accounts = base.count()          # force it before `txn` is re-pointed
    timings["baseline"] = round(time.time() - t, 1)
    print(f"[batch] baseline for {n_accounts:,} accounts in {timings['baseline']}s")

    if not args.skip_warehouse:
        out_b = pjoin(wh, "account_baseline")
        wipe(spark, out_b)
        base.write.mode("overwrite").parquet(out_b)

        rings_df = df.filter(F.col("ring_id").isNotNull())
        out_r = pjoin(wh, "ring_catalogue")
        wipe(spark, out_r)
        rings_df.write.mode("overwrite").parquet(out_r)

    # Hive tables over the warehouse, so the same data is reachable by SQL.
    try:
        spark.sql("CREATE DATABASE IF NOT EXISTS muleguard")
        for name, path in (("transactions", "transactions"),
                           ("account_baseline", "account_baseline"),
                           ("ring_catalogue", "ring_catalogue")):
            p = pjoin(wh, path)
            if is_uri(p) or os.path.exists(p):
                spark.sql(f"DROP TABLE IF EXISTS muleguard.{name}")
                spark.sql(f"CREATE EXTERNAL TABLE muleguard.{name} "
                          f"USING parquet LOCATION '{p}'")
                # `transactions` is partitioned by data_source/event_date. An
                # external table starts with zero partitions registered, so
                # SELECT COUNT(*) through Hive returns 0 until they are
                # recovered -- the data is there, the catalogue just cannot
                # see it. Harmless no-op on the unpartitioned tables.
                if name == "transactions":
                    spark.sql(f"ALTER TABLE muleguard.{name} RECOVER PARTITIONS")
        hive_tables = [r.tableName for r in spark.sql("SHOW TABLES IN muleguard").collect()]
        print(f"[batch] Hive tables registered: {hive_tables}")
    except Exception as exc:                                   # noqa: BLE001
        hive_tables = []
        print(f"[batch] Hive registration skipped: {exc}")

    t = time.time()
    derived = build_derived(spark, df, base, as_of)
    timings["aggregates"] = round(time.time() - t, 1)
    print(f"[batch] aggregates in {timings['aggregates']}s")

    # Compact per-account table the web app serves (full baseline stays in Parquet).
    t = time.time()
    serve = (base
             .select("account_key", "account_namespace", "entity_type", "txn_count",
                     "n_sent", "n_received", "median_balance", "balance_basis",
                     "dormancy_days", "is_dormant", "fraud_count",
                     F.date_format("last_activity", "yyyy-MM-dd").alias("last_activity"),
                     F.round("total_sent", 2).alias("total_sent"),
                     F.round("total_received", 2).alias("total_received"))
             .orderBy("account_key"))
    serve_path = os.path.join(DERIVED, "account_baseline.csv")
    pdf_rows = serve.collect()
    import csv as _csv
    with open(serve_path, "w", newline="", encoding="utf-8") as fh:
        w = _csv.writer(fh)
        w.writerow(serve.columns)
        for r in pdf_rows:
            w.writerow([round(v, 2) if isinstance(v, float) else v for v in r])
    timings["serve_table"] = round(time.time() - t, 1)
    print(f"[batch] serving table: {len(pdf_rows):,} accounts -> {serve_path}")

    with open(os.path.join(DERIVED, "analytics.json"), "w", encoding="utf-8") as fh:
        json.dump(derived, fh, separators=(",", ":"))

    if is_uri(wh):
        warehouse_bytes = hadoop_du(spark, wh)
    else:
        warehouse_bytes = 0
        for root, _d, files in os.walk(wh):
            for f in files:
                warehouse_bytes += os.path.getsize(os.path.join(root, f))

    manifest = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "spark_version": spark.version,
        "master": args.master,
        "input_file": os.path.basename(args.input),
        "input_size_mb": (round(hadoop_du(spark, args.input) / 1048576, 2)
                          if is_uri(args.input)
                          else round(os.path.getsize(args.input) / 1048576, 2)),
        "input_uri": args.input,
        "total_rows": total_rows,
        "total_accounts": n_accounts,
        "as_of": as_of.strftime("%Y-%m-%d %H:%M:%S"),
        "baseline_excludes": list(BASELINE_EXCLUDE_SOURCES),
        # Show a project-relative path for a local warehouse so the manifest
        # does not leak whoever's home directory built it.
        "warehouse_uri": (wh if is_uri(wh) else
                          (os.path.relpath(wh, BASE_DIR) + "/"
                           if os.path.abspath(wh).startswith(BASE_DIR) else wh)),
        "storage": storage,
        "metastore": metastore,
        "metastore_uri": args.metastore_uri,
        "warehouse_mb": round(warehouse_bytes / 1048576, 2),
        "hive_tables": hive_tables,
        "timings_seconds": timings,
        "total_seconds": round(time.time() - t_start, 1),
        "paysim_epoch": PAYSIM_EPOCH,
        "dormancy_threshold_days": DORMANCY_DAYS,
    }
    with open(os.path.join(DERIVED, "run_manifest.json"), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2)

    print(f"[batch] done in {manifest['total_seconds']}s  "
          f"(warehouse {manifest['warehouse_mb']} MB)")
    spark.stop()


if __name__ == "__main__":
    main()
