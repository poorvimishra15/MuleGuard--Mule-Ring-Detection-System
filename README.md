<<<<<<< HEAD
# MuleGuard — Real-Time AML & Dormant Mule Account Detection

A working Lambda Architecture over 1,876,129 transactions, with a web console that detects mule
rings as they form and **freezes the account mid-attack** so its next transfers are rejected.

Built to the project synopsis: Hadoop-style batch layer, Apache Kafka ingestion, Apache Spark
Structured Streaming engine, Python attack simulator.

---

## Quick start — the website

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt    # Flask only
python app.py
```

Open **http://127.0.0.1:5000** → **Live Console** → **Inject ring into live feed**.

That is all the website needs. It serves what the Spark batch job already produced, so there is no
Java install and no cluster to start just to browse the dashboards or watch detection work.

To re-run the big-data layers yourself, see **Running the pipeline** below.

---

## The data

One unified file merging three sources with two incompatible schemas:

| Source | Rows | Share | Covers | Fraud labels |
|---|---|---|---|---|
| Mobile money (PaySim) | 1,720,181 | 91.7% | 6 days | 175,518 `is_fraud` |
| Bank ledger (historical) | 151,892 | 8.1% | 2024-01 → 2026-09 | — |
| Bank live stream | 4,056 | 0.2% | 2026-10-16, 2 hours | 57 across 6 rings |

**27,019 accounts**, ₹90.5 bn moved, 390 dormant.

The schemas disagree on nearly everything, and the batch layer reconciles each field explicitly
rather than null-filling one into the other:

| Field | Bank | Mobile money | Conformed as |
|---|---|---|---|
| Time | real `timestamp` | hour index 0–143 | derived timestamp + `timestamp_origin` flag |
| Rail | `channel` (UPI/IMPS/NEFT/RTGS) | `transaction_type` | unified `rail`, both originals kept |
| Balances | none | before/after both sides | baseline records `balance_basis` per account |
| Fraud label | `is_laundering` | `is_fraud` | unified `fraud_label` + `label_kind` |
| Account id | `ACC-10000` | wallet ids | namespaced key `BANK:ACC-10000` |

Null-filling would have meant 92% of timestamps and 100% of balances silently invented.

---

## What the EDA found

**All 175,518 labelled frauds are TRANSFERs.** Not one PAYMENT, DEPOSIT, DEBIT or WITHDRAWAL is
ever labelled fraud. 30.8% of all transfers are fraudulent.

**Fraudulent transfers are smaller, not larger** — mean ₹25,487 against ₹49,068 for clean ones,
roughly half. Any "unusually large transaction" rule would miss most of this.

**All fraud originates from customer wallets** (13.1% rate). Merchant agents and bank accounts:
zero.

**A quality flag barely predicts fraud.** There are ~175,700 balance mismatches and 175,518 fraud
rows — close enough to look causal. Tested: flagged rows run at 10.47% fraud against 10.13% for
clean rows. Essentially no signal; both counts simply scale with transfer volume.

**Dormancy only exists in the bank half.** The PaySim window is six days, so no wallet can be 90
days idle. All 390 dormant accounts are bank accounts — and those are exactly where the rings go.

---

## Three bugs the data forced out

These are worth knowing about, because two of them silently disabled detection rather than
throwing an error.

**1 · The baseline must not see the live window.** The first batch run computed dormancy over all
rows including the window the detector was about to score. Every ring hub's last activity became
the day of its own attack, so `dormancy_days` read 0, `is_dormant` was false, and condition 1 could
never fire. The job now excludes `bank_live_stream` from the baseline; the same hubs then read
822–915 idle days.

**2 · Two balance definitions cannot be compared.** Bank accounts have no balance column so theirs
is a median-amount-received proxy; wallets carry an observed balance. Since every dormant account
is a bank account and most active ones are wallets, a naive comparison shows a 200× gap that is
pure units. Split by namespace, the real bank gap is ₹208 dormant against ₹659 active.

**3 · The cycle condition only fires if you keep looking.** A ring's settlement leg lands *after*
the fan-out that triggers the freeze, so at freeze time there is usually no cycle to point at. The
engine re-tests pending accounts as later edges arrive.

---

## How detection works

| | Condition | Fires when |
|---|---|---|
| 1 | **Dormancy breach** | Account idle ≥ 90 days receives > 20× its median balance |
| 2 | **Rapid fan-out** | It then sends to ≥ 4 accounts, dispersing ≥ 35% of that inflow, within 600s |
| 3 | **Cyclic settlement** | Funds return toward the origin within 4 hops |

`ACTIVE → WATCH → FROZEN`. Condition 1 raises the watch, condition 2 triggers the freeze, condition
3 corroborates.

### Why not the batch 85% threshold

A rule requiring 85% dispersed is first satisfied by the **last fan-out leg of every ring** — there
is nothing left to block. The streaming defaults fire on leg 4–5 of 6–11:

```
preset                   frozen  false   stopped   value stopped     value lost
Streaming (default)           6      0   26/57   ₹       51,536 ₹     135,467
Aggressive                    6      0   29/57   ₹       54,174 ₹     132,829
Batch rule (85%)              6      0    7/57   ₹       10,897 ₹     176,106
Detect, do not freeze         0      0    0/57   ₹            0 ₹     187,003
```

Same six rings detected every time. The difference is **when**, and so how much money is still
there when the freeze lands.

### Both execution paths agree

The three conditions exist twice — `detection_engine.py` for the console, `pipeline/spark_stream.py`
for Kafka. Replayed over the same 4,056 events they produce identical output: the same 6 accounts
frozen at the same timestamps, 26 transfers blocked. If they diverged, the demo would be showing
something the real pipeline does not do.

### The finding worth defending in a viva

With freezing on, only **2 of 6 cycles ever form**. Not a broken detector — run
`python replay_report.py --no-freeze` and all six appear. The cycle closes via a beneficiary paid on
a late fan-out leg; freezing the hub blocks that leg, so the account that would close the loop never
receives the money. **Preventing the crime destroys the evidence that would have proved it.**

---

## Running the pipeline

```bash
pip install -r requirements-pipeline.txt      # pyspark + kafka-python; needs a JDK
```

### 1 · Batch layer — Spark + Hive

Put the source file at `data/raw/unified_banking_transactions.csv.gz` (it is not in this archive —
it is 98 MB), then:

```bash
python pipeline/spark_batch.py --input data/raw/unified_banking_transactions.csv.gz
```

Writes `warehouse/transactions` (Parquet, partitioned by source + date),
`warehouse/account_baseline`, Hive external tables in database `muleguard`, and the
`data/derived/*.json` this site serves. About 2 minutes on two cores; the last run's timings are on
the **Lambda Pipeline** page.

### 2 · Speed layer — Kafka broker

```bash
cd pipeline && docker compose up -d
```

Single-node KRaft broker, ~15 seconds to start. Creates `aml-transactions` and
`aml-containment-actions`.

### 3 · Processing engine — stream the attack

```bash
# terminal A
python pipeline/spark_stream.py --console
# terminal B
python pipeline/kafka_producer.py --speed 10 --inject-at 20
```

Terminal A prints `WATCH`, then `FREEZE`, then `REJECT` lines, and publishes freeze tokens:

```bash
docker exec muleguard-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic aml-containment-actions --from-beginning
```

### Figures without any of it

```bash
python replay_report.py                 # full replay, per-ring breakdown
python replay_report.py --all-presets   # the comparison table above
python replay_report.py --no-freeze     # detect-only: all 6 cycles form
python enrich_geography.py --show       # the country distribution
```

---

## The pages

| Page | What it is |
|---|---|
| **Dashboard** | KPIs, source manifest, volume by month, fraud by type, rings, countries |
| **Live Console** | The detector running: tape, alerts, watchlist, frozen accounts, fraud injection |
| **Analytics** | Five tabs — fraud, amounts & timing, dormancy & balances, data quality, live window |
| **Geography** | World choropleth; **synthetic attribution, see below** |
| **Mule Rings** | All six; click one for its fund-flow graph and condition walkthrough |
| **Accounts** | All 27,019, filterable by namespace/status/country |
| **Alerts** | Everything the engine raised this session |
| **Detection Rules** | Presets and the four thresholds, live |
| **Lambda Pipeline** | The architecture, the last Spark run's real timings, how to run each layer |
| **Source Data** | Manifest, the two-schema reconciliation, data quality |
| **Methodology** | Decisions, the bugs above, limitations |

---

## About the map

**The dataset has no geography.** Across all 30 columns there is no country, state, branch, IP or
phone prefix. `enrich_geography.py` assigns each account a booking country with a seeded SHA-256
hash against a weighted list. It is deterministic, written to `data/derived/account_regions.csv`
where you can inspect it, and **independent of fraud, dormancy and ring membership**.

Say that out loud if asked. Concentration on the map reflects where the ring hubs happened to land,
not that any country launders more. The page states this above the map.

To drop it, delete the Geography entry in `templates/base.html` — nothing else depends on it.

---

## Layout

```
project-root/
├── app.py                      Flask serving layer — 11 pages + JSON API
├── analytics.py                Shapes the Spark output for the pages
├── detection_engine.py         The three conditions, incremental, with enforcement
├── stream_simulator.py         In-process replay clock + fraud injection
├── enrich_geography.py         Synthetic country attribution
├── replay_report.py            Headless replay for report figures
├── pipeline/
│   ├── spark_batch.py          BATCH LAYER — Spark + Hive, Parquet warehouse
│   ├── kafka_producer.py       SPEED LAYER — Kafka producer + attack simulator
│   ├── spark_stream.py         PROCESSING — Structured Streaming, stream-batch join
│   └── docker-compose.yml      Kafka broker (KRaft, single node)
├── data/
│   ├── raw/                    put unified_banking_transactions.csv.gz here
│   ├── derived/                Spark output the site serves
│   ├── bank_baseline.csv       3,000 bank accounts for the detector
│   └── live_stream.csv         4,056-event replay window
├── warehouse/                  Parquet + Hive metastore (rebuilt by spark_batch.py)
├── templates/  static/
├── requirements.txt            Flask
└── requirements-pipeline.txt   pyspark + kafka-python
```

`warehouse/` and `data/raw/` are **not** in this archive — together they are ~200 MB and both are
rebuilt by the batch job. Everything the website needs is included.

---

## Honest limitations

- **Everything is synthetic.** PaySim is a simulator; the bank half is seeded generation. Detection
  rates here are an upper bound against adversaries actively evading the thresholds.
- **92% of timestamps are derived** from PaySim's hour index. Anything sub-hourly in that half is an
  artefact of how they were spread within the hour.
- **The two halves never interact.** No transaction crosses between bank and mobile-money
  namespaces, so this is two datasets side by side, not one payments ecosystem.
- **Roughly half the ring money still settles** — the inflow and first three legs land before the
  pattern exists.
- **Geography is invented** — see above.
- **Single process, in-memory state.** Restarting the console resets it.

---

## Troubleshooting

**"The batch layer has not run yet"** — `data/derived/` is missing. Run `pipeline/spark_batch.py`.

**Port already in use** — `PORT=8000 python app.py` (macOS uses 5000 for AirPlay).

**Spark fails with a Java error** — needs JDK 8, 11 or 17. `java -version` to check.

**Kafka producer cannot connect** — `cd pipeline && docker compose up -d`, wait ~15s.

**Charts missing** — the chart library did not load; a message says so and the figures remain
accurate. Check `static/js/vendor/chart.umd.min.js`.

**Still seeing an older version** — kill any previous server on the same port and hard-refresh
(`Ctrl+Shift+R`).
=======
# MuleGuard--Mule-Ring-Detection-System
A Big Data-based Real-Time AML engine for detecting dormant mule accounts, suspicious transaction patterns, rapid fund transfers, and money laundering rings using Hadoop, Kafka, and Apache Spark
>>>>>>> 2245d943f738fe1d397825f3df45aeb2dd13b41c
