# Databricks notebook source
# =============================================================================
# LESSON 16 — Structured Streaming deep dive (on market data)
# =============================================================================
#
# Lesson 07 taught the basics: readStream, checkpoints, availableNow, Auto
# Loader. Production streaming — especially in TRADING, where data arrives
# out of order, gets resent, and must never be lost or double-counted —
# needs much more. This lesson covers exactly what interviews test:
#
#   A. EVENT TIME, WINDOWS, WATERMARKS   1-minute OHLCV bars from trades;
#                                        late data: kept or dropped?
#   B. STREAMING DEDUPLICATION           the exchange resends a trade
#   C. STREAM–STREAM JOINS               trades joined to quotes (bid/ask)
#   D. EXACTLY-ONCE                      crash mid-batch: duplicates or not?
#   E. THE STATE STORE                   what Spark remembers between batches
#   F. TRIGGERS                          latency vs cost
#   G. CHECKPOINT RECOVERY               corrupt a checkpoint, then fix it
#
# Domain words you'll meet:
#   trade   someone bought/sold `qty` shares of `symbol` at `price`
#   quote   the best BID (highest buy price) and ASK (lowest sell price)
#           a market maker (like Optiver) shows; ask − bid = the SPREAD
#   OHLCV   Open, High, Low, Close, Volume per time bar — the standard
#           summary of trading activity
#
# The data is made up (realistic shape, fake prices). Every scenario is
# deterministic: we land ONE file, run the stream, look, repeat.
#
# Databricks only (serverless OK). Unity Catalog. Timestamps are UTC.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os, json
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    raise SystemExit("Lesson 16 runs in Databricks only.")
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = spark.sql("SELECT current_schema()").first()[0]
if CATALOG == "hive_metastore":
    raise SystemExit("Lesson 16 needs Unity Catalog.")
FQ = f"{CATALOG}.{SCHEMA}"

spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.course")
WORK = f"/Volumes/{CATALOG}/{SCHEMA}/course/lesson16"
TRADES = f"{WORK}/landing/trades"
QUOTES = f"{WORK}/landing/quotes"
CK = f"{WORK}/checkpoints"

# Fresh start on every run: files, checkpoints AND tables belong together.
dbutils.fs.rm(WORK, True)
for t in ["l16_bars_1m", "l16_trades_dedup", "l16_trades_quotes",
          "l16_trades_append", "l16_trades_merge"]:
    spark.sql(f"DROP TABLE IF EXISTS {FQ}.{t}")

TRADE_SCHEMA = "trade_id STRING, symbol STRING, event_time TIMESTAMP, price DOUBLE, qty INT, venue STRING"
QUOTE_SCHEMA = "symbol STRING, quote_time TIMESTAMP, bid DOUBLE, ask DOUBLE"

def land(folder, filename, rows):
    """Write rows (list of dicts) as a JSON-lines file — one 'delivery' from the exchange."""
    dbutils.fs.put(f"{folder}/{filename}", "\n".join(json.dumps(r) for r in rows), overwrite=True)

def trade(trade_id, ts, price, qty, symbol="ASML", venue="XAMS"):
    return {"trade_id": trade_id, "symbol": symbol, "event_time": f"2025-10-01T{ts}Z",
            "price": price, "qty": qty, "venue": venue}

def show_progress(q):
    """What happened in each micro-batch of the last run."""
    for p in q.recentProgress:
        try:
            state = p["stateOperators"][0] if p["stateOperators"] else {}
            print(f"  batch {p['batchId']}: {p['numInputRows']} rows in | "
                  f"watermark {p['eventTime'].get('watermark', '-')} | "
                  f"state rows {state.get('numRowsTotal', '-')} | "
                  f"dropped as late {state.get('numRowsDroppedByWatermark', '-')}")
        except (TypeError, KeyError):
            print(p)            # different progress format on this runtime: print it raw

# COMMAND ----------

# =============================================================================
# PART A — EVENT TIME, WINDOWS, WATERMARKS
# =============================================================================
# EVENT TIME      when the trade HAPPENED (in the data: event_time)
# PROCESSING TIME when Spark SAW it (could be seconds or hours later)
#
# Always aggregate by EVENT time — a network delay must not move a trade
# into the wrong minute. But then: how long do we WAIT for stragglers
# before declaring the 10:00 bar final? Forever = unbounded memory.
#
# WATERMARK = "max event time seen so far − allowed delay"
#   withWatermark("event_time", "30 seconds")
#   * windows ending before the watermark are FINAL → emitted (append mode)
#     and their state is removed from memory
#   * rows OLDER than the watermark arrive too late → DROPPED (and counted)
#
# The watermark moves at the END of each micro-batch and applies to the NEXT.

# -----------------------------------------------------------------------------
# CELL 2 — The streaming query: 1-minute OHLCV bars
# -----------------------------------------------------------------------------
# Streams from files NEED an explicit schema (no inference: the folder may be
# empty when the stream starts, and types must never drift).
# maxFilesPerTrigger=1 → one file per micro-batch, so we can watch each step.

def run_bars():
    bars = (spark.readStream.schema(TRADE_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(TRADES)
            .withWatermark("event_time", "30 seconds")
            .groupBy(F.window("event_time", "1 minute"), "symbol")
            .agg(F.min_by("price", "event_time").alias("open"),     # price of the FIRST trade
                 F.max("price").alias("high"),
                 F.min("price").alias("low"),
                 F.max_by("price", "event_time").alias("close"),    # price of the LAST trade
                 F.sum("qty").alias("volume"),
                 F.count("*").alias("trades"))
            .select(F.col("window.start").alias("bar_start"), "symbol",
                    "open", "high", "low", "close", "volume", "trades"))
    q = (bars.writeStream
         .outputMode("append")                       # emit each bar ONCE, when final
         .option("checkpointLocation", f"{CK}/bars")
         .trigger(availableNow=True)
         .toTable(f"{FQ}.l16_bars_1m"))
    q.awaitTermination()
    show_progress(q)
    display(spark.table(f"{FQ}.l16_bars_1m").orderBy("bar_start"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Delivery 1: trades in the 10:00 minute
# -----------------------------------------------------------------------------
land(TRADES, "t01.json", [trade("T1", "10:00:05", 700.0, 10),
                          trade("T2", "10:00:40", 702.0, 5)])
# PREDICT: will the 10:00 bar appear in the table after this run?
run_bars()

# No! The watermark is now 10:00:40 − 30s = 10:00:10. The 10:00 window ends
# at 10:01:00, which is AFTER the watermark: more trades may still come.
# The bar sits in the STATE STORE (state rows = 1), not in the table.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — Delivery 2: the market moves into 10:01
# -----------------------------------------------------------------------------
land(TRADES, "t02.json", [trade("T3", "10:01:10", 703.0, 7),
                          trade("T4", "10:01:45", 701.0, 3)])
# PREDICT: new watermark? Which bar becomes final?
run_bars()

# Max event time 10:01:45 → watermark 10:01:15 > 10:01:00 = end of the 10:00
# window → the 10:00 bar is FINAL and written. Its state is deleted.
# Notice the extra batch with 0 rows in: a "no-data batch" Spark runs just to
# apply the new watermark. That's how bars get emitted without new data.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — Delivery 3: LATE data
# -----------------------------------------------------------------------------
#   T5 at 10:00:30 — its bar (10:00) is already final. Watermark is 10:01:15.
#   T6 at 10:01:20 — late-ish, but after the watermark.
land(TRADES, "t03.json", [trade("T5", "10:00:30", 699.0, 100),
                          trade("T6", "10:01:20", 704.0, 2)])
# PREDICT: which one counts? Does the 10:00 bar change?
run_bars()

# T5 is DROPPED ("dropped as late = 1"): its bar was already published and
# append mode never rewrites published rows. T6 is accepted into the open
# 10:01 window. Choosing the watermark delay = choosing between
#   short (5s)  : low latency, bars published fast, more late trades lost
#   long (10m)  : complete bars, but published 10 minutes late + more state
# In trading, that's a business decision. Measure how late data really is.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Delivery 4: closes the 10:01 bar
# -----------------------------------------------------------------------------
land(TRADES, "t04.json", [trade("T7", "10:02:50", 705.0, 1)])
run_bars()

# 10:01 bar: open 703 (T3), high 704 (T6), low 701, close 701 (T4 is the
# latest trade), volume 7+3+2 = 12. T5's 100 shares are NOT in any bar.
#
# Output modes for aggregations:
#   append    each row once, when final (needs a watermark)  ← bars, files, Delta
#   update    rows re-emitted every time they change          ← live dashboards
#   complete  the WHOLE result every batch                     ← tiny results only

# COMMAND ----------

# =============================================================================
# PART B — STREAMING DEDUPLICATION
# =============================================================================
# Exchanges and message buses deliver "at least once": after a reconnect the
# same trade can arrive twice. Counting it twice = wrong volume, wrong P&L.
#
# dropDuplicates(["trade_id"]) on a stream remembers EVERY id forever →
# state grows without limit. dropDuplicatesWithinWatermark remembers ids only
# until the watermark passes them — bounded state.

# -----------------------------------------------------------------------------
# CELL 7 — Deduplicate within the watermark
# -----------------------------------------------------------------------------
dedup = (spark.readStream.schema(TRADE_SCHEMA).json(TRADES)
         .withWatermark("event_time", "30 seconds")
         .dropDuplicatesWithinWatermark(["trade_id"]))

land(TRADES, "t05_resend.json", [trade("T7", "10:02:50", 705.0, 1),      # resent duplicate!
                                 trade("T8", "10:02:55", 706.0, 4)])

q = (dedup.writeStream.option("checkpointLocation", f"{CK}/dedup")
     .trigger(availableNow=True).toTable(f"{FQ}.l16_trades_dedup"))
q.awaitTermination()

display(spark.sql(f"""
    SELECT trade_id, count(*) AS copies FROM {FQ}.l16_trades_dedup
    GROUP BY trade_id ORDER BY trade_id"""))
# PREDICT: how many copies of T7? (The files contain it twice.)

# COMMAND ----------

# =============================================================================
# PART C — STREAM–STREAM JOIN: trades with the quote just before them
# =============================================================================
# "Was this trade at the bid or at the ask?" needs the QUOTE that was live
# when the trade happened — both are streams. A stream–stream join must keep
# both sides in state, waiting for matches. Without limits: memory forever.
# So: watermarks on BOTH sides + a TIME-RANGE condition → Spark knows when a
# row can never match again and drops it from state.

# -----------------------------------------------------------------------------
# CELL 8 — Join trades to quotes from the 2 seconds before each trade
# -----------------------------------------------------------------------------
land(QUOTES, "q01.json", [
    {"symbol": "ASML", "quote_time": "2025-10-01T10:00:04Z", "bid": 699.0, "ask": 700.0},  # T1 trades AT the ask
    {"symbol": "ASML", "quote_time": "2025-10-01T10:00:39Z", "bid": 702.0, "ask": 703.0},  # T2 trades AT the bid
    {"symbol": "ASML", "quote_time": "2025-10-01T10:01:09Z", "bid": 702.5, "ask": 703.5},  # T3 inside the spread
])

trades_s = (spark.readStream.schema(TRADE_SCHEMA).json(TRADES)
            .withWatermark("event_time", "30 seconds")
            .dropDuplicatesWithinWatermark(["trade_id"]).alias("t"))
quotes_s = (spark.readStream.schema(QUOTE_SCHEMA).json(QUOTES)
            .withWatermark("quote_time", "30 seconds").alias("q"))

joined = (trades_s.join(quotes_s, F.expr("""
              t.symbol = q.symbol
              AND q.quote_time BETWEEN t.event_time - INTERVAL 2 SECONDS AND t.event_time"""))
          .select("t.trade_id", "t.event_time", "t.price", "t.qty", "q.bid", "q.ask",
                  F.round(F.col("q.ask") - F.col("q.bid"), 4).alias("spread"),
                  F.when(F.col("t.price") >= F.col("q.ask"), "buyer-initiated (at ask)")
                   .when(F.col("t.price") <= F.col("q.bid"), "seller-initiated (at bid)")
                   .otherwise("inside spread").alias("aggressor")))

q = (joined.writeStream.option("checkpointLocation", f"{CK}/join")
     .trigger(availableNow=True).toTable(f"{FQ}.l16_trades_quotes"))
q.awaitTermination()
display(spark.table(f"{FQ}.l16_trades_quotes").orderBy("trade_id"))

# Trades without a quote in their 2-second window (T4, T5...) don't appear:
# this is an INNER join. A LEFT OUTER stream–stream join would emit them with
# NULL quotes — but only after the watermark proves no quote can still come.
# Real systems often do an "as-of" join (latest quote before each trade);
# streaming can't express "latest" directly, so a time range + pick-latest
# (or keeping quotes in a state table) is the usual approach.

# COMMAND ----------

# =============================================================================
# PART D — EXACTLY-ONCE: what happens when it crashes MID-BATCH?
# =============================================================================
# Exactly-once END TO END needs three things:
#   1. a REPLAYABLE source        (files, Kafka offsets) — can re-read a batch
#   2. a CHECKPOINT               — remembers which batches are committed
#   3. an IDEMPOTENT sink         — writing the same batch twice changes nothing
#
# Built-in Delta sinks (toTable) are idempotent: Spark records the batch id in
# the Delta log and skips a replayed batch. But with foreachBatch YOU write
# the data — and idempotence becomes YOUR job. Let's prove it.
#
# The order of events in a micro-batch:
#   write offsets/N (planned) → run batch → write commits/N (done)
# A crash AFTER the write but BEFORE commits/N → on restart, batch N re-runs.

FB_LANDING = f"{WORK}/landing/fb_trades"
land(FB_LANDING, "f01.json", [trade("T1", "10:00:05", 700.0, 10), trade("T2", "10:00:40", 702.0, 5)])
land(FB_LANDING, "f02.json", [trade("T3", "10:01:10", 703.0, 7), trade("T3", "10:01:10", 703.0, 7)])  # dup inside!

def start_fb(sink_function, name):
    q = (spark.readStream.schema(TRADE_SCHEMA).option("maxFilesPerTrigger", 1).json(FB_LANDING)
         .writeStream.foreachBatch(sink_function)
         .option("checkpointLocation", f"{CK}/{name}")
         .trigger(availableNow=True).start())
    try:
        q.awaitTermination()
        print("  run finished OK")
    except Exception as e:
        print("  run CRASHED:", str(e).splitlines()[0][:150])

# -----------------------------------------------------------------------------
# CELL 9 — The naive sink: plain append inside foreachBatch
# -----------------------------------------------------------------------------
# NOTE: inside foreachBatch use batch_df.sparkSession, not the notebook's
# `spark` — on serverless/shared compute the function runs separately.

CRASH_AT_BATCH = 1          # read when the query STARTS (the function is shipped then)

def append_sink(batch_df, batch_id):
    batch_df.write.mode("append").saveAsTable(f"{FQ}.l16_trades_append")
    if batch_id == CRASH_AT_BATCH:
        raise RuntimeError(f"simulated crash after writing batch {batch_id}")

start_fb(append_sink, "append")                    # crashes in batch 1, AFTER writing
CRASH_AT_BATCH = None
start_fb(append_sink, "append")                    # restart: batch 1 replays

display(spark.sql(f"SELECT trade_id, count(*) AS copies FROM {FQ}.l16_trades_append GROUP BY trade_id ORDER BY trade_id"))
# PREDICT, then check: T3 should exist ONCE. How many copies are there?
# (Two from the duplicate inside the file, times two from the replay.)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 10 — The idempotent sink: dedupe the batch + MERGE on the key
# -----------------------------------------------------------------------------
spark.sql(f"CREATE TABLE {FQ}.l16_trades_merge ({TRADE_SCHEMA})")

CRASH_AT_BATCH = 1

def merge_sink(batch_df, batch_id):
    (batch_df.dropDuplicates(["trade_id"])                 # duplicates INSIDE the batch
             .createOrReplaceTempView("incoming_trades"))
    batch_df.sparkSession.sql(f"""
        MERGE INTO {FQ}.l16_trades_merge t
        USING incoming_trades s
        ON t.trade_id = s.trade_id
        WHEN NOT MATCHED THEN INSERT *
    """)                                                     # duplicates ACROSS replays
    if batch_id == CRASH_AT_BATCH:
        raise RuntimeError(f"simulated crash after writing batch {batch_id}")

start_fb(merge_sink, "merge")                      # crashes after merging batch 1
CRASH_AT_BATCH = None
start_fb(merge_sink, "merge")                      # replay: MERGE finds T3 → inserts nothing

display(spark.sql(f"SELECT trade_id, count(*) AS copies FROM {FQ}.l16_trades_merge GROUP BY trade_id ORDER BY trade_id"))

# One copy each, despite the crash. Same lesson as COPY INTO (L11) and the
# SCD2 MERGE: if a step can be retried, make it idempotent.
#
# For plain APPENDS in foreachBatch, Delta has a built-in idempotent write:
#   batch_df.write.format("delta")
#       .option("txnAppId", "trades-loader")     # a stable id for this stream
#       .option("txnVersion", batch_id)          # Delta skips versions it has seen
#       .mode("append").saveAsTable(...)

# COMMAND ----------

# =============================================================================
# PART E — THE STATE STORE: what Spark remembers between batches
# =============================================================================
# Windows, dedup ids, join buffers: all live in the STATE STORE, saved into
# the checkpoint (state/ folder) after every batch so a restart can continue.
#
# Production concerns:
#   * SIZE: no watermark (or a huge one) → state grows forever → slow batches,
#     then out of memory. Watch numRowsTotal over time.
#   * PROVIDER: RocksDB keeps state on local disk instead of JVM memory — the
#     standard choice for big state. On classic compute:
#       spark.conf.set("spark.sql.streaming.stateStore.providerClass",
#                      "com.databricks.sql.streaming.state.RocksDBStateStoreProvider")
#     (serverless manages this for you)
#   * CHANGES: you can't change stateful logic (group keys, window size) and
#     keep the old checkpoint — the stored state wouldn't fit. See Part G.

# -----------------------------------------------------------------------------
# CELL 11 — Look inside the state
# -----------------------------------------------------------------------------
# The state reader shows the CURRENT state of a stateful query's checkpoint.
try:
    display(spark.read.format("statestore").load(f"{CK}/dedup"))
except Exception as e:
    print("State reader not available on this compute:", str(e).splitlines()[0][:150])

# PREDICT: why are only the newest trade ids still in the dedup state?
# (The watermark expired the older ones — they can never be duplicates now.)

# COMMAND ----------

# =============================================================================
# PART F — TRIGGERS: latency vs cost
# =============================================================================
#   .trigger(availableNow=True)          process everything available, then
#                                        STOP. Scheduled as a job → cheap,
#                                        minutes of latency. (Used all lesson.)
#   .trigger(processingTime="10 seconds") run forever, a micro-batch every 10s.
#                                        Seconds of latency, compute always on.
#   (no trigger)                         next batch starts as soon as the last
#                                        finishes — lowest micro-batch latency.
#   real-time mode (Databricks, newer)   for sub-second latency: continuous,
#                                        record-by-record processing for
#                                        supported sources/sinks. Check the
#                                        docs for its current limits.
#
# Serverless notebooks/jobs support availableNow (and Once); always-running
# triggers need classic compute or a pipeline in continuous mode.
#
# The trading view: market-data features may need sub-second latency; end-
# of-day risk reports need availableNow on a schedule. Choose per use case —
# lower latency costs money every second of every day.

# COMMAND ----------

# =============================================================================
# PART G — CHECKPOINT RECOVERY
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 12 — Anatomy of a checkpoint
# -----------------------------------------------------------------------------
for f in dbutils.fs.ls(f"{CK}/merge"):
    print(f.name)
#   metadata   the query's id (keeps it the SAME query across restarts)
#   offsets/   N = what batch N WILL read (written BEFORE the batch runs)
#   commits/   N = batch N finished (written AFTER the sink succeeded)
#   sources/   per-source bookkeeping (e.g. which files were seen)
#   state/     the state store (only for stateful queries)
#
# Restart logic: last offsets/N without commits/N → re-run batch N.

def latest_batch(checkpoint):
    return max(int(f.name.strip("/")) for f in dbutils.fs.ls(f"{checkpoint}/offsets")
               if f.name.strip("/").isdigit())

print("latest batch in merge checkpoint:", latest_batch(f"{CK}/merge"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 13 — Scenario 1: a corrupted checkpoint file
# -----------------------------------------------------------------------------
# Storage hiccup, half-written file, someone "cleaning up"... The newest
# offsets file is garbage. New data has also arrived.
land(FB_LANDING, "f03.json", [trade("T9", "10:05:00", 710.0, 1)])
n = latest_batch(f"{CK}/merge")
dbutils.fs.put(f"{CK}/merge/offsets/{n}", "garbage", overwrite=True)

start_fb(merge_sink, "merge")
# → MALFORMED_LOG_FILE ... offsets/<n>. Read the error: it names the file.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 14 — Recover: roll the checkpoint back ONE batch
# -----------------------------------------------------------------------------
# Remove offsets/N AND commits/N (and their .crc files if present). The
# checkpoint is now consistent at batch N−1, so batch N is planned and run
# AGAIN from the source. Removing only one of the two leaves it inconsistent
# and the query fails in new, confusing ways.
#
# Re-running batch N is only safe because merge_sink is IDEMPOTENT (Part D).
# With append_sink, this "fix" would duplicate data. That's why Part D comes
# before Part G — and why interviewers ask about both together.

for folder in ["offsets", "commits"]:
    for name in [str(n), f".{n}.crc"]:
        try:
            dbutils.fs.rm(f"{CK}/merge/{folder}/{name}")
        except Exception:
            pass                                   # file didn't exist — fine

start_fb(merge_sink, "merge")
display(spark.sql(f"SELECT trade_id, count(*) AS copies FROM {FQ}.l16_trades_merge GROUP BY trade_id ORDER BY trade_id"))
# T9 arrived, nothing duplicated. Recovered.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 15 — Scenario 2 & 3 (read): when you need a NEW checkpoint
# -----------------------------------------------------------------------------
# 2. You CHANGED a stateful query (new group key, window 1m → 5m, new dedup
#    columns). The old state can't be reused → error on restart.
#    Fix: new checkpoint location + decide how to fill the gap:
#      * reprocess from the source (files still there / Kafka retention long
#        enough) into a NEW table, then swap; or
#      * start from "now" (Kafka startingOffsets / Delta startingVersion) and
#        backfill history with a batch job.
#
# 3. The checkpoint is LOST (deleted folder). Same as 2 — and the classic
#    trap: a new checkpoint on the SAME source and SAME table re-reads
#    everything → duplicates, unless the sink is idempotent.
#
# Habits that prevent 3 a.m. incidents:
#   * one checkpoint per query, never shared, never inside the table folder
#   * checkpoint lives exactly as long as its target table (drop both or neither)
#   * idempotent sinks (MERGE / txnAppId) so replays are harmless
#   * alert on: batch duration, input rate vs processing rate, state size,
#     time since last commit
#   * test recovery BEFORE production — like you just did

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 16 — Interview drill (answer out loud before reading the hints)
# -----------------------------------------------------------------------------
# Q1. "A streaming aggregation's memory keeps growing. What do you check?"
#     → watermark missing/too long; high-cardinality keys; dropDuplicates
#       without watermark; state metrics (numRowsTotal); RocksDB provider.
# Q2. "The job crashed and restarted. Could data be duplicated?"
#     → depends on the sink: built-in Delta sink no; foreachBatch only if
#       idempotent (MERGE on key / txnAppId+txnVersion). Explain offsets vs
#       commits.
# Q3. "A late trade arrived 2 minutes late. Where did it go?"
#     → dropped if older than the watermark; visible as
#       numRowsDroppedByWatermark. Options: longer watermark, side table for
#       late data + periodic batch correction, update mode.
# Q4. "Checkpoint corrupted after a storage incident. Walk me through it."
#     → read the error, identify the file, roll back offsets/N+commits/N,
#       rely on idempotent sink; if state is corrupt → new checkpoint +
#       reprocess/backfill strategy. Never just delete the whole folder
#       on a non-idempotent sink.
# Q5. "Latency must drop from 1 minute to 1 second."
#     → trigger choice (processingTime / real-time mode), smaller batches,
#       shorter watermark, avoid heavy foreachBatch work, right-size shuffle
#       partitions (state store partitions are FIXED at first start!).

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Change the watermark in Cell 2 to "2 minutes", delete the checkpoint and
#     table, re-run Cells 3–6. When does each bar appear now? Is T5 counted?
#
# E2. Switch Cell 2 to outputMode("update") with a Delta sink — what goes
#     wrong? (Hint: Delta streaming writes support append/complete; update
#     needs foreachBatch + MERGE.) Implement it with foreachBatch.
#
# E3. Remove .withWatermark from Cell 7 (use dropDuplicates). Land 3 more
#     files and compare state rows. Why is this a production risk?
#
# E4. In Cell 8, change the join to LEFT OUTER. Land a trade with no quote.
#     When does its NULL-quote row appear?
#
# E5. Repeat Cells 13–14 on the APPEND checkpoint ({CK}/append). What
#     happens to the data, and why?
#
# E6. (Thinking) Spark state partitions are fixed by spark.sql.shuffle.
#     partitions at the FIRST start of a stateful query. Why can't Spark just
#     change it later? What would you set it to for a high-volume feed?
