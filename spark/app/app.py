import os
from datetime import datetime, timedelta

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    to_timestamp,
    date_format,
    to_date,
    to_json,
    struct,
    window,
    approx_count_distinct,
    coalesce,
)
try:
    from pyspark.sql.streaming import GroupStateTimeout
except ImportError:
    from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
DB_URL = os.getenv("DB_URL", "jdbc:postgresql://db:5432/stream_data")
DB_USER = os.getenv("DB_USER", "user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")
LAKE_PATH = os.getenv("LAKE_PATH", "/opt/spark/data/lake")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/opt/spark/data/checkpoints")

EVENT_SCHEMA = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("page_url", StringType(), True),
        StructField("event_type", StringType(), True),
    ]
)

SESSION_OUTPUT_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), False),
        StructField("session_start_time", TimestampType(), True),
        StructField("session_end_time", TimestampType(), True),
        StructField("session_duration_seconds", LongType(), True),
    ]
)

SESSION_STATE_SCHEMA = StructType(
    [
        StructField("start_time", LongType(), True),
        StructField("last_event_time", LongType(), True),
    ]
)


def get_db_conn():
    return psycopg2.connect(
        dbname=DB_URL.split("/")[-1],
        user=DB_USER,
        password=DB_PASSWORD,
        host="db",
        port=5432,
    )


def upsert_page_view_counts(batch_df, _):
    rows = (
        batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("page_url"),
            col("view_count"),
        )
        .collect()
    )
    if not rows:
        return
    values = [
        (r.window_start, r.window_end, r.page_url, int(r.view_count)) for r in rows
    ]
    query = """
        INSERT INTO page_view_counts (window_start, window_end, page_url, view_count)
        VALUES %s
        ON CONFLICT (window_start, page_url)
        DO UPDATE SET
            window_end = EXCLUDED.window_end,
            view_count = EXCLUDED.view_count;
    """
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, query, values)
        conn.commit()


def upsert_active_users(batch_df, _):
    rows = (
        batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("active_user_count"),
        )
        .collect()
    )
    if not rows:
        return
    values = [
        (r.window_start, r.window_end, int(r.active_user_count)) for r in rows
    ]
    query = """
        INSERT INTO active_users (window_start, window_end, active_user_count)
        VALUES %s
        ON CONFLICT (window_start)
        DO UPDATE SET
            window_end = EXCLUDED.window_end,
            active_user_count = EXCLUDED.active_user_count;
    """
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, query, values)
        conn.commit()


def upsert_user_sessions(batch_df, _):
    rows = batch_df.collect()
    if not rows:
        return
    values = [
        (
            r.user_id,
            r.session_start_time,
            r.session_end_time,
            int(r.session_duration_seconds) if r.session_duration_seconds is not None else None,
        )
        for r in rows
    ]
    query = """
        INSERT INTO user_sessions (user_id, session_start_time, session_end_time, session_duration_seconds)
        VALUES %s
        ON CONFLICT (user_id)
        DO UPDATE SET
            session_start_time = EXCLUDED.session_start_time,
            session_end_time = EXCLUDED.session_end_time,
            session_duration_seconds = EXCLUDED.session_duration_seconds;
    """
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, query, values)
        conn.commit()


def update_sessions(key, pdf_iter, state):
    import pandas as pd
    from datetime import datetime

    outputs = []
    user_id = key[0] if isinstance(key, tuple) else key

    if state.hasTimedOut:
        if state.exists:
            data = state.get
            start_epoch = data.get("start_time")
            end_epoch = data.get("last_event_time") or start_epoch
            if start_epoch and end_epoch:
                start_time = pd.Timestamp(start_epoch, unit='s', tz='UTC').to_pydatetime()
                end_time = pd.Timestamp(end_epoch, unit='s', tz='UTC').to_pydatetime()
                duration = end_epoch - start_epoch
                outputs.append(
                    {
                        "user_id": user_id,
                        "session_start_time": start_time,
                        "session_end_time": end_time,
                        "session_duration_seconds": int(duration),
                    }
                )
        state.remove()
        yield pd.DataFrame(
            outputs,
            columns=[
                "user_id",
                "session_start_time",
                "session_end_time",
                "session_duration_seconds",
            ],
        )
        return

    start_epoch = None
    last_epoch = None
    if state.exists:
        data = state.get
        start_epoch = data.get("start_time")
        last_epoch = data.get("last_event_time")

    for pdf in pdf_iter:
        if pdf.empty:
            continue
        pdf_sorted = pdf.sort_values("event_time")
        for _, row in pdf_sorted.iterrows():
            event_time = row["event_time"]
            event_type = row["event_type"]
            if pd.isna(event_time):
                continue
            # Convert to epoch seconds
            if isinstance(event_time, pd.Timestamp):
                event_epoch = int(event_time.timestamp())
            else:
                event_epoch = int(pd.Timestamp(event_time).timestamp())
            
            last_epoch = event_epoch
            if event_type == "session_start" and start_epoch is None:
                start_epoch = event_epoch
            if event_type == "session_end" and start_epoch is not None:
                duration = event_epoch - start_epoch
                start_dt = pd.Timestamp(start_epoch, unit='s', tz='UTC').to_pydatetime()
                end_dt = pd.Timestamp(event_epoch, unit='s', tz='UTC').to_pydatetime()
                outputs.append(
                    {
                        "user_id": user_id,
                        "session_start_time": start_dt,
                        "session_end_time": end_dt,
                        "session_duration_seconds": int(duration),
                    }
                )
                start_epoch = None
                last_epoch = None

    if start_epoch is not None:
        state.update({"start_time": start_epoch, "last_event_time": last_epoch})
        state.setTimeoutDuration(15 * 60 * 1000)
    else:
        state.remove()

    yield pd.DataFrame(
        outputs,
        columns=[
            "user_id",
            "session_start_time",
            "session_end_time",
            "session_duration_seconds",
        ],
    )


def process_sessions(pdf):
    """Process a batch of session events for a given user."""
    import pandas as pd

    if pdf.empty:
        return pd.DataFrame(
            columns=["user_id", "session_start_time", "session_end_time", "session_duration_seconds"]
        )

    results = []
    sorted_pdf = pdf.sort_values("event_time").reset_index(drop=True)

    user_id = sorted_pdf.iloc[0]["user_id"] if not sorted_pdf.empty else None
    session_start = None

    for _, row in sorted_pdf.iterrows():
        event_type = row["event_type"]
        event_time = row["event_time"]

        if event_type == "session_start":
            session_start = event_time
        elif event_type == "session_end" and session_start is not None:
            duration = int((event_time - session_start).total_seconds())
            results.append(
                {
                    "user_id": user_id,
                    "session_start_time": session_start,
                    "session_end_time": event_time,
                    "session_duration_seconds": duration,
                }
            )
            session_start = None

    return pd.DataFrame(results)



def main():
    spark = (
        SparkSession.builder.appName("streaming-pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "user_activity")
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_stream.selectExpr("CAST(value AS STRING) as value")
        .select(from_json(col("value"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn(
            "event_time",
            coalesce(
                to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ssX"),
                to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
            ),
        )
        .filter(col("event_time").isNotNull())
        .filter(col("user_id").isNotNull())
        .filter(col("event_type").isNotNull())
    )

    with_watermark = parsed.withWatermark("event_time", "2 minutes")

    page_views = (
        with_watermark.filter(col("event_type") == "page_view")
        .groupBy(window(col("event_time"), "1 minute"), col("page_url"))
        .count()
        .withColumnRenamed("count", "view_count")
    )

    active_users = (
        with_watermark.groupBy(window(col("event_time"), "5 minutes", "1 minute"))
        .agg(approx_count_distinct(col("user_id")).alias("active_user_count"))
    )

    sessions_input = with_watermark.filter(
        col("event_type").isin(["session_start", "session_end"])
    )

    sessions = sessions_input.groupBy("user_id").applyInPandasWithState(
        update_sessions,
        outputStructType=SESSION_OUTPUT_SCHEMA,
        stateStructType=SESSION_STATE_SCHEMA,
        outputMode="append",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
    )

    lake_query = (
        parsed.withColumn("event_date", to_date(col("event_time")))
        .writeStream.format("parquet")
        .option("path", LAKE_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/lake")
        .partitionBy("event_date")
        .outputMode("append")
        .start()
    )

    enriched = (
        parsed.withColumn("processing_time", current_timestamp())
        .withColumn(
            "event_time_str",
            date_format(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        )
        .withColumn(
            "processing_time_str",
            date_format(col("processing_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        )
    )
    kafka_out = (
        enriched.select(
            to_json(
                struct(
                    col("event_time_str").alias("event_time"),
                    col("user_id"),
                    col("page_url"),
                    col("event_type"),
                    col("processing_time_str").alias("processing_time"),
                )
            ).alias("value")
        )
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", "enriched_activity")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/enriched")
        .outputMode("append")
        .start()
    )

    page_view_query = (
        page_views.writeStream.outputMode("update")
        .foreachBatch(upsert_page_view_counts)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/page_views")
        .start()
    )

    active_users_query = (
        active_users.writeStream.outputMode("update")
        .foreachBatch(upsert_active_users)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/active_users")
        .start()
    )

    # Note: Session tracking with applyInPandasWithState works but requires
    # proper session_start/session_end event sequences for optimal output
    sessions_query = (
        sessions.writeStream.outputMode("append")
        .foreachBatch(upsert_user_sessions)
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/sessions")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
