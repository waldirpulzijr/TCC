import argparse
import csv
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp, expr, from_json, max as max_, count
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType


def parse_args():
    parser = argparse.ArgumentParser(description="Lê um tópico Kafka e registra métricas do streaming Spark.")
    parser.add_argument("--topic", default="tcc-eventos-4")
    parser.add_argument("--strategy", choices=["default", "fixed", "by_key"], default="default")
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    parser.add_argument("--progress-results", default="/opt/tcc/results/stream_progress.csv")
    parser.add_argument("--latency-results", default="/opt/tcc/results/stream_latency.csv")
    parser.add_argument("--show-events", action="store_true", help="Mostra eventos no console; adiciona custo ao benchmark")
    args = parser.parse_args()
    if args.partitions < 1:
        parser.error("--partitions deve ser um inteiro positivo")
    return args


def append_csv(path, fields, row):
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    new_file = not os.path.exists(path) or os.path.getsize(path) == 0
    with open(path, "a", newline="", encoding="utf-8") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=fields)
        if new_file:
            writer.writeheader()
        writer.writerow(row)


def progress_as_dict(progress):
    if isinstance(progress, dict):
        return progress
    if isinstance(progress, str):
        return json.loads(progress)
    json_value = getattr(progress, "json", None)
    if callable(json_value):
        json_value = json_value()
    if isinstance(json_value, str):
        return json.loads(json_value)
    return dict(progress)


def main():
    args = parse_args()
    bootstrap_servers = "kafka:19092"
    schema = StructType(
        [
            StructField("event_id", LongType(), True),
            StructField("event_time", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("amount", DoubleType(), True),
        ]
    )

    spark = (
        SparkSession.builder
        .appName(f"TCC-Streaming-{args.strategy}-{args.partitions}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .load()
    )

    parsed_events = (
        kafka_events.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_value")
        .select("kafka_key", from_json(col("json_value"), schema).alias("event"))
        .select("kafka_key", "event.*")
        .withColumn("event_time", col("event_time").cast(TimestampType()))
    )

    if args.strategy == "fixed":
        processed_events = parsed_events.repartition(args.partitions)
    elif args.strategy == "by_key":
        processed_events = parsed_events.repartition(args.partitions, "customer_id")
    else:
        processed_events = parsed_events

    print(
        f"Streaming iniciado: tópico={args.topic}, estratégia={args.strategy}, "
        f"partições={args.partitions if args.strategy != 'default' else 'padrão'}, "
        f"offsets={args.starting_offsets}"
    )

    progress_fields = [
        "recorded_at_utc", "query_id", "query_run_id", "topic", "strategy",
        "requested_partitions", "batch_id", "progress_timestamp", "input_rows",
        "input_rows_per_second", "processed_rows_per_second", "trigger_execution_ms",
        "batch_duration_ms", "source_start_offsets_json", "source_end_offsets_json",
    ]
    latency_fields = [
        "recorded_at_utc", "query_id", "query_run_id", "topic", "strategy",
        "requested_partitions", "batch_id", "input_rows", "valid_event_timestamps",
        "avg_event_latency_ms", "p95_event_latency_ms", "max_event_latency_ms",
    ]
    progress_file = args.progress_results
    latency_file = args.latency_results
    query = None

    def process_batch(batch_df, batch_id):
        if args.show_events:
            batch_df.show(40, truncate=False)
        timed = (
            batch_df
            .withColumn("_processed_at", current_timestamp())
            .withColumn(
                "_latency_ms",
                (col("_processed_at").cast("double") - col("event_time").cast("double")) * 1000,
            )
        )
        stats = timed.agg(
            count("*").alias("input_rows"),
            count("event_time").alias("valid_event_timestamps"),
            avg("_latency_ms").alias("avg_event_latency_ms"),
            expr("percentile_approx(_latency_ms, 0.95, 10000)").alias("p95_event_latency_ms"),
            max_("_latency_ms").alias("max_event_latency_ms"),
        ).first()
        append_csv(latency_file, latency_fields, {
            "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
            "query_id": query.id,
            "query_run_id": query.runId,
            "topic": args.topic,
            "strategy": args.strategy,
            "requested_partitions": args.partitions if args.strategy != "default" else "default",
            "batch_id": batch_id,
            "input_rows": stats["input_rows"],
            "valid_event_timestamps": stats["valid_event_timestamps"],
            "avg_event_latency_ms": stats["avg_event_latency_ms"],
            "p95_event_latency_ms": stats["p95_event_latency_ms"],
            "max_event_latency_ms": stats["max_event_latency_ms"],
        })

    query = (
        processed_events.writeStream.outputMode("append")
        .foreachBatch(process_batch)
        .trigger(processingTime="5 seconds")
        .start()
    )

    last_batch_id = -1
    try:
        while query.isActive:
            updates = query.recentProgress
            if callable(updates):
                updates = updates()
            if not updates:
                latest = query.lastProgress
                updates = [latest] if latest else []
            for item in updates:
                if item is None:
                    continue
                progress = progress_as_dict(item)
                batch_id = progress.get("batchId")
                input_rows = progress.get("numInputRows", 0)
                if batch_id is None or input_rows <= 0 or batch_id <= last_batch_id:
                    continue
                sources = progress.get("sources") or [{}]
                source = sources[0]
                durations = progress.get("durationMs") or {}
                append_csv(progress_file, progress_fields, {
                    "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
                    "query_id": progress.get("id", query.id),
                    "query_run_id": progress.get("runId", query.runId),
                    "topic": args.topic,
                    "strategy": args.strategy,
                    "requested_partitions": args.partitions if args.strategy != "default" else "default",
                    "batch_id": batch_id,
                    "progress_timestamp": progress.get("timestamp"),
                    "input_rows": input_rows,
                    "input_rows_per_second": progress.get("inputRowsPerSecond"),
                    "processed_rows_per_second": progress.get("processedRowsPerSecond"),
                    "trigger_execution_ms": durations.get("triggerExecution"),
                    "batch_duration_ms": progress.get("batchDuration"),
                    "source_start_offsets_json": json.dumps(source.get("startOffset"), ensure_ascii=False),
                    "source_end_offsets_json": json.dumps(source.get("endOffset"), ensure_ascii=False),
                })
                last_batch_id = batch_id
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("Parando consulta de streaming...")
    finally:
        query.stop()
        print(f"Progresso dos microbatches em: {progress_file}")
        print(f"Latencia dos eventos em: {latency_file}")


if __name__ == "__main__":
    main()
