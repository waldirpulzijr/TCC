import argparse
import csv
import json
import os
import time
import uuid
from datetime import datetime, timezone
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as sum_
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType


BATCH_FIELDS = [
    "recorded_at_utc", "run_id", "application_id", "query_id", "query_run_id",
    "distribution", "topic", "strategy", "requested_partitions", "batch_id",
    "input_rows", "groups", "processing_seconds", "throughput_rows_per_second",
]
PROGRESS_FIELDS = [
    "recorded_at_utc", "run_id", "application_id", "query_id", "query_run_id",
    "distribution", "topic", "strategy", "requested_partitions", "batch_id",
    "input_rows", "input_rows_per_second", "processed_rows_per_second",
    "trigger_execution_ms", "batch_duration_ms", "source_start_offsets_json",
    "source_end_offsets_json",
]
RUN_FIELDS = [
    "recorded_at_utc", "run_id", "application_id", "query_id", "query_run_id",
    "distribution", "topic", "strategy", "requested_partitions", "expected_rows",
    "processed_rows", "microbatches", "processing_seconds_total",
    "aggregate_throughput_rows_per_second", "query_elapsed_seconds",
    "query_throughput_rows_per_second",
    "application_elapsed_seconds", "shuffle_read_bytes", "shuffle_write_bytes",
    "num_stages", "num_tasks", "metrics_error", "status",
]
AGGREGATE_FIELDS = [
    "run_id", "application_id", "distribution", "strategy", "requested_partitions",
    "customer_id", "event_count", "amount_sum",
]


def parse_args():
    parser = argparse.ArgumentParser(
        description="Processa em streaming no Kafka os mesmos registros do Parquet batch."
    )
    parser.add_argument("--topic", required=True)
    parser.add_argument("--distribution", choices=["uniform", "skewed"], required=True)
    parser.add_argument("--strategy", choices=["default", "fixed", "by_key"], required=True)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--shuffle-partitions", type=int, default=200)
    parser.add_argument("--expected-rows", type=int, default=100000)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=10000)
    parser.add_argument("--trigger-interval", default="1 second")
    parser.add_argument("--timeout-seconds", type=int, default=300)
    parser.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    parser.add_argument("--batch-results", default="/opt/tcc/results/stream_comparison_batches.csv")
    parser.add_argument("--progress-results", default="/opt/tcc/results/stream_comparison_progress.csv")
    parser.add_argument("--run-results", default="/opt/tcc/results/stream_comparison_runs.csv")
    parser.add_argument("--aggregate-results", default="/opt/tcc/results/stream_comparison_aggregates.csv")
    args = parser.parse_args()
    for name in ("partitions", "shuffle_partitions", "expected_rows", "max_offsets_per_trigger", "timeout_seconds"):
        if getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} deve ser positivo")
    if args.strategy == "default":
        args.requested_partitions = "default"
    else:
        args.requested_partitions = str(args.partitions)
    return args


def decimal_csv(value):
    if value is None:
        return ""
    return str(value).replace(".", ",")


def append_csv(path, fields, row, decimal_fields=()):
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    new_file = not os.path.exists(path) or os.path.getsize(path) == 0
    normalized = dict(row)
    for field in decimal_fields:
        normalized[field] = decimal_csv(normalized.get(field))
    with open(path, "a", newline="", encoding="utf-8") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=fields, delimiter=";")
        if new_file:
            writer.writeheader()
        writer.writerow(normalized)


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


def collect_spark_ui_metrics(spark_context):
    ui_url = spark_context.uiWebUrl
    if not ui_url:
        raise RuntimeError("Spark UI URL indisponível")
    app_id = spark_context.applicationId
    query = urlencode({"withSummaries": "true", "quantiles": "0.0,0.5,0.95,1.0"})
    endpoint = f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}/stages?{query}"
    last_error = None
    for _ in range(20):
        try:
            with urlopen(endpoint, timeout=3) as response:
                stages = json.loads(response.read().decode("utf-8"))
            return {
                "shuffle_read_bytes": sum(stage.get("shuffleReadBytes", 0) for stage in stages),
                "shuffle_write_bytes": sum(stage.get("shuffleWriteBytes", 0) for stage in stages),
                "num_stages": len(stages),
                "num_tasks": sum(stage.get("numTasks", 0) for stage in stages),
            }
        except (URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_error = exc
            time.sleep(0.25)
    raise RuntimeError(f"Não foi possível ler as métricas da Spark UI: {last_error}")


def main():
    args = parse_args()
    run_id = str(uuid.uuid4())
    application_started = time.perf_counter()
    schema = StructType([
        StructField("event_id", LongType(), True),
        StructField("event_time", StringType(), True),
        StructField("customer_id", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("amount", DoubleType(), True),
    ])
    spark = (
        SparkSession.builder
        .appName(f"TCC-Streaming-{args.distribution}-{args.strategy}-{args.requested_partitions}")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    application_id = spark.sparkContext.applicationId

    kafka_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:19092")
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .load()
    )
    events = (
        kafka_events.selectExpr("CAST(value AS STRING) AS json_value")
        .selectExpr(f"from_json(json_value, '{schema.simpleString()}') AS event")
        .select("event.*")
        .withColumn("event_time", col("event_time").cast(TimestampType()))
    )

    latest_query = {"query": None}
    batch_ids = set()
    aggregate_totals = {}
    processing_seconds_total = 0.0

    def process_batch(batch_df, batch_id):
        nonlocal processing_seconds_total
        started = time.perf_counter()
        if args.strategy == "fixed":
            prepared = batch_df.repartition(args.partitions)
        elif args.strategy == "by_key":
            prepared = batch_df.repartition(args.partitions, "customer_id")
        else:
            prepared = batch_df

        aggregates = (
            prepared.groupBy("customer_id")
            .agg(
                count("*").alias("event_count"),
                sum_("amount").alias("amount_sum"),
            )
            .collect()
        )
        processing_seconds = time.perf_counter() - started
        processing_seconds_total += processing_seconds
        input_rows = sum(int(row["event_count"]) for row in aggregates)
        for row in aggregates:
            customer_id = int(row["customer_id"])
            current = aggregate_totals.setdefault(customer_id, [0, 0.0])
            current[0] += int(row["event_count"])
            current[1] += float(row["amount_sum"] or 0.0)
        query = latest_query["query"]
        append_csv(args.batch_results, BATCH_FIELDS, {
            "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id,
            "application_id": application_id,
            "query_id": str(query.id) if query else "",
            "query_run_id": str(query.runId) if query else "",
            "distribution": args.distribution,
            "topic": args.topic,
            "strategy": args.strategy,
            "requested_partitions": args.requested_partitions,
            "batch_id": batch_id,
            "input_rows": input_rows,
            "groups": len(aggregates),
            "processing_seconds": processing_seconds,
            "throughput_rows_per_second": input_rows / processing_seconds if processing_seconds else None,
        }, decimal_fields=("processing_seconds", "throughput_rows_per_second"))
        batch_ids.add(batch_id)
        print(
            f"Microbatch {batch_id}: registros={input_rows}, grupos={len(aggregates)}, "
            f"processamento_s={processing_seconds:.3f}"
        )

    query = (
        events.writeStream.outputMode("append")
        .foreachBatch(process_batch)
        .trigger(processingTime=args.trigger_interval)
        .start()
    )
    latest_query["query"] = query
    query_started = time.perf_counter()
    total_rows = 0
    last_batch_id = -1
    status = "timeout"
    print(
        f"Streaming iniciado: tópico={args.topic}, distribuição={args.distribution}, "
        f"estratégia={args.strategy}, partições={args.requested_partitions}, "
        f"esperados={args.expected_rows}, startingOffsets={args.starting_offsets}."
    )

    try:
        while query.isActive and time.perf_counter() - query_started < args.timeout_seconds:
            updates = query.recentProgress
            if callable(updates):
                updates = updates()
            for item in updates or []:
                if item is None:
                    continue
                progress = progress_as_dict(item)
                batch_id = progress.get("batchId")
                input_rows = int(progress.get("numInputRows", 0) or 0)
                if batch_id is None or input_rows <= 0 or batch_id <= last_batch_id:
                    continue
                sources = progress.get("sources") or [{}]
                source = sources[0]
                durations = progress.get("durationMs") or {}
                query_id = progress.get("id", str(query.id))
                query_run_id = progress.get("runId", str(query.runId))
                append_csv(args.progress_results, PROGRESS_FIELDS, {
                    "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
                    "run_id": run_id,
                    "application_id": application_id,
                    "query_id": query_id,
                    "query_run_id": query_run_id,
                    "distribution": args.distribution,
                    "topic": args.topic,
                    "strategy": args.strategy,
                    "requested_partitions": args.requested_partitions,
                    "batch_id": batch_id,
                    "input_rows": input_rows,
                    "input_rows_per_second": decimal_csv(progress.get("inputRowsPerSecond")),
                    "processed_rows_per_second": decimal_csv(progress.get("processedRowsPerSecond")),
                    "trigger_execution_ms": durations.get("triggerExecution"),
                    "batch_duration_ms": progress.get("batchDuration"),
                    "source_start_offsets_json": json.dumps(source.get("startOffset"), ensure_ascii=False),
                    "source_end_offsets_json": json.dumps(source.get("endOffset"), ensure_ascii=False),
                })
                total_rows += input_rows
                last_batch_id = batch_id
                print(f"Progresso: {total_rows}/{args.expected_rows} eventos lidos do Kafka.")
            if total_rows >= args.expected_rows:
                status = "complete" if total_rows == args.expected_rows else "row_count_mismatch"
                query.stop()
                break
            time.sleep(0.25)
        if total_rows < args.expected_rows:
            status = "incomplete"
    except KeyboardInterrupt:
        status = "interrupted"
        print("Interrompido pelo usuário.")
    finally:
        if query.isActive:
            query.stop()
        query_elapsed = time.perf_counter() - query_started
        query_id = str(query.id)
        query_run_id = str(query.runId)
        try:
            ui_metrics = collect_spark_ui_metrics(spark.sparkContext)
            metrics_error = ""
        except RuntimeError as exc:
            ui_metrics = {
                "shuffle_read_bytes": "", "shuffle_write_bytes": "",
                "num_stages": "", "num_tasks": "",
            }
            metrics_error = str(exc)
        spark.stop()
        application_elapsed = time.perf_counter() - application_started
        if status == "complete":
            aggregate_new_file = (
                not os.path.exists(args.aggregate_results)
                or os.path.getsize(args.aggregate_results) == 0
            )
            aggregate_dir = os.path.dirname(args.aggregate_results)
            if aggregate_dir:
                os.makedirs(aggregate_dir, exist_ok=True)
            with open(args.aggregate_results, "a", newline="", encoding="utf-8") as aggregate_file:
                writer = csv.DictWriter(aggregate_file, fieldnames=AGGREGATE_FIELDS, delimiter=";")
                if aggregate_new_file:
                    writer.writeheader()
                for customer_id, (event_count, amount_sum) in sorted(aggregate_totals.items()):
                    writer.writerow({
                        "run_id": run_id,
                        "application_id": application_id,
                        "distribution": args.distribution,
                        "strategy": args.strategy,
                        "requested_partitions": args.requested_partitions,
                        "customer_id": customer_id,
                        "event_count": event_count,
                        "amount_sum": decimal_csv(f"{amount_sum:.6f}"),
                    })
        append_csv(args.run_results, RUN_FIELDS, {
            "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id,
            "application_id": application_id,
            "query_id": query_id,
            "query_run_id": query_run_id,
            "distribution": args.distribution,
            "topic": args.topic,
            "strategy": args.strategy,
            "requested_partitions": args.requested_partitions,
            "expected_rows": args.expected_rows,
            "processed_rows": total_rows,
            "microbatches": len(batch_ids),
            "processing_seconds_total": processing_seconds_total,
            "aggregate_throughput_rows_per_second": (
                total_rows / processing_seconds_total if processing_seconds_total else None
            ),
            "query_elapsed_seconds": query_elapsed,
            "query_throughput_rows_per_second": (
                total_rows / query_elapsed if query_elapsed else None
            ),
            "application_elapsed_seconds": application_elapsed,
            "shuffle_read_bytes": ui_metrics["shuffle_read_bytes"],
            "shuffle_write_bytes": ui_metrics["shuffle_write_bytes"],
            "num_stages": ui_metrics["num_stages"],
            "num_tasks": ui_metrics["num_tasks"],
            "metrics_error": metrics_error,
            "status": status,
        }, decimal_fields=(
            "processing_seconds_total", "aggregate_throughput_rows_per_second",
            "query_elapsed_seconds", "query_throughput_rows_per_second",
            "application_elapsed_seconds",
        ))
        print(
            f"Streaming finalizado: status={status}, registros={total_rows}, "
            f"microbatches={len(batch_ids)}, tempo_query_s={query_elapsed:.3f}, "
            f"tempo_aplicacao_s={application_elapsed:.3f}"
        )

    if status != "complete":
        raise RuntimeError(
            f"Streaming terminou com status={status}: esperados {args.expected_rows}, "
            f"processados {total_rows}. Verifique se o tópico contém exatamente um conjunto novo."
        )


if __name__ == "__main__":
    main()
