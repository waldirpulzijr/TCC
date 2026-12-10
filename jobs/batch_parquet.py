import argparse
import csv
import json
import os
import time
from datetime import datetime, timezone
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, sum as sum_


FIELDS = [
    "timestamp_utc",
    "application_id",
    "distribution",
    "strategy",
    "requested_partitions",
    "partition_key",
    "spark_sql_shuffle_partitions",
    "input_rows",
    "groups",
    "elapsed_seconds",
    "application_elapsed_seconds",
    "input_path",
]

METRIC_FIELDS = [
    "timestamp_utc", "application_id", "distribution", "strategy",
    "requested_partitions", "partition_key", "input_rows", "elapsed_seconds",
    "application_elapsed_seconds", "throughput_rows_per_second",
    "shuffle_read_bytes", "shuffle_write_bytes",
    "num_stages", "num_tasks", "stage_task_duration_quantiles_json", "metrics_error",
]


def decimal_csv(value):
    """Format a decimal with comma for CSV files opened with Brazilian Excel settings."""
    return str(value).replace(".", ",")


def ensure_csv_schema(path, fields, decimal_fields=()):
    """Preserve existing rows while normalizing delimiter, decimals, and columns."""
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return
    with open(path, "r", newline="", encoding="utf-8") as input_file:
        sample = input_file.read(8192)
        input_file.seek(0)
        first_line = sample.splitlines()[0] if sample.splitlines() else ""
        delimiter = ";" if first_line.count(";") > first_line.count(",") else ","
        reader = csv.DictReader(input_file, delimiter=delimiter)
        old_fields = reader.fieldnames or []
        rows = list(reader)
    if old_fields == fields and delimiter == ";":
        return
    unknown_fields = set(old_fields) - set(fields)
    if unknown_fields:
        raise ValueError(f"Colunas inesperadas em {path}: {sorted(unknown_fields)}")
    temporary_path = f"{path}.schema-tmp"
    with open(temporary_path, "w", newline="", encoding="utf-8") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=fields, delimiter=";")
        writer.writeheader()
        for row in rows:
            normalized = {field: row.get(field, "") for field in fields}
            for field in decimal_fields:
                value = normalized.get(field, "")
                if value and "," not in value:
                    normalized[field] = value.replace(".", ",")
            writer.writerow(normalized)
    os.replace(temporary_path, path)


def collect_spark_ui_metrics(spark_context):
    """Read shuffle and per-stage task summaries from this application's Spark UI."""
    ui_url = spark_context.uiWebUrl
    if not ui_url:
        raise RuntimeError("Spark UI URL indisponivel")

    app_id = spark_context.applicationId
    query = urlencode({"withSummaries": "true", "quantiles": "0.0,0.5,0.95,1.0"})
    endpoint = f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}/stages?{query}"
    last_error = None
    for _ in range(20):
        try:
            with urlopen(endpoint, timeout=3) as response:
                stages = json.loads(response.read().decode("utf-8"))
            stage_rows = []
            for stage in stages:
                distributions = stage.get("taskMetricsDistributions") or {}
                stage_rows.append({
                    "stage_id": stage.get("stageId"),
                    "stage_attempt_id": stage.get("attemptId"),
                    "name": stage.get("name"),
                    "num_tasks": stage.get("numTasks", 0),
                    "shuffle_read_bytes": stage.get("shuffleReadBytes", 0),
                    "shuffle_write_bytes": stage.get("shuffleWriteBytes", 0),
                    "task_duration_quantiles_ms": distributions.get("duration", []),
                })
            return {
                "application_id": app_id,
                "stages": stage_rows,
                "shuffle_read_bytes": sum(s["shuffle_read_bytes"] for s in stage_rows),
                "shuffle_write_bytes": sum(s["shuffle_write_bytes"] for s in stage_rows),
                "num_stages": len(stage_rows),
                "num_tasks": sum(s["num_tasks"] for s in stage_rows),
            }
        except (URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_error = exc
            time.sleep(0.25)
    raise RuntimeError(f"Nao foi possivel ler as metricas da Spark UI: {last_error}")


def main():
    parser = argparse.ArgumentParser(description="Executa benchmark batch sobre dados Parquet.")
    parser.add_argument("--distribution", choices=["uniform", "skewed"], default="uniform")
    parser.add_argument(
        "--strategy",
        choices=["default", "fixed", "by_key"],
        required=True,
        help="default: sem reparticionamento; fixed: round-robin; by_key: hash por customer_id",
    )
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--input", default=None)
    parser.add_argument("--results", default="/opt/tcc/results/batch_runs.csv")
    parser.add_argument("--metrics-results", default="/opt/tcc/results/batch_metrics.csv")
    parser.add_argument(
        "--aggregate-results",
        default="/opt/tcc/results/comparison_batch_aggregates.csv",
    )
    args = parser.parse_args()

    if args.partitions < 1:
        parser.error("--partitions deve ser um inteiro positivo")
    if args.strategy == "default" and args.partitions != 4:
        parser.error("--partitions só se aplica às estratégias fixed e by_key")

    input_path = args.input or f"/opt/tcc/data/raw/{args.distribution}"
    application_started = time.perf_counter()
    spark = SparkSession.builder.appName("TCC-Batch-Parquet").getOrCreate()
    source = spark.read.parquet(input_path)
    shuffle_setting = spark.conf.get("spark.sql.shuffle.partitions")

    if args.strategy == "default":
        prepared = source
        requested_partitions = "default"
        partition_key = "none"
    elif args.strategy == "fixed":
        prepared = source.repartition(args.partitions)
        requested_partitions = str(args.partitions)
        partition_key = "none"
    else:
        prepared = source.repartition(args.partitions, "customer_id")
        requested_partitions = str(args.partitions)
        partition_key = "customer_id"

    started = time.perf_counter()
    aggregates = (
        prepared.groupBy("customer_id")
        .agg(count("*").alias("event_count"), sum_("amount").alias("amount_sum"))
        .collect()
    )
    elapsed = time.perf_counter() - started                      ### latência
    input_rows = sum(row["event_count"] for row in aggregates)

    try:
        ui_metrics = collect_spark_ui_metrics(spark.sparkContext)
        metrics_error = ""
    except RuntimeError as exc:
        ui_metrics = {
            "application_id": spark.sparkContext.applicationId,
            "stages": [], "shuffle_read_bytes": "", "shuffle_write_bytes": "",
            "num_stages": "", "num_tasks": "",
        }
        metrics_error = str(exc)

    spark.stop()
    application_elapsed = time.perf_counter() - application_started

    if args.aggregate_results:
        aggregate_fields = [
            "application_id", "distribution", "strategy", "requested_partitions",
            "customer_id", "event_count", "amount_sum",
        ]
        aggregate_dir = os.path.dirname(args.aggregate_results)
        if aggregate_dir:
            os.makedirs(aggregate_dir, exist_ok=True)
        aggregate_new_file = (
            not os.path.exists(args.aggregate_results)
            or os.path.getsize(args.aggregate_results) == 0
        )
        with open(args.aggregate_results, "a", newline="", encoding="utf-8") as aggregate_file:
            aggregate_writer = csv.DictWriter(
                aggregate_file, fieldnames=aggregate_fields, delimiter=";"
            )
            if aggregate_new_file:
                aggregate_writer.writeheader()
            for row in aggregates:
                aggregate_writer.writerow({
                    "application_id": ui_metrics["application_id"],
                    "distribution": args.distribution,
                    "strategy": args.strategy,
                    "requested_partitions": requested_partitions,
                    "customer_id": row["customer_id"],
                    "event_count": row["event_count"],
                    "amount_sum": decimal_csv(f"{row['amount_sum']:.6f}"),
                })

    results_dir = os.path.dirname(args.results)
    if results_dir:
        os.makedirs(results_dir, exist_ok=True)

    ensure_csv_schema(
        args.results,
        FIELDS,
        decimal_fields=("elapsed_seconds", "application_elapsed_seconds"),
    )
    new_file = not os.path.exists(args.results) or os.path.getsize(args.results) == 0
    with open(args.results, "a", newline="", encoding="utf-8") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=FIELDS, delimiter=";")
        if new_file:
            writer.writeheader()
        writer.writerow(
            {
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "application_id": ui_metrics["application_id"],
                "distribution": args.distribution,
                "strategy": args.strategy,
                "requested_partitions": requested_partitions,
                "partition_key": partition_key,
                "spark_sql_shuffle_partitions": shuffle_setting,
                "input_rows": input_rows,
                "groups": len(aggregates),
                "elapsed_seconds": decimal_csv(f"{elapsed:.6f}"),
                "application_elapsed_seconds": decimal_csv(f"{application_elapsed:.6f}"),
                "input_path": input_path,
            }
        )

    metrics_dir = os.path.dirname(args.metrics_results)
    if metrics_dir:
        os.makedirs(metrics_dir, exist_ok=True)
    ensure_csv_schema(
        args.metrics_results,
        METRIC_FIELDS,
        decimal_fields=(
            "elapsed_seconds", "application_elapsed_seconds",
            "throughput_rows_per_second",
        ),
    )
    metrics_new_file = (
        not os.path.exists(args.metrics_results)
        or os.path.getsize(args.metrics_results) == 0
    )
    with open(args.metrics_results, "a", newline="", encoding="utf-8") as metrics_file:
        metrics_writer = csv.DictWriter(metrics_file, fieldnames=METRIC_FIELDS, delimiter=";")
        if metrics_new_file:
            metrics_writer.writeheader()
        metrics_writer.writerow({
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "application_id": ui_metrics["application_id"],
            "distribution": args.distribution,
            "strategy": args.strategy,
            "requested_partitions": requested_partitions,
            "partition_key": partition_key,
            "input_rows": input_rows,
            "elapsed_seconds": decimal_csv(f"{elapsed:.6f}"),
            "application_elapsed_seconds": decimal_csv(f"{application_elapsed:.6f}"),
            "throughput_rows_per_second": decimal_csv(f"{input_rows / elapsed:.3f}") if elapsed else "", ### Throughput
            "shuffle_read_bytes": ui_metrics["shuffle_read_bytes"],
            "shuffle_write_bytes": ui_metrics["shuffle_write_bytes"],
            "num_stages": ui_metrics["num_stages"],
            "num_tasks": ui_metrics["num_tasks"],
            "stage_task_duration_quantiles_json": json.dumps(ui_metrics["stages"], ensure_ascii=False),
            "metrics_error": metrics_error,
        })

    print(
        f"Batch concluido: distribuicao={args.distribution}, estrategia={args.strategy}, "
        f"particoes_solicitadas={requested_partitions}, chave={partition_key}, "
        f"spark.sql.shuffle.partitions={shuffle_setting}, linhas={input_rows}, "
        f"grupos={len(aggregates)}, latencia_processamento_s={elapsed:.6f}, "
        f"tempo_aplicacao_ate_resultado_s={application_elapsed:.6f}"
    )

    print(f"Resultado acumulado em: {args.results}")
    print(f"Metricas detalhadas em: {args.metrics_results}")

    if metrics_error:
        print(f"Aviso: {metrics_error}")

if __name__ == "__main__":
    main()
