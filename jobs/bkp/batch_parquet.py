import argparse
import csv
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, sum as sum_


FIELDS = [
    "timestamp_utc",
    "distribution",
    "partition_strategy",
    "spark_sql_shuffle_partitions",
    "input_rows",
    "groups",
    "elapsed_seconds",
    "input_path",
]


def main():
    parser = argparse.ArgumentParser(description="Executa um benchmark batch sobre dados Parquet.")
    parser.add_argument("--distribution", choices=["uniform", "skewed"], default="uniform")
    parser.add_argument("--partitions", default="default", help="default, 4, 16 ou outro inteiro positivo")
    parser.add_argument("--input", default=None)
    parser.add_argument("--results", default="/opt/tcc/results/batch_runs.csv")
    args = parser.parse_args()
    if args.partitions != "default":
        try:
            partitions = int(args.partitions)
        except ValueError:
            parser.error("--partitions deve ser 'default' ou um inteiro positivo")
        if partitions < 1:
            parser.error("--partitions deve ser 'default' ou um inteiro positivo")
    else:
        partitions = None

    input_path = args.input or f"/opt/tcc/data/raw/{args.distribution}"
    spark = SparkSession.builder.appName("TCC-Batch-Parquet").getOrCreate()
    source = spark.read.parquet(input_path)
    shuffle_setting = spark.conf.get("spark.sql.shuffle.partitions")
    repartitioned = source if partitions is None else source.repartition(partitions, "customer_id")

    started = time.perf_counter()
    aggregates = (
        repartitioned.groupBy("customer_id")
        .agg(count("*").alias("event_count"), sum_("amount").alias("amount_sum"))
        .collect()
    )
    elapsed = time.perf_counter() - started
    input_rows = sum(row["event_count"] for row in aggregates)

    os.makedirs(os.path.dirname(args.results), exist_ok=True)
    new_file = not os.path.exists(args.results) or os.path.getsize(args.results) == 0
    with open(args.results, "a", newline="", encoding="utf-8") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerow(
            {
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "distribution": args.distribution,
                "partition_strategy": args.partitions,
                "spark_sql_shuffle_partitions": shuffle_setting,
                "input_rows": input_rows,
                "groups": len(aggregates),
                "elapsed_seconds": f"{elapsed:.6f}",
                "input_path": input_path,
            }
        )

    print(
        f"Batch concluido: distribuicao={args.distribution}, "
        f"estrategia_particoes={args.partitions}, "
        f"spark.sql.shuffle.partitions={shuffle_setting}, linhas={input_rows}, "
        f"grupos={len(aggregates)}, tempo_s={elapsed:.6f}"
    )
    print(f"Resultado acumulado em: {args.results}")
    spark.stop()


if __name__ == "__main__":
    main()
