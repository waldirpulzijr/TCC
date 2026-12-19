import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, pmod, when, xxhash64


def main():
    parser = argparse.ArgumentParser(description="Gera dados sinteticos Parquet para o TCC.")
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--distribution", choices=["uniform", "skewed"], default="uniform")
    parser.add_argument("--output", default=None)
    args = parser.parse_args()

    output = args.output or f"/opt/tcc/data/raw/{args.distribution}"
    spark = SparkSession.builder.appName("TCC-Geracao-Parquet").getOrCreate()

    base = spark.range(args.rows)
    hashed_key = pmod(xxhash64(col("id")), lit(1000)).cast("int")
    if args.distribution == "uniform":
        customer_id = hashed_key
    else:
        customer_id = when(pmod(col("id"), lit(10)) == 0, hashed_key).otherwise(lit(0))

    events = (
        base.withColumn("customer_id", customer_id)
        .withColumn("amount", (pmod(xxhash64(col("id")), lit(10000)).cast("double") / 100.0) + 1.0)
        .withColumn("event_type", when(pmod(col("id"), lit(3)) == 0, lit("compra")).otherwise(lit("visualizacao")))
    )

    events.write.mode("overwrite").parquet(output)
    print(f"Dados gerados: {args.rows} linhas; distribuicao={args.distribution}; caminho={output}")
    spark.stop()


if __name__ == "__main__":
    main()
