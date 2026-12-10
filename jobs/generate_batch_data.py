import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, pmod, when, xxhash64

def main():
    parser = argparse.ArgumentParser(description="Gera dados sinteticos Parquet para o TCC.")
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--distribution", choices=["uniform", "skewed"], default="uniform")
    parser.add_argument(
        "--hot-key-percent",
        type=int,
        default=50,
        help="Percentual dos registros skewed direcionado a customer_id=0 (1-99)",
    )
    parser.add_argument("--output", default=None)
    parser.add_argument(
        "--json-output",
        default=None,
        help="Pasta JSON de apoio para publicar os mesmos registros no Kafka",
    )
    args = parser.parse_args()

    if args.rows < 1:
        parser.error("--rows deve ser um inteiro positivo")
    if not 1 <= args.hot_key_percent <= 99:
        parser.error("--hot-key-percent deve estar entre 1 e 99")

    output = args.output or f"/opt/tcc/data/raw/{args.distribution}"
    json_output = args.json_output or f"{output}_kafka_json"
    spark = SparkSession.builder.appName("TCC-Geracao-Parquet").getOrCreate()

    base = spark.range(args.rows)
    hashed_key = pmod(xxhash64(col("id")), lit(1000)).cast("int")
    if args.distribution == "uniform":
        customer_id = hashed_key
    else:
        other_customer_key = (pmod(xxhash64(col("id")), lit(999)) + 1).cast("int")
        is_hot_key = pmod(col("id"), lit(100)) < lit(args.hot_key_percent)
        customer_id = when(is_hot_key, lit(0)).otherwise(other_customer_key)

    events = (
        base.withColumn("customer_id", customer_id)
        .withColumn("amount", (pmod(xxhash64(col("id")), lit(10000)).cast("double") / 100.0) + 1.0)
        .withColumn("event_type", when(pmod(col("id"), lit(3)) == 0, lit("compra")).otherwise(lit("visualizacao")))
    )

    events.write.mode("overwrite").parquet(output)
    # Sidecar com os mesmos campos de negócio do Parquet. O produtor Kafka
    # adiciona somente o event_time de envio, usado como metadado de streaming.
    events.write.mode("overwrite").json(json_output)
    skew_info = (
        f"; chave_dominante=0; percentual={args.hot_key_percent}%"
        if args.distribution == "skewed"
        else ""
    )
    print(
        f"Dados gerados: {args.rows} linhas; distribuicao={args.distribution}"
        f"{skew_info}; parquet={output}; json_kafka={json_output}"
    )
    spark.stop()

if __name__ == "__main__":
    main()
