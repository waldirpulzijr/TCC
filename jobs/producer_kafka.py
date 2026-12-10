import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer, TopicPartition


def parse_args():
    parser = argparse.ArgumentParser(
        description="Publica no Kafka os registros JSON gerados junto com o Parquet."
    )
    parser.add_argument("--input", required=True, help="Pasta part-*.json gerada pelo Spark")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--bootstrap-servers", default="kafka:19092")
    parser.add_argument("--expected-partitions", type=int, default=4)
    parser.add_argument("--expected-rows", type=int, default=100000)
    args = parser.parse_args()
    if args.expected_rows < 1:
        parser.error("--expected-rows deve ser positivo")
    if args.expected_partitions < 1:
        parser.error("--expected-partitions deve ser positivo")
    if not Path(args.input).is_dir():
        parser.error(f"Pasta de entrada não encontrada: {args.input}")
    return args


def send_chunk(producer, pending, partition_counts):
    producer.flush()
    for future in pending:
        metadata = future.get(timeout=120)
        partition_counts[metadata.partition] += 1
    pending.clear()


def main():
    args = parse_args()
    files = sorted(Path(args.input).glob("part-*.json"))
    if not files:
        raise FileNotFoundError(f"Nenhum arquivo part-*.json em {args.input}")

    inspector = KafkaConsumer(bootstrap_servers=args.bootstrap_servers, enable_auto_commit=False)
    try:
        topic_partitions = inspector.partitions_for_topic(args.topic)
        if not topic_partitions:
            raise RuntimeError(f"Tópico Kafka não existe: {args.topic}")
        if len(topic_partitions) != args.expected_partitions:
            raise RuntimeError(
                f"O tópico {args.topic} tem {len(topic_partitions)} partições; "
                f"esperadas {args.expected_partitions}."
            )
        assigned = [TopicPartition(args.topic, number) for number in sorted(topic_partitions)]
        inspector.assign(assigned)
        beginning = inspector.beginning_offsets(assigned)
        ending = inspector.end_offsets(assigned)
        if any(ending[partition] != beginning[partition] for partition in assigned):
            raise RuntimeError(
                f"O tópico {args.topic} já contém registros. Crie um tópico novo e vazio "
                "para evitar duplicar ou misturar eventos."
            )
    finally:
        inspector.close()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
    )
    pending = []
    partition_counts = Counter()
    sent = 0
    try:
        for path in files:
            with path.open("r", encoding="utf-8") as source:
                for line in source:
                    if not line.strip():
                        continue
                    row = json.loads(line)
                    event = {
                        "event_id": int(row["id"]),
                        "event_time": datetime.now(timezone.utc).isoformat(),
                        "customer_id": int(row["customer_id"]),
                        "event_type": row["event_type"],
                        "amount": float(row["amount"]),
                    }
                    # Sem key Kafka: a distribuição no tópico não depende do
                    # customer_id. A estratégia por chave será aplicada no Spark.
                    pending.append(producer.send(args.topic, value=event))
                    sent += 1
                    if len(pending) >= 5000:
                        send_chunk(producer, pending, partition_counts)
                        if sent % 10000 == 0:
                            print(f"Publicados {sent} de {args.expected_rows} eventos...")

        if pending:
            send_chunk(producer, pending, partition_counts)
    finally:
        producer.flush()
        producer.close()

    if sent != args.expected_rows:
        raise RuntimeError(
            f"Esperados {args.expected_rows} eventos, mas a pasta continha {sent}. "
            "Não use este tópico para a comparação até corrigir a quantidade."
        )

    print(
        f"Publicação concluída: {sent} eventos; tópico={args.topic}; "
        f"distribuição por partição Kafka={dict(sorted(partition_counts.items()))}"
    )


if __name__ == "__main__":
    main()
