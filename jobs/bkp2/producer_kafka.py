import json
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "kafka:19092"
TOPIC = "tcc-eventos-4"
TOTAL_EVENTS = 40

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
)

try:
    for event_id in range(TOTAL_EVENTS):
        event = {
            "event_id": event_id,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "customer_id": f"cliente-{event_id % 8}",
            "event_type": "compra" if event_id % 3 == 0 else "visualizacao",
            "amount": round(10 + (event_id * 1.75), 2),
        }
        key = event["customer_id"]
        metadata = producer.send(TOPIC, key=key, value=event).get(timeout=10)
        print(
            f"Enviado event_id={event_id}, key={key}, "
            f"partition={metadata.partition}, offset={metadata.offset}"
        )
        time.sleep(0.2)
finally:
    producer.flush()
    producer.close()

print(f"Concluído: {TOTAL_EVENTS} eventos enviados para {TOPIC}.")
