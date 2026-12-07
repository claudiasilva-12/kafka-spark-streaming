from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15.0, 38.0), 1)
        }
        producer.send('telemetria-bruta', value=mensaje)
        producer.flush()
        print(f" Bruto enviado: {mensaje}", flush=True)
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    producer.close()
