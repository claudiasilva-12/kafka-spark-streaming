from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime
import json

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='grupo-filtro-act2',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

for mensaje in consumer:
    dato = mensaje.value
    if dato["temperatura"] > 30.0:
        alerta = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "nivel": "CRITICO",
            "timestamp": datetime.now().isoformat()
        }
        producer.send('alertas-criticas', value=alerta)
        producer.flush()
        print(f" Alerta crítica reenviada: {alerta}", flush=True)
