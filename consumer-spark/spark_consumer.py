import json
import time
import joblib
import numpy as np
from kafka import KafkaConsumer

model = joblib.load('model/fraud_model.pkl')

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='spark-group'
)

print("Spark consumer started...")
count = 0
latencies = []
batch = []
BATCH_SIZE = 10

for message in consumer:
    batch.append(message.value)

    if len(batch) >= BATCH_SIZE:
        start = time.time()
        features = np.array([list(t.values()) for t in batch])
        predictions = model.predict(features)
        latency = (time.time() - start) * 1000

        for i, pred in enumerate(predictions):
            count += 1
            status = "FRAUD" if pred == 1 else "normal"
            print(f"[Spark] #{count} | {status}")

        per_msg_latency = latency / BATCH_SIZE
        latencies.append(per_msg_latency)
        throughput = BATCH_SIZE / (latency / 1000)
        print(f"--- Spark Stats | batch latency: {latency:.2f}ms | per-msg: {per_msg_latency:.2f}ms | throughput: {throughput:.1f} TPS ---")

        batch = []
