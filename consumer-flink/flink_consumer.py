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
    group_id='flink-group'
)

print("Flink consumer started...")
count = 0
latencies = []

for message in consumer:
    start = time.time()
    data = message.value
    features = np.array(list(data.values())).reshape(1, -1)
    prediction = model.predict(features)[0]
    latency = (time.time() - start) * 1000

    latencies.append(latency)
    count += 1

    status = "FRAUD" if prediction == 1 else "normal"
    print(f"[Flink] #{count} | {status} | latency: {latency:.2f}ms")

    if count % 100 == 0:
        avg_latency = sum(latencies[-100:]) / 100
        throughput = 100 / (sum(latencies[-100:]) / 1000)
        print(f"--- Flink Stats | avg latency: {avg_latency:.2f}ms | throughput: {throughput:.1f} TPS ---")
