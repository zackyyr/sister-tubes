import json
import time
import random
import sys
import pandas as pd
from kafka import KafkaProducer

df = pd.read_csv('data/creditcard.csv')
samples = df.drop(columns=['Time', 'Class']).to_dict(orient='records')

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def send_transactions(tps=10):
    print(f"Sending transactions at {tps} TPS...")
    interval = 1.0 / tps
    count = 0
    while True:
        transaction = random.choice(samples)
        producer.send('transactions', value=transaction)
        count += 1
        if count % tps == 0:
            print(f"Sent {count} transactions")
        time.sleep(interval)

if __name__ == '__main__':
    tps = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    send_transactions(tps=tps)
