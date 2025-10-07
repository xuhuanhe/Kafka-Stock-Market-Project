import pandas as pd
from kafka import KafkaProducer
from time import sleep
from json import dumps
import json

producer = KafkaProducer(
    bootstrap_servers=['52.15.86.21:9092'],
    value_serializer = lambda x:
    dumps(x).encode('utf-8')
)


df = pd.read_csv("indexProcessed.csv")
for i in range(3):
    dict_stock = df.sample(1).to_dict(orient='records')[0]
    producer.send('demo_test', value = dict_stock)
producer.flush()