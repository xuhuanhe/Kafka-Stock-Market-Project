import pandas as pd
from kafka import KafkaConsumer
from time import sleep
from json import dumps,loads
import json
from s3fs import S3FileSystem

consumer = KafkaConsumer(
    'demo_test',
    bootstrap_servers=['52.15.86.21:9092'],
    value_deserializer=lambda x: loads(x.decode('utf-8'))
)

s3 = S3FileSystem()

for count, i in enumerate(consumer):
    s3_path = f"s3://kafka-stock-market-tutorial-youtube-xuhuan/stock_market_{count}.json"
    print(f"Writing to S3: {s3_path}")  # 调试打印
    with s3.open(s3_path, 'w', encoding='utf-8') as file:  # 指定编码
        json.dump(i.value, file)
        file.flush()  # 确保立即上传
    print("Write complete")