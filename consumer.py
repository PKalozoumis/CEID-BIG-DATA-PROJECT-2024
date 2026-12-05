from kafka import KafkaConsumer
import sys

import os
from dotenv import load_dotenv

load_dotenv()

kafka_url = f"{os.getenv('BIGDATA_KAFKA_HOST')}:{os.getenv('BIGDATA_KAFKA_PORT')}"
consumer = KafkaConsumer("vehicle_positions", bootstrap_servers=kafka_url, enable_auto_commit=False)

try:
    for msg in consumer:
        print(msg.value.decode("utf-8"))
        
except KeyboardInterrupt:
    print(" Exiting...")

finally:
    consumer.close()