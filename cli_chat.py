import threading
from kafka import KafkaProducer, KafkaConsumer
import sys

username = input("Enter your name: ")

producer = KafkaProducer(
    bootstrap_servers='localhost:9092'
)

consumer = KafkaConsumer(
    'test-topic',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    group_id=username,
)

def receive_messages():
    for message in consumer:
        print("\n" + message.value.decode())
        print("> ", end="", flush=True)

def send_messages():
    while True:
        msg = input("> ")
        full_message = f"{username}: {msg}"
        producer.send('test-topic', full_message.encode())
        producer.flush()

threading.Thread(target=receive_messages, daemon=True).start()
send_messages()