from confluent_kafka import Consumer
import json

conf = {
    'bootstrap.servers': 'localhost:9094',
    'group.id': 'debezium-consumer-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['dbserver1.public.users', 'dbserver1.public.orders'])

print("Ожидание сообщений... Нажмите Ctrl+C для остановки")
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Ошибка: {msg.error()}")
            continue
        if msg.value() is None:
            print(f"Топик: {msg.topic()} | tombstone, key={msg.key()}")
            print("-" * 50)
            continue
        value = json.loads(msg.value().decode('utf-8'))
        print(f"Топик: {msg.topic()}")
        print(json.dumps(value, indent=2, ensure_ascii=False))
        print("-" * 50)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
