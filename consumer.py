from confluent_kafka import Consumer

config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'kelompok-simulasi',
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(config)
consumer.subscribe(['monitoring-listrik'])

print("Menunggu pesan masuk...")
try:
    while True:
        msg = consumer.poll(1.0) # Tunggu pesan selama 1 detik
        if msg is None: continue
        if msg.error():
            print(f"Error: {msg.error()}")
        else:
            print(f"Pesan diterima: {msg.value().decode('utf-8')}")
except KeyboardInterrupt:
    consumer.close()