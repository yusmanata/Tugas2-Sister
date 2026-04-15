from confluent_kafka import Producer
import json

# Konfigurasi ke server lokal
config = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(config)

def kirim_pesan(topik, data):
    payload = json.dumps(data).encode('utf-8')
    producer.produce(topik, payload)
    producer.flush() # Memastikan data benar-benar terkirim
    print(f"Pesan terbit ke topik [{topik}]: {data}")

# Simulasi mengirim data sensor/listrik
kirim_pesan('monitoring-listrik', {'id_pelanggan': '12345', 'status': 'normal'})