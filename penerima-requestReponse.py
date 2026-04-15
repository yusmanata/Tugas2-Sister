import socket
import json

def start_server():
    # Membuat socket TCP/IP
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.bind(('localhost', 12345))
    server_socket.listen(1)
    
    print("Server (Responder) siap menerima permintaan...")
    
    while True:
        # Menerima koneksi (Logika: Sinkron/Blocking)
        connection, client_address = server_socket.accept()
        try:
            data = connection.recv(1024).decode('utf-8')
            request = json.loads(data)
            
            # Logika Pemrosesan (Skenario: Menghitung Watt Listrik)
            print(f"Memproses request: {request['task']}")
            result = {"status": "SUCCESS", "value": request['val'] * 220} # V * I
            
            # Logika Mengirim Balasan (Response)
            connection.sendall(json.dumps(result).encode('utf-8'))
            
        finally:
            connection.close()

if __name__ == "__main__":
    start_server()