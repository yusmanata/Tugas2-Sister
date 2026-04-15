import socket
import json

def send_request(task_name, value):
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_socket.connect(('localhost', 12345))
    
    try:
        # Logika Mengirim (Request)
        message = json.dumps({"task": task_name, "val": value})
        client_socket.sendall(message.encode('utf-8'))
        
        # Logika Menerima Balasan (Response) - Client tertahan di sini sampai data datang
        data = client_socket.recv(1024).decode('utf-8')
        response = json.loads(data)
        print(f"Hasil dari Server: {response}")
        return response
        
    finally:
        client_socket.close()