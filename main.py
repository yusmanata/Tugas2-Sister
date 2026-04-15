import tkinter as tk
from tkinter import ttk
import threading
import time
import random
import json
import importlib.util
from confluent_kafka import Producer, Consumer

class DistributedSim:
    def __init__(self, root):
        self.root = root
        self.root.title("Simulasi Model Komunikasi Sistem Terdistribusi - Media Sosial")
        self.root.geometry("1100x650")
        self.root.configure(bg="#f8f9fa")

        # Metrik
        self.metrics = {
            "RR": {"sent": 0, "received": 0, "total_latency": 0.0}, 
            "PS": {"sent": 0, "received": 0, "total_latency": 0.0}
        }
        
        # Inisialisasi Kafka
        self.kafka_topic = "monitoring-listrik"
        self.producer = Producer({'bootstrap.servers': 'localhost:9092'})
        
        # Load Modul Socket Klien dari pengirim-requestResponse.py
        try:
            spec = importlib.util.spec_from_file_location("pengirim", "pengirim-requestResponse.py")
            self.pengirim_mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(self.pengirim_mod)
        except Exception as e:
            print(f"Gagal memuat pengirim-requestResponse.py: {e}")
            self.pengirim_mod = None
        
        # Thread untuk Consumer
        self.running = True
        self.consumer_thread = threading.Thread(target=self._kafka_consumer_thread, daemon=True)
        self.consumer_thread.start()
        
        # Tangani close window agar consumer berhenti rapi
        self.root.protocol("WM_DELETE_WINDOW", self.on_closing)
        
        self.setup_ui()

    def on_closing(self):
        self.running = False
        self.root.destroy()

    def _kafka_consumer_thread(self):
        try:
            consumer = Consumer({
                'bootstrap.servers': 'localhost:9092',
                'group.id': f'gui-sim-group-{random.randint(1000, 9999)}',
                'auto.offset.reset': 'latest'
            })
            consumer.subscribe([self.kafka_topic])
            
            while self.running:
                msg = consumer.poll(1.0)
                if msg is None: continue
                if msg.error():
                    print(f"Kafka Error: {msg.error()}")
                    continue
                
                # Mengurai payload untuk hitung latensi
                payload = json.loads(msg.value().decode('utf-8'))
                if "timestamp" in payload:
                    latency = (time.time() - payload["timestamp"]) * 1000 # dalam ms
                    self.metrics["PS"]["total_latency"] += latency

                print(f"Pesan rill masuk ke GUI dari Kafka: {payload}")
                
                # Pemicu UI (harus lewat main thread)
                self.root.after(0, self.broker_distribute)
                
            consumer.close()
        except Exception as e:
            print(f"Consumer gagal berjalan: {e}")

    def setup_ui(self):
        # Header
        header_frame = tk.Frame(self.root, bg="#c4302b") # Warna Merah ala Youtube
        header_frame.pack(fill=tk.X)
        header = tk.Label(header_frame, text="Simulasi Skala Nyata: YouTube (Pencarian vs Notifikasi Lonceng)", font=("Arial", 18, "bold"), bg="#c4302b", fg="white", pady=15)
        header.pack()

        # Layout Utama: Kiri (Info/Komponen), Kanan (Animasi + Metrik)
        main_frame = tk.Frame(self.root, bg="#f8f9fa")
        main_frame.pack(fill=tk.BOTH, expand=True, padx=20, pady=10)

        # Panel Kiri (Edukatif - Poin 1)
        left_panel = tk.LabelFrame(main_frame, text=" Penjelasan Komponen (Node) ", font=("Arial", 12, "bold"), bg="#e9ecef")
        left_panel.pack(side=tk.LEFT, fill=tk.Y, ipadx=10, ipady=10)

        info_text = """
=== KASUS 1: REQUEST-RESPONSE ===
1. Aplikasi Penonton (Client)
   Aplikasi yang menginisiasi meminta
   pencarian spesifik video YouTube.
   
2. Server Database YT (Responder)
   Server Pusat yang mencarikan 
   dan membalas daftar hasil video.

=== KASUS 2: PUBLISH-SUBSCRIBE ===
3. Content Creator (Publisher)
   YouTuber yang baru saja mengupload
   VLOG harian terbarunya.

4. Kafka Broker
   Pusat distribusi pesan (Message Queue)
   menyimpan antrean jutaan notifikasi.

5. Sistem Notif Lonceng (Subscriber)
   Layanan terpisah yang membunyikan
   lonceng notif ke HP User A & PC User B.
"""
        lbl_info = tk.Label(left_panel, text=info_text, font=("Consolas", 10), bg="#e9ecef", justify=tk.LEFT)
        lbl_info.pack(anchor="w", padx=10, pady=5)

        # Panel Kanan
        right_panel = tk.Frame(main_frame, bg="#f8f9fa")
        right_panel.pack(side=tk.RIGHT, fill=tk.BOTH, expand=True, padx=10)

        # Mode Selection Panel (Atas Simulasi)
        self.current_mode = "RR"
        mode_frame = tk.Frame(right_panel, bg="#f8f9fa")
        mode_frame.pack(pady=5)
        
        tk.Label(mode_frame, text="Atur Mode Model Komunikasi:", font=("Arial", 11, "bold"), bg="#f8f9fa").grid(row=0, column=0, padx=10)
        self.btn_mode_rr = tk.Button(mode_frame, text="1. Skenario Request-Response", font=("Arial", 10), command=lambda: self.switch_mode("RR"), bg="#add8e6", relief=tk.SUNKEN)
        self.btn_mode_rr.grid(row=0, column=1, padx=5)
        
        self.btn_mode_ps = tk.Button(mode_frame, text="2. Skenario Publish-Subscribe", font=("Arial", 10), command=lambda: self.switch_mode("PS"), bg="#e9ecef", relief=tk.RAISED)
        self.btn_mode_ps.grid(row=0, column=2, padx=5)

        # Canvas Visualisasi (Poin 3)
        self.canvas = tk.Canvas(right_panel, width=700, height=350, bg="#ffffff", highlightthickness=2, highlightbackground="#ced4da", relief=tk.FLAT)
        self.canvas.pack(pady=10)
        
        # Action Panel (Bawah Simulasi)
        action_frame = tk.Frame(right_panel, bg="#f8f9fa")
        action_frame.pack(pady=5)

        self.btn_action = tk.Button(action_frame, text="Kirim Request (Cari Video)", font=("Arial", 12, "bold"), command=self.run_simulation, bg="#add8e6", width=35)
        self.btn_action.pack(side=tk.LEFT, padx=10)
        
        tk.Button(action_frame, text="Reset Semua Metrik", bg="#ffc9c9", font=("Arial", 10), command=self.reset_metrics).pack(side=tk.LEFT, padx=10)

        # Menggambar Kondisi Awal Canvas
        self.draw_initial_state()

        # Dashboard Metrik Perbandingan (Poin 5)
        metric_frame = tk.LabelFrame(right_panel, text=" Metrik Analisis Perbandingan Kecepatan ", font=("Arial", 12, "bold"), bg="#f8f9fa")
        metric_frame.pack(fill=tk.X, ipadx=10, ipady=10, pady=10)

        self.stats_label = tk.Label(metric_frame, text=self.get_stats_text(), font=("Courier", 11), justify="left", bg="#f8f9fa")
        self.stats_label.pack(pady=5)

    def get_stats_text(self):
        rr_sent = self.metrics["RR"]["sent"]
        rr_recv = int(self.metrics["RR"]["received"])
        rr_lat = (self.metrics["RR"]["total_latency"] / rr_recv) if rr_recv > 0 else 0.0
        
        ps_sent = self.metrics["PS"]["sent"]
        ps_recv = int(self.metrics["PS"]["received"])
        ps_lat = (self.metrics["PS"]["total_latency"] / ps_recv) if ps_recv > 0 else 0.0

        return (f"  [Request-Response (Socket)] | Sent: {rr_sent:<3} | Received: {rr_recv:<3} | Avg Latency: {rr_lat:6.2f} ms\n"
                f"  [Publish-Subscribe (Kafka)] | Pub : {ps_sent:<3} | Sub Rcv : {ps_recv:<3} | Avg Latency: {ps_lat:6.2f} ms")

    def draw_node(self, x, y, label, icon, tag_group="node"):
        # Membuat Ikon Simbol menggunakan Font Emoji raksasa
        self.canvas.create_text(x, y-15, text=icon, font=("Segoe UI Emoji", 45), tags=tag_group)
        self.canvas.create_text(x, y+40, text=label, font=("Arial", 10, "bold"), justify=tk.CENTER, tags=tag_group)

    def animate_message(self, start_pos, end_pos, color, callback=None):
        msg = self.canvas.create_rectangle(start_pos[0]-8, start_pos[1]-8, start_pos[0]+8, start_pos[1]+8, fill=color, outline="black")
        steps = 25
        dx = (end_pos[0] - start_pos[0]) / steps
        dy = (end_pos[1] - start_pos[1]) / steps

        def move(step):
            if step < steps:
                self.canvas.move(msg, dx, dy)
                self.root.after(15, lambda: move(step + 1)) # Animasi halus
            else:
                self.canvas.delete(msg)
                if callback: callback()

        move(0)
        
    def switch_mode(self, mode):
        self.current_mode = mode
        if mode == "RR":
            self.btn_mode_rr.config(bg="#add8e6", relief=tk.SUNKEN)
            self.btn_mode_ps.config(bg="#e9ecef", relief=tk.RAISED)
            self.btn_action.config(text="Aksi: Kirim Request (Cari Video)", bg="#add8e6")
            self.draw_initial_state()
        else:
            self.btn_mode_rr.config(bg="#e9ecef", relief=tk.RAISED)
            self.btn_mode_ps.config(bg="#90ee90", relief=tk.SUNKEN)
            self.btn_action.config(text="Aksi: Creator Upload Video", bg="#90ee90")
            self.draw_initial_state()
            
    def draw_initial_state(self):
        self.canvas.delete("all")
        if self.current_mode == "RR":
            self.draw_node(150, 180, "Aplikasi\nPenonton", "📱")
            self.draw_node(550, 180, "Server\nYouTube", "🗄️")
        else:
            self.draw_node(150, 180, "Kreator YT\n(Upload)", "🎥")
            self.draw_node(350, 180, "Kafka Pusat\nNotifikasi", "☁️")
            self.draw_node(550, 70, "User A\n(Notif HP)", "📱")
            self.draw_node(550, 290, "User B\n(Notif Tab)", "💻")

    def run_simulation(self):
        if self.current_mode == "RR":
            self.start_request_response()
        else:
            self.start_pub_sub()

    # --- LOGIKA REQUEST-RESPONSE ---
    def start_request_response(self):
        self.metrics["RR"]["sent"] += 1
        self.update_stats()
        self.rr_start_time = time.time()

        # Animasi Request
        self.animate_message((150, 180), (550, 180), "blue", callback=self.trigger_real_request)

    def trigger_real_request(self):
        threading.Thread(target=self._socket_client_task, daemon=True).start()

    def _socket_client_task(self):
        id_pencarian = self.metrics["RR"]["sent"]
        success = False
        
        if self.pengirim_mod and hasattr(self.pengirim_mod, 'send_request'):
            try:
                respons = self.pengirim_mod.send_request("Kueri Video: Belajar IT", id_pencarian)
                print(f"[RR] Selesai! Detail Video Didapat: {respons}")
            except ConnectionRefusedError:
                print("EROR: Menolak koneksi. Server belum jalan.")
            except Exception as e:
                print(f"Socket Exception: {e}")
            else:
                latency = (time.time() - self.rr_start_time) * 1000 # ms
                self.metrics["RR"]["total_latency"] += latency
                self.root.after(0, self.server_reply_animation)
        else:
            print("Peringatan: Modul pengirim-requestResponse.py rusak/hilang.")

    def server_reply_animation(self):
        self.animate_message((550, 180), (150, 180), "red", callback=self.rr_complete)

    def rr_complete(self):
        self.metrics["RR"]["received"] += 1
        self.update_stats()

    # --- LOGIKA PUBLISH-SUBSCRIBE ---
    def start_pub_sub(self):
        self.metrics["PS"]["sent"] += 1
        self.update_stats()

        def on_pub_reached():
            data = {
                "id": self.metrics["PS"]["sent"], 
                "video": f"Upload Vlog Terbaru Eps {self.metrics['PS']['sent']}",
                "timestamp": time.time()  # Sematkan timer latensi di dalam payload
            }
            payload = json.dumps(data).encode('utf-8')
            
            try:
                self.producer.produce(self.kafka_topic, payload)
                self.producer.flush(0.5) 
            except Exception as e:
                print(f"[PS] Gagal mengirim pengumuman ke Kafka: {e}")

        self.animate_message((150, 180), (350, 180), "green", callback=on_pub_reached)

    def broker_distribute(self):
        def to_sub_a():
            self.animate_message((350, 180), (550, 70), "orange", callback=self.ps_complete)
        def to_sub_b():
            self.animate_message((350, 180), (550, 290), "orange", callback=self.ps_complete)
        
        threading.Thread(target=to_sub_a).start()
        threading.Thread(target=to_sub_b).start()

    def ps_complete(self):
        # Karena 1 pemicu kafka memanggil 2 anak animasi, kita hitung stengah siklus di GUI agar bulat
        self.metrics["PS"]["received"] += 0.5 
        self.update_stats()

    def update_stats(self):
        self.stats_label.config(text=self.get_stats_text())

    def reset_metrics(self):
        self.metrics = {
            "RR": {"sent": 0, "received": 0, "total_latency": 0.0}, 
            "PS": {"sent": 0, "received": 0, "total_latency": 0.0}
        }
        self.update_stats()
        self.canvas.delete("all")

if __name__ == "__main__":
    root = tk.Tk()
    sim = DistributedSim(root)
    root.mainloop()