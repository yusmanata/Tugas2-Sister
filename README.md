# Simulasi Sistem Terdistribusi: Arsitektur Media Sosial (YouTube) 🔔

Proyek ini merupakan demonstrasi konkret mengenai fondasi pengiriman pesan pada **Sistem Terdistribusi** dalam dunia nyata, diimplementasikan sebagai *GUI* (Graphical User Interface) interaktif berbasis Python Tkinter. 

Untuk merepresentasikan perbedaan mendasar antara protokol Sinkron dan Asinkron, kita menggunakan skenario sistem **Media Sosial (Berbagi Video / YouTube)** yang merangkum dua gaya arsitektur lalu lintas utama internet.

---

## 1. Komponen-Komponen Kunci Sistem / Node (Teori Jaringan)
Aplikasi memodelkan lima entitas jaringan terpisah:

### A. Alur Protokol Sinkron (TCP Sockets / Request-Response)
Disimulasikan sebagai Fitur **"Pencarian Video"**:
1. **Aplikasi Penonton (Node Client)**: Bertindak sebagai perangkat pengguna (HP/Browser) yang mengikri kueri pencarian (seperti mengeklik tombol profil atau mencari judul *keyword* video).
2. **Server YouTube Utama (Node Responder)**: Ketika *client* meminta data, sistem akan dikunci (*Synchronous Blocking*) selagi server ini di *localhost* mencarikan dan menyusun hasil video. Server langsung membalas *(Response)* seketika melalui alur koneksi soket privat.

### B. Alur Protokol Asinkron (Kafka Message Broker / Pub-Sub)
Disimulasikan sebagai Fitur **"Distribusi Notifikasi Lonceng & Upload Video"**:
3. **Content Creator / YouTuber (Node Publisher)**: Ketika mengunggah VLOG terbarunya, ia tidak berinteraksi langsung satu per satu ke layar HP setiap orang yang berlangganan kanalnya. Ia hanya perlu menembakkan status pengumuman SATU KALI dengan mekanisme lepas-tangan (*Fire-And-Forget*).
4. **Kafka Pusat Notifikasi (Broker)**: Antrean kokoh di tengah badai internet (Message Broker) yang sanggup menampung tumpukan antrean status "Video Baru" dari banyak Publisher, lalu men-distribusikannya secara mandiri tanpa peduli si pengunggah sedang tidur/mati.
5. **Notifikasi Lonceng (Subscriber A & B)**: Anggap *Subscriber A* menggunakan HP dan *B* memakai PC. Secara asinkron, tanpa perlu mengecek web berkali-kali, bel notifikasi *(push-events)* akan berbunung seketika saat Kafka menyebarkan *payload* video baru kreator yang mereka ikuti (*Subscribe*).

---

## 2. Metrik Komparasi Sistem (Analisa Latensi Kelambatan ms)
Simulasi ini secara aktif menghitung nilai ukur waktu secara *Real-Time*, bukan simulasi statis! Nilai **Average Latency (Ms)** terekam dengan teknik pencatatan *timestamp* di keberangkatan dan kepulangan jaringan.
- Secara metrik, model *Asynchronous Publisher* (Upload Video) mayoritas dapat memenangkan perbandingan rata-rata respon ketimbang koneksi Sinkronous Socket. Hal ini karena Node YouTuber hanya peduli mengirim datanya jatuh di tangan *Broker*. Beban waktu menyebarkan notifikasinya lalu didelegasikan *(Decoupled)* ke Kafka dan ia bisa lanjut mengerjakan unggahan video lainnya seraya *Subscriber* menyusul mendapatkan pop-up.

---

## 3. Instruksi / Cara Mengeksekusi Eksperimen

Peralatan Dasar:
- **Python 3.x**
- Perintah: `pip install confluent-kafka`
- **Aplikasi Docker** terpasang dan Berjalan.

**Tahap 1: Mempersiapkan Komponen Belakang Layar (Tulang Punggung Server)**
1. Nyalakan Broker Kafka (Sistem Notifikasi) melalui perintah Docker:
   `docker-compose up -d`
2. Buka terminal baru dan nyalakan Server Pencarian (Responder) TCP Python:
   `python penerima-requestReponse.py`

**Tahap 2: Operasi Visual dan Interaksi Simulasi Utama**
1. Buka GUI Utama (Murni representasi Visual Komponen):
   `python main.py`
2. **Uji Skenario Request-Response**: Tekan tombol "Cari Video". Tonton aliran kotak biru yang ditahan sejenak mensimulasikan pencarian DB *Synchronous* di Server Anda, lalu berbalik merah mencetak hasil respon riil di konsol Terminal.
3. **Uji Skenario Pub-sub (IoT):** Tekan "Upload Video Baru". Saksikan seketika pesan hijau lepas landas ke *Kafka*. Secara *Asynchronous* nan mulanya terpisah, Thread Broker yang mendengarkan akan tertrigger membalasnya tersebar ke Lonceng Subscriber HP (Atas) maupun Tablet (Bawah). Saksikan papan metrik mencatat selisih seper-milidetik kecepantannya!
