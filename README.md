# Lakehouse Banjir: MinIO + Apache Iceberg vs HDFS + Parquet

Panduan ini berisi urutan menjalankan proyek dari awal pada Ubuntu menggunakan Docker Compose dan Fish shell.

Penelitian membandingkan:
- **Lakehouse:** MinIO + Apache Iceberg.
- **Baseline:** HDFS + Apache Parquet.
- **Query engine:** Apache Spark yang sama untuk kedua sistem.

Fokusnya adalah analitik batch data risiko banjir, operasi perubahan data bertingkat (*multi-scale* INSERT, UPDATE, DELETE), serta pengelolaan riwayat perubahan (*change history* dan *time travel*). Ini bukan sistem peringatan banjir real-time.

---

## 1. Persyaratan

- Ubuntu/Linux, Docker Engine, Docker Compose plugin.
- Python 3.10+ (disarankan menggunakan *virtual environment* untuk menjalankan skrip analisis lokal).
- Fish shell (atau Bash dengan penyesuaian sintaks).
- Dataset Kaggle `naiyakhalid/flood-prediction-dataset`.
- Disarankan menutup aplikasi berat ketika benchmark berjalan (target laptop RAM 8 GB).

Periksa Docker:

```fish
docker --version
docker compose version
docker info
```

---

## 2. Masuk ke direktori proyek

```fish
cd ~/Documents/lakehouse_banjir_project
mkdir -p data/raw results/runs results/csv results/summary/charts scripts
```

Struktur direktori proyek terkini:

```text
lakehouse_banjir_project/
├── data/
│   └── raw/
│       └── train.csv                    # Dataset utama (1.117.957 baris)
├── results/
│   ├── runs/                            # Output mentah pengujian (*.jsonl)
│   ├── csv/                             # Ekspor hasil run ke format CSV
│   │   ├── all_runs.csv
│   │   ├── benchmark.csv
│   │   ├── changes.csv
│   │   ├── history.csv
│   │   └── export_summary.json
│   └── summary/                         # Ringkasan statistik & visualisasi
│       ├── analytics_summary.csv
│       ├── changes_summary.csv
│       ├── comparison_summary.csv
│       ├── history_status.txt
│       └── charts/                      # Grafik visualisasi komparasi (PNG)
│           ├── analytics_comparison.png
│           ├── changes_improvement.png
│           ├── insert_comparison.png
│           ├── update_comparison.png
│           └── delete_comparison.png
├── scripts/
│   ├── download_dataset.py              # Skrip unduh dataset (Kaggle/kagglehub)
│   ├── validate_dataset.py              # Validasi integritas CSV train lokal
│   ├── inspect_dataset.py               # Inspeksi struktur & sampel dataset
│   ├── create_bucket.py                 # Skrip inisialisasi bucket MinIO (minio-init)
│   ├── benchmark_v2.py                  # Skrip utama (init, validate, benchmark, changes)
│   ├── benchmark_history.py             # Pengujian time-travel & change history
│   ├── export_results_csv.py            # Konversi hasil runs JSONL ke CSV
│   ├── create_results_report.py         # Pembuatan ringkasan statistik & grafik
│   └── generate_report.py               # Pembuat laporan komprehensif alternatif
├── inspect_results.py                   # Utilitas cepat inspeksi operasi di results/runs
├── inspect_summary.py                   # Utilitas cepat inspeksi ringkasan data di results/runs
├── .env                                 # Kredensial lokal (MinIO, Spark)
├── .env.example                         # Template konfigurasi environment
├── docker-compose.yml                   # Orkestrasi layanan MinIO, HDFS, Spark
└── Dockerfile.spark                     # Image Spark 3.5.9 + Apache Iceberg 1.9.2
```

Pastikan file konfigurasi, Dockerfile, Compose, dan seluruh skrip tersedia sebelum melanjutkan.

---

## 3. Siapkan dataset

Gunakan **`train.csv`** sebagai dataset utama, bukan `test.csv`, `sample_submission.csv`, atau dataset lain seperti `flood.csv`.

Letakkan file di:

```text
data/raw/train.csv
```

Dataset yang digunakan memiliki 1.117.957 baris, kolom `id`, 20 variabel faktor risiko banjir, dan `FloodProbability`.

### Opsi A: Unduh otomatis via skrip

Tersedia skrip pembantu untuk mengunduh dataset secara otomatis melalui `kagglehub` atau Kaggle CLI:

```fish
python scripts/download_dataset.py
```

### Opsi B: Letakkan manual dan validasi

Jika file disalin secara manual, lakukan validasi integritas data:

```fish
# Periksa ukuran dan jumlah baris fisik
ls -lh data/raw/train.csv
wc -l data/raw/train.csv

# Validasi kelengkapan kolom, nilai kosong, dan duplikasi ID
python scripts/validate_dataset.py

# (Opsional) Inspeksi baris dan header
python scripts/inspect_dataset.py
```

---

## 4. Siapkan file .env

Jika `.env` belum ada, salin template:

```fish
cp .env.example .env
```

*Catatan: Jangan jalankan perintah `cp` jika `.env` sudah ada karena dapat menimpa konfigurasi yang sudah disesuaikan.*

Isi kredensial sesuai kebutuhan:

```dotenv
MINIO_ROOT_USER=lakeadmin
MINIO_ROOT_PASSWORD=change-this-password
```

Gunakan password yang kuat dan jangan unggah `.env` berisi kredensial ke repositori publik.

---

## 5. Build image dan jalankan layanan

Pertama kali atau saat terdapat pembaruan Dockerfile:

```fish
docker compose up -d --build
```

Perintah tersebut membangun image Spark kustom (`lakehouse-banjir-spark:3.5.9-iceberg1.9.2`) lalu menjalankan seluruh container di background.

Untuk sesi berikutnya ketika image sudah tersedia:

```fish
docker compose up -d
```

Periksa status container:

```fish
docker compose ps -a
```

Layanan utama yang berjalan:
- `minio`: object storage S3-compatible (port 9000 untuk API, 9001 untuk web console).
- `minio-init`: menjalankan `scripts/create_bucket.py` untuk memastikan bucket `lakehouse` sudah terbuat, lalu statusnya menjadi *Exited (0)* (normal).
- `namenode` & `datanode`: kluster Hadoop HDFS (port 9870 untuk Web UI NameNode).
- `spark`: container runtime PySpark + Iceberg. Status container yang keluar setelah `--version` adalah normal; perintah job batch dieksekusi menggunakan `docker compose run`.

Periksa log jika terdapat kendala:

```fish
docker compose logs --tail=100 minio
docker compose logs --tail=100 minio-init
docker compose logs --tail=100 namenode
docker compose logs --tail=100 datanode
```

---

## 6. Periksa MinIO dan HDFS

### MinIO Console

Akses web browser:

```text
http://localhost:9001
```

Login menggunakan kredensial dari `.env`. Pastikan bucket `lakehouse` sudah tersedia. Warehouse Apache Iceberg berada di:

```text
s3a://lakehouse/warehouse
```

*Catatan: Dari dalam jaringan Docker/container Spark, endpoint MinIO adalah `http://minio:9000`.*

### Hadoop HDFS

Periksa kesehatan kluster HDFS dan ketersediaan direktori benchmark:

```fish
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -ls -h /bench/flood/current
```

Hitung file Parquet yang telah ditulis ke HDFS:

```fish
docker compose exec namenode sh -c 'hdfs dfs -ls /bench/flood/current | grep -c "\.parquet"'
```

---

## 7. Konfigurasi Spark untuk RAM 8 GB

Untuk menjaga stabilitas sistem pada mesin dengan RAM terbatas (8 GB), setiap eksekusi job Spark menggunakan alokasi sumber daya konservatif berikut:

```text
--master local[2]
--conf spark.driver.memory=1800m
--conf spark.executor.memory=1800m
--conf spark.sql.shuffle.partitions=4
```

*Penting: Hindari menjalankan beberapa job Spark secara bersamaan.*

---

## 8. Inisialisasi data (jalankan satu kali)

Mode `init` membaca `data/raw/train.csv`, membuat tabel Iceberg `lake.banjir.train`, dan menulis dataset baseline Parquet ke HDFS (`/bench/flood/current`).

```fish
docker compose run --rm --no-deps spark \
  --master 'local[2]' \
  --conf spark.driver.memory=1800m \
  --conf spark.executor.memory=1800m \
  --conf spark.sql.shuffle.partitions=4 \
  /app/scripts/benchmark_v2.py init
```

> [!WARNING]
> Mode `init` menimpa (*overwrite*) tabel Iceberg dan direktori Parquet di HDFS. Jalankan langkah ini hanya satu kali di awal atau saat ingin mereset dataset ke kondisi awal.

---

## 9. Validasi data

Setelah inisialisasi selesai, jalankan validasi kesetaraan dataset antara Apache Iceberg dan Parquet:

```fish
docker compose run --rm --no-deps spark \
  --master 'local[2]' \
  --conf spark.driver.memory=1800m \
  --conf spark.executor.memory=1800m \
  --conf spark.sql.shuffle.partitions=4 \
  /app/scripts/benchmark_v2.py validate
```

Validasi memeriksa keselarasan:
- Jumlah total baris (*row count*).
- Jumlah ID unik (*distinct IDs*).
- Jumlah total (*sum*) dan rata-rata (*mean*) dari nilai `FloodProbability`.

Pastikan output menyatakan `"passed": true` sebelum melanjutkan ke tahap benchmark.

---

## 10. Benchmark analitik

Menjalankan pengujian performa kueri analitik pada kedua sistem:

```fish
docker compose run --rm --no-deps spark \
  --master 'local[2]' \
  --conf spark.driver.memory=1800m \
  --conf spark.executor.memory=1800m \
  --conf spark.sql.shuffle.partitions=4 \
  /app/scripts/benchmark_v2.py benchmark
```

Kueri analitik yang diuji meliputi:
1. `count_all`: Penghitungan jumlah keseluruhan baris dataset.
2. `probability_avg`: Penghitungan rata-rata nilai `FloodProbability`.
3. `monsoon_group`: Pengelompokan data berdasarkan `MonsoonIntensity` dan penghitungan rata-rata `FloodProbability` per grup.
4. `feature_summary`: Agregasi statistik deskriptif menyeluruh (`avg`, `min`, `max`, `stddev`) untuk **seluruh 20 variabel faktor risiko** serta `FloodProbability`.
5. `correlation`: Penghitungan korelasi Pearson antara **seluruh 20 variabel prediktor** dengan `FloodProbability`.

Skrip melakukan tahap *warm-up* dan pengukuran berulang, kemudian menghitung nilai median eksekusi untuk memastikan hasil yang stabil dan terhindar dari anomali.

---

## 11. Benchmark perubahan data bertingkat (*Multi-scale Changes*)

Skrip `benchmark_v2.py changes` menguji performa operasi perubahan data secara bertingkat (*multi-scale*):

```fish
docker compose run --rm --no-deps spark \
  --master 'local[2]' \
  --conf spark.driver.memory=1800m \
  --conf spark.executor.memory=1800m \
  --conf spark.sql.shuffle.partitions=4 \
  /app/scripts/benchmark_v2.py changes
```

### Karakteristik pengujian perubahan:
- **Skala Perubahan Bertingkat:**
  Pengujian dilakukan pada 5 skala volume data:
  1. `1` baris
  2. `0,1%` (~1.118 baris)
  3. `1%` (~11.180 baris)
  4. `5%` (~55.898 baris)
  5. `10%` (~111.796 baris)
  *(Dapat dikustomisasi via environment variable `CHANGE_COUNTS`, contoh: `-e CHANGE_COUNTS="1,1000,5000"`)*.
- **Operasi yang Diuji:**
  - `INSERT`: Menambahkan record baru ke tabel/direktori.
  - `UPDATE`: Memperbarui nilai `FloodProbability` pada rentang baris target menjadi `0.999999`.
  - `DELETE`: Menghapus baris pada rentang ID target.
- **Mekanisme Eksekusi:**
  - **Iceberg:** Operasi ACID berbasis metadata snapshot pada MinIO.
  - **Parquet:** Penulisan data hasil modifikasi ke direktori staging HDFS lalu mengganti direktori sumber (*atomic directory replacement*).
  - Menggunakan rotasi urutan sistem (`iceberg` vs `parquet`) dan tahap warm-up terpisah untuk mencegah bias urutan eksekusi (*caching bias*).
  - Validasi jumlah baris dan integritas nilai dilakukan otomatis setelah setiap pengujian di luar timer.

---

## 12. Pengujian change history (*Time Travel & Versioning*)

Pengujian ini mengevaluasi kapabilitas masing-masing sistem dalam menyimpan, mengelola, dan membaca kembali riwayat versi data sebelum dan sesudah perubahan.

```fish
docker compose run --rm --no-deps spark \
  --master 'local[2]' \
  --conf spark.driver.memory=1800m \
  --conf spark.executor.memory=1800m \
  --conf spark.sql.shuffle.partitions=4 \
  /app/scripts/benchmark_history.py
```

### Skenario pengujian:
1. Menyiapkan tabel uji terpisah `lake.banjir.history_test` pada Iceberg dan dataset versi awal Parquet pada `/bench/flood/history/parquet/version_0`.
2. Melakukan perubahan data pada satu baris deterministik.
3. **Iceberg:** Menggunakan mekanisme snapshot bawaan tabel (`VERSION AS OF <snapshot_id>`) untuk membaca kembali kondisi sebelum perubahan tanpa duplikasi file fisik.
4. **Parquet:** Menyimpan versi data yang dimodifikasi ke direktori `/bench/flood/history/parquet/version_1` (*external versioning*).
5. Mengukur waktu eksekusi perubahan, waktu pembacaan snapshot lama, dan verifikasi konsistensi nilai sebelum/sesudah perubahan.
6. Hasil disimpan dalam format JSONL dengan penamaan `results/runs/history_<timestamp>.jsonl`.

---

## 13. Inspeksi hasil pengujian (*JSONL*)

Hasil eksekusi tiap pengujian disimpan secara persisten di folder:

```text
results/runs/
```

Untuk memeriksa struktur record atau ringkasan jumlah operasi dari file JSONL tanpa membuka file mentah berukuran besar:

```fish
# Melihat contoh record per jenis operasi
python inspect_results.py

# Melihat jumlah record dan detail summary per file JSONL
python inspect_summary.py
```

---

## 14. Ekspor hasil pengujian ke CSV

Untuk mempermudah analisis lanjutan menggunakan spreadsheet atau skrip analisis eksternal, seluruh log JSONL dapat dikonversi ke format tabular CSV:

```fish
python scripts/export_results_csv.py
```

Skrip memproses seluruh file di `results/runs/` dan menghasilkan file terpisah di `results/csv/`:
- `all_runs.csv`: Seluruh baris pengujian dari semua skenario run.
- `benchmark.csv`: Khusus hasil pengujian analitik.
- `changes.csv`: Khusus hasil operasi INSERT, UPDATE, dan DELETE bertingkat.
- `history.csv`: Khusus hasil pengujian change history dan time travel.
- `other.csv`: Pengujian di luar kategori di atas (misal validasi).
- `export_summary.json`: Ringkasan jumlah baris yang berhasil diekspor.

---

## 15. Pembuatan ringkasan statistik dan grafik visualisasi

Skrip pelaporan mengolah metrik eksekusi (menghitung median, rata-rata, deviasi standar, dan persentase efisiensi) serta membuat grafik visualisasi komparatif:

```fish
python scripts/create_results_report.py
```

Output tersimpan pada direktori `results/summary/`:

### File ringkasan CSV & Teks
- `analytics_summary.csv`: Ringkasan median dan metrik tiap kueri analitik.
- `changes_summary.csv`: Ringkasan performa operasi perubahan data per skala baris.
- `comparison_summary.csv`: Perbandingan langsung Iceberg vs Parquet beserta kalkulasi persentase perbedaan performa (`iceberg_faster_percent`).
- `history_status.txt`: Status deteksi dan ketersediaan data pengujian history.

### Grafik visualisasi (`results/summary/charts/`)
- `analytics_comparison.png`: Grafik batang waktu eksekusi kueri analitik (Iceberg vs Parquet).
- `insert_comparison.png`: Grafik perbandingan waktu eksekusi INSERT bertingkat.
- `update_comparison.png`: Grafik perbandingan waktu eksekusi UPDATE bertingkat.
- `delete_comparison.png`: Grafik perbandingan waktu eksekusi DELETE bertingkat.
- `changes_improvement.png`: Grafik persentase keunggulan waktu Iceberg terhadap Parquet pada seluruh operasi data changes.

*(Opsional: Tersedia juga skrip `python scripts/generate_report.py` untuk pembuatan laporan terstruktur alternatif di `results/report/`).*

---

## 16. Ringkasan alur eksekusi dari awal (*End-to-End*)

Urutan lengkap menjalankan eksperimen dari awal hingga pelaporan akhir:

1. **Persiapan:** Pastikan Docker aktif, buat folder, letakkan `data/raw/train.csv`, dan sesuaikan file `.env`.
2. **Validasi dataset lokal:** `python scripts/validate_dataset.py`.
3. **Jalankan layanan:** `docker compose up -d --build`.
4. **Periksa status:** `docker compose ps -a` (pastikan MinIO, NameNode, dan DataNode sehat).
5. **Inisialisasi data:** Jalankan mode `init` via `benchmark_v2.py`.
6. **Validasi Spark:** Jalankan mode `validate` (pastikan `"passed": true`).
7. **Jalankan benchmark analitik:** Jalankan mode `benchmark`.
8. **Jalankan benchmark perubahan bertingkat:** Jalankan mode `changes`.
9. **Jalankan pengujian riwayat:** Jalankan `scripts/benchmark_history.py`.
10. **Inspeksi hasil:** `python inspect_summary.py`.
11. **Ekspor CSV:** `python scripts/export_results_csv.py`.
12. **Generate laporan & grafik:** `python scripts/create_results_report.py`.
13. **Evaluasi output:** Periksa hasil di `results/summary/` dan `results/summary/charts/`.

---

## 17. Menghentikan layanan

Hentikan container tanpa menghapus volume data:

```fish
docker compose down
```

Nyalakan kembali layanan saat ingin melanjutkan:

```fish
docker compose up -d
```

> [!CAUTION]
> **Jangan gunakan `docker compose down -v` untuk penghentian rutin.** Opsi `-v` akan menghapus named volume Docker (`minio_data`, `hdfs_namenode`, `hdfs_datanode`) sehingga data warehouse dan HDFS akan terhapus.

---

## 18. Troubleshooting

### Container tidak berjalan atau status exit mendadak
```fish
docker compose ps -a
docker compose logs --tail=150
```

### Bucket MinIO belum tersedia
Periksa log inisialisasi bucket:
```fish
docker compose logs --tail=150 minio-init
```
Pastikan kredensial pada `.env` sudah sesuai dengan `docker-compose.yml`.

### Data HDFS tidak ditemukan
```fish
docker compose exec namenode hdfs dfs -ls -h /bench/flood/current
```
Jika kosong atau direktori tidak ditemukan, jalankan kembali mode `init`.

### Spark gagal mengakses MinIO atau HDFS
Pastikan endpoint yang digunakan konsisten dengan arsitektur jaringan internal Docker:
- MinIO internal: `http://minio:9000` (bukan `localhost`)
- HDFS NameNode internal: `hdfs://namenode:8020`
- Iceberg warehouse: `s3a://lakehouse/warehouse`

### Kendala kehabisan memori (*Out Of Memory*)
- Pastikan tidak ada aplikasi berat lain yang berjalan di host.
- Jangan menjalankan lebih dari satu job Spark secara bersamaan.
- Pertahankan alokasi memori Spark: `--master 'local[2]'`, `spark.driver.memory=1800m`, `spark.executor.memory=1800m`, dan `spark.sql.shuffle.partitions=4`.

---

## 19. Ringkasan versi dan spesifikasi lingkungan

| Komponen | Versi / Spesifikasi | Keterangan |
|---|---|---|
| Apache Spark | 3.5.9 | Engine komputasi terdistribusi |
| Scala | 2.12 | Versi build Spark |
| Java | OpenJDK 17 | Lingkungan runtime Spark |
| Apache Iceberg | 1.9.2 (Runtime Spark 3.5) | Table format Lakehouse |
| Hadoop Client / AWS SDK | Hadoop AWS 3.3.4, AWS SDK 1.12.262 | Konektor S3A ke MinIO |
| MinIO Image | `dappros/minio:RELEASE.2025-09-07T16-13-09Z` | Object storage S3-compatible |
| HDFS NameNode & DataNode | `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8` | Baseline distributed filesystem |
| Dataset | `naiyakhalid/flood-prediction-dataset` | Kaggle flood prediction |
| Total Record | 1.117.957 baris | Format input `train.csv` |
| Iceberg Warehouse | `s3a://lakehouse/warehouse` | Bucket `lakehouse` |
| HDFS Data Path | `/bench/flood/current` | Direktori Parquet baseline |
