# Analisis Perubahan Porsi Ulasan Negatif, Tema Keluhan, dan Klasifikasi Ulasan Aplikasi Tokopedia (2019–2024)

Tugas Besar Mahadata (IF25-40402), Program Studi Teknik Informatika, Institut Teknologi Sumatera.
Kelompok 3. Dosen pengampu: Meida Cahyo Untoro, S.Kom., M.Kom.

**Link v1.0-final:**
- Folder Google Drive (UTS & UAS): https://drive.google.com/drive/folders/1utfSJRErvwNt_MgON0RXAREDSMOy1C8N?usp=sharing
- Laporan UTS (Kelompok-03_UTS-Mahadata): https://docs.google.com/document/d/1XbXFmhVhSL8VRE3HOQIYdDxfSn7BDhnM/edit?usp=drive_link&ouid=106352571470751702801&rtpof=true&sd=true
- Laporan Akhir UAS (Kelompok-03_UAS-Mahadata): https://docs.google.com/document/d/1FK5bu4rEI_8hJ70RshmUGPY851mapxFm/edit?usp=drive_link&ouid=106352571470751702801&rtpof=true&sd=true

**Tautan Repositori Kode (UAS / M4):**
- Repositori Github: https://github.com/HANIFAHHASANAH-123140082/mahadata-if25-40402-kel03-ulasan-aplikasi-tokopedia-2019-2024.git
- Rilis Final (v1.0-final): https://github.com/HANIFAHHASANAH-123140082/mahadata-if25-40402-kel03-ulasan-aplikasi-tokopedia-2019-2024/releases/tag/v1.0-final
- Tag Rilis: v1.0-final

## 1. Ringkasan

Proyek ini membangun pipeline data *end-to-end* untuk 1.192.500 ulasan Tokopedia di Google Play (24 Agustus 2019 – 18 September 2024): ingesti batch, penyimpanan Parquet dan MongoDB, pemrosesan Spark, klasifikasi dengan Spark MLlib, lalu dasbor. Porsi ulasan negatif naik dari 7,9–12,2% (2019–2021) menjadi sekitar 40% (2023–2024). Model terbaik (TF-IDF + Logistic Regression, ambang 0,35) mencapai macro-F1 **0,8777** pada data uji.

## 2. Anggota dan Peran

| Nama | NIM | Peran | Akun Git |
|---|---|---|---|
| Hanifah Hasanah | 123140082 | Koordinator dan etika | `@HANIFAHHASANAH-123140082` |
| Mega Zayyani | 123140180 | Data engineer | `@01-123140180-MegaZayyani` |
| Fanisa Aulia Safitri | 123140121 | Analis dan model | `@Applepi121` |
| Afrilia Dwi Amnesti | 123140079 | Visualisasi dan kinerja | `@AfriliaDwiAmnesti` |

## 3. Arsitektur Pipeline

```mermaid
flowchart LR
  A["CSV ulasan Google Play"] --> B["Ingesti batch<br/>Spark"]
  B --> C["Pembersihan<br/>dan pelabelan"]
  C --> D[("Parquet<br/>per tahun")]
  D --> E["Tren bulanan<br/>dan tema keluhan"]
  D --> F["TF-IDF +<br/>Logistic Regression / Naive Bayes"]
  E --> G[("MongoDB Atlas")]
  E --> H["Dasbor dan rekomendasi"]
  F --> H
```

| Tahap | Teknologi | Berkas utama | Alasan |
|---|---|---|---|
| Ingesti | Spark, batch CSV | `src/ingesti.py` | Data berupa arsip lengkap, tidak ada aliran waktu nyata |
| Penyimpanan | Parquet per tahun, MongoDB Atlas | `src/pemrosesan.py`, `src/penyimpanan_nosql.py` | Parquet berkolom dan bisa dibaca per partisi; MongoDB cocok untuk ulasan dengan beberapa tema |
| Pemrosesan | Spark DataFrame dan RDD | `src/pemrosesan.py`, `src/tema.py` | Pembersihan, agregasi, lazy evaluation, dan shuffle |
| Analitik dan ML | Spark MLlib | `src/pemodelan.py`, `src/evaluasi.py` | Satu ekosistem dengan Spark dan mudah ditafsirkan |
| Visualisasi | Matplotlib | `src/dasbor.py` | Dasbor ringkas dari agregat bulanan |

MongoDB (database `mahadata_kel3`) berisi `tren_bulanan` (62 dokumen) dan `ulasan_negatif_sampel` (2.000 dokumen dengan larik `tema`). Pada konfigurasi bawaan, MongoDB cenderung CP: konsistensi lebih diutamakan, sesuai untuk data yang ditulis sekali dan dibaca berulang. HDFS tidak dipakai karena lingkungan hanya satu mesin.

## 4. Data

- Sumber: [E-Commerce Ratings and Reviews in Bahasa Indonesia](https://www.kaggle.com/datasets/satyaahb/ecommerce-ratings-and-reviews-in-bahasa-indonesia) (Kaggle), diakses 2026.
- Lisensi: *Unknown* di Kaggle; dipakai untuk keperluan akademik dengan sitasi.
- Ukuran: 1.192.500 baris, 11 kolom, 428,5 MB (CSV). Data riil, tanpa data sintetis.
- Data mentah tidak disimpan di repositori. Sampel 5.000 baris ada di `data/sample/sampel.csv`.

## 5. Lingkungan dan Versi

| Komponen | Versi |
|---|---|
| Sistem operasi | Linux (Google Colab, CPU 2 core) |
| Python | 3.13 |
| Java | OpenJDK 17 |
| Apache Spark / PySpark | 4.2.1 |
| Basis data | MongoDB Atlas M0 |
| Pustaka lain | `requirements.txt` |

## 6. Cara Menjalankan Ulang

```bash
# 1. Klon repositori
git clone https://github.com/HANIFAHHASANAH-123140082/mahadata-if25-40402-kel03-ulasan-aplikasi-tokopedia-2019-2024.git
cd mahadata-if25-40402-kel03-ulasan-aplikasi-tokopedia-2019-2024

# 2. Pasang pustaka (Java 17 harus sudah terpasang)
pip install -r requirements.txt

# 3. Unduh CSV dari Kaggle, simpan sebagai data/raw/raw_review_googleplay.csv

# 4. Jalankan pipeline, lalu evaluasi
bash scripts/run_pipeline.sh
bash scripts/run_eval.sh
```

- Tanpa data penuh, pipeline memakai `data/sample/sampel.csv` untuk uji cepat (angkanya berbeda).
- MongoDB bersifat opsional. Salin `config/contoh.env` menjadi `.env` lalu isi `MONGODB_URI`; jika kosong, tahap ini dilewati.
- Keluaran disimpan di `results/`. Waktu eksekusi dengan data penuh sekitar 10 menit di Colab.
- Seed acak: **42**. Pembagian latih, validasi, dan uji dibuat di dalam kode dan disimpan di `data/processed/`. Pada pembagian baru, ambang terpilih dan metrik bisa sedikit berbeda dari tabel di bawah.
- Notebook lengkap: `notebook/Tubes_Mahadata_Kelompok_03.ipynb`.
- Uji sederhana: `python -m pytest tests`.

## 7. Hasil Utama

**Model (data uji, 25.258 teks)**

| Model | Ambang | Macro-F1 | Precision negatif | Recall negatif |
|---|---|---|---|---|
| Selalu tebak positif (pembanding) | – | 0,4344 | – | – |
| Logistic Regression (baseline) | 0,50 | 0,8671 | 0,8560 | 0,7362 |
| **Logistic Regression** | **0,35** | **0,8777** | 0,8108 | 0,8138 |
| Naive Bayes | 0,55 | 0,8585 | 0,7118 | 0,8894 |

Ambang dipilih di data validasi. Recall negatif (ambang 0,5): 31,2% (1–3 kata), 52,6% (4–7), 73,6% (8–15), 88,2% (lebih dari 15 kata).

**Tren porsi negatif:** 12,0% (2019), 7,9% (2020), 12,2% (2021), 19,9% (2022), 40,2% (2023), 40,9% (2024). Sebagian besar kenaikan terjadi karena jumlah ulasan turun. Pengecualiannya November 2022: 50,1% dengan 4.421 ulasan negatif.

![Tren bulanan](gambar/v1_tren_bulanan.png)

**Tema keluhan (2019–2021 → 2023–2024):** Barang & penjual 19,9% → 33,4%, Pengiriman & kurir 5,7% → 18,4%, Promo & voucher 9,1% → 19,2%.

![Tema keluhan](gambar/tema_keluhan.png)

**Kinerja paralel (2 core, rata-rata 3 ulangan)**

| Partisi | Tanpa cache (detik) | Speedup | Dengan cache (detik) | Speedup |
|---|---|---|---|---|
| 1 | 2,6 | 1,00 | 2,1 | 1,00 |
| 2 | 2,4 | 1,08 | 2,7 | 0,78 |
| 4 | 2,9 | 0,90 | 2,1 | 1,00 |
| 8 | 2,5 | 1,04 | 2,6 | 0,81 |

Ukuran data 10%, 50%, dan 100% selesai dalam 0,20; 0,76; dan 1,55 detik. Penambahan partisi tidak memberi percepatan berarti karena hanya 2 core, beban kerja singkat, biaya shuffle, dan bagian serial (hukum Amdahl).

**Dasbor**

![Dasbor](gambar/dasbor_k1_k2.png)

**Rekomendasi keputusan**

1. Prioritaskan telaah tema Barang & penjual, Pengiriman & kurir, serta Promo & voucher.
2. Peringatan dini: waspada bila porsi negatif ≥ 25%; lonjakan bila naik ≥ 10 poin dari rata-rata 3 bulan sebelumnya (minimal 1.000 ulasan).
3. Gunakan model sebagai alat triase; ulasan pendek perlu dicek manual.
4. Periksa rilis aplikasi sekitar November 2022 (versi 3.197 dan 3.196). Ini indikasi, belum bukti sebab-akibat.

## 8. Struktur Repositori

```text
.
├── README.md
├── LICENSE
├── requirements.txt
├── .gitignore
├── config/        # contoh konfigurasi (tanpa kredensial)
├── data/          # dokumentasi dan sampel data
├── src/           # kode pipeline dan model
├── scripts/       # skrip menjalankan ulang
├── tests/         # uji sederhana
├── results/       # tabel dan gambar hasil kode src/
├── gambar/        # gambar hasil notebook
├── notebook/      # notebook eksplorasi dan notebook final
├── ppt/           # slide presentasi
└── docs/          # dokumen tiap milestone dan laporan
```

## 9. Etika, Keamanan, dan Lisensi

- Kolom `userName` dan `userImage` tidak dipakai pada data olahan.
- URL, email, dan nomor telepon dihapus dengan regex; contoh ulasan dipotong dan kata kasar disensor.
- Sesuai UU No. 27 Tahun 2022 (PDP): minimisasi data, tujuan akademik, dan tanpa identifikasi ulang.
- Tidak ada kata sandi atau string koneksi di repositori.
- Keterbatasan: label berasal dari rating, bintang 3 tidak dimodelkan, kamus tema belum divalidasi manual, model dilatih pada sampel 20%, dan uji paralel hanya pada 2 core.
- Penggunaan AI: kelompok memakai Claude untuk membantu menulis dan memperbaiki kode (notebook, `src/`, `scripts/`, `tests/`), memeriksa dan menafsirkan hasil, serta menyusun draf teks. Keputusan analisis dan isi akhir ditetapkan kelompok.
- Lisensi kode: MIT (lihat `LICENSE`).

## 10. Pustaka

- Bahtiar, S. A. H., Dewa, C. K., & Luthfi, A. (2023). Comparison of Naïve Bayes and Logistic Regression in sentiment analysis on marketplace reviews using rating-based labeling. *Journal of Information Systems and Informatics, 5*(3). https://doi.org/10.51519/journalisi.v5i3.539
- Apache Software Foundation. *PySpark documentation*. https://spark.apache.org/docs/latest/api/python/
- MongoDB, Inc. *PyMongo documentation*. https://pymongo.readthedocs.io/
- Republik Indonesia. (2022). *Undang-Undang Nomor 27 Tahun 2022 tentang Pelindungan Data Pribadi*.
