# Data

## Sumber
- Nama: E-Commerce Ratings and Reviews in Bahasa Indonesia (ulasan Tokopedia di Google Play)
- Tautan: https://www.kaggle.com/datasets/satyaahb/ecommerce-ratings-and-reviews-in-bahasa-indonesia
- Tahun akses: 2026
- Lisensi: *Unknown* di Kaggle; dipakai untuk keperluan akademik dengan sitasi Bahtiar dkk. (2023)
- Ukuran: 1.192.500 baris, 11 kolom, 428,5 MB (CSV)
- Periode: 24 Agustus 2019 – 18 September 2024

## Cara memperoleh
Unduh dari Kaggle, lalu simpan sebagai `data/raw/raw_review_googleplay.csv`. Data mentah tidak diunggah ke repositori.

## Skema kolom (data mentah)
| Kolom | Isi | Dipakai |
|---|---|---|
| `reviewId` | ID ulasan | Ya |
| `userName` | Nama pengulas | Tidak |
| `userImage` | Tautan foto profil | Tidak |
| `content` | Teks ulasan | Ya |
| `score` | Rating 1–5 | Ya |
| `thumbsUpCount` | Jumlah jempol | Hanya pemeriksaan data |
| `reviewCreatedVersion` | Versi aplikasi saat ulasan dibuat | Tidak |
| `at` | Waktu ulasan | Ya |
| `replyContent` | Balasan pengembang | Tidak |
| `repliedAt` | Waktu balasan | Tidak |
| `appVersion` | Versi aplikasi | Ya |

## Praproses
| Tahap | Jumlah baris |
|---|---|
| Data mentah | 1.192.500 |
| Data valid (teks, waktu, dan rating ada), dipakai untuk tren | 1.192.498 |
| Teks lebih dari 3 karakter dan mengandung huruf | 1.123.011 |
| Teks unik, 3 kelas (eksplorasi) | 658.146 |
| Data biner (bintang 3 dan teks berlabel bertentangan dibuang) | 627.291 |
| Sampel 20% untuk model (latih 100.644, uji 25.258) | 125.902 |

- Teks diubah ke huruf kecil; URL, email, nomor telepon, dan spasi berlebih dihapus.
- Label: bintang 1–2 negatif, 3 netral, 4–5 positif.
- Data latih dibagi lagi menjadi 75.595 latih dan 25.049 validasi untuk memilih ambang.

## Data sampel
`data/sample/sampel.csv` berisi 5.000 ulasan acak (seed 42) untuk uji cepat. Hanya kolom `reviewId` (diganti nomor urut), `content`, `score`, `at`, dan `appVersion`. Dibuat dengan `scripts/buat_sampel.py`.
