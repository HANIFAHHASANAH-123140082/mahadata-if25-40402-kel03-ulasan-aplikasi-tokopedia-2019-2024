"""Tema keluhan dengan kamus kata kunci."""
import functools

import pandas as pd
from pyspark.sql import functions as F

from src.config import buat_spark, hasil, path

TEMA = {
    "Pengiriman & kurir":   r"\b(\w*kirim\w*|kurir|paket|resi|ekspedisi|jne|jnt|sicepat|anteraja|tracking|belum sampai|tidak sampai|gak sampai|ga sampai)\b",
    "Ongkir & biaya":       r"\b(ongkir|ongkos|biaya|mahal|admin|potongan)\b",
    "Promo & voucher":      r"\b(promo|voucher|diskon|cashback|kupon|poin|bebas ongkir|gratis ongkir)\b",
    "Pembayaran & saldo":   r"\b(bayar\w*|pembayaran|saldo|refund|transfer|topup|top up|tagihan|cod)\b",
    "Aplikasi & sistem":    r"\b(error|eror|bug|sistem|loading|lemot|crash|hang|update|login|otp|verifikasi|akun|download|force close)\b",
    "Barang & penjual":     r"\b(barang|produk|penjual|seller|toko|rusak|palsu|kualitas|retur|pesanan|dibatalkan|batal|tidak sesuai|beda)\b",
    "Layanan & CS":         r"\b(cs|layanan|komplain|respon|respons|balas\w*|bantuan|customer service)\b",
    "Prakerja & pelatihan": r"\b(pra ?kerja|prakerja|pelatihan|sertifikat|insentif)\b",
}


def tandai_tema(valid):
    """Tambahkan kolom daftar tema pada ulasan negatif."""
    daftar = F.array(*[F.when(F.col("content_clean").rlike(pola), F.lit(nama))
                       for nama, pola in TEMA.items()])
    return (valid.filter(F.col("label") == "negatif")
            .withColumn("tema", F.filter(daftar, lambda x: x.isNotNull()))
            .withColumn("periode", F.when(F.col("tahun").between(2019, 2021), "2019-2021")
                                    .when(F.col("tahun").between(2023, 2024), "2023-2024")
                                    .otherwise("2022")))


def hitung_tema(spark):
    neg = tandai_tema(spark.read.parquet(path("valid_per_tahun.parquet"))).persist()
    kolom = [F.sum(F.array_contains("tema", n).cast("int")).alias(n) for n in TEMA]
    ada = functools.reduce(lambda x, y: x | y, [F.array_contains("tema", n) for n in TEMA])
    res = (neg.groupBy("periode")
           .agg(F.count("*").alias("n"), F.sum(ada.cast("int")).alias("cakupan"), *kolom)
           .toPandas().set_index("periode").sort_index())
    persen = res.div(res["n"], axis=0).drop(columns="n") * 100
    tabel = persen.T.round(1)
    tabel.to_csv(hasil("tema_keluhan.csv"), index_label="tema")
    print(tabel)
    neg.unpersist()


if __name__ == "__main__":
    hitung_tema(buat_spark())
