"""Pembersihan, tren bulanan, peringatan dini, partisi, dan RDD."""
import numpy as np
from pyspark.sql import functions as F

from src.config import buat_spark, hasil, path

RE_EMAIL = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
RE_HP = r"(?<![0-9])(\+62|62|0)8[0-9]{8,11}(?![0-9])"


def bersihkan(df):
    """Buang baris tidak valid, bersihkan teks, beri label dari rating."""
    d = (df.withColumn("score_i", F.col("score").cast("int"))
           .withColumn("at_ts", F.to_timestamp("at")))
    return (d.select("reviewId", "content", "appVersion",
                     F.col("score_i").alias("score"), F.col("at_ts").alias("at"))
        .filter(F.col("content").isNotNull() & (F.trim("content") != "")
                & F.col("score").isNotNull() & F.col("at").isNotNull())
        .withColumn("content_clean",
            F.regexp_replace(F.regexp_replace(F.regexp_replace(F.lower(F.trim("content")),
                r"https?://\S+", " "), RE_EMAIL, " "), RE_HP, " "))
        .withColumn("content_clean", F.trim(F.regexp_replace("content_clean", r"\s+", " ")))
        .withColumn("tahun", F.year("at"))
        .withColumn("bulan", F.date_format("at", "yyyy-MM"))
        .withColumn("label", F.when(F.col("score") <= 2, "negatif")
                              .when(F.col("score") >= 4, "positif").otherwise("netral")))


def buat_kandidat(valid):
    """Teks lebih dari 3 karakter dan mengandung huruf."""
    return valid.filter((F.length("content_clean") > 3) & F.col("content_clean").rlike("[a-z]"))


def tren_bulanan(valid):
    """Porsi negatif per bulan dengan status waspada dan lonjakan."""
    b = (valid.groupBy("bulan")
         .agg(F.count("*").alias("jumlah"),
              F.sum((F.col("label") == "negatif").cast("int")).alias("negatif"))
         .toPandas().sort_values("bulan").reset_index(drop=True))
    b["porsi_negatif"] = (b["negatif"] / b["jumlah"] * 100).round(1)
    rata3 = b["porsi_negatif"].rolling(3).mean().shift(1)     # 3 bulan sebelumnya
    waspada = b["porsi_negatif"] >= 25
    lonjakan = ((b["porsi_negatif"] - rata3) >= 10) & (b["jumlah"] >= 1000)
    b["status"] = np.where(lonjakan, "lonjakan", np.where(waspada, "waspada", "normal"))
    return b


def proses(spark):
    valid = bersihkan(spark.read.parquet(path("raw.parquet"))).persist()
    valid.write.mode("overwrite").partitionBy("tahun").parquet(path("valid_per_tahun.parquet"))

    kandidat = buat_kandidat(valid)
    ringkas = [("data_mentah", spark.read.parquet(path("raw.parquet")).count()),
               ("data_valid", valid.count()),
               ("setelah_teks_pendek_dibuang", kandidat.count()),
               ("teks_unik_3_kelas", kandidat.select("content_clean").distinct().count())]
    with open(hasil("alur_data.csv"), "w") as f:
        f.write("tahap,baris\n" + "".join(f"{t},{n}\n" for t, n in ringkas))

    tren_bulanan(valid).to_csv(hasil("tren_bulanan.csv"), index=False)

    # RDD: map masih lazy, shuffle terjadi saat reduceByKey dijalankan
    rdd = valid.select("label").rdd.map(lambda r: (r["label"], 1))
    print("jumlah per label (RDD):", sorted(rdd.reduceByKey(lambda x, y: x + y).collect()))
    valid.unpersist()


if __name__ == "__main__":
    proses(buat_spark())
