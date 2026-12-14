"""Eksperimen kinerja paralel: jumlah partisi dan ukuran data."""
import time

import pandas as pd
from pyspark.sql import functions as F

from src.config import SEED, buat_spark, hasil, path


def beban(df):
    """Pekerjaan yang diukur: 20 kata terbanyak (ada shuffle)."""
    return (df.select(F.explode(F.split("content_clean", " ")).alias("kata"))
            .groupBy("kata").count().orderBy(F.desc("count")).limit(20).collect())


def ukur(df, ulang=3):
    waktu = []
    for _ in range(ulang):
        t0 = time.time()
        beban(df)
        waktu.append(time.time() - t0)
    return sum(waktu) / ulang


def uji_partisi(spark, sumber, nama):
    beban(sumber.repartition(2))        # pemanasan
    baris = []
    for n in [1, 2, 4, 8]:
        spark.conf.set("spark.sql.shuffle.partitions", str(n))
        baris.append([n, round(ukur(sumber.repartition(n)), 1)])
    t = pd.DataFrame(baris, columns=["partisi", "detik_rata2"])
    t["speedup"] = (t.detik_rata2.iloc[0] / t.detik_rata2).round(2)
    t.to_csv(hasil(nama), index=False)
    print(nama, "\n", t)


def jalankan(spark):
    spark.catalog.clearCache()
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    data = path("data_biner.parquet")

    uji_partisi(spark, spark.read.parquet(data), "kinerja_paralel.csv")
    cache = spark.read.parquet(data).select("content_clean").cache()
    cache.count()
    uji_partisi(spark, cache, "kinerja_paralel_cache.csv")
    cache.unpersist()

    spark.conf.set("spark.sql.shuffle.partitions", "2")
    penuh = spark.read.parquet(data).select("content_clean")
    baris = []
    for frac in [0.1, 0.5, 1.0]:
        sub = penuh if frac == 1.0 else penuh.sample(fraction=frac, seed=SEED)
        sub = sub.repartition(2).cache()
        n = sub.count()
        beban(sub)
        rata = ukur(sub)
        baris.append([frac, n, round(rata, 2), round(n / rata)])
        sub.unpersist()
    t = pd.DataFrame(baris, columns=["fraksi", "baris", "detik_rata2", "baris_per_detik"])
    t.to_csv(hasil("kinerja_ukuran_data.csv"), index=False)
    print(t)

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "16")


if __name__ == "__main__":
    jalankan(buat_spark())
