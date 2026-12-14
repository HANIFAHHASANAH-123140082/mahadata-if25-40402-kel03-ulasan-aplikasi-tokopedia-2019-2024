"""Pengaturan bersama, nilainya sama dengan notebook."""
import os
import shutil

from pyspark.sql import SparkSession

SEED = 42
CSV_PENUH = os.getenv("DATA_CSV", "data/raw/raw_review_googleplay.csv")
CSV_SAMPEL = "data/sample/sampel.csv"
OLAH = "data/processed"      # hasil antara, tidak diunggah
HASIL = "results"            # tabel dan gambar


def path(nama):
    return os.path.join(OLAH, nama)


def hasil(nama):
    os.makedirs(HASIL, exist_ok=True)
    return os.path.join(HASIL, nama)


def buat_spark():
    spark = (SparkSession.builder
             .master("local[*]")
             .appName("Tubes-Mahadata-Kelompok3")
             .config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
