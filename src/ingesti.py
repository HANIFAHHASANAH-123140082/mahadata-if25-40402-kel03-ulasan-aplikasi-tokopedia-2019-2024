"""Ingesti batch: CSV -> Parquet."""
import os

from src.config import CSV_PENUH, CSV_SAMPEL, buat_spark, path


def ingesti(spark):
    # kalau data penuh belum ada, pakai sampel untuk uji cepat
    sumber = CSV_PENUH if os.path.exists(CSV_PENUH) else CSV_SAMPEL
    raw = (spark.read
           .option("header", True)
           .option("multiLine", True)      # ulasan bisa lebih dari satu baris
           .option("quote", '"').option("escape", '"')
           .csv(sumber))
    raw.write.mode("overwrite").parquet(path("raw.parquet"))
    print(f"ingesti {sumber}: {spark.read.parquet(path('raw.parquet')).count():,} baris")


if __name__ == "__main__":
    ingesti(buat_spark())
