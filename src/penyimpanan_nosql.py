"""Simpan agregat bulanan dan 2.000 sampel ulasan negatif ke MongoDB Atlas."""
import json
import os
import re

import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient
from pyspark.sql import functions as F

from src.config import SEED, buat_spark, hasil, path
from src.tema import tandai_tema

KASAR = ["anjing", "anjir", "bangsat", "bajingan", "brengsek", "kampret", "sialan", "tolol", "goblok", "asu",
         "kontol", "memek", "ngentot", "bgst", "tai", "taii", "anjjing"]


def sensor(teks, maks=200):
    """Sensor kata kasar lalu potong."""
    t = re.sub(r"\b(" + "|".join(KASAR) + r")\b",
               lambda m: m.group(0)[0] + "*" * (len(m.group(0)) - 1), str(teks), flags=re.I)
    return t[:maks]


def simpan(spark):
    load_dotenv()
    uri = os.getenv("MONGODB_URI")
    if not uri:
        print("MONGODB_URI belum diisi, tahap MongoDB dilewati")
        return
    db = MongoClient(uri, serverSelectionTimeoutMS=15000)["mahadata_kel3"]

    tren = pd.read_csv(hasil("tren_bulanan.csv"))
    db.tren_bulanan.delete_many({})
    db.tren_bulanan.insert_many(json.loads(tren.to_json(orient="records")))
    db.tren_bulanan.create_index("bulan")

    neg = tandai_tema(spark.read.parquet(path("valid_per_tahun.parquet")))
    sampel = (neg.filter(F.size("tema") > 0).orderBy(F.rand(SEED)).limit(2000)
              .select("content_clean", "bulan", "tahun", "tema").toPandas())
    docs = [{"ulasan": sensor(r.content_clean), "bulan": r.bulan, "tahun": int(r.tahun), "tema": list(r.tema)}
            for r in sampel.itertuples()]
    db.ulasan_negatif_sampel.delete_many({})
    db.ulasan_negatif_sampel.insert_many(docs)
    db.ulasan_negatif_sampel.create_index("tema")
    db.ulasan_negatif_sampel.create_index("bulan")
    print(f"MongoDB: {len(tren)} dokumen tren, {len(docs)} dokumen sampel")


if __name__ == "__main__":
    simpan(buat_spark())
