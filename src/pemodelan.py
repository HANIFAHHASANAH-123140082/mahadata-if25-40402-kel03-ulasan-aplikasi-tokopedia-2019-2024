"""Klasifikasi negatif vs positif: Logistic Regression dan Naive Bayes."""
import os

import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.feature import IDF, CountVectorizer, RegexTokenizer, StopWordsRemover
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from src.config import SEED, buat_spark, hasil, path
from src.pemrosesan import buat_kandidat

# kata negasi dan penilaian sengaja tidak dibuang
STOP_MODEL = ["yang", "dan", "di", "ke", "dari", "ini", "itu", "untuk", "dengan", "pada", "juga", "atau",
              "karena", "adalah", "dalam", "oleh", "para", "nya", "yg", "dg", "dgn", "sih", "deh", "kok",
              "lah", "kan", "pun"]


def buat_data_biner(valid):
    """Satu baris per teks; bintang 3 dan teks berlabel bertentangan dibuang."""
    biner = buat_kandidat(valid).filter(F.col("label") != "netral")
    konflik = (biner.groupBy("content_clean").agg(F.countDistinct("label").alias("n"))
               .filter("n > 1").select("content_clean"))
    return (biner.join(konflik, "content_clean", "left_anti")
            .groupBy("content_clean")
            .agg(F.first("label").alias("label"), F.min("at").alias("at"),
                 F.count("*").alias("jumlah_duplikat"))
            .withColumn("target", F.when(F.col("label") == "negatif", 1.0).otherwise(0.0))
            .withColumn("tahun", F.year("at")))


def pisah(df, porsi):
    """Bagi data per kelas; bagian kedua adalah sisanya."""
    a = df.sampleBy("target", {0.0: porsi, 1.0: porsi}, seed=SEED).persist()
    b = df.join(a.select("content_clean"), "content_clean", "left_anti")
    return a, b


def ambil_pembagian(spark):
    """Pakai pembagian yang sudah ada supaya angkanya sama dengan notebook."""
    nama = ["latih", "uji", "latih2", "validasi"]
    if not all(os.path.exists(path(f"{n}.parquet")) for n in nama):
        sampel, _ = pisah(spark.read.parquet(path("data_biner.parquet")), 0.20)
        latih, uji = pisah(sampel, 0.8)
        latih2, validasi = pisah(latih, 0.75)
        for n, df in zip(nama, [latih, uji, latih2, validasi]):
            df.write.mode("overwrite").parquet(path(f"{n}.parquet"))
    return [spark.read.parquet(path(f"{n}.parquet")).persist() for n in nama]


def buat_pipeline(clf):
    return Pipeline(stages=[
        RegexTokenizer(inputCol="content_clean", outputCol="tokens", pattern="[^a-z]+", minTokenLength=2),
        StopWordsRemover(inputCol="tokens", outputCol="tokens_bersih", stopWords=STOP_MODEL),
        CountVectorizer(inputCol="tokens_bersih", outputCol="tf", vocabSize=30000, minDF=5),
        IDF(inputCol="tf", outputCol="fitur"),
        clf])


def lr():
    return LogisticRegression(featuresCol="fitur", labelCol="target", maxIter=50, regParam=0.01)


def nb():
    return NaiveBayes(featuresCol="fitur", labelCol="target", modelType="multinomial", smoothing=1.0)


def prob(model, df):
    return model.transform(df).select("target", vector_to_array("probability")[1].alias("p")).toPandas()


def metrik(y, p, t):
    """Metrik pada ambang t; kelas 1 = negatif."""
    pr = (p >= t).astype(int)
    tp = int(((y == 1) & (pr == 1)).sum())
    fp = int(((y == 0) & (pr == 1)).sum())
    fn = int(((y == 1) & (pr == 0)).sum())
    tn = int(((y == 0) & (pr == 0)).sum())
    bagi = lambda a, b: a / b if b else 0.0
    prec, rec = bagi(tp, tp + fp), bagi(tp, tp + fn)
    f_neg = bagi(2 * tp, 2 * tp + fp + fn)
    f_pos = bagi(2 * tn, 2 * tn + fp + fn)
    return {"ambang": t, "macro_f1": round((f_neg + f_pos) / 2, 4), "precision_neg": round(prec, 4),
            "recall_neg": round(rec, 4), "f1_neg": round(f_neg, 4),
            "akurasi": round(bagi(tp + tn, len(y)), 4), "tp": tp, "fp": fp, "fn": fn, "tn": tn}


def latih_model(spark):
    valid = spark.read.parquet(path("valid_per_tahun.parquet"))
    buat_data_biner(valid).write.mode("overwrite").parquet(path("data_biner.parquet"))
    latih, uji, latih2, validasi = ambil_pembagian(spark)

    baris = []
    for nama, clf in [("Logistic Regression", lr), ("Naive Bayes", nb)]:
        # ambang dipilih di validasi, bukan di data uji
        pv = prob(buat_pipeline(clf()).fit(latih2), validasi)
        tabel = pd.DataFrame([metrik(pv.target.values, pv.p.values, round(t, 2))
                              for t in np.arange(0.25, 0.551, 0.05)])
        terbaik = float(tabel.sort_values(["macro_f1", "recall_neg"], ascending=False).iloc[0]["ambang"])

        model = buat_pipeline(clf()).fit(latih)
        pu = prob(model, uji)
        for t in sorted({0.5, terbaik}):
            baris.append({"model": nama, "dipilih_di_validasi": t == terbaik,
                          **metrik(pu.target.values, pu.p.values, t)})
        if nama == "Logistic Regression":
            model.write().overwrite().save(path("model_lr"))

    tabel = pd.DataFrame(baris)
    tabel.to_csv(hasil("metrik_model.csv"), index=False)
    print(tabel[["model", "ambang", "macro_f1", "precision_neg", "recall_neg"]])


if __name__ == "__main__":
    latih_model(buat_spark())
