"""Analisis kesalahan model Logistic Regression (ambang 0,5)."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from src.config import buat_spark, hasil, path

URUTAN = ["1-3 kata", "4-7 kata", "8-15 kata", ">15 kata"]


def evaluasi(spark):
    model = PipelineModel.load(path("model_lr"))
    pred = (model.transform(spark.read.parquet(path("uji.parquet")))
            .withColumn("n_kata", F.size(F.split("content_clean", " ")))
            .withColumn("panjang", F.when(F.col("n_kata") <= 3, URUTAN[0])
                                    .when(F.col("n_kata") <= 7, URUTAN[1])
                                    .when(F.col("n_kata") <= 15, URUTAN[2]).otherwise(URUTAN[3]))
            .select("target", "prediction", "panjang").toPandas())

    cm = pd.crosstab(pred.target, pred.prediction).reindex(index=[0, 1], columns=[0, 1], fill_value=0)
    fig, ax = plt.subplots(figsize=(5.5, 4.5))
    persen = cm.values / cm.values.sum(axis=1, keepdims=True) * 100
    ax.imshow(persen, cmap="Blues", vmin=0, vmax=100)
    ax.set_xticks([0, 1], ["Positif", "Negatif"])
    ax.set_yticks([0, 1], ["Positif", "Negatif"])
    ax.set_xlabel("Tebakan model")
    ax.set_ylabel("Kenyataan (dari bintang)")
    for i in range(2):
        for j in range(2):
            ax.text(j, i, f"{cm.values[i, j]:,}\n({persen[i, j]:.1f}%)", ha="center", va="center",
                    color="white" if persen[i, j] > 50 else "black")
    ax.set_title("Matriks kebingungan data uji")
    plt.tight_layout()
    plt.savefig(hasil("matriks_kebingungan.png"), dpi=150)
    plt.close()

    neg = pred[pred.target == 1]
    recall = neg.groupby("panjang").prediction.mean().reindex(URUTAN).round(3)
    recall.to_csv(hasil("recall_panjang.csv"), header=["recall_negatif"])
    ax = recall.plot.bar(color="#c0392b", figsize=(7, 4.2), rot=0, ylim=(0, 1))
    ax.set_xlabel("Panjang ulasan")
    ax.set_ylabel("Recall kelas negatif")
    plt.tight_layout()
    plt.savefig(hasil("recall_panjang.png"), dpi=150)
    plt.close()
    print(recall)


if __name__ == "__main__":
    evaluasi(buat_spark())
