"""Dasbor ringkas: kartu angka dan tren bulanan."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.config import hasil


def buat_dasbor():
    b = pd.read_csv(hasil("tren_bulanan.csv"))
    total, neg = int(b.jumlah.sum()), int(b.negatif.sum())
    kartu = [("Total ulasan", f"{total:,}".replace(",", ".")),
             ("Total negatif", f"{neg:,}".replace(",", ".")),
             ("Porsi negatif", f"{neg / total * 100:.1f}%".replace(".", ",")),
             ("Status " + b.bulan.iloc[-1], b.status.iloc[-1])]
    fig = plt.figure(figsize=(13, 7.5))
    gs = fig.add_gridspec(2, 4, height_ratios=[1, 3.2], hspace=0.35)
    for i, (judul, nilai) in enumerate(kartu):
        ax = fig.add_subplot(gs[0, i])
        ax.axis("off")
        ax.text(0.5, 0.65, nilai, ha="center", va="center", fontsize=22, weight="bold")
        ax.text(0.5, 0.15, judul, ha="center", va="center", color="gray")
    ax1 = fig.add_subplot(gs[1, :])
    x = list(range(len(b)))
    ax1.bar(x, b.jumlah, color="#9ecae1")
    ax1.set_ylabel("Jumlah ulasan")
    ax1.set_xticks(x[::6], b.bulan.tolist()[::6], rotation=45, ha="right")
    ax2 = ax1.twinx()
    ax2.plot(x, b.porsi_negatif, color="red", marker="o", ms=3, label="Porsi negatif (%)")
    ax2.axhline(25, color="gray", ls="--", label="Ambang waspada 25%")
    ax2.set_ylabel("Porsi negatif (%)")
    ax2.legend(loc="upper left")
    ax1.set_title("Jumlah ulasan dan porsi ulasan negatif per bulan")
    plt.savefig(hasil("dasbor.png"), dpi=150, bbox_inches="tight")
    plt.close()


if __name__ == "__main__":
    buat_dasbor()
