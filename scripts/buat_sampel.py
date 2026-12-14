"""Buat sampel kecil tanpa data identitas untuk data/sample/."""
import pandas as pd

from src.config import CSV_PENUH, CSV_SAMPEL, SEED

df = pd.read_csv(CSV_PENUH, usecols=["reviewId", "content", "score", "at", "appVersion"])
s = df.sample(5000, random_state=SEED)
s["reviewId"] = range(1, len(s) + 1)          # ID asli diganti nomor urut
for pola in [r"https?://\S+", r"[\w.+-]+@[\w-]+\.\w+", r"(\+62|62|0)8\d{8,11}"]:
    s["content"] = s["content"].str.replace(pola, " ", regex=True)
s.to_csv(CSV_SAMPEL, index=False)
print("tersimpan:", CSV_SAMPEL)
