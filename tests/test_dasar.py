import numpy as np

from src.pemodelan import metrik
from src.penyimpanan_nosql import sensor


def test_metrik_sempurna():
    y = np.array([1, 0, 1, 0])
    m = metrik(y, np.array([0.9, 0.1, 0.8, 0.2]), 0.5)
    assert m["macro_f1"] == 1.0 and m["fp"] == 0 and m["fn"] == 0


def test_ambang_rendah_menaikkan_recall():
    y, p = np.array([1, 1, 0]), np.array([0.4, 0.9, 0.1])
    assert metrik(y, p, 0.35)["recall_neg"] > metrik(y, p, 0.5)["recall_neg"]


def test_sensor():
    assert sensor("dasar goblok") == "dasar g*****"
