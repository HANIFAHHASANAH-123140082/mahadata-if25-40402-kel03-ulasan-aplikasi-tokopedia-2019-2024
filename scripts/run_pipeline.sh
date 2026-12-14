#!/usr/bin/env bash
set -e
cd "$(dirname "$0")/.."
export PYTHONPATH=.
python -m src.ingesti
python -m src.pemrosesan
python -m src.tema
python -m src.pemodelan
python -m src.penyimpanan_nosql
python -m src.dasbor
