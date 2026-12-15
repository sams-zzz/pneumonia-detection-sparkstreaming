# Résultats des benchmarks

Un dossier par session (`AAAAMMJJ-HHMMSS`), créé par `python modules/benchmark/run_benchmark.py` :

| Fichier | Contenu |
|---|---|
| `results.csv` | une ligne par run (expérience x répétition) : paramètres, débits, latences, incidents |
| `summary.csv` | une ligne par expérience : moyenne et écart-type sur les répétitions |
| `summary.md` | synthèse lisible + conclusions (meilleures configurations mesurées) |
| `model_bench.csv` | benchmark du modèle seul (avec `--model` ou `--model-only`) |
| `environment.json` | machine, nombre de cœurs, versions de Java et Python |

Les données brutes de chaque run (journaux, Parquet, checkpoints) sont dans `benchmark/runs/<session>/`
(ignoré par git). Le tableau de bord Streamlit (onglet « Benchmarks ») lit ce dossier.

Aucune valeur n'est estimée : tout est mesuré sur la machine qui lance le benchmark. Comparez uniquement des
sessions lancées sur la même machine, avec le même modèle et le même dataset.
