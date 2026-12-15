# Résultats du benchmark — session 20261215-104558

Mesures réelles produites par `modules/benchmark/run_benchmark.py` (aucune valeur estimée).

## Environnement

- machine : Windows-10-10.0.26300-SP0
- processeur : Intel64 Family 6 Model 189 Stepping 1, GenuineIntel
- cœurs logiques : 8
- java : openjdk version "17.0.19" 2026-04-21
- python : 3.11.9

## Conclusions

- **P1** — débit le plus élevé suivi en temps réel (toutes les répétitions) : **10.01 img/s** (C, 10 img/s) ; latence p95 la plus basse : **3065.1 ms** (C).

## Synthèse par expérience (moyenne ± écart-type sur les répétitions)

| phase | experiment | description | runs | target_rate | achieved_rate_mean | e2e_fps_mean | e2e_fps_std | latency_p50_ms_mean | latency_p95_ms_mean | latency_p95_ms_std | avg_files_per_batch_mean | avg_batch_ms_mean | max_backlog_mean | utilization_mean | keeps_up | incidents |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| P1 | C | 10 img/s | 1 | 10.0 | 10.01 | 9.86 |  | 2129.0 | 3065.1 |  | 20.0 | 1294.2 | 40.0 | 0.66 | 1/1 | 0 |

Colonnes : target/achieved_rate = débit d'arrivée visé/obtenu ; e2e_fps = images terminées par seconde (de la 1re publication au dernier commit) ; latence = publication -> micro-batch validé ; utilization = part du temps où Spark exécute un micro-batch ; keeps_up = répétitions où le Consumer suit le débit (utilisation < 95 % et latence stable) ; incidents = images manquantes + doublons + échecs d'inférence + délais dépassés.

Données brutes : `results.csv` (1 runs).
