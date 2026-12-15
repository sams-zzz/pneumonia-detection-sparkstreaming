# Résultats du benchmark — session 20261215-005056

Mesures réelles produites par `modules/benchmark/run_benchmark.py` (aucune valeur estimée).

## Environnement

- machine : Windows-10-10.0.26300-SP0
- processeur : Intel64 Family 6 Model 189 Stepping 1, GenuineIntel
- cœurs logiques : 8
- java : openjdk version "17.0.19" 2026-04-21
- python : 3.11.9

## Conclusions

- **X** — débit le plus élevé suivi en temps réel (toutes les répétitions) : **20.01 img/s** (R20, 20 img/s trigger 2000) ; latence p95 la plus basse : **3272.6 ms** (R10).
- **Y** — capacité maximale mesurée en rafale : **59.69 img/s** (M600, rafale M600).

## Synthèse par expérience (moyenne ± écart-type sur les répétitions)

| phase | experiment | description | runs | target_rate | achieved_rate_mean | e2e_fps_mean | e2e_fps_std | latency_p50_ms_mean | latency_p95_ms_mean | latency_p95_ms_std | avg_files_per_batch_mean | avg_batch_ms_mean | max_backlog_mean | utilization_mean | keeps_up | incidents |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| X | R10t1 | 10 img/s trigger 1000 M50 | 1 | 10.0 | 10.05 | 9.52 |  | 1845.5 | 2637.1 |  | 11.54 | 1189.8 | 30.0 | 1.0 | 0/1 | 0 |
| X | R10 | 10 img/s trigger 2000 | 1 | 10.0 | 10.01 | 9.44 |  | 2414.5 | 3272.6 |  | 18.75 | 1306.1 | 40.0 | 0.67 | 1/1 | 0 |
| X | R20 | 20 img/s trigger 2000 | 1 | 20.0 | 20.01 | 19.23 |  | 2713.5 | 4138.5 |  | 40.0 | 1872.9 | 100.0 | 0.95 | 1/1 | 0 |
| X | R30 | 30 img/s trigger 2000 | 1 | 30.0 | 29.9 | 22.51 |  | 4100.0 | 8649.1 |  | 69.23 | 3071.6 | 195.0 | 1.0 | 0/1 | 0 |
| X | R40 | 40 img/s trigger 2000 | 1 | 40.0 | 39.9 | 19.68 |  | 25010.5 | 33240.1 |  | 150.0 | 7415.4 | 880.0 | 1.0 | 0/1 | 0 |
| X | R60 | 60 img/s trigger 2000 | 1 | 60.0 | 60.19 | 20.58 |  | 41507.0 | 59136.2 |  | 180.0 | 8678.1 | 1540.0 | 1.0 | 0/1 | 0 |
| X | R40t5 | 40 img/s trigger 5000 | 1 | 40.0 | 39.76 | 24.3 |  | 22327.5 | 28931.7 |  | 300.0 | 11866.8 | 880.0 | 1.0 | 0/1 | 0 |
| Y | M50 | rafale M50 | 1 |  | 203.87 | 13.03 |  | 24946.5 | 43344.1 |  | 46.15 | 3513.8 | 600.0 | 1.0 |  | 0 |
| Y | M100 | rafale M100 | 1 |  | 675.68 | 37.61 |  | 9063.0 | 15160.1 |  | 100.0 | 2558.2 | 600.0 | 1.0 |  | 0 |
| Y | M200 | rafale M200 | 1 |  | 716.85 | 48.64 |  | 6706.0 | 10348.0 |  | 150.0 | 3026.0 | 600.0 | 1.0 |  | 0 |
| Y | M600 | rafale M600 | 1 |  | 723.76 | 59.69 |  | 9224.5 | 9603.0 |  | 300.0 | 4826.5 | 600.0 | 1.0 |  | 0 |

Colonnes : target/achieved_rate = débit d'arrivée visé/obtenu ; e2e_fps = images terminées par seconde (de la 1re publication au dernier commit) ; latence = publication -> micro-batch validé ; utilization = part du temps où Spark exécute un micro-batch ; keeps_up = répétitions où le Consumer suit le débit (utilisation < 95 % et latence stable) ; incidents = images manquantes + doublons + échecs d'inférence + délais dépassés.

Données brutes : `results.csv` (11 runs).
