# Résultats du benchmark — session 20261215-004429

Mesures réelles produites par `modules/benchmark/run_benchmark.py` (aucune valeur estimée).

## Environnement

- machine : Windows-10-10.0.26300-SP0
- processeur : Intel64 Family 6 Model 189 Stepping 1, GenuineIntel
- cœurs logiques : 8
- java : openjdk version "17.0.19" 2026-04-21
- python : 3.11.9

## Conclusions

- **P1** — débit le plus élevé suivi en temps réel (toutes les répétitions) : **1.0 img/s** (A, 1 img/s (1 toutes les 1000 ms)) ; latence p95 la plus basse : **2268.6 ms** (A).
- **P1** — capacité maximale mesurée en rafale : **23.29 img/s** (G, rafale : 300 images d'un coup (capacité)).

## Synthèse par expérience (moyenne ± écart-type sur les répétitions)

| phase | experiment | description | runs | target_rate | achieved_rate_mean | e2e_fps_mean | e2e_fps_std | latency_p50_ms_mean | latency_p95_ms_mean | latency_p95_ms_std | avg_files_per_batch_mean | avg_batch_ms_mean | max_backlog_mean | utilization_mean | keeps_up | incidents |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| P1 | A | 1 img/s (1 toutes les 1000 ms) | 1 | 1.0 | 1.0 | 1.0 |  | 1401.5 | 2268.6 |  | 1.07 | 989.5 | 3.0 | 0.93 | 1/1 | 0 |
| P1 | B | 5 img/s (5 toutes les 1000 ms) | 1 | 5.0 | 5.01 | 4.81 |  | 1940.5 | 2798.0 |  | 6.25 | 1257.8 | 20.0 | 1.0 | 0/1 | 0 |
| P1 | C | 10 img/s (10 toutes les 1000 ms) | 1 | 10.0 | 9.89 | 7.3 |  | 8085.0 | 11625.8 |  | 25.0 | 3398.4 | 120.0 | 1.0 | 0/1 | 0 |
| P1 | D | 40 img/s (10 toutes les 250 ms) | 1 | 40.0 | 40.1 | 20.16 |  | 3720.5 | 5723.0 |  | 40.0 | 1922.4 | 140.0 | 1.0 | 0/1 | 0 |
| P1 | E | 80 img/s (20 toutes les 250 ms) | 1 | 80.0 | 80.19 | 22.75 |  | 6129.0 | 9953.1 |  | 42.86 | 1781.7 | 260.0 | 1.0 | 0/1 | 0 |
| P1 | F | 200 img/s (50 toutes les 250 ms) | 1 | 200.0 | 166.02 | 22.94 |  | 7110.5 | 11620.1 |  | 50.0 | 2158.2 | 300.0 | 1.0 |  | 0 |
| P1 | G | rafale : 300 images d'un coup (capacité) | 1 |  | 699.3 | 23.29 |  | 8111.0 | 12499.0 |  | 50.0 | 2031.8 | 300.0 | 1.0 |  | 0 |

Colonnes : target/achieved_rate = débit d'arrivée visé/obtenu ; e2e_fps = images terminées par seconde (de la 1re publication au dernier commit) ; latence = publication -> micro-batch validé ; utilization = part du temps où Spark exécute un micro-batch ; keeps_up = répétitions où le Consumer suit le débit (utilisation < 95 % et latence stable) ; incidents = images manquantes + doublons + échecs d'inférence + délais dépassés.

## Modèle seul (sans Spark) : plafond théorique

| kind | threads | batch_size | images | repeats | total_ms | ms_per_image | images_per_s |
|---|---|---|---|---|---|---|---|
| preprocess | 1 | 1 | 200 | 1 | 5191.8 | 25.959 | 38.5 |
| inference | 1 | 1 | 200 | 3 | 2489.3 | 4.149 | 241.0 |
| inference | 1 | 4 | 200 | 3 | 2240.2 | 3.734 | 267.8 |
| inference | 1 | 8 | 200 | 3 | 2242.8 | 3.738 | 267.5 |
| inference | 1 | 16 | 200 | 3 | 2200.0 | 3.667 | 272.7 |
| inference | 1 | 32 | 200 | 3 | 2210.4 | 3.684 | 271.4 |
| inference | 2 | 1 | 200 | 3 | 1446.4 | 2.411 | 414.8 |
| inference | 2 | 4 | 200 | 3 | 1252.9 | 2.088 | 478.9 |
| inference | 2 | 8 | 200 | 3 | 1212.8 | 2.021 | 494.7 |
| inference | 2 | 16 | 200 | 3 | 1226.0 | 2.043 | 489.4 |
| inference | 2 | 32 | 200 | 3 | 1291.0 | 2.152 | 464.8 |
| inference | 4 | 1 | 200 | 3 | 1073.6 | 1.789 | 558.9 |
| inference | 4 | 4 | 200 | 3 | 991.9 | 1.653 | 604.9 |
| inference | 4 | 8 | 200 | 3 | 940.2 | 1.567 | 638.2 |
| inference | 4 | 16 | 200 | 3 | 948.3 | 1.581 | 632.7 |
| inference | 4 | 32 | 200 | 3 | 911.1 | 1.518 | 658.5 |
| inference | 0 | 1 | 200 | 3 | 1182.6 | 1.971 | 507.3 |
| inference | 0 | 4 | 200 | 3 | 939.7 | 1.566 | 638.5 |
| inference | 0 | 8 | 200 | 3 | 953.5 | 1.589 | 629.3 |
| inference | 0 | 16 | 200 | 3 | 878.8 | 1.465 | 682.8 |
| inference | 0 | 32 | 200 | 3 | 884.6 | 1.474 | 678.2 |

Données brutes : `results.csv` (7 runs).
