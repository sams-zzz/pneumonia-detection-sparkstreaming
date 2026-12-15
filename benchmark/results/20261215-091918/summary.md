# Résultats du benchmark — session 20261215-091918

Mesures réelles produites par `modules/benchmark/run_benchmark.py` (aucune valeur estimée).

## Environnement

- machine : Windows-10-10.0.26300-SP0
- processeur : Intel64 Family 6 Model 189 Stepping 1, GenuineIntel
- cœurs logiques : 8
- java : openjdk version "17.0.19" 2026-04-21
- python : 3.11.9

## Conclusions

- **P3** — capacité maximale mesurée en rafale : **70.14 img/s** (M600, rafale - maxFilesPerTrigger 600).
- **P4** — capacité maximale mesurée en rafale : **81.63 img/s** (TH2, rafale - 2 threads ONNX par tâche).

## Synthèse par expérience (moyenne ± écart-type sur les répétitions)

| phase | experiment | description | runs | target_rate | achieved_rate_mean | e2e_fps_mean | e2e_fps_std | latency_p50_ms_mean | latency_p95_ms_mean | latency_p95_ms_std | avg_files_per_batch_mean | avg_batch_ms_mean | max_backlog_mean | utilization_mean | keeps_up | incidents |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| P3 | M50 | rafale - maxFilesPerTrigger 50 | 3 |  | 669.24 | 22.0 | 1.07 | 14338.67 | 25850.4 | 986.68 | 46.15 | 2066.67 | 600.0 | 1.0 |  | 0 |
| P3 | M100 | rafale - maxFilesPerTrigger 100 | 3 |  | 713.7 | 33.06 | 0.56 | 10407.17 | 17373.67 | 296.02 | 90.47 | 2663.0 | 600.0 | 1.0 |  | 0 |
| P3 | M200 | rafale - maxFilesPerTrigger 200 | 3 |  | 779.22 | 45.92 | 6.3 | 7797.83 | 12550.03 | 1567.97 | 166.67 | 3417.17 | 600.0 | 1.0 |  | 0 |
| P3 | M600 | rafale - maxFilesPerTrigger 600 | 3 |  | 788.2 | 70.14 | 8.97 | 7137.17 | 8389.77 | 912.54 | 400.0 | 5138.0 | 600.0 | 1.0 |  | 0 |
| P4 | TH1 | rafale - 1 thread ONNX par tâche | 3 |  | 761.3 | 74.76 | 4.86 | 7589.83 | 7922.73 | 436.14 | 500.0 | 5493.83 | 600.0 | 1.0 |  | 0 |
| P4 | TH2 | rafale - 2 threads ONNX par tâche | 3 |  | 815.83 | 81.63 | 3.3 | 6992.0 | 7301.03 | 297.68 | 600.0 | 5896.33 | 600.0 | 1.0 |  | 0 |
| P4 | TH0 | rafale - threads ONNX par défaut | 3 |  | 819.79 | 75.79 | 2.16 | 7537.5 | 7851.1 | 221.79 | 600.0 | 6508.0 | 600.0 | 1.0 |  | 0 |
| P4 | IB1 | rafale - 1 image par appel ONNX | 3 |  | 795.24 | 75.35 | 6.3 | 7582.17 | 7953.7 | 660.52 | 600.0 | 6549.67 | 600.0 | 1.0 |  | 0 |
| P4 | IB32 | rafale - 32 images par appel ONNX | 3 |  | 826.16 | 75.57 | 2.49 | 7564.17 | 7895.43 | 255.91 | 600.0 | 6268.67 | 600.0 | 1.0 |  | 0 |

Colonnes : target/achieved_rate = débit d'arrivée visé/obtenu ; e2e_fps = images terminées par seconde (de la 1re publication au dernier commit) ; latence = publication -> micro-batch validé ; utilization = part du temps où Spark exécute un micro-batch ; keeps_up = répétitions où le Consumer suit le débit (utilisation < 95 % et latence stable) ; incidents = images manquantes + doublons + échecs d'inférence + délais dépassés.

## Modèle seul (sans Spark) : plafond théorique

| kind | threads | batch_size | images | repeats | total_ms | ms_per_image | images_per_s |
|---|---|---|---|---|---|---|---|
| preprocess | 1 | 1 | 200 | 1 | 8193.8 | 40.969 | 24.4 |
| inference | 1 | 1 | 200 | 3 | 2990.2 | 4.984 | 200.7 |
| inference | 1 | 4 | 200 | 3 | 2735.7 | 4.559 | 219.3 |
| inference | 1 | 8 | 200 | 3 | 2782.9 | 4.638 | 215.6 |
| inference | 1 | 16 | 200 | 3 | 2996.3 | 4.994 | 200.2 |
| inference | 1 | 32 | 200 | 3 | 2734.6 | 4.558 | 219.4 |
| inference | 2 | 1 | 200 | 3 | 1616.9 | 2.695 | 371.1 |
| inference | 2 | 4 | 200 | 3 | 1362.0 | 2.27 | 440.5 |
| inference | 2 | 8 | 200 | 3 | 1336.0 | 2.227 | 449.1 |
| inference | 2 | 16 | 200 | 3 | 1328.3 | 2.214 | 451.7 |
| inference | 2 | 32 | 200 | 3 | 1305.0 | 2.175 | 459.8 |
| inference | 4 | 1 | 200 | 3 | 939.1 | 1.565 | 638.9 |
| inference | 4 | 4 | 200 | 3 | 762.9 | 1.271 | 786.5 |
| inference | 4 | 8 | 200 | 3 | 742.6 | 1.238 | 808.0 |
| inference | 4 | 16 | 200 | 3 | 724.0 | 1.207 | 828.7 |
| inference | 4 | 32 | 200 | 3 | 731.4 | 1.219 | 820.4 |
| inference | 0 | 1 | 200 | 3 | 943.9 | 1.573 | 635.6 |
| inference | 0 | 4 | 200 | 3 | 761.8 | 1.27 | 787.6 |
| inference | 0 | 8 | 200 | 3 | 795.7 | 1.326 | 754.0 |
| inference | 0 | 16 | 200 | 3 | 734.9 | 1.225 | 816.4 |
| inference | 0 | 32 | 200 | 3 | 735.1 | 1.225 | 816.2 |

Données brutes : `results.csv` (27 runs).
