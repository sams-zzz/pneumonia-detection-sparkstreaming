# Résultats du benchmark — session 20261215-093600

Mesures réelles produites par `modules/benchmark/run_benchmark.py` (aucune valeur estimée).

> Session complète assemblée : P1 et P2 viennent de la session 20261215-011122 ; P3, P4 et le modèle seul de la
> session 20261215-091918 (relancés car le PC s'est mis en veille puis a été redémarré par Windows Update pendant
> P3/P4). Même machine, même modèle, même plan.

## Environnement

- machine : Windows-10-10.0.26300-SP0
- processeur : Intel64 Family 6 Model 189 Stepping 1, GenuineIntel
- cœurs logiques : 8
- java : openjdk version "17.0.19" 2026-04-21
- python : 3.11.9

## Conclusions

- **P1** — débit le plus élevé suivi en temps réel (toutes les répétitions) : **25.0 img/s** (F, 25 img/s) ; latence p95 la plus basse : **2797.97 ms** (A).
- **P1** — capacité maximale mesurée en rafale : **77.21 img/s** (R, rafale : 600 images d'un coup (capacité)).
- **P2** — débit le plus élevé suivi en temps réel (toutes les répétitions) : **15.01 img/s** (T2000, trigger 2000 ms à 15 img/s) ; latence p95 la plus basse : **3465.27 ms** (T2000).
- **P3** — capacité maximale mesurée en rafale : **70.14 img/s** (M600, rafale - maxFilesPerTrigger 600).
- **P4** — capacité maximale mesurée en rafale : **81.63 img/s** (TH2, rafale - 2 threads ONNX par tâche).

## Synthèse par expérience (moyenne ± écart-type sur les répétitions)

| phase | experiment | description | runs | target_rate | achieved_rate_mean | e2e_fps_mean | e2e_fps_std | latency_p50_ms_mean | latency_p95_ms_mean | latency_p95_ms_std | avg_files_per_batch_mean | avg_batch_ms_mean | max_backlog_mean | utilization_mean | keeps_up | incidents |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| P1 | A | 1 img/s | 3 | 1.0 | 1.0 | 0.98 | 0.01 | 2098.17 | 2797.97 | 205.02 | 1.97 | 978.33 | 3.33 | 0.5 | 3/3 | 0 |
| P1 | B | 5 img/s | 3 | 5.0 | 5.0 | 4.88 | 0.04 | 2278.0 | 2999.03 | 324.64 | 9.84 | 1033.43 | 18.33 | 0.53 | 3/3 | 0 |
| P1 | C | 10 img/s | 3 | 10.0 | 10.01 | 9.63 | 0.15 | 2236.0 | 3210.93 | 248.22 | 19.37 | 1189.9 | 40.33 | 0.61 | 3/3 | 0 |
| P1 | D | 15 img/s | 3 | 15.0 | 15.0 | 14.37 | 0.12 | 2504.0 | 3261.73 | 109.22 | 28.57 | 1376.27 | 60.0 | 0.7 | 3/3 | 0 |
| P1 | E | 20 img/s | 3 | 20.0 | 20.01 | 19.07 | 0.06 | 2660.67 | 3630.73 | 165.18 | 38.1 | 1572.9 | 86.67 | 0.81 | 3/3 | 0 |
| P1 | F | 25 img/s | 3 | 25.0 | 25.0 | 24.07 | 0.14 | 2664.5 | 3547.17 | 246.18 | 47.62 | 1796.0 | 100.0 | 0.91 | 3/3 | 0 |
| P1 | G | 30 img/s | 3 | 30.0 | 30.02 | 28.64 | 0.29 | 2957.33 | 4018.63 | 202.35 | 61.05 | 1997.1 | 136.67 | 0.97 | 1/3 | 0 |
| P1 | H | 40 img/s | 3 | 40.0 | 39.2 | 35.88 | 2.36 | 4018.83 | 6594.47 | 2015.05 | 100.0 | 2718.4 | 240.0 | 1.0 | 0/3 | 0 |
| P1 | R | rafale : 600 images d'un coup (capacité) | 3 |  | 846.97 | 77.21 | 3.8 | 7407.83 | 7725.73 | 380.8 | 600.0 | 6722.67 | 600.0 | 1.0 |  | 0 |
| P2 | T500 | trigger 500 ms à 15 img/s | 3 | 15.0 | 15.0 | 14.75 | 0.07 | 1832.0 | 2750.07 | 188.02 | 18.56 | 1245.23 | 55.0 | 1.0 | 0/3 | 0 |
| P2 | T1000 | trigger 1000 ms à 15 img/s | 3 | 15.0 | 15.0 | 14.6 | 0.07 | 1864.83 | 2771.3 | 78.36 | 18.76 | 1267.87 | 55.0 | 1.0 | 0/3 | 0 |
| P2 | T2000 | trigger 2000 ms à 15 img/s | 3 | 15.0 | 15.01 | 14.55 | 0.16 | 2663.83 | 3465.27 | 113.15 | 29.52 | 1252.97 | 60.0 | 0.64 | 3/3 | 0 |
| P2 | T5000 | trigger 5000 ms à 15 img/s | 3 | 15.0 | 15.01 | 14.19 | 0.05 | 4496.5 | 6537.63 | 406.61 | 69.45 | 2037.7 | 110.0 | 0.44 | 3/3 | 0 |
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

Données brutes : `results.csv` (66 runs).
