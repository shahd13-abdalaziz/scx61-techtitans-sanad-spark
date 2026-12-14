## Partitions results (generated from results/partitions.csv)

Hardware: Intel Core i7-7820HQ, 8 logical CPUs, 31.85 GB RAM. Docker allocated 8 CPUs / 15.55 GiB, with one master and two workers at 1 core each.

| Partitions | Train time, median (s) | stdev | Classification (articles/s), median | stdev | Accuracy |
|-----------:|-----------------------:|------:|------------------------------------:|------:|---------:|
| 2 | 40.04 | 0.24 | 3334.9 | 72.4 | 0.9573 |
| 4 | 39.59 | 1.89 | 3285.1 | 964.2 | 0.9573 |
| 8 | 39.09 | 0.96 | 3407.9 | 86.2 | 0.9573 |
| 16 | 41.51 | 0.22 | 3356.2 | 56.3 | 0.9573 |

Facts for the analysis paragraph (explain WHY in your own words; check them in the Spark UI):
- Fastest training: N=8 (39.09 s); slowest: N=16 (41.51 s), a 1.06x difference.
- Best classification throughput: N=8 (3407.9/s); worst: N=4 (3285.1/s).
- Largest N tested (16) vs best: train time 1.06x the best.
- Run-to-run noise: largest train-time stdev = 1.89 s. A difference smaller than that is not a real difference.
