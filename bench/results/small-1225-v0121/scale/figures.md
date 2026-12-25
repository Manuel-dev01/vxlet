| Scale | Mode | Runs | All ready, median | All ready, slowest | Per replica ready, median | Forked | Speed-up |
|---|---|---|---|---|---|---|---|
| 1 → 2 | cold | 5 | 34.01 s | 35.59 s | 34.01 s | 0 of 5 | – |
| 1 → 2 | fork | 5 | 1.23 s | 1.64 s | 1.23 s | 5 of 5 | 27.5× |
| 1 → 10 | fork | 5 | 6.28 s | 6.80 s | 5.41 s | 45 of 45 | – |

Memory per extra replica, from the server's MemAvailable; in brackets virtax's own count, in which forks added nothing in our runs.

| Scale | Mode | Idle, MiB | After work, MiB | Replicas per GiB (idle) | Density against cold |
|---|---|---|---|---|---|
| 1 → 2 | cold | 1391 (1389) | 1383 (1389) | 0.7 | – |
| 1 → 2 | fork | 24 (0) | 41 (0) | 42.1 | 57.2× |
| 1 → 10 | fork | 37 (0) | 56 (0) | 27.4 | – |

Requests to the new replicas, from inside each and to at most eight at once, when all have been ready for some time.

| Scale | Mode | Replicas | First request, median | First request, slowest | Later requests, median |
|---|---|---|---|---|---|
| 1 → 2 | cold | 5 | 0.110 s | 0.137 s | 0.099 s |
| 1 → 2 | fork | 5 | 2.087 s | 2.160 s | 0.098 s |
| 1 → 10 | fork | 45 | 9.363 s | 10.286 s | 0.499 s |

Where the time of a new replica goes, by vxlet's own clock. The stages follow on one another.

| Scale | Mode | Stage | Median | Slowest |
|---|---|---|---|---|
| 1 → 2 | cold | Until vxlet has the pod | 0.077 s | 0.172 s |
| 1 → 2 | cold | Until its disk is asked for | 0.004 s | 0.439 s |
| 1 → 2 | cold | Disk copied | 0.009 s | 0.016 s |
| 1 → 2 | cold | Machine created and running | 3.436 s | 3.669 s |
| 1 → 2 | cold | Services applied and probes passed | 30.228 s | 32.221 s |
| 1 → 2 | cold | Status posted and seen | 0.022 s | 0.023 s |
| 1 → 2 | fork | Until vxlet has the pod | 0.084 s | 0.158 s |
| 1 → 2 | fork | Until its disk is asked for | 0.006 s | 0.433 s |
| 1 → 2 | fork | Disk copied | 0.006 s | 0.009 s |
| 1 → 2 | fork | Machine created and running | 0.730 s | 0.759 s |
| 1 → 2 | fork | Variables, files and identity | 0.119 s | 0.133 s |
| 1 → 2 | fork | Services applied and probes passed | 0.246 s | 0.263 s |
| 1 → 2 | fork | Status posted and seen | 0.021 s | 0.027 s |
| 1 → 10 | fork | Until vxlet has the pod | 0.286 s | 1.602 s |
| 1 → 10 | fork | Until its disk is asked for | 0.004 s | 0.020 s |
| 1 → 10 | fork | Disk copied | 0.011 s | 0.036 s |
| 1 → 10 | fork | Machine created and running | 3.065 s | 4.109 s |
| 1 → 10 | fork | Variables, files and identity | 0.627 s | 1.176 s |
| 1 → 10 | fork | Services applied and probes passed | 1.224 s | 2.240 s |
| 1 → 10 | fork | Status posted and seen | 0.098 s | 0.457 s |

stage.plan, cold, 1 → 2: 0.439 s was left out as more than three times the median.

stage.plan, fork, 1 → 2: 0.433 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 0.924 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 0.995 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 1.059 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 1.114 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 1.602 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.020 s was left out as more than three times the median.

stage.copy, fork, 1 → 10: 0.036 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.402 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.421 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.443 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.452 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.457 s was left out as more than three times the median.
