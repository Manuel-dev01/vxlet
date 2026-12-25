| Scale | Mode | Runs | All ready, median | All ready, slowest | Per replica ready, median | Forked | Speed-up |
|---|---|---|---|---|---|---|---|
| 1 → 2 | cold | 5 | 36.46 s | 37.85 s | 36.46 s | 0 of 5 | – |
| 1 → 2 | fork | 5 | 1.25 s | 1.69 s | 1.25 s | 5 of 5 | 29.3× |
| 1 → 10 | fork | 5 | 6.59 s | 7.57 s | 5.88 s | 45 of 45 | – |

Memory per extra replica, from the server's MemAvailable; in brackets virtax's own count, in which forks added nothing in our runs.

| Scale | Mode | Idle, MiB | After work, MiB | Replicas per GiB (idle) | Density against cold |
|---|---|---|---|---|---|
| 1 → 2 | cold | 1407 (1406) | 1408 (1406) | 0.7 | – |
| 1 → 2 | fork | 28 (0) | 41 (0) | 36.1 | 49.6× |
| 1 → 10 | fork | 37 (0) | 55 (0) | 28.0 | – |

Requests to the new replicas, from inside each and to at most eight at once, when all have been ready for some time.

| Scale | Mode | Replicas | First request, median | First request, slowest | Later requests, median |
|---|---|---|---|---|---|
| 1 → 2 | cold | 5 | 0.120 s | 0.139 s | 0.111 s |
| 1 → 2 | fork | 5 | 2.085 s | 3.080 s | 0.113 s |
| 1 → 10 | fork | 45 | 9.623 s | 12.605 s | 0.533 s |

Where the time of a new replica goes, by vxlet's own clock. The stages follow on one another.

| Scale | Mode | Stage | Median | Slowest |
|---|---|---|---|---|
| 1 → 2 | cold | Until vxlet has the pod | 0.071 s | 0.093 s |
| 1 → 2 | cold | Until its disk is asked for | 0.005 s | 0.418 s |
| 1 → 2 | cold | Disk copied | 0.009 s | 0.012 s |
| 1 → 2 | cold | Machine created and running | 3.418 s | 3.674 s |
| 1 → 2 | cold | Services applied and probes passed | 32.243 s | 34.227 s |
| 1 → 2 | cold | Status posted and seen | 0.025 s | 0.036 s |
| 1 → 2 | fork | Until vxlet has the pod | 0.077 s | 0.175 s |
| 1 → 2 | fork | Until its disk is asked for | 0.006 s | 0.452 s |
| 1 → 2 | fork | Disk copied | 0.008 s | 0.012 s |
| 1 → 2 | fork | Machine created and running | 0.775 s | 0.785 s |
| 1 → 2 | fork | Variables, files and identity | 0.140 s | 0.160 s |
| 1 → 2 | fork | Services applied and probes passed | 0.203 s | 0.223 s |
| 1 → 2 | fork | Status posted and seen | 0.024 s | 0.028 s |
| 1 → 10 | fork | Until vxlet has the pod | 0.260 s | 1.002 s |
| 1 → 10 | fork | Until its disk is asked for | 0.004 s | 0.490 s |
| 1 → 10 | fork | Disk copied | 0.011 s | 0.029 s |
| 1 → 10 | fork | Machine created and running | 3.430 s | 4.685 s |
| 1 → 10 | fork | Variables, files and identity | 0.799 s | 1.103 s |
| 1 → 10 | fork | Services applied and probes passed | 1.247 s | 1.768 s |
| 1 → 10 | fork | Status posted and seen | 0.101 s | 0.518 s |

stage.plan, cold, 1 → 2: 0.418 s was left out as more than three times the median.

stage.plan, fork, 1 → 2: 0.452 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 0.859 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 0.936 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 0.936 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 0.951 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 1.002 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.015 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.396 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.403 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.409 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.410 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.411 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.414 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.419 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.427 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.490 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.428 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.469 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.497 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.500 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.518 s was left out as more than three times the median.
