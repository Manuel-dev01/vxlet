Volume snapshots.

| Action | Runs | Median | Slowest |
| --- | --- | --- | --- |
| VolumeSnapshot until it can be used | 5 | 1.15 s | 1.26 s |
| Claim of the snapshot until a pod with it is ready | 5 | 24.79 s | 37.52 s |

virtax itself on this server, beside what its docs say of theirs (build e446862e).

| Action | Runs | Here, median | Here, slowest | docs.virtax.dev |
| --- | --- | --- | --- | --- |
| Disk copy, until it is ready | 1 | 0.006 s | 0.006 s | 0.052 s |

| Scale | Mode | Runs | All ready, median | All ready, slowest | Per replica ready, median | Forked | Speed-up |
|---|---|---|---|---|---|---|---|
| 1 → 2 | cold | 5 | 32.72 s | 34.42 s | 32.72 s | 0 of 5 | – |
| 1 → 2 | fork | 5 | 1.17 s | 1.57 s | 1.17 s | 5 of 5 | 27.9× |
| 1 → 10 | fork | 2 | 5.51 s | 5.84 s | 4.84 s | 18 of 18 | – |

Memory per extra replica, from the server's MemAvailable; in brackets virtax's own count, in which forks added nothing in our runs.

| Scale | Mode | Idle, MiB | After work, MiB | Replicas per GiB (idle) | Density against cold |
|---|---|---|---|---|---|
| 1 → 2 | cold | 1406 (1400) | 1409 (1400) | 0.7 | – |
| 1 → 2 | fork | 26 (0) | 46 (0) | 39.4 | 54.1× |
| 1 → 10 | fork | 32 (0) | 50 (0) | 31.5 | – |

Where the time of a new replica goes, by vxlet's own clock. The stages follow on one another.

| Scale | Mode | Stage | Median | Slowest |
|---|---|---|---|---|
| 1 → 2 | cold | Until vxlet has the pod | 0.072 s | 0.088 s |
| 1 → 2 | cold | Until its disk is asked for | 0.003 s | 0.402 s |
| 1 → 2 | cold | Disk copied | 0.007 s | 0.014 s |
| 1 → 2 | cold | Machine created and running | 3.395 s | 3.992 s |
| 1 → 2 | cold | Services applied and probes passed | 29.218 s | 30.287 s |
| 1 → 2 | cold | Status posted and seen | 0.066 s | 0.084 s |
| 1 → 2 | fork | Until vxlet has the pod | 0.080 s | 0.171 s |
| 1 → 2 | fork | Until its disk is asked for | 0.006 s | 0.430 s |
| 1 → 2 | fork | Disk copied | 0.007 s | 0.012 s |
| 1 → 2 | fork | Machine created and running | 0.709 s | 0.741 s |
| 1 → 2 | fork | Variables, files and identity | 0.124 s | 0.143 s |
| 1 → 2 | fork | Services applied and probes passed | 0.195 s | 0.207 s |
| 1 → 2 | fork | Status posted and seen | 0.020 s | 0.021 s |
| 1 → 10 | fork | Until vxlet has the pod | 0.340 s | 1.128 s |
| 1 → 10 | fork | Until its disk is asked for | 0.003 s | 0.005 s |
| 1 → 10 | fork | Disk copied | 0.008 s | 0.016 s |
| 1 → 10 | fork | Machine created and running | 2.715 s | 3.862 s |
| 1 → 10 | fork | Variables, files and identity | 0.576 s | 0.810 s |
| 1 → 10 | fork | Services applied and probes passed | 0.976 s | 1.658 s |
| 1 → 10 | fork | Status posted and seen | 0.083 s | 0.292 s |

stage.plan, cold, 1 → 2: 0.402 s was left out as more than three times the median.

stage.plan, fork, 1 → 2: 0.430 s was left out as more than three times the median.

stage.arrive, fork, 1 → 10: 1.128 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.270 s was left out as more than three times the median.

stage.status, fork, 1 → 10: 0.292 s was left out as more than three times the median.
