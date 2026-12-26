virtax itself on this server, beside what its docs say of theirs (build e446862e).

| Action | Runs | Here, median | Here, slowest | docs.virtax.dev |
| --- | --- | --- | --- | --- |
| Cold boot, `oci`, until it answers a command | 5 | 2.273 s | 2.286 s | 0.685 s |
| Capture, until the point is ready | 5 | 0.126 s | 0.159 s | 0.118 s |
| Start from a point, until it answers a command | 5 | 0.135 s | 0.153 s | 0.087 s |
| Disk copy, until it is ready | 5 | 0.001 s | 0.002 s | 0.052 s |

| Scale | Mode | Runs | All ready, median | All ready, slowest | Per replica ready, median | Forked | Speed-up |
|---|---|---|---|---|---|---|---|
| 1 → 2 | cold | 5 | 20.53 s | 21.52 s | 20.53 s | 0 of 5 | – |
| 1 → 2 | fork | 5 | 0.50 s | 0.52 s | 0.50 s | 5 of 5 | 41.2× |
| 1 → 10 | cold | 5 | 68.74 s | 69.06 s | 67.58 s | 0 of 45 | – |
| 1 → 10 | fork | 5 | 1.78 s | 2.29 s | 1.66 s | 45 of 45 | 38.6× |
| 1 → 16 | cold | 5 | 115.83 s | 118.91 s | 114.31 s | 0 of 75 | – |
| 1 → 16 | fork | 5 | 2.87 s | 3.50 s | 2.65 s | 75 of 75 | 40.3× |
| 1 → 50 | fork | 5 | 11.87 s | 12.95 s | 10.03 s | 245 of 245 | – |

Memory per extra replica, from the server's MemAvailable; in brackets virtax's own count, in which forks added nothing in our runs.

| Scale | Mode | Idle, MiB | After work, MiB | Replicas per GiB (idle) | Density against cold |
|---|---|---|---|---|---|
| 1 → 2 | cold | 1422 (1428) | 1427 (1428) | 0.7 | – |
| 1 → 2 | fork | 28 (0) | 47 (0) | 36.5 | 50.7× |
| 1 → 10 | cold | 1433 (1403) | 1434 (1403) | 0.7 | – |
| 1 → 10 | fork | 31 (0) | 54 (0) | 32.8 | 45.8× |
| 1 → 16 | cold | 1422 (1403) | 1424 (1403) | 0.7 | – |
| 1 → 16 | fork | 32 (0) | 54 (0) | 31.6 | 43.9× |
| 1 → 50 | fork | 36 (29) | 55 (35) | 28.6 | – |

Requests to the new replicas, from inside each and to at most eight at once, when all have been ready for some time.

| Scale | Mode | Replicas | First request, median | First request, slowest | Later requests, median |
|---|---|---|---|---|---|
| 1 → 2 | cold | 5 | 0.092 s | 0.154 s | 0.057 s |
| 1 → 2 | fork | 5 | 2.696 s | 2.762 s | 0.066 s |
| 1 → 10 | cold | 45 | 0.222 s | 0.283 s | 0.091 s |
| 1 → 10 | fork | 45 | 15.085 s | 15.270 s | 0.083 s |
| 1 → 16 | cold | 75 | 0.208 s | 0.347 s | 0.086 s |
| 1 → 16 | fork | 75 | 13.996 s | 14.873 s | 0.081 s |
| 1 → 50 | fork | 245 | 14.249 s | 15.249 s | 0.089 s |

Where the time of a new replica goes, by vxlet's own clock. The stages follow on one another.

| Scale | Mode | Stage | Median | Slowest |
|---|---|---|---|---|
| 1 → 2 | cold | Until vxlet has the pod | 0.030 s | 0.133 s |
| 1 → 2 | cold | Until its disk is asked for | 0.002 s | 0.485 s |
| 1 → 2 | cold | Disk copied | 0.002 s | 0.003 s |
| 1 → 2 | cold | Machine created and running | 2.229 s | 2.283 s |
| 1 → 2 | cold | Services applied and probes passed | 18.188 s | 19.188 s |
| 1 → 2 | cold | Status posted and seen | 0.012 s | 0.021 s |
| 1 → 2 | fork | Until vxlet has the pod | 0.036 s | 0.046 s |
| 1 → 2 | fork | Until its disk is asked for | 0.002 s | 0.003 s |
| 1 → 2 | fork | Disk copied | 0.002 s | 0.002 s |
| 1 → 2 | fork | Machine created and running | 0.283 s | 0.337 s |
| 1 → 2 | fork | Variables, files and identity | 0.041 s | 0.050 s |
| 1 → 2 | fork | Services applied and probes passed | 0.098 s | 0.105 s |
| 1 → 2 | fork | Status posted and seen | 0.014 s | 0.019 s |
| 1 → 10 | cold | Until vxlet has the pod | 0.173 s | 0.253 s |
| 1 → 10 | cold | Until its disk is asked for | 0.002 s | 0.466 s |
| 1 → 10 | cold | Disk copied | 0.002 s | 0.004 s |
| 1 → 10 | cold | Machine created and running | 7.921 s | 8.309 s |
| 1 → 10 | cold | Services applied and probes passed | 59.455 s | 60.503 s |
| 1 → 10 | cold | Status posted and seen | 0.014 s | 0.027 s |
| 1 → 10 | fork | Until vxlet has the pod | 0.140 s | 0.300 s |
| 1 → 10 | fork | Until its disk is asked for | 0.002 s | 0.497 s |
| 1 → 10 | fork | Disk copied | 0.002 s | 0.009 s |
| 1 → 10 | fork | Machine created and running | 0.890 s | 1.158 s |
| 1 → 10 | fork | Variables, files and identity | 0.106 s | 0.360 s |
| 1 → 10 | fork | Services applied and probes passed | 0.432 s | 0.593 s |
| 1 → 10 | fork | Status posted and seen | 0.019 s | 0.037 s |
| 1 → 16 | cold | Until vxlet has the pod | 0.174 s | 0.490 s |
| 1 → 16 | cold | Until its disk is asked for | 0.002 s | 0.781 s |
| 1 → 16 | cold | Disk copied | 0.002 s | 0.005 s |
| 1 → 16 | cold | Machine created and running | 13.295 s | 14.254 s |
| 1 → 16 | cold | Services applied and probes passed | 100.800 s | 105.058 s |
| 1 → 16 | cold | Status posted and seen | 0.018 s | 0.053 s |
| 1 → 16 | fork | Until vxlet has the pod | 0.152 s | 0.485 s |
| 1 → 16 | fork | Until its disk is asked for | 0.002 s | 0.732 s |
| 1 → 16 | fork | Disk copied | 0.002 s | 0.006 s |
| 1 → 16 | fork | Machine created and running | 1.351 s | 1.950 s |
| 1 → 16 | fork | Variables, files and identity | 0.198 s | 0.535 s |
| 1 → 16 | fork | Services applied and probes passed | 0.783 s | 1.256 s |
| 1 → 16 | fork | Status posted and seen | 0.020 s | 0.079 s |
| 1 → 50 | fork | Until vxlet has the pod | 0.430 s | 2.913 s |
| 1 → 50 | fork | Until its disk is asked for | 0.002 s | 0.782 s |
| 1 → 50 | fork | Disk copied | 0.003 s | 0.010 s |
| 1 → 50 | fork | Machine created and running | 4.476 s | 9.030 s |
| 1 → 50 | fork | Variables, files and identity | 0.720 s | 2.115 s |
| 1 → 50 | fork | Services applied and probes passed | 3.264 s | 8.045 s |
| 1 → 50 | fork | Status posted and seen | 0.106 s | 0.963 s |

stage.arrive, cold, 1 → 2: 0.133 s was left out as more than three times the median.

stage.plan, cold, 1 → 2: 0.485 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.419 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.423 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.429 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.434 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.441 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.445 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.450 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.458 s was left out as more than three times the median.

stage.plan, cold, 1 → 10: 0.466 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.009 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.432 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.433 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.437 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.442 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.457 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.460 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.460 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.462 s was left out as more than three times the median.

stage.plan, fork, 1 → 10: 0.497 s was left out as more than three times the median.

stage.copy, fork, 1 → 10: 0.009 s was left out as more than three times the median.

stage.identify, fork, 1 → 10: 0.360 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.464 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.467 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.472 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.478 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.489 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.500 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.540 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.692 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.696 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.711 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.728 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.739 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.739 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.751 s was left out as more than three times the median.

stage.plan, cold, 1 → 16: 0.781 s was left out as more than three times the median.

stage.arrive, fork, 1 → 16: 0.467 s was left out as more than three times the median.

stage.arrive, fork, 1 → 16: 0.485 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.452 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.454 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.461 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.468 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.473 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.480 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.484 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.488 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.504 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.529 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.704 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.717 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.724 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.732 s was left out as more than three times the median.

stage.plan, fork, 1 → 16: 0.732 s was left out as more than three times the median.

stage.status, fork, 1 → 16: 0.064 s was left out as more than three times the median.

stage.status, fork, 1 → 16: 0.079 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.453 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.468 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.485 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.485 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.504 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.590 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.806 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.850 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.881 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.897 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 1.897 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 2.074 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 2.194 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 2.222 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 2.253 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 2.589 s was left out as more than three times the median.

stage.arrive, fork, 1 → 50: 2.913 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.402 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.420 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.422 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.422 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.422 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.423 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.423 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.423 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.425 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.425 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.425 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.426 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.426 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.426 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.428 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.430 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.432 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.432 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.433 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.433 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.434 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.437 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.438 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.439 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.441 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.443 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.443 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.446 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.447 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.451 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.455 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.457 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.457 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.458 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.460 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.461 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.462 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.463 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.466 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.470 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.470 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.471 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.474 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.479 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.487 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.497 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.501 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.503 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.691 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.694 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.700 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.701 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.702 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.704 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.705 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.706 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.707 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.710 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.710 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.712 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.712 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.712 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.713 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.715 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.715 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.715 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.716 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.716 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.717 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.717 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.718 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.719 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.726 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.726 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.727 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.737 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.764 s was left out as more than three times the median.

stage.plan, fork, 1 → 50: 0.782 s was left out as more than three times the median.

stage.copy, fork, 1 → 50: 0.008 s was left out as more than three times the median.

stage.copy, fork, 1 → 50: 0.009 s was left out as more than three times the median.

stage.copy, fork, 1 → 50: 0.009 s was left out as more than three times the median.

stage.copy, fork, 1 → 50: 0.010 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.353 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.361 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.363 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.365 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.369 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.375 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.379 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.379 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.404 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.446 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.456 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.478 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.483 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.501 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.516 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.579 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.600 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.715 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.728 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.795 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.922 s was left out as more than three times the median.

stage.status, fork, 1 → 50: 0.963 s was left out as more than three times the median.
