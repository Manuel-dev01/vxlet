Moves of a running pod from worker to worker, while requests go to it through its Service.

| Moves | Pause p50 | Pause p90 | Pause p99 | Pause, slowest | Whole move, median | Failed requests | Slowest request | Same pod, address and restarts |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 34 ms | 40 ms | 47 ms | 530 ms | 0.86 s | 0 of 144061 | 1998 ms | 100 of 100 |

move.pause, move: 530 ms was left out of the median as more than three times it.

