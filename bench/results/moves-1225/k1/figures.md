Moves of a running pod from worker to worker, while requests go to it through its Service.

| Moves | Pause p50 | Pause p90 | Pause p99 | Pause, slowest | Whole move, median | Failed requests | Slowest request | Same pod, address and restarts |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 64 ms | 96 ms | 135 ms | 334 ms | 1.11 s | 0 of 197874 | 1600 ms | 100 of 100 |

move.pause, move: 197 ms was left out of the median as more than three times it.

move.pause, move: 332 ms was left out of the median as more than three times it.

move.pause, move: 334 ms was left out of the median as more than three times it.

move.duration, move: 4.23 s was left out of the median as more than three times it.

