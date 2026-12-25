Moves of a running pod from worker to worker, while requests go to it through its Service.

| Moves | Pause p50 | Pause p90 | Pause p99 | Pause, slowest | Whole move, median | Failed requests | Slowest request | Same pod, address and restarts |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 100 | 57 ms | 74 ms | 162 ms | 1258 ms | 1.01 s | 56 of 192303 | 1492 ms | 100 of 100 |

move.pause, move: 194 ms was left out of the median as more than three times it.

move.pause, move: 252 ms was left out of the median as more than three times it.

move.pause, move: 308 ms was left out of the median as more than three times it.

move.pause, move: 1258 ms was left out of the median as more than three times it.

move.duration, move: 3.50 s was left out of the median as more than three times it.

move.duration, move: 3.80 s was left out of the median as more than three times it.

