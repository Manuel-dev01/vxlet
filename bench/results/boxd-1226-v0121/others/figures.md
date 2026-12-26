Load until enough replicas are ready, with a HorizontalPodAutoscaler.

| Mode | Runs | Detect, median | Actuate, median | Total, median | Total, slowest |
| --- | --- | --- | --- | --- | --- |
| cold | 3 | 5.1 s | 64.3 s | 69.2 s | 84.9 s |
| fork | 3 | 10.0 s | 0.7 s | 10.7 s | 10.7 s |

Volume snapshots.

| Action | Runs | Median | Slowest |
| --- | --- | --- | --- |
| VolumeSnapshot until it can be used | 5 | 1.20 s | 2.36 s |
| Claim of the snapshot until a pod with it is ready | 5 | 20.58 s | 21.61 s |

