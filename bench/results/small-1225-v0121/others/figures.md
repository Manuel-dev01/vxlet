Volume snapshots.

| Action | Runs | Median | Slowest |
| --- | --- | --- | --- |
| VolumeSnapshot until it can be used | 5 | 0.86 s | 2.88 s |
| Claim of the snapshot until a pod with it is ready | 5 | 27.93 s | 38.12 s |

virtax itself on this server, beside what its docs say of theirs (build e446862e).

| Action | Runs | Here, median | Here, slowest | docs.virtax.dev |
| --- | --- | --- | --- | --- |
| Cold boot, `oci`, until it answers a command | 5 | 3.495 s | 3.664 s | 0.685 s |
| Capture, until the point is ready | 5 | 0.466 s | 0.485 s | 0.118 s |
| Start from a point, until it answers a command | 5 | 0.403 s | 0.440 s | 0.087 s |
| Disk copy, until it is ready | 5 | 0.008 s | 0.012 s | 0.052 s |

snapshot.ready, snapshot: 2.88 s was left out of the median as more than three times it.

