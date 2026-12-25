virtax itself on this server, beside what its docs say of theirs (build e446862e).

| Action | Runs | Here, median | Here, slowest | docs.virtax.dev |
| --- | --- | --- | --- | --- |
| Cold boot, `oci`, until it answers a command | 5 | 3.163 s | 3.183 s | 0.685 s |
| Capture, until the point is ready | 5 | 0.389 s | 0.440 s | 0.118 s |
| Start from a point, until it answers a command | 5 | 0.340 s | 0.368 s | 0.087 s |
| Disk copy, until it is ready | 5 | 0.007 s | 0.009 s | 0.052 s |

