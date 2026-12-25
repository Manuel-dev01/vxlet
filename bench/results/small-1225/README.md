# One small server, 25 December 2026

With virtax 0.1.18. The published figures are from [a later run with 0.1.21](../small-1225-v0121); [docs/figures.md](../../../docs/figures.md#measured-vxlet-on-one-small-server) says what they mean.

| Directory | What it has |
|---|---|
| [scale](scale) | Scale-out from 1 to 2 replicas, by fork and cold, and from 1 to 10 by fork |
| [virtax](virtax) | virtax alone |
| [before](before) | Volume snapshots, and an earlier try of the same scale-outs |
| [idle.txt](idle.txt) | Waking from sleep, as `test/e2e/idle.sh` wrote it |

**The earlier try is not in the published figures.** The first requests were not timed in it, and only 2 of its 5 runs from 1 to 10 finished, in 5.84 and 5.17 s: at the third the server had less memory free than the limit of one more machine. A second try stopped at the same point in all 5 runs. For `scale`, old test files were removed from the server's memory and virtax's storage service was started anew, and then all 15 runs finished.
