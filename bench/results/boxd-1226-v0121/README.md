# A server with 16 processors, 26 December 2026

These are the published figures. [docs/figures.md](../../../docs/figures.md#measured-vxlet-on-a-server-with-16-processors) has the tables and says what they mean.

| Directory | What it has |
|---|---|
| [scale](scale) | virtax alone; scale-out from 1 to 2, 10, 16 and 50 replicas by fork, and to 2, 10 and 16 cold |
| [others](others) | Volume snapshots, and the autoscaler |
| [idle.txt](idle.txt) | Waking from sleep, as `test/e2e/idle.sh` wrote it |

The two directories are from two machines of the same kind. They ran at the same time for some of the runs.
