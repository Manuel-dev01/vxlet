# Scale-out by fork over 16 ready-points, 26 December 2026

Two servers with 16 processors, `a` and `b`, measured 8 ready-points each with [points.sh](../../points.sh): one run from 1 to 2, to 10 and to 50 replicas from each point. These are the published figures of forks. [docs/figures.md](../../../docs/figures.md#ready-points-differ) says what they mean.

`go run ./bench figures <directory>` prints the tables of one server. For both together, join the files of the same name first.
