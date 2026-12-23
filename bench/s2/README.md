# S2: is a fork faster and smaller than a cold start?

Measures GATE 1 by the method of `docs/05` (S2) and docs.virtax.dev/internals/performance. Run it **on the server**, in `tmux`: it reads the host's own memory. It needs Node 22.6 or later, exactly one worker, and nothing else running.

## In order

```bash
cd ~/vxlet/bench/s2 && npm install && npm test          # commit the package-lock.json it makes
npm run check                                           # types against the real SDK; advice, tsx runs without it
export VIRTAX_API=SERVER_IP                             # bare: the SDK refuses http://...:7400 (s2.ts strips it)
export VIRTAX_API_KEY=...  RUN=s2-$(date +%m%d-%H%M)
cat /sys/kernel/mm/ksm/run                              # has to be 0
vx network list                                         # vxlet-dev has to be there

# 1. The image. Make the package public on GHCR after the first push.
IMAGE=ghcr.io/manuel-dev01/vxlet-model-server:s2
podman build -t $IMAGE ../../demo/model-server && podman push $IMAGE

# 2. Its disk, pinned, and one start that is not measured.
npx tsx s2.ts prepare --image $IMAGE

# 3. A short try of everything, under another run id, so that its figures stay out.
#    prepare --run try-1 --image $IMAGE, then both modes with --run try-1 --n 2 --settle 5, then clean --run try-1

# 4. The gate.
npx tsx s2.ts --mode cold --n 10 --runs 3
npx tsx s2.ts --mode fork --n 10 --runs 3
npx tsx s2.ts summarize                                 # the verdict; everything below refines it

# 5. The rest of the table.
npx tsx s2.ts --mode cold --n 1 --runs 5
npx tsx s2.ts --mode fork --n 1 --runs 5
npx tsx s2.ts old-address
npx tsx s2.ts --mode fork --n 50
npx tsx s2.ts --mode fork --n 50 --poll 100
npx tsx s2.ts --mode cold --n 50                        # may not fit: how many did is a result
npx tsx s2.ts summarize | tee ../results/s2-$RUN.md
npx tsx s2.ts clean                                     # the image's disk as well
```

**Without a registry.** A worker fetches only published images. `build-disk.sh` follows the Containerfile inside a virtax machine instead, and prints the id of its disk. Steps 1 and 2 are then these, and every later command takes the same two options. The results say that the disk was made this way.

```bash
export RUN=s2-$(date +%m%d-%H%M)
DISK=$(./build-disk.sh)                                 # some minutes
npx tsx s2.ts prepare --image-disk $DISK --command "python /app/server.py"
```

`clean` leaves that disk alone, as it is not the run's: `vx disk remove $DISK` when it is done with.

After a fix, measure again under a **new** run id: one file is one set of figures. Commit `bench/results/`.

## What to know

- **One run** is 10 s of quiet, the starts, 30 s to settle, 20 requests to each replica, the marker checks and the clean-up.
- **Ready** is from just before a replica's `Disk.Copy` until `curl /ready` works in it, asked every 20 ms. **All-ready** is from the first copy to the last replica.
- **Memory** is the fall in the host's `MemAvailable` for each replica. The source and its point are a fixed cost, reported on a line of their own.
- **A replica that fails** is in the table and the notes. The gate is then NOT DECIDED, not decided on the ones that worked.
- **If the host runs low** (`--keep-free`, 4096 MiB), the run stops and says how many were ready. Leave it well above 1 GiB. At 600 MiB, ten cold machines on an 8 GiB server had Linux kill virtax's own services and this program, and nothing was cleaned up. To recover: ask for every machine to stop (`vx machine stop ID --force`), `sudo systemctl stop virtax-worker`, end the `virtax-vmm` processes that are left, start the worker, then `s2.ts clean`.
- **Ctrl-C** cleans up; twice leaves at once. Only things with this run's label are ever removed.
- **Old address:** the source is paused before its fork starts, as its own packets look the same. The peer counts packets with a raw socket (`netprobe.py`), so nothing has to be installed.
- Raw lines are in `bench/results/s2-$RUN.jsonl` (`records.ts` says what each holds). `fake.ts` is for the tests: nothing from it is a measurement.
