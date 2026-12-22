// The whole measurement against the stand-in of fake.ts. Every number is synthetic.

import assert from "node:assert/strict";
import { test } from "node:test";
import { fakeCluster, type Behaviour } from "./fake.ts";
import { cleanUp, measure, type Bench, type Options } from "./harness.ts";
import { oldAddress } from "./old-address.ts";
import type { AnyRecord, Mode, OldAddress, Unstamped } from "./records.ts";
import { group, judge, parse, render } from "./summary.ts";

const MiB = 1024 ** 2;

function bench(behaviour: Partial<Behaviour> = {}, given: Partial<Options> = {}) {
  const cluster = fakeCluster(behaviour);
  const records: AnyRecord[] = [];
  const stopping = new AbortController();
  const make = (mode: Mode, more: Partial<Options> = {}): Bench => {
    const options: Options = { run: "t1", cluster: "dev", mode, n: 10, runs: 2, pollMs: 2, quietS: 0.02, settleS: 0.01, workedS: 0.001, timeoutS: 1, workRequests: 20, keepFree: 0, ...given, ...more };
    const invocation = `${mode}-${records.length}`;
    const write = (record: Unstamped) => void records.push(JSON.parse(JSON.stringify({ ...record, run: "t1", invocation, at: "2000-01-01T00:00:00.000Z" })) as AnyRecord);
    write({
      type: "meta", command: "measure", mode, n: options.n, runs: options.runs, poll_ms: options.pollMs, quiet_s: options.quietS, settle_s: options.settleS, work_requests: 20,
      timeout_s: options.timeoutS, keep_free: 0, image: { disk: cluster.imageId, digest: "sha256:synthetic" }, shape: { cpus: 2, memory: 2048 * MiB },
      hardware: { cpu: "synthetic", threads: 1, memory: 65536 * MiB, disks: [] }, kernel: "synthetic", node: "synthetic", virtax: { build: "fake", rules: 9, differing: [] },
      worker: { name: "worker-0", overcommit: 8 }, ksm: "0", thp: "madvise", load_average: [0, 0, 0], other_machines: 0, git: {},
    });
    return { client: cluster.client, host: cluster.host, network: { id: "net_1" } as never, image: cluster.image, options, write, say: () => undefined, signal: stopping.signal };
  };
  const of = <T extends AnyRecord["type"]>(type: T) => records.filter((one): one is Extract<AnyRecord, { type: T }> => one.type === type);
  return { cluster, records, stopping, make, of };
}

test("cold and fork: every replica timed, checked and removed, and the memory shared out", async () => {
  const { cluster, records, make, of } = bench();
  await measure(make("cold"));
  assert.equal(cluster.machines.size, 0, "the replicas are gone");
  await measure(make("fork"));
  const replicas = of("replica");
  assert.equal(replicas.length, 40);
  for (const one of replicas) {
    assert.equal(one.check?.ok, true, JSON.stringify(one.check));
    assert.ok(one.copied_ms! <= one.created_ms! && one.created_ms! <= one.answered_ms! && one.answered_ms! <= one.ready_ms!);
    assert.equal(one.work?.ok, 20);
  }
  for (const one of of("run")) {
    const slowest = Math.max(...replicas.filter((r) => r.mode === one.mode && r.sample === one.sample).map((r) => r.ready_ms!));
    assert.ok(one.all_ready_ms! >= slowest - 0.01, "all-ready is not before the slowest replica");
  }
  const groups = group(records);
  assert.deepEqual(groups.map((one) => [one.mode, one.whole, one.host_idle!.median / MiB, one.totals_idle!.median / MiB]), [["cold", 2, 1000, 1000], ["fork", 2, 50, 50]]);
  assert.equal(of("control")[0]!.ok, true);
  assert.equal(of("setup")[0]!.host_taken, 1000 * MiB);
  // The source, the control and the point are the caller's to clean up.
  assert.deepEqual((await cleanUp(cluster.client, "t1")).left, []);
  assert.deepEqual([cluster.machines.size, cluster.points.size, [...cluster.disks.keys()]], [0, 0, [cluster.imageId]]);
  assert.equal(judge(records, groups).reasons.filter((why) => /marker|control|failed/.test(why)).length, 0);
});

test("a fork with an identity it should not have fails the check, and the gate is not decided", async () => {
  const { records, make, of } = bench({ says: (name, marker) => (name === "t1" || !name.endsWith("-f1-3") ? marker : { ...marker, ip: "10.64.0.99", hostname: "s2-t1-source" }) }, { runs: 1 });
  await measure(make("cold"));
  await measure(make("fork"));
  assert.deepEqual(of("replica").filter((one) => one.mode === "fork" && !one.check?.ok).map((one) => [one.index, one.check!.failures.map((f) => f.part)]), [[3, ["hostname", "ip"]]]);
  assert.equal(judge(records, group(records)).answer, "NOT DECIDED");
});

test("forks that are cold starts in disguise fail on the marker", async () => {
  const { make, of } = bench({ says: (name, marker) => (/-f1-/.test(name) ? { ...marker, marker: name.padStart(32, "y") } : marker) }, { runs: 1 });
  await measure(make("fork"));
  assert.equal(of("replica").filter((one) => one.check?.failures.some((f) => f.part === "marker")).length, 10);
});

test("a control that passes the fork check is reported, and the gate is not decided", async () => {
  let source = "";
  const { records, make, of } = bench({
    says: (name, marker) => {
      if (name.endsWith("-source")) source = marker.marker;
      return name.endsWith("-control") ? { ...marker, marker: source, counter: 1000 } : marker;
    },
  }, { runs: 1 });
  await measure(make("cold"));
  await measure(make("fork"));
  assert.equal(of("control")[0]!.ok, false);
  const verdict = judge(records, group(records));
  assert.equal(verdict.answer, "NOT DECIDED");
  assert.match(verdict.reasons.join(), /negative control/);
});

test("a replica that never gets ready is a failure with its machine's words, not a gap", async () => {
  const { records, make, of } = bench({ stuck: (name) => name.endsWith("-c1-4") }, { runs: 1, timeoutS: 0.1 });
  await measure(make("cold"));
  const [failed] = of("replica").filter((one) => one.failed);
  assert.deepEqual([failed!.index, failed!.failed!.step, failed!.failed!.code], [4, "ready", "not-ready-in-time"]);
  assert.match(failed!.failed!.detail!, /phase running.*a made-up log line/);
  assert.equal(of("run")[0]!.all_ready_ms, undefined);
  const [one] = group(records);
  assert.deepEqual([one!.whole, one!.failed.length, one!.memory_unknown, one!.host_idle], [0, 1, 1, undefined]);
  assert.match(render(records), /1 of 10 REPLICAS FAILED \(1 × ready: not-ready-in-time\)/);
});

test("a lost call is not taken for an answer of the machine", async () => {
  const { make, of } = bench({ loses: (name) => name.endsWith("-c1-2") }, { runs: 1 });
  await measure(make("cold"));
  const [one, two] = of("replica");
  assert.ok(one!.answered_ms! < one!.ready_ms!);
  assert.equal(two!.answered_ms, two!.ready_ms);
  assert.ok(two!.poll_errors > 0);
});

test("NoRoom: the ones that fit are counted, and the memory is shared among them alone", async () => {
  const { records, make } = bench({ room: 6 }, { runs: 1 });
  await measure(make("cold"));
  const [one] = group(records);
  assert.equal(one!.host_idle!.median, 1000 * MiB);
  assert.match(render(records), /fit before NoRoom: 6 ready of 10 asked/);
});

test("a host that runs short of memory stops the run before it is full", async () => {
  const { cluster, make, of } = bench({ coldMs: 2_000 }, { runs: 3, timeoutS: 5, keepFree: 60_000 * MiB });
  await measure(make("cold"));
  assert.equal(of("run").length, 1, "the same size is not tried again");
  assert.match(of("run")[0]!.stopped!, /less than 60000 MiB/);
  assert.equal(cluster.machines.size, 0);
});

test("Ctrl-C while replicas start: they are written down, and all of it can be cleaned up", async () => {
  const { cluster, stopping, make, of } = bench({ coldMs: 5_000 }, { runs: 1 });
  setTimeout(() => stopping.abort(new Error("stopped by a test")), 500);
  await assert.rejects(measure(make("cold")), /stopped by a test/);
  assert.equal(of("replica").length, 10);
  assert.ok(of("replica").every((one) => one.failed?.code === "cut-short"));
  assert.deepEqual((await cleanUp(cluster.client, "t1")).left, []);
  assert.equal(cluster.machines.size, 0);
});

test("cleaning up leaves what is not the run's, even when the cluster ignores the filter", async () => {
  const { cluster } = bench({ ignoresLabels: true });
  const { client, disks, machines } = cluster;
  await client.disk.copy(cluster.imageId as never, { name: "other", labels: { "vxlet.dev/run": "other" } });
  await client.disk.copy(cluster.imageId as never, { name: "none" });
  const disk = await client.disk.copy(cluster.imageId as never, { name: "ours", labels: { "vxlet.dev/run": "t1" } });
  await client.machine.create({ name: "ours", labels: { "vxlet.dev/run": "t1" }, from: { disk: disk.id } as never });
  await client.machine.create({ name: "k3s-dev", labels: { "vxlet.dev/role": "k3s" }, from: { disk: cluster.imageId } as never });
  assert.deepEqual(await cleanUp(client, "t1"), { removed: 2, left: [] });
  assert.deepEqual([...disks.values()].map((one) => one.name), [undefined, "other", "none"]);
  assert.deepEqual([...machines.values()].map((one) => one.name), ["k3s-dev"]);
  await assert.rejects(cleanUp(client, ""), /without a run id/);
});

test("cleaning up goes round again for a disk that was not let go", async () => {
  const { cluster } = bench({ stubborn: 1 });
  await cluster.client.disk.copy(cluster.imageId as never, { name: "ours", labels: { "vxlet.dev/run": "t1" } });
  assert.deepEqual(await cleanUp(cluster.client, "t1"), { removed: 1, left: [] });
});

for (const leaks of [false, true]) {
  test(`old-address check: a fork that ${leaks ? "sends" : "does not send"} from its source's address`, { timeout: 30_000 }, async () => {
    const { cluster, make, of } = bench({ leaks });
    await oldAddress(make("fork"));
    const [seen] = of("old_address") as OldAddress[];
    assert.ok(seen!.seen_from_source > 0);
    assert.equal(seen!.seen_while_paused, 0);
    assert.equal(seen!.fork_sockets, 1);
    assert.equal(seen!.seen_from_fork > 0, leaks);
    assert.deepEqual((await cleanUp(cluster.client, "t1")).left, []);
  });
}

test("the raw lines survive the way to disk and back", async () => {
  const { records, make } = bench({}, { runs: 1 });
  await measure(make("cold"));
  assert.deepEqual(parse(records.map((one) => JSON.stringify(one)).join("\n") + "\n"), records);
  assert.throws(() => parse('{"type":"meta"}\n{"type":'), /line 2/);
});
