// The verdict and the table, on synthetic records. None of these numbers is a measurement.

import assert from "node:assert/strict";
import { test } from "node:test";
import { controlHolds } from "./checks.ts";
import { parseMeminfo } from "./host.ts";
import type { AnyRecord, Mode } from "./records.ts";
import { group, judge, ratios, render, speaksFor } from "./summary.ts";

const MiB = 1024 ** 2;

interface Given {
  n?: number;
  poll?: number;
  /** The all-ready time of each run, in ms. */
  times: number[];
  mib: number;
  drift?: number;
  failed?: number;
  settle?: number;
  digest?: string;
}

function runs(mode: Mode, given: Given): AnyRecord[] {
  const { n = 10, poll = 20, times, mib, drift = 0, failed = 0, settle = 30, digest = "sha256:synthetic" } = given;
  const line = { run: "synthetic", invocation: `${mode}-${n}-${poll}`, at: "2000-01-01T00:00:00.000Z" };
  const reading = (taken: number) => ({ at: line.at, host_available: 60_000 * MiB - taken, host_swap_used: 0, totals_used: 4_000 * MiB + taken, harness_rss: 0 });
  const meta = {
    ...line, type: "meta", command: "measure", mode, n, runs: times.length, poll_ms: poll, quiet_s: 10, settle_s: settle, work_requests: 20, timeout_s: 300, keep_free: 0,
    image: { reference: "synthetic", digest, disk: "dsk_1" }, shape: { cpus: 2, memory: 2048 * MiB }, hardware: { cpu: "synthetic", threads: 1, memory: 65_536 * MiB, disks: [] },
    kernel: "synthetic", node: "synthetic", virtax: { build: "synthetic", rules: 9, differing: [] }, worker: { name: "w", overcommit: 8 }, ksm: "0", thp: "", load_average: [], other_machines: 0,
    git: { commit: "synthetic", dirty: false },
  } as AnyRecord;
  const lines = times.flatMap((ms, i): AnyRecord[] => {
    const sample = i + 1;
    const ready = n - failed;
    const replicas = Array.from({ length: n }, (_, k): AnyRecord => {
      const one = { ...line, type: "replica" as const, mode, n, sample, index: k + 1, name: `r${k}`, polls: 1, poll_errors: 0 };
      if (k < failed) return { ...one, failed: { step: "create", code: "no-room", message: "synthetic" } };
      return { ...one, machine: `mch_${k}`, copied_ms: 1, created_ms: 2, answered_ms: ms / 2, ready_ms: ms, check: { ok: true, failures: [] }, work: { sent: 20, ok: 20, first_ms: 1 } };
    });
    return [
      { ...line, type: "run_start", mode, n, sample },
      ...replicas,
      { ...line, type: "run", mode, n, sample, poll_ms: poll, settle_s: settle, ready, ...(failed ? {} : { all_ready_ms: ms }), before: reading(0), idle: reading(mib * ready * MiB), worked: reading(2 * mib * ready * MiB), quiet_drift: drift * MiB },
    ];
  });
  return [meta, ...lines];
}

const control = (ok = true): AnyRecord => ({ type: "control", run: "synthetic", invocation: "fork-10-20", at: "", ok, check: { ok: !ok, failures: ok ? [{ part: "marker", saw: "" }] : [] } });
const answer = (records: AnyRecord[]) => judge(records, group(records));
const both = (cold: Partial<Given>, fork: Partial<Given>) => [...runs("cold", { times: [10_000], mib: 1000, ...cold }), ...runs("fork", { times: [500], mib: 100, ...fork }), control()];

test("the verdict: both thresholds have to be met", () => {
  for (const [cold, fork, mib, want, borderline] of [
    [20_000, 500, 100, "GO", 0], //       40x and 10x
    [5_000, 500, 333, "GO", 2], //        exactly 10x, and just over 3x
    [4_999, 500, 100, "NO-GO", 1], //     just short of 10x
    [20_000, 500, 334, "NO-GO", 1], //    40x, and just short of 3x
    [6_000, 500, 100, "GO", 1], //        12x is still within 20%
    [6_100, 500, 100, "GO", 0], //        12.2x is not
    [4_000, 500, 100, "NO-GO", 1], //     8x is within 20%
    [3_900, 500, 100, "NO-GO", 0], //     7.8x is not
    [1_000, 500, 1000, "NO-GO", 0], //    2x and 1x
  ] as const) {
    const verdict = answer(both({ times: [cold] }, { times: [fork], mib }));
    assert.deepEqual([verdict.answer, verdict.borderline.length], [want, borderline], `${cold}/${fork} ms, 1000/${mib} MiB: ${JSON.stringify(verdict)}`);
  }
});

test("the time to the first real answer stands beside the gate", () => {
  const same = render(both({}, {}));
  assert.match(same, /Until the first real answer, N=10: 19\.96× \(cold 10\.0\d* s, fork 0\.501 s\)/);
  const alone = render([...runs("cold", { n: 1, times: [10_000], mib: 1000 }), ...runs("fork", { times: [500], mib: 100 }), control()]);
  assert.match(alone, /N=10, against ONE cold start alone, as 10 at once have no figure: all ready 20\.00×, and 19\.96×/);
});

test("a ratio just short of its threshold is not printed as if it met it", () => {
  assert.match(render(both({ times: [4_999.9] }, {})), /fork all-ready\): 9\.99×/);
});

test("the verdict uses the median of the runs, and an outlier is left out, named and still the slowest", () => {
  const records = both({ times: [10_000, 12_000, 11_000] }, { times: [500, 5_000, 520] });
  const [, fork] = group(records);
  assert.deepEqual([fork!.all_ready!.median, fork!.all_ready!.slowest, fork!.all_ready!.outliers], [510, 5_000, [5_000]]);
  assert.match(render(records), /N=10 fork \(20 ms polling\), all-ready: 1 of 3 left out by the 3x rule: 5\.000 s/);
});

test("nothing is decided on figures that cannot carry it", () => {
  const cases: [string, AnyRecord[], RegExp][] = [
    ["no cold runs", [...runs("fork", { times: [500], mib: 100 }), control()], /cold has no run/],
    ["no control", both({}, {}).slice(0, -1), /no negative control/],
    ["a control that did not fail", [...both({}, {}).slice(0, -1), control(false)], /did not fail on the marker/],
    ["failed forks", both({}, { failed: 1 }), /1 of 10 fork replicas failed/],
    ["fork memory lost in noise", both({}, { mib: 2, drift: 30 }), /20 MiB in all, no more than the host's own drift of 30 MiB/],
    ["fork memory below zero", both({}, { mib: -5 }), /no density ratio/],
    ["a run that never finished", both({}, {}).filter((one) => !(one.type === "run" && one.mode === "fork")), /never finished/],
  ];
  for (const [name, records, why] of cases) {
    const verdict = answer(records);
    assert.equal(verdict.answer, "NOT DECIDED", name);
    assert.match(verdict.reasons.join("; "), why, name);
    assert.match(render(records), /GATE 1: NOT DECIDED/, name);
  }
});

test("a replica that was ready and not asked for its marker does not pass", () => {
  const records = both({}, {}).map((one) => (one.type === "replica" && one.mode === "fork" && one.index === 4 ? { ...one, check: undefined } : one)) as AnyRecord[];
  assert.match(answer(records).reasons.join(), /1 ready replica\(s\) did not pass the marker check/);
});

test("slower polling speaks when the two differ by more than its interval", () => {
  const at = (slow: number) => group([...runs("fork", { n: 50, poll: 20, times: [1_000], mib: 100 }), ...runs("fork", { n: 50, poll: 100, times: [slow], mib: 100 })]);
  assert.equal(speaksFor(at(850), 50, "fork").group!.poll_ms, 100);
  assert.equal(speaksFor(at(950), 50, "fork").group!.poll_ms, 20);
});

test("a larger size that falls short is said, and does not hide in the table", () => {
  const records = [...both({ times: [20_000] }, {}), ...runs("cold", { n: 50, times: [20_000], mib: 1000 }), ...runs("fork", { n: 50, times: [4_000], mib: 100 })];
  assert.equal(answer(records).answer, "GO");
  assert.match(render(records), /N=50 DOES NOT CONFIRM the gate: speed/);
});

test("runs from different images are not compared in silence", () => {
  assert.match(render([...runs("cold", { times: [10_000], mib: 1000 }), ...runs("fork", { times: [500], mib: 100, digest: "sha256:other" }), control()]), /THE RUNS DO NOT SHARE ONE IMAGE/);
});

test("a settle time other than the method's is said", () => {
  assert.match(render(both({ settle: 5 }, {})), /read 5 s after the last replica was ready, not 30 s/);
});

test("percentiles appear at 100 replicas and not before", () => {
  const table = (times: number[]) => render(runs("fork", { n: 50, times, mib: 100 }));
  assert.doesNotMatch(table([500]), /p99 \d/);
  assert.match(table([500, 600]), /p50 0\.550 s, p90 0\.600 s, p99 0\.600 s/);
});

test("with no figures there is no ratio", () => {
  assert.deepEqual(ratios([], 10).speed, undefined);
  assert.equal(render([]), "No measurement is in this file.\n");
});

test("the negative control holds only for the marker", () => {
  assert.equal(controlHolds({ ok: true, failures: [] }), false);
  assert.equal(controlHolds({ ok: false, failures: [{ part: "hostname", saw: "" }] }), false);
  assert.equal(controlHolds({ ok: false, failures: [{ part: "marker", saw: "" }] }), true);
});

test("/proc/meminfo is read in bytes", () => {
  assert.deepEqual(parseMeminfo("MemTotal:       1000 kB\nMemFree:  1 kB\nMemAvailable:    600 kB\nSwapTotal:        50 kB\nSwapFree:         20 kB\n"), { total: 1_024_000, available: 614_400, swapUsed: 30_720 });
  assert.throws(() => parseMeminfo("MemTotal: 1 kB\n"), /MemAvailable/);
});
