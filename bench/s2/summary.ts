// Turns the raw lines of S2 into the results template of docs/05 and the verdict of
// GATE 1. It imports nothing at run time but the statistics and the checks' types.

import { summarize, type Summary } from "./figures.ts";
import type { AnyRecord, Cleanup, Control, Meta, Mode, OldAddress, Problem, Replica, Run, RunStart, Setup } from "./records.ts";

export const GATE = { n: 10, speed: 10, density: 3, near: 0.2 };
/** The settle time the method asks for. */
const SETTLE_S = 30;
const MiB = 1024 ** 2;
const GiB = 1024 ** 3;

export interface Group {
  n: number;
  mode: Mode;
  poll_ms: number;
  /** Runs begun, and those in which every replica got ready. */
  begun: number;
  whole: number;
  asked: number;
  failed: Replica[];
  ready?: Summary;
  answered?: Summary;
  first_embed?: Summary;
  /** From the first call to the first answer to a real request. A fork is ready before it has touched its memory. */
  first_answer?: Summary;
  all_ready?: Summary;
  host_idle?: Summary;
  host_worked?: Summary;
  totals_idle?: Summary;
  /** Runs whose memory cannot be shared out, because a machine that failed may still have held some. */
  memory_unknown: number;
  runs: Run[];
  replicas: Replica[];
}

export interface Verdict {
  answer: "GO" | "NO-GO" | "NOT DECIDED";
  reasons: string[];
  borderline: string[];
}

export function parse(text: string): AnyRecord[] {
  return text.split("\n").flatMap((line, i) => {
    if (line.trim() === "") return [];
    try {
      return [JSON.parse(line) as AnyRecord];
    } catch {
      throw new Error(`line ${i + 1} is not JSON: the file was cut or edited`);
    }
  });
}

const only = <Type extends AnyRecord["type"]>(records: readonly AnyRecord[], type: Type) => records.filter((one): one is Extract<AnyRecord, { type: Type }> => one.type === type);
const maybe = (samples: number[]) => (samples.length > 0 ? summarize(samples) : undefined);
const there = (samples: (number | undefined)[]) => samples.filter((x): x is number => x !== undefined);

/** Bytes for each replica. Positive means the replicas took memory. */
function perReplica(run: Run, taken: (run: Run) => number | undefined): number | undefined {
  const bytes = taken(run);
  return bytes === undefined || run.ready === 0 ? undefined : bytes / run.ready;
}

export function group(records: readonly AnyRecord[]): Group[] {
  const metas = new Map(only(records, "meta").map((meta) => [meta.invocation, meta]));
  const runs = only(records, "run");
  const replicas = only(records, "replica");
  const groups = new Map<string, Group>();
  for (const begun of only(records, "run_start") as RunStart[]) {
    const poll_ms = metas.get(begun.invocation)?.poll_ms ?? 0;
    const key = `${begun.n}/${begun.mode}/${poll_ms}`;
    const into = groups.get(key) ?? { n: begun.n, mode: begun.mode, poll_ms, begun: 0, whole: 0, asked: 0, failed: [], memory_unknown: 0, runs: [], replicas: [] };
    groups.set(key, into);
    into.begun += 1;
    into.asked += begun.n;
    const run = runs.find((one) => one.invocation === begun.invocation && one.sample === begun.sample);
    if (run) into.runs.push(run);
    if (run?.all_ready_ms !== undefined) into.whole += 1;
  }
  for (const into of groups.values()) {
    const mine = replicas.filter((one) => into.runs.some((run) => run.invocation === one.invocation && run.sample === one.sample));
    into.replicas = mine;
    into.failed = mine.filter((one) => one.failed !== undefined);
    into.ready = maybe(there(mine.map((one) => one.ready_ms)));
    into.answered = maybe(there(mine.map((one) => one.answered_ms)));
    into.first_embed = maybe(there(mine.map((one) => one.work?.first_ms)));
    into.first_answer = maybe(there(mine.map((one) => (one.ready_ms !== undefined && one.work?.first_ms !== undefined ? one.ready_ms + one.work.first_ms : undefined))));
    into.all_ready = maybe(there(into.runs.map((run) => run.all_ready_ms)));
    // A machine that failed still holds memory, and that is no other replica's. One that was never made holds none.
    const known = into.runs.filter((run) => !into.failed.some((one) => one.invocation === run.invocation && one.sample === run.sample && one.machine !== undefined));
    into.memory_unknown = into.runs.length - known.length;
    const memory = (taken: (run: Run) => number | undefined) => maybe(there(known.map((run) => perReplica(run, taken))));
    into.host_idle = memory((run) => (run.before && run.idle ? run.before.host_available - run.idle.host_available : undefined));
    into.host_worked = memory((run) => (run.before && run.worked ? run.before.host_available - run.worked.host_available : undefined));
    into.totals_idle = memory((run) => (run.before && run.idle ? run.idle.totals_used - run.before.totals_used : undefined));
  }
  return [...groups.values()].sort((a, b) => a.n - b.n || a.mode.localeCompare(b.mode) || a.poll_ms - b.poll_ms);
}

/**
 * Which polling interval speaks for this size and mode. When a slower one was run as well and the two differ by more
 * than its interval, the asking itself slowed the machines down, and the slower one is the truer.
 */
export function speaksFor(groups: readonly Group[], n: number, mode: Mode): { group?: Group; note?: string } {
  const [fast, ...more] = groups.filter((one) => one.n === n && one.mode === mode && one.all_ready !== undefined);
  const slow = more.at(-1);
  if (!fast || !slow) return fast ? { group: fast } : {};
  const apart = Math.abs(fast.all_ready!.median - slow.all_ready!.median);
  const said = `N=${n} ${mode}: all-ready at ${fast.poll_ms} ms and at ${slow.poll_ms} ms polling differ by ${apart.toFixed(0)} ms`;
  return apart > slow.poll_ms
    ? { group: slow, note: `${said}, more than the interval, so the ${slow.poll_ms} ms runs are used: asking faster loads the host` }
    : { group: fast, note: `${said}, within the interval, so the ${fast.poll_ms} ms runs are used` };
}

export interface Ratios {
  speed?: number;
  density?: number;
  why: string[];
  notes: string[];
}

export function ratios(groups: readonly Group[], n: number): Ratios {
  const cold = speaksFor(groups, n, "cold");
  const fork = speaksFor(groups, n, "fork");
  const out: Ratios = { why: [], notes: given([cold.note, fork.note]) };
  if (cold.group?.all_ready && fork.group?.all_ready) out.speed = cold.group.all_ready.median / fork.group.all_ready.median;
  else out.why.push(`no speed ratio at N=${n}: ${[!cold.group && "cold", !fork.group && "fork"].filter(Boolean).join(" and ")} has no run in which every replica got ready`);

  // Runs with no all-ready time can still have a memory figure: the replicas that did fit.
  const measured = (mode: Mode) => groups.find((one) => one.n === n && one.mode === mode && one.host_idle);
  const c = cold.group ?? measured("cold");
  const f = fork.group ?? measured("fork");
  if (!c?.host_idle || !f?.host_idle) out.why.push(`no density ratio at N=${n}: ${[!c?.host_idle && "cold", !f?.host_idle && "fork"].filter(Boolean).join(" and ")} has no memory figure`);
  else {
    const drift = Math.max(...f.runs.map((run) => run.quiet_drift ?? 0));
    const taken = f.host_idle.median * n;
    if (taken <= drift) out.why.push(`no density ratio at N=${n}: ${n} forks took ${(taken / MiB).toFixed(0)} MiB in all, no more than the host's own drift of ${(drift / MiB).toFixed(0)} MiB in the quiet before; use a larger N`);
    else out.density = c.host_idle.median / f.host_idle.median;
  }
  return out;
}

const given = (texts: (string | undefined)[]) => texts.filter((x): x is string => x !== undefined);

/** Cut, never rounded up: 9.999 must not read as 10. */
const times = (ratio: number | undefined) => (ratio === undefined ? "not known" : `${(Math.floor(ratio * 100 + 1e-9) / 100).toFixed(2)}×`);

export function judge(records: readonly AnyRecord[], groups: readonly Group[], n = GATE.n): Verdict {
  const { speed, density, why } = ratios(groups, n);
  const verdict: Verdict = { answer: "NOT DECIDED", reasons: [], borderline: [] };
  const near = (ratio: number | undefined, threshold: number) => ratio !== undefined && Math.abs(ratio - threshold) <= GATE.near * threshold + 1e-9;
  if (near(speed, GATE.speed)) verdict.borderline.push(`speed ${times(speed)} is within 20% of ${GATE.speed}×`);
  if (near(density, GATE.density)) verdict.borderline.push(`density ${times(density)} is within 20% of ${GATE.density}×`);

  // What makes the ratios mean nothing, whatever they are.
  const spoiled = [...why];
  const atGate = groups.filter((one) => one.n === n);
  for (const one of atGate) {
    if (one.failed.length > 0) spoiled.push(`${one.failed.length} of ${one.asked} ${one.mode} replicas failed at N=${n}, and the ratios are only of the runs that worked`);
    if (one.begun > one.runs.length) spoiled.push(`${one.begun - one.runs.length} ${one.mode} run(s) at N=${n} were begun and never finished`);
    for (const run of one.runs) if (run.stopped) spoiled.push(`a ${one.mode} run at N=${n} was cut short: ${run.stopped}`);
  }
  // A larger run that was cut short, as a cold N=50 may be, had no time for its checks. At the gate's size each must have passed.
  const wrong = only(records, "replica").filter((one) => one.failed === undefined && (one.check ? !one.check.ok : one.n === n)).length;
  if (wrong > 0) spoiled.push(`${wrong} ready replica(s) did not pass the marker check, or were not asked`);
  const controls = only(records, "control") as Control[];
  if (controls.length === 0) spoiled.push("no negative control was run, so the marker checks are not known to be able to fail");
  else if (!controls.every((one) => one.ok)) spoiled.push("a negative control did not fail on the marker as it has to, or could not be made");
  if (spoiled.length > 0 || speed === undefined || density === undefined) {
    verdict.reasons = spoiled;
    return verdict;
  }

  const fast = speed >= GATE.speed;
  const dense = density >= GATE.density;
  verdict.answer = fast && dense ? "GO" : "NO-GO";
  verdict.reasons = [
    `forks were all ready ${times(speed)} faster than cold starts at N=${n} (${fast ? "at least" : "short of"} ${GATE.speed}×)`,
    `and a fork took ${times(density)} less host memory (${dense ? "at least" : "short of"} ${GATE.density}×)`,
  ];
  if (fast && !dense) verdict.reasons.push("docs/05: find the cause (is /freeze applied, are the weights shared, idle against after work) and run once more before deciding");
  if (!fast) verdict.reasons.push("docs/05: look at where the time goes; if the app starts quickly by itself, try a heavier one before deciding");
  return verdict;
}

const seconds = (ms: number) => (ms < 10_000 ? (ms / 1000).toFixed(3) : (ms / 1000).toFixed(2));

function cell(figure: Summary | undefined, show: (x: number) => string, slowest = false): string {
  if (!figure) return "none";
  if (slowest) return show(figure.slowest);
  if (figure.percentiles) return `p50 ${show(figure.percentiles.p50)}, p90 ${show(figure.percentiles.p90)}, p99 ${show(figure.percentiles.p99)}`;
  return show(figure.median);
}

/** One value when all agree. Otherwise all of them, loudly: figures from different set-ups must not be compared unseen. */
function agreed(metas: readonly Meta[], what: string, read: (meta: Meta) => string, notes: string[]): string {
  const values = [...new Set(metas.map(read))];
  if (values.length > 1) notes.push(`THE RUNS DO NOT SHARE ONE ${what.toUpperCase()}: ${values.join(" / ")}`);
  return values.join(" / ") || "not recorded";
}

function hardware({ hardware: h }: Meta): string {
  const cores = h.cores ? `${h.cores} cores/${h.threads} threads` : `${h.threads} threads`;
  return [h.cpu, cores, `${(h.memory / GiB).toFixed(0)} GiB`, h.disks.join(" + ") || "disk not recorded", ...(h.virtualization && h.virtualization !== "none" ? [`itself a ${h.virtualization} guest`] : [])].join(", ");
}

export function render(records: readonly AnyRecord[], n = GATE.n): string {
  const metas = only(records, "meta") as Meta[];
  const measured = metas.filter((meta) => meta.mode !== undefined);
  if (measured.length === 0) return "No measurement is in this file.\n";
  const setups = only(records, "setup") as Setup[];
  const groups = group(records);
  const notes: string[] = [];
  const same = (what: string, read: (meta: Meta) => string) => agreed(measured, what, read, notes);
  const list = (values: string[]) => (values.length > 0 ? values.join(", ") : "not measured");
  const show = (ms: number) => `${seconds(ms)} s`;
  const mib = (bytes: number) => (bytes / MiB).toFixed(1);

  const lines = [
    `### S2 results (RUN=${[...new Set(measured.map((meta) => meta.run))].join(", ")}, ${measured[0]!.at.slice(0, 16).replace("T", " ")} UTC)`,
    `Hardware: ${same("hardware", hardware)}; kernel ${same("kernel", (m) => m.kernel)}; virtax ${same("virtax build", (m) => `${m.virtax.build}, rules ${m.virtax.rules}`)}; overcommit ${same("overcommit", (m) => String(m.worker.overcommit ?? "not said"))}; KSM ${same("KSM state", (m) => (m.ksm === "0" ? "off" : m.ksm))}`,
    `App: ${same("image", (m) => `${m.image.reference ?? "not said"} (${m.image.digest ?? "digest not said"})${m.image.command ? `, with the app added on disk ${m.image.disk} (build-disk.sh) and started with "${m.image.command.join(" ")}"` : ""}`)}, machine ${same("machine size", (m) => `${m.shape.cpus} CPU / ${m.shape.memory / GiB} GiB`)}; model bge-base-en-v1.5`,
    `Harness: vxlet commit ${same("commit", (m) => `${m.git.commit ?? "not known"}${m.git.dirty ? "-dirty" : ""}`)}, node ${same("node version", (m) => m.node)}`,
    `Fork setup: capture→ready ${list(setups.map((s) => show(s.point_ready_ms)))}; point memory ${list([...new Set(setups.map((s) => `${(s.point_memory / GiB).toFixed(0)} GiB declared`))])}; pin done in ${list(setups.map((s) => (s.pin_ms !== undefined ? show(s.pin_ms) : `NOT PINNED (${s.pin_error})`)))}`,
    `Fixed cost of forking: one source and its point took ${list(setups.map((s) => `${mib(s.host_taken)} MiB`))} of host memory. It is not in the figures below, which are for each extra replica.`,
    "",
    "| N | Mode | Runs | Ready, median | Ready, slowest | All-ready | First real answer, median | Answers exec, median | Host MiB/replica (idle) | Host MiB/replica (after work) | Totals MiB/replica |",
    "|---|---|---|---|---|---|---|---|---|---|---|",
  ];
  const polled = new Set(groups.map((one) => one.poll_ms)).size > 1;
  for (const one of groups) {
    const runs = one.whole === one.begun ? `${one.begun}` : `${one.whole} whole of ${one.begun}`;
    const all = one.n === 1 ? "—" : one.all_ready ? `${cell(one.all_ready, show)} (slowest ${show(one.all_ready.slowest)})` : "never";
    lines.push(
      `| ${[one.n, `${one.mode}${polled ? ` (${one.poll_ms} ms polling)` : ""}`, runs, cell(one.ready, show), cell(one.ready, show, true), all, cell(one.first_answer, show), cell(one.answered, show), cell(one.host_idle, mib), cell(one.host_worked, mib), cell(one.totals_idle, mib)].join(" | ")} |`,
    );
  }

  const gate = ratios(groups, n);
  lines.push("", `Speed ratio at N=${n} (cold all-ready / fork all-ready): ${times(gate.speed)}   Density ratio at N=${n} (cold MiB / fork MiB, idle): ${times(gate.density)}`);
  const sizes = [...new Set(groups.map((one) => one.n))].filter((size) => size !== n);
  for (const size of sizes) {
    const other = ratios(groups, size);
    lines.push(`At N=${size}: speed ${times(other.speed)}, density ${times(other.density)}`);
    if (size > n) {
      notes.push(...other.notes, ...other.why);
      const below = given([other.speed !== undefined && other.speed < GATE.speed ? "speed" : undefined, other.density !== undefined && other.density < GATE.density ? "density" : undefined]);
      if (below.length > 0) notes.push(`N=${size} DOES NOT CONFIRM the gate: ${below.join(" and ")} is below its threshold there`);
    }
  }
  notes.push(...gate.notes);
  // The gate is about Ready. This is what a user waits for, and it is said beside the gate whatever it is.
  for (const fork of groups.filter((one) => one.mode === "fork" && one.first_answer)) {
    const same = groups.find((one) => one.mode === "cold" && one.n === fork.n && one.first_answer);
    const cold = same ?? groups.find((one) => one.mode === "cold" && one.n === 1 && one.first_answer);
    if (!cold) continue;
    const against = same ? "" : `, against ONE cold start alone, as ${fork.n} at once have no figure: all ready ${times(fork.all_ready && cold.ready && cold.ready.median / fork.all_ready.median)}, and`;
    lines.push(`Until the first real answer, N=${fork.n}${fork.poll_ms !== cold.poll_ms ? ` (${fork.poll_ms} ms polling)` : ""}${against || ":"} ${times(cold.first_answer!.median / fork.first_answer!.median)} (cold ${show(cold.first_answer!.median)}, fork ${show(fork.first_answer!.median)})`);
  }

  const full = groups.flatMap((one) => (one.mode === "cold" ? one.runs : [])).filter((run) => run.stopped !== undefined || only(records, "replica").some((r) => r.invocation === run.invocation && r.sample === run.sample && noRoom(r)));
  lines.push(
    `Cold replicas that fit before NoRoom: ${full.length > 0 ? full.map((run) => `${run.ready} ready of ${run.n} asked${run.stopped ? ` (cut short: ${run.stopped})` : ""}`).join("; ") : `not reached; the most asked for at once was ${Math.max(0, ...groups.filter((one) => one.mode === "cold").map((one) => one.n))}`}`,
  );
  const forks = only(records, "replica").filter((one) => one.mode === "fork") as Replica[];
  const controls = only(records, "control") as Control[];
  lines.push(
    `Marker checks: ${forks.filter((one) => one.check?.ok).length}/${forks.length} forks passed; negative control failed as expected: ${controls.length === 0 ? "NOT RUN" : controls.every((one) => one.ok) ? `yes (${controls.length} of ${controls.length})` : "NO"}`,
  );
  const old = only(records, "old_address") as OldAddress[];
  lines.push(`Old-address check: packets from the old address seen: ${old.length === 0 ? "not run" : old.map(oldAnswer).join("; ")}`);

  notes.push(...remarks(records, groups, show, mib));
  lines.push(`Method: medians, and p50/p90/p99 from 100 samples; percentiles by linear interpolation; a sample over 3x its median is left out, listed below, and still counts as the slowest. Polled every ${[...new Set(groups.map((one) => one.poll_ms))].join(" or ")} ms.`);
  lines.push("Notes:", ...(notes.length > 0 ? [...new Set(notes)].map((note) => `- ${note}`) : ["- none"]));

  const { answer, reasons, borderline } = judge(records, groups, n);
  lines.push(`GATE 1: ${borderline.length > 0 ? "BORDERLINE, " : ""}${answer}, because ${reasons.join("; ")}${borderline.length > 0 ? `. Borderline: ${borderline.join("; ")}` : ""}`);
  return `${lines.join("\n")}\n`;
}

const noRoom = (one: Replica) => one.failed !== undefined && (one.failed.code === "no-room" || /no worker has room/.test(one.failed.detail ?? ""));

function oldAnswer(one: OldAddress): string {
  if (one.seen_from_source === 0) return "NOT KNOWN (the watcher did not even see the source)";
  if (one.seen_while_paused > 0) return "NOT KNOWN (the paused source was still seen)";
  if (one.seen_from_fork > 0) return `yes (${one.seen_from_fork} in ${one.watched_s} s)`;
  if (one.fork_sockets === 0) return "no, but the fork held no socket on that address, so nothing was tested";
  return `no (0 in ${one.watched_s} s, with ${one.fork_sockets} socket(s) still on it)`;
}

function remarks(records: readonly AnyRecord[], groups: readonly Group[], show: (ms: number) => string, mib: (bytes: number) => string): string[] {
  const out: string[] = [];
  for (const one of groups) {
    const where = `N=${one.n} ${one.mode} (${one.poll_ms} ms polling)`;
    const left = (what: string, figure: Summary | undefined, as: (x: number) => string, unit = "") => {
      if (figure && figure.outliers.length > 0) out.push(`${where}, ${what}: ${figure.outliers.length} of ${figure.n} left out by the 3x rule: ${figure.outliers.map(as).join(", ")}${unit}`);
    };
    left("ready", one.ready, show);
    left("all-ready", one.all_ready, show);
    left("answers exec", one.answered, show);
    left("host memory idle", one.host_idle, mib, " MiB");
    left("host memory after work", one.host_worked, mib, " MiB");
    left("totals", one.totals_idle, mib, " MiB");
    if (one.failed.length > 0) {
      const codes = new Map<string, number>();
      for (const { failed } of one.failed) codes.set(`${failed!.step}: ${failed!.code}`, (codes.get(`${failed!.step}: ${failed!.code}`) ?? 0) + 1);
      out.push(`${where}: ${one.failed.length} of ${one.asked} REPLICAS FAILED (${[...codes].map(([code, count]) => `${count} × ${code}`).join(", ")})`);
    }
    if (one.begun > one.runs.length) out.push(`${where}: ${one.begun - one.runs.length} run(s) begun and never finished`);
    if (one.memory_unknown > 0) out.push(`${where}: no memory figure from ${one.memory_unknown} run(s), as a machine that failed still held some`);
    const settles = [...new Set(one.runs.map((run) => run.settle_s))].filter((s) => s !== SETTLE_S);
    if (settles.length > 0) out.push(`${where}: idle memory was read ${settles.join(" and ")} s after the last replica was ready, not ${SETTLE_S} s`);
    const swapped = Math.max(0, ...one.runs.flatMap((run) => [run.idle, run.worked].map((read) => (read && run.before ? read.host_swap_used - run.before.host_swap_used : 0))));
    if (swapped > 16 * MiB) out.push(`${where}: the host swapped out ${mib(swapped)} MiB during a run, so its memory figures are too low`);
    const own = Math.max(0, ...one.runs.map((run) => (run.idle && run.before ? run.idle.harness_rss - run.before.harness_rss : 0)));
    const taken = one.host_idle ? one.host_idle.median * one.n : 0;
    if (taken > 0 && own > taken / 10) out.push(`${where}: this program itself grew by up to ${mib(own)} MiB, which the host figure includes`);
    const late = Math.max(0, ...one.runs.map((run) => run.loop_delay_ms?.p99 ?? 0));
    if (late > 50) out.push(`${where}: this program's 10 ms timer took ${late.toFixed(0)} ms at p99, so it was itself short of processor time and the times are upper bounds`);
    if (one.first_embed) out.push(`${where}: the first /embed after Ready took ${show(one.first_embed.median)} (median; slowest ${show(one.first_embed.slowest)})`);
    const boots = one.replicas.filter((replica) => replica.check?.boot_id_changed !== undefined);
    if (boots.length > 0) out.push(`${where}: boot_id differed from the source's in ${boots.filter((replica) => replica.check!.boot_id_changed).length} of ${boots.length} forks`);
  }
  const lazy = only(records, "replica").filter((one) => one.work && one.work.ok < one.work.sent);
  if (lazy.length > 0) out.push(`${lazy.length} replica(s) did not answer all of their /embed requests, so "after work" is of less work than it says`);
  const cold = only(records, "replica").filter((one) => one.mode === "cold" && one.check);
  if (cold.length > 0) out.push(`cold replicas with a marker of their own: ${cold.filter((one) => one.check!.ok).length} of ${cold.length}`);
  const busy = Math.max(0, ...(only(records, "meta") as Meta[]).map((meta) => meta.other_machines));
  if (busy > 0) out.push(`up to ${busy} other machine(s) ran on the cluster during the measurement`);
  for (const one of only(records, "cleanup") as Cleanup[]) if (one.left.length > 0) out.push(`CLEANUP LEFT: ${one.left.join(", ")}`);
  for (const one of only(records, "problem") as Problem[]) out.push(`an invocation ended early: ${one.message}`);
  return out;
}
