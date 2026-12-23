// S2: how long a replica takes to be ready and what memory it costs, cold against
// fork, by the method of docs.virtax.dev/internals/performance.
//
// The SDK is imported for its types alone, so the whole file runs under test
// against a stand-in for the cluster (harness.test.ts).

import { monitorEventLoopDelay } from "node:perf_hooks";
import type { Client, DiskId, MachineId, Network, OciImage, OciMachine, OciPoint, OciResume } from "virtax";
import { checkCold, checkFork, controlHolds, parseMarker, type Marker } from "./checks.ts";
import type { Host } from "./host.ts";
import type { Failed, MemoryReading, Mode, Replica, Run, Unstamped } from "./records.ts";

const MiB = 1024 ** 2;
const APP = "http://127.0.0.1:8080";
const READY = ["curl", "-sf", "-o", "/dev/null", "--max-time", "2", `${APP}/ready`];
const MARKER = ["curl", "-sf", "--max-time", "5", `${APP}/marker`];
const FREEZE = ["curl", "-sf", "--max-time", "60", "-X", "POST", `${APP}/freeze`];

/** The size every machine is made with. A fork takes it from the point. */
export const SHAPE = { cpus: 2, memory: 2048 * MiB };

export const RUN_LABEL = "vxlet.dev/run";
const ROLE_LABEL = "vxlet.dev/role";
/** Tells a run's replicas from its source and its control, which outlive them. */
const PART_LABEL = "vxlet.dev/s2-part";

export interface Options {
  run: string;
  cluster: string;
  mode: Mode;
  n: number;
  runs: number;
  pollMs: number;
  quietS: number;
  settleS: number;
  /** Quiet after the work, so that the worker has reported its memory again. */
  workedS: number;
  timeoutS: number;
  workRequests: number;
  /** The run is cut short when the host has less memory available than this. */
  keepFree: number;
}

export interface Bench {
  client: Client;
  host: Host;
  network: Network;
  image: OciImage;
  /** In place of the command the image names. */
  command?: string[];
  options: Options;
  write(record: Unstamped): void;
  say(text: string): void;
  /** Aborted by Ctrl-C. Waits end; nothing new is made. */
  signal: AbortSignal;
}

export function labelsOf(options: { run: string; cluster: string }, role: string, part: string): Record<string, string> {
  return { [RUN_LABEL]: options.run, "vxlet.dev/cluster": options.cluster, [ROLE_LABEL]: role, [PART_LABEL]: part };
}

export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const stop = () => {
      clearTimeout(timer);
      reject(signal!.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", stop);
      resolve();
    }, ms);
    signal?.addEventListener("abort", stop, { once: true });
  });
}

const text = (bytes: Uint8Array) => new TextDecoder().decode(bytes);
const round = (ms: number) => Math.round(ms * 1000) / 1000;

/** The SDK's code for a failure, or a word of our own. Read by shape, so that no value of the SDK is needed. */
export function codeOf(error: unknown): string {
  const code = (error as { failure?: { code?: unknown } } | undefined)?.failure?.code;
  if (typeof code === "string") return code;
  return error instanceof Error ? error.name : "unknown";
}

const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error));

/** Runs a command that has to work, and gives what it wrote. */
export async function output(client: Client, machine: MachineId, command: readonly string[], signal?: AbortSignal): Promise<string> {
  const { code, output, errors } = await client.machine.exec(machine, command, signal ? { signal } : {});
  if (code !== 0) throw new Error(`${command[0]} ended with ${code} in ${machine}: ${text(errors).trim() || "no message"}`);
  return text(output);
}

class StartFailed extends Error {
  readonly step: Failed["step"];
  readonly code: string;
  constructor(step: Failed["step"], code: string, message: string) {
    super(message);
    this.step = step;
    this.code = code;
  }
}

/** Asks the app every `pollMs`, from start to start, until it says it is ready. */
async function untilReady(bench: Bench, machine: MachineId, into: Started, since: number, signal: AbortSignal): Promise<void> {
  const { client, options } = bench;
  const deadline = since + options.timeoutS * 1000;
  let last = "it was never asked";
  let looked = performance.now();
  for (;;) {
    const asked = performance.now();
    if (asked > deadline) throw new StartFailed("ready", "not-ready-in-time", `not ready after ${options.timeoutS} s; the last answer: ${last}`);
    into.polls += 1;
    let code: number | undefined;
    try {
      // Bounded, so that one call that hangs cannot hold a replica up unseen.
      ({ code } = await client.machine.exec(machine, READY, { signal: AbortSignal.any([signal, AbortSignal.timeout(5_000)]) }));
    } catch (error) {
      if (signal.aborted) throw signal.reason;
      into.poll_errors += 1;
      last = `${codeOf(error)}: ${messageOf(error)}`;
    }
    const now = performance.now();
    if (code === 128) {
      // The SDK gives this code when it lost the call, or a signal ended the command: the machine has not answered.
      into.poll_errors += 1;
      last = "the call was lost";
    } else if (code !== undefined) {
      into.answered_ms ??= round(now - since);
      if (code === 0) {
        into.ready_ms = round(now - since);
        return;
      }
      if (code === 126 || code === 127) throw new StartFailed("ready", "no-curl", "the image has no curl to ask with");
      last = `curl ended with ${code}`;
    }
    // An app that crashed would otherwise be asked until the time is up.
    if (now - looked > 5_000) {
      looked = now;
      const seen = await client.machine.get(machine).catch(() => undefined);
      if (seen?.phase === "stopped" && seen.wanted === "stopped") throw new StartFailed("ready", "machine-stopped", "the machine stopped before it was ready");
    }
    await sleep(Math.max(0, asked + options.pollMs - performance.now()), signal);
  }
}

type Started = Pick<Replica, "name" | "machine" | "failed" | "copied_ms" | "created_ms" | "answered_ms" | "ready_ms" | "polls" | "poll_errors"> & {
  /** The address the cluster gave it. */
  address?: string;
  /** On this program's clock. */
  readyAt?: number;
};

/**
 * Starts one replica with the calls vxlet makes for a pod, the same number of them for both modes: copy the disk,
 * wait for the copy, create the machine. It never throws: a replica that fails is a result.
 */
export async function startOne(bench: Bench, from: OciPoint | "cold", name: string, part: string, signal: AbortSignal): Promise<Started> {
  const { client, network, image, options } = bench;
  const labels = labelsOf(options, "pod", part);
  const into: Started = { name, polls: 0, poll_errors: 0 };
  const boot: DiskId | undefined = from === "cold" ? image.disk : from.disks["boot"];
  const devices = [client.machine.device.net({ name: "eth0", network })];
  let step: Failed["step"] = "copy";
  const since = performance.now();
  try {
    if (boot === undefined) throw new Error("the point has no disk named boot");
    const disk = await client.disk.copy(boot, { name, labels }, { wait: true, signal });
    into.copied_ms = round(performance.now() - since);
    if (signal.aborted) throw signal.reason;
    step = "create";
    let machine: OciMachine;
    if (from === "cold") {
      // What image.oci(disk) answers, without the extra call: only the disk differs from one replica to the next.
      machine = await client.machine.create({ name, labels, from: { ...image, disk: disk.id }, ...SHAPE, ...(bench.command ? { command: bench.command, args: [] } : {}), devices });
    } else {
      const resume: OciResume = { kind: "oci", point: from.id, disk: disk.id };
      machine = await client.machine.create({ name, labels, from: resume, devices });
    }
    into.created_ms = round(performance.now() - since);
    into.machine = machine.id;
    const net = machine.devices.find((device) => device.kind === "net");
    if (net?.kind === "net") into.address = net.ip;
    step = "ready";
    await untilReady(bench, machine.id, into, since, signal);
    into.readyAt = since + into.ready_ms!;
  } catch (error) {
    into.failed = {
      step: error instanceof StartFailed ? error.step : step,
      code: error instanceof StartFailed ? error.code : signal.aborted ? "cut-short" : codeOf(error),
      message: messageOf(error),
    };
    if (into.machine !== undefined && !signal.aborted) into.failed.detail = await saidOf(client, into.machine as MachineId);
  }
  return into;
}

/** What can still be learned of a machine that did not get ready. */
async function saidOf(client: Client, machine: MachineId): Promise<string> {
  const parts: string[] = [];
  try {
    const now = await client.machine.get(machine);
    parts.push(`phase ${now.phase}, wanted ${now.wanted}`);
    if (now.waiting) parts.push(`waiting: ${now.waiting}`);
    if (now.calledOff) parts.push(`called off: ${now.calledOff.why}`);
    if (now.kind === "oci" && now.ended) parts.push(`its command ended: ${JSON.stringify(now.ended)}`);
    const lines: string[] = [];
    for await (const line of client.machine.logs(machine, { tail: 15, signal: AbortSignal.timeout(5_000) })) lines.push(line.line);
    if (lines.length > 0) parts.push(`log: ${lines.join(" | ")}`);
  } catch (error) {
    parts.push(`and then: ${messageOf(error)}`);
  }
  return parts.join("; ");
}

export async function readMarker(client: Client, machine: MachineId): Promise<Marker> {
  return parseMarker(await output(client, machine, MARKER, AbortSignal.timeout(15_000)));
}

async function readMemory(bench: Bench): Promise<MemoryReading> {
  // The host first: the call to the cluster is not free of memory itself.
  const host = bench.host.memory();
  const totals = await bench.client.cluster.totals();
  return { at: new Date().toISOString(), host_available: host.available, host_swap_used: host.swapUsed, totals_used: totals.memoryUsed, harness_rss: process.memoryUsage.rss() };
}

/** Waits out the quiet, then reads. The drift over it says how much of a memory figure could be noise. */
async function quiet(bench: Bench): Promise<{ before: MemoryReading; drift: number }> {
  const seen: number[] = [];
  const times = 10;
  for (let i = 0; i < times; i += 1) {
    await sleep((bench.options.quietS * 1000) / times, bench.signal);
    seen.push(bench.host.memory().available);
  }
  return { before: await readMemory(bench), drift: Math.max(...seen) - Math.min(...seen) };
}

/** Sends the app its work, one request after another, from inside the machine. */
async function work(bench: Bench, machine: MachineId): Promise<NonNullable<Replica["work"]>> {
  const sent = bench.options.workRequests;
  const script = `i=0; while [ $i -lt ${sent} ]; do i=$((i+1)); curl -s -o /dev/null --max-time 60 -w '%{http_code} %{time_total}\\n' \
-H 'content-type: application/json' -d "{\\"input\\":\\"Request $i asks for the embedding of one plain sentence.\\"}" ${APP}/embed; done; true`;
  try {
    const answers = (await output(bench.client, machine, ["sh", "-c", script], bench.signal)).trim().split("\n").map((line) => line.split(" "));
    const first = answers[0]?.[0] === "200" ? Number(answers[0][1]) * 1000 : undefined;
    return { sent, ok: answers.filter(([code]) => code === "200").length, ...(first !== undefined ? { first_ms: round(first) } : {}) };
  } catch (error) {
    return { sent, ok: 0, error: messageOf(error) };
  }
}

/** Everything one invocation measures. The caller cleans up, whatever happens here. */
export async function measure(bench: Bench): Promise<void> {
  const { options, say } = bench;
  const source = options.mode === "fork" ? await prepareFork(bench) : undefined;
  const known = new Set<string>();
  for (let sample = 1; sample <= options.runs; sample += 1) {
    const stopped = await oneRun(bench, sample, source, known);
    if (stopped !== undefined) {
      say(`run ${sample} was cut short: ${stopped}. The same would happen again, so no more runs of this size.`);
      break;
    }
  }
  if (source !== undefined) await negativeControl(bench, source.marker);
}

export interface Source {
  machine: MachineId;
  marker: Marker;
  point: OciPoint;
}

/** One cold source, frozen, captured and pinned. Its cost is reported beside the replicas, never in them. */
export async function prepareFork(bench: Bench): Promise<Source> {
  const { client, options, say, signal } = bench;
  say("fork setup: quiet, then one cold source");
  const poolBefore = (await client.cluster.totals()).poolUsed;
  const { before } = await quiet(bench);
  const name = `s2-${options.run}-source`;
  const started = await startOne(bench, "cold", name, "source", signal);
  if (signal.aborted) throw signal.reason;
  if (started.failed || started.ready_ms === undefined) throw new Error(`the source did not get ready: ${JSON.stringify(started.failed)}`);
  const machine = started.machine as MachineId;

  const freeze = (await output(client, machine, FREEZE, signal)).trim();
  // Read last, so that the counter is the source's own at the capture.
  const marker = await readMarker(client, machine);

  const captured = performance.now();
  // Labels of its own: a point keeps its machine's otherwise, and its forks would keep the point's.
  const taken = await client.machine.capture(machine, { name: `rp-${options.run}`, labels: labelsOf(options, "ready-point", "point") });
  const answered = performance.now();
  const point = await client.waitForReady(taken, { signal });
  const ready = performance.now();
  if (point.kind !== "oci") throw new Error("the point is not of an oci machine");

  let pin_ms: number | undefined;
  let pin_error: string | undefined;
  try {
    const asked = performance.now();
    await client.point.pin(point);
    for (;;) {
      const { pinned } = await client.point.get(point.id);
      if (pinned && pinned.workers > 0 && pinned.on.length >= pinned.workers) break;
      if (performance.now() - asked > options.timeoutS * 1000) throw new Error(`not whole after ${options.timeoutS} s: ${pinned?.waiting ?? "no reason given"}`);
      await sleep(50, signal);
    }
    pin_ms = round(performance.now() - asked);
  } catch (error) {
    if (signal.aborted) throw signal.reason;
    // A fork starts without a pin as well, so this is reported and not fatal.
    pin_error = messageOf(error);
    say(`the point is not pinned: ${pin_error}`);
  }

  await sleep(options.workedS * 1000, signal);
  const after = await readMemory(bench);
  bench.write({
    type: "setup",
    source: { machine, name, ready_ms: started.ready_ms, marker },
    freeze,
    capture_answered_ms: round(answered - captured),
    point_ready_ms: round(ready - captured),
    ...(pin_ms !== undefined ? { pin_ms } : {}),
    ...(pin_error !== undefined ? { pin_error } : {}),
    point: point.id,
    point_memory: point.shape.memory,
    host_taken: before.host_available - after.host_available,
    pool_taken: (await client.cluster.totals()).poolUsed - poolBefore,
  });
  return { machine, marker, point };
}

/** One run of N replicas at once. Answers why it was cut short, if it was. */
async function oneRun(bench: Bench, sample: number, source: Source | undefined, known: Set<string>): Promise<string | undefined> {
  const { client, host, options, say, write } = bench;
  const { mode, n } = options;
  write({ type: "run_start", mode, n, sample });
  say(`${mode}, N=${n}, run ${sample} of ${options.runs}: ${options.quietS} s of quiet`);

  const run: Unstamped<Run> = { type: "run", mode, n, sample, poll_ms: options.pollMs, settle_s: options.settleS, ready: 0 };
  let started: Started[] = [];
  const looks = new Map<string, Pick<Replica, "marker" | "check" | "work">>();
  const cut = new AbortController();
  const signal = AbortSignal.any([bench.signal, cut.signal]);
  let guard: ReturnType<typeof setInterval> | undefined;
  try {
    const { before, drift } = await quiet(bench);
    run.before = before;
    run.quiet_drift = drift;

    // Placement looks at memory in use now, so it can let in N cold machines that will not fit once they have loaded.
    guard = setInterval(() => {
      if (host.memory().available < options.keepFree) cut.abort(new Error(`the host had less than ${Math.round(options.keepFree / MiB)} MiB available`));
    }, 250);
    const delay = monitorEventLoopDelay({ resolution: 10 });
    delay.enable();
    const first = performance.now();
    try {
      started = await Promise.all(
        Array.from({ length: n }, (_, i) => startOne(bench, source?.point ?? "cold", `s2-${options.run}-${mode[0]}${sample}-${i + 1}`, "replica", signal)),
      );
    } finally {
      delay.disable();
    }
    const took = (ns: number) => round(ns / 1e6);
    run.loop_delay_ms = { p50: took(delay.percentile(50)), p99: took(delay.percentile(99)), max: took(delay.max) };

    const ready = started.filter((one) => one.readyAt !== undefined);
    run.ready = ready.length;
    if (ready.length === n) run.all_ready_ms = round(Math.max(...ready.map((one) => one.readyAt!)) - first);
    say(`  ${ready.length} of ${n} ready${run.all_ready_ms !== undefined ? ` in ${(run.all_ready_ms / 1000).toFixed(3)} s` : ""}`);
    for (const one of started) if (one.failed) say(`  ${one.name} failed at ${one.failed.step}: ${one.failed.code}: ${one.failed.message}`);
    if (signal.aborted) throw signal.reason;
    if (ready.length === 0) return undefined;

    say(`  ${options.settleS} s to settle, then ${options.workRequests} requests to each`);
    await sleep(options.settleS * 1000, signal);
    run.idle = await readMemory(bench);

    await Promise.all(ready.map(async (one) => void looks.set(one.name, { work: await work(bench, one.machine as MachineId) })));
    await sleep(options.workedS * 1000, signal);
    run.worked = await readMemory(bench);

    const addresses = new Map<string, string>();
    for (const one of ready) {
      const look = looks.get(one.name)!;
      try {
        look.marker = await readMarker(client, one.machine as MachineId);
        look.check = source ? checkFork(source.marker, look.marker, one.name, one.address) : checkCold(known, look.marker);
        const twin = addresses.get(look.marker.ip);
        if (twin !== undefined) look.check = { ...look.check, ok: false, failures: [...look.check.failures, { part: "ip", saw: `${look.marker.ip}, which ${twin} has too` }] };
        addresses.set(look.marker.ip, one.name);
      } catch (error) {
        // A check that could not be made has not passed.
        look.check = { ok: false, failures: [{ part: "unreadable", saw: messageOf(error) }] };
      }
    }
    const passed = ready.filter((one) => looks.get(one.name)?.check?.ok).length;
    say(`  marker checks: ${passed} of ${ready.length} passed`);
    return undefined;
  } catch (error) {
    run.stopped = messageOf(error);
    if (bench.signal.aborted) throw error;
    if (cut.signal.aborted) return run.stopped;
    throw error;
  } finally {
    clearInterval(guard);
    // Written whatever happened, so that a run cut short is seen in the results.
    started.forEach(({ readyAt: _, address: __, ...one }, i) => write({ type: "replica", mode, n, sample, index: i + 1, ...one, ...looks.get(one.name) }));
    write(run);
    if (!bench.signal.aborted) {
      const { left } = await cleanUp(client, options.run, "replica");
      if (left.length > 0) throw new Error(`the replicas of run ${sample} could not all be removed, and would spoil the next one: ${left.join(", ")}`);
    }
  }
}

/** The fork check on a cold machine. If it passed, every pass above would mean nothing. */
async function negativeControl(bench: Bench, source: Marker): Promise<void> {
  const { client, options, say, signal } = bench;
  say("negative control: the fork check on a cold machine, which has to fail");
  const name = `s2-${options.run}-control`;
  const started = await startOne(bench, "cold", name, "control", signal);
  if (signal.aborted) throw signal.reason;
  try {
    if (started.failed) throw new Error(`the cold machine did not get ready: ${started.failed.message}`);
    const check = checkFork(source, await readMarker(client, started.machine as MachineId), name, started.address);
    const ok = controlHolds(check);
    bench.write({ type: "control", check, ok });
    say(ok ? "  it failed, as it should" : "  IT DID NOT FAIL ON THE MARKER: the marker checks prove nothing");
  } catch (error) {
    bench.write({ type: "control", check: { ok: false, failures: [{ part: "unreadable", saw: "" }] }, ok: false, error: messageOf(error) });
    say(`  it could not be made: ${messageOf(error)}`);
  }
}

/**
 * Removes what carries this run's label: machines first, then points, then disks, since each holds the next. With a
 * part, only that part. The image's disk is kept unless `image` is said, as later invocations of the run start from
 * it. It goes round again for what was in use, or was still being made, the first time.
 */
export async function cleanUp(client: Client, run: string, part?: string, image = false): Promise<{ removed: number; left: string[] }> {
  if (run === "") throw new Error("refusing to clean up without a run id");
  const labels = { [RUN_LABEL]: run, ...(part !== undefined ? { [PART_LABEL]: part } : {}) };
  // Checked here as well: nothing without the label is ever removed, even if a filter were ignored.
  const ours = (thing: { labels?: Readonly<{ [key: string]: string }> | undefined }) =>
    Object.entries(labels).every(([key, value]) => thing.labels?.[key] === value) && (image || thing.labels?.[ROLE_LABEL] !== "image");
  const why = new Map<string, string>();
  let removed = 0;
  const each = async <Thing extends { id: string }>(things: Thing[], remove: (thing: Thing) => Promise<unknown>) => {
    const queue = [...things];
    await Promise.all(
      Array.from({ length: 10 }, async () => {
        for (let thing = queue.shift(); thing !== undefined; thing = queue.shift()) {
          try {
            await remove(thing);
            removed += 1;
          } catch (error) {
            why.set(thing.id, codeOf(error));
          }
        }
      }),
    );
  };
  const disks = async () => (await client.disk.list({ labels })).filter(ours).filter((disk) => !disk.frozen || disk.from === undefined || !("point" in disk.from));
  for (let pass = 0; ; pass += 1) {
    await each((await client.machine.list({ labels })).filter(ours), async (machine) => {
      if (machine.phase !== "stopped" && machine.phase !== "hibernated") await client.machine.stop(machine.id, { force: true, wait: true, signal: AbortSignal.timeout(60_000) });
      await client.machine.remove(machine.id);
    });
    await each((await client.point.list({ labels })).filter(ours), (point) => client.point.remove(point.id));
    await each(await disks(), (disk) => client.disk.remove(disk.id));
    const left = [...(await client.machine.list({ labels })).filter(ours), ...(await client.point.list({ labels })).filter(ours), ...(await disks())];
    if (left.length === 0) return { removed, left: [] };
    if (pass === 9) return { removed, left: left.map(({ id }) => `${id}${why.has(id) ? ` (${why.get(id)})` : ""}`) };
    await sleep(1_000);
  }
}
