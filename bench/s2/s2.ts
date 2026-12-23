// The command line of S2. README.md has the order for a day of measuring.

import { appendFileSync, existsSync, mkdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { connect, type Client, type Network, type Node } from "virtax";
import { cleanUp, labelsOf, measure, output, readMarker, RUN_LABEL, SHAPE, sleep, startOne, type Bench, type Options } from "./harness.ts";
import { git, hardware, kernel, ksm, linux, loadAverage, thp } from "./host.ts";
import { oldAddress } from "./old-address.ts";
import type { Mode, Unstamped } from "./records.ts";
import { parse, render } from "./summary.ts";

const USAGE = `s2.ts COMMAND --run ID [options]
  prepare --image REF        make the image's disk for this run, and start one machine that is not measured
  --mode cold|fork           measure: --n 10 --runs 3 [--poll 20] [--settle 30] [--timeout 300] [--keep-free 4096]
  old-address                does a fork send from its source's address?
  summarize [FILE...]        print the results and the GATE 1 verdict
  clean                      remove everything with this run's label, the image's disk included
Also: --network vxlet-dev, --cluster dev, --image-disk dsk_... (measure from this disk, which build-disk.sh can make),
--command "python /app/server.py" (in place of the image's own). --run is $RUN when not given.
VIRTAX_API and VIRTAX_API_KEY say which cluster.`;

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, "..", "..");

class Usage extends Error {}

function readArguments() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      run: { type: "string" },
      mode: { type: "string" },
      n: { type: "string", default: "10" },
      runs: { type: "string", default: "1" },
      poll: { type: "string", default: "20" },
      settle: { type: "string", default: "30" },
      timeout: { type: "string", default: "300" },
      "keep-free": { type: "string", default: "4096" },
      image: { type: "string" },
      "image-disk": { type: "string" },
      command: { type: "string" },
      network: { type: "string", default: "vxlet-dev" },
      cluster: { type: "string", default: "dev" },
      help: { type: "boolean", short: "h" },
    },
  });
  if (values.help) throw new Usage(USAGE);
  const whole = (name: "n" | "runs" | "poll" | "settle" | "timeout" | "keep-free", least: number) => {
    const value = Number(values[name]);
    if (!Number.isInteger(value) || value < least) throw new Usage(`--${name} takes a whole number of at least ${least}`);
    return value;
  };
  const [command = values.mode !== undefined ? "measure" : undefined, ...files] = positionals;
  if (command === undefined || !["prepare", "measure", "old-address", "summarize", "clean"].includes(command)) throw new Usage(USAGE);
  if (command === "measure" && values.mode !== "cold" && values.mode !== "fork") throw new Usage("--mode is cold or fork");
  if (command !== "summarize" && files.length > 0) throw new Usage(`not understood: ${files.join(" ")}`);
  const run = values.run ?? process.env["RUN"] ?? "";
  // It becomes a label, part of host names and a file name.
  if (!(command === "summarize" && files.length > 0) && !/^[a-z0-9][a-z0-9-]{1,30}$/.test(run)) throw new Usage("--run takes 2 to 31 lower-case letters, digits and hyphens");
  const options: Options = {
    run,
    cluster: values.cluster,
    mode: (values.mode ?? "cold") as Mode,
    n: whole("n", 1),
    runs: whole("runs", 1),
    pollMs: whole("poll", 1),
    quietS: 10,
    settleS: whole("settle", 0),
    workedS: 5,
    timeoutS: whole("timeout", 1),
    workRequests: 20,
    keepFree: whole("keep-free", 0) * 1024 ** 2,
  };
  return { command, files, options, network: values.network, image: values.image, imageDisk: values["image-disk"], words: values.command?.split(" ").filter(Boolean) };
}

/** vx's documents and ours write http://ADDRESS:7400. The SDK takes a bare address for that, and refuses the rest. */
export function endpointOf(api: string | undefined): string | undefined {
  return api?.replace(/^http:\/\//, "").replace(/\/$/, "").replace(/:7400$/, "") || undefined;
}

const say = (text: string) => console.error(text);

async function networkNamed(client: Client, wanted: string): Promise<Network> {
  const found = (await client.network.list()).filter((one) => one.name === wanted || one.id === wanted);
  if (found.length === 1) return found[0]!;
  if (found.length > 1) throw new Error(`${found.length} networks are named ${wanted}; give one by id: ${found.map((one) => one.id).join(", ")}`);
  throw new Error(`there is no network ${wanted}. Make it: vx network create --name ${wanted} --label vxlet.dev/cluster=dev`);
}

/** Refuses a set-up whose figures would be wrong, before anything is made. */
async function preflight(client: Client): Promise<Node> {
  if (process.platform !== "linux") throw new Error("this has to run on the server itself: it reads the host's own memory");
  if (ksm() === "1") throw new Error("KSM is on and would share cold replicas' memory: echo 0 | sudo tee /sys/kernel/mm/ksm/run");
  const workers = await client.node.list({ kind: "worker" });
  if (workers.length !== 1) throw new Error(`the cluster has ${workers.length} workers; the host's memory says nothing of the others, so S2 needs exactly one`);
  const worker = workers[0]!;
  const total = linux.memory().total;
  if (worker.memoryTotal !== undefined && Math.abs(worker.memoryTotal - total) > total / 100) {
    throw new Error("this host's memory is not the worker's: run this on the server the worker is on");
  }
  return worker;
}

async function imageDisk(client: Client, options: Options, given: string | undefined): Promise<string> {
  if (given !== undefined) return given;
  const labels = { [RUN_LABEL]: options.run, "vxlet.dev/role": "image" };
  const found = await client.disk.list({ labels });
  if (found.length !== 1) throw new Error(`run ${options.run} has ${found.length} image disks, not one. First: s2.ts prepare --run ${options.run} --image REF`);
  return found[0]!.id;
}

async function main(): Promise<void> {
  const { command, files, options, network, image, imageDisk: givenDisk, words } = readArguments();
  const file = join(root, "bench", "results", `s2-${options.run}.jsonl`);
  if (command === "summarize") {
    const from = files.length > 0 ? files : [file];
    for (const one of from) if (!existsSync(one)) throw new Error(`there is no ${one}`);
    process.stdout.write(render(from.flatMap((one) => parse(readFileSync(one, "utf8")))));
    return;
  }

  const endpoint = endpointOf(process.env["VIRTAX_API"]);
  const client = await connect(endpoint !== undefined ? { endpoint } : {});
  const stopping = new AbortController();
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
    process.on(signal, () => {
      if (stopping.signal.aborted) {
        say(`left without cleaning up. Do it with: s2.ts clean --run ${options.run}`);
        process.exit(130);
      }
      say(`\n${signal}: stopping and cleaning up. Once more leaves at once.`);
      stopping.abort(new Error(`stopped by ${signal}`));
    });
  }

  const invocation = `${new Date().toISOString()}-${process.pid}`;
  const write = (record: Unstamped) => {
    mkdirSync(dirname(file), { recursive: true });
    // Appended line by line, so that a crash keeps what was measured before it.
    appendFileSync(file, `${JSON.stringify({ ...record, run: options.run, invocation, at: new Date().toISOString() })}\n`);
  };

  try {
    if (command === "clean") {
      const { removed, left } = await cleanUp(client, options.run, undefined, true);
      say(`removed ${removed}${left.length > 0 ? `; LEFT: ${left.join(", ")}` : ", nothing is left"}`);
      if (left.length > 0) process.exitCode = 1;
      return;
    }

    const worker = await preflight(client);
    const labels = { [RUN_LABEL]: options.run };
    const old = (await client.machine.list({ labels })).length;
    if (old > 0) throw new Error(`${old} machine(s) of run ${options.run} are still there. First: s2.ts clean --run ${options.run} (it removes the image's disk too)`);

    let disk: string;
    if (command === "prepare" && givenDisk === undefined) {
      if (image === undefined) throw new Usage("prepare needs --image REF or --image-disk dsk_...");
      if ((await client.disk.list({ labels })).length > 0) throw new Error(`run ${options.run} has disks already: use another run id, or clean it`);
      say(`making a disk of ${image}`);
      disk = (await client.image.oci(image, { name: `img-${options.run}`, labels: labelsOf(options, "image", "image"), signal: stopping.signal })).disk;
    } else {
      disk = await imageDisk(client, options, givenDisk);
    }
    // Read back from the disk, so that the digest recorded is of what the machines boot from.
    const oci = await client.image.oci(disk as `dsk_${string}`, { signal: stopping.signal });
    const version = await client.cluster.version();
    const bench: Bench = { client, host: linux, network: await networkNamed(client, network), image: oci, ...(words ? { command: words } : {}), options, write, say, signal: stopping.signal };
    write({
      type: "meta",
      command,
      ...(command === "measure" ? { mode: options.mode, n: options.n, runs: options.runs } : {}),
      poll_ms: options.pollMs,
      quiet_s: options.quietS,
      settle_s: options.settleS,
      work_requests: options.workRequests,
      timeout_s: options.timeoutS,
      keep_free: options.keepFree,
      image: { ...(oci.reference !== undefined ? { reference: oci.reference } : {}), ...(oci.digest !== undefined ? { digest: oci.digest } : {}), disk, ...(words ? { command: words } : {}) },
      shape: SHAPE,
      hardware: hardware(linux.memory().total),
      kernel: kernel(),
      node: process.version,
      virtax: { build: version.build, rules: version.rules, differing: version.differing },
      worker: {
        name: worker.name,
        ...(worker.overcommit !== undefined ? { overcommit: worker.overcommit } : {}),
        ...(worker.memoryTotal !== undefined ? { memory: worker.memoryTotal } : {}),
        ...(worker.memoryPutAway !== undefined ? { put_away: worker.memoryPutAway } : {}),
      },
      ksm: ksm(),
      thp: thp(),
      load_average: loadAverage(),
      other_machines: (await client.machine.list({ phase: "running" })).length,
      git: git(root),
    });

    try {
      if (command === "prepare") await warmUp(bench, disk as `dsk_${string}`);
      else if (command === "old-address") await oldAddress(bench);
      else await measure(bench);
    } catch (error) {
      write({ type: "problem", message: error instanceof Error ? error.message : String(error) });
      throw error;
    } finally {
      // Whatever happened. The image's disk stays for the run's next command.
      say("cleaning up");
      const { removed, left } = await cleanUp(client, options.run);
      write({ type: "cleanup", removed, left });
      if (left.length > 0) {
        say(`LEFT BEHIND: ${left.join(", ")}`);
        process.exitCode = 1;
      }
    }
    say(`results: ${file}`);
  } finally {
    await client.close();
  }
}

/**
 * Pins the image's disk and starts one machine from it, unmeasured. The point is pinned before forks are timed, so
 * the cold side gets the same: no cold start is timed while it is the first to read the image.
 */
async function warmUp(bench: Bench, disk: `dsk_${string}`): Promise<void> {
  const { client, options, signal } = bench;
  await client.disk.pin(disk);
  const asked = performance.now();
  for (;;) {
    const { pinned } = await client.disk.get(disk);
    if (pinned && pinned.workers > 0 && pinned.on.length >= pinned.workers) break;
    if (performance.now() - asked > options.timeoutS * 1000) throw new Error(`the image's disk is not whole on the worker: ${pinned?.waiting ?? "no reason given"}`);
    await sleep(200, signal);
  }
  say("the image's disk is pinned; one cold start that is not measured");
  const started = await startOne(bench, "cold", `s2-${options.run}-warm`, "warm", signal);
  if (signal.aborted) throw signal.reason;
  if (started.failed) throw new Error(`it did not get ready: ${JSON.stringify(started.failed)}`);
  const machine = started.machine as `mch_${string}`;
  const marker = await readMarker(client, machine);
  if (marker.hostname !== started.name) say(`NOTE: a cold machine calls itself ${marker.hostname}, not ${started.name}; the forks' host name check may fail for the same reason`);
  say(`ready in ${(started.ready_ms! / 1000).toFixed(2)} s; the app says: ${await output(client, machine, ["curl", "-sf", "http://127.0.0.1:8080/ready"], signal)}`);
}

main().catch((error: unknown) => {
  say(error instanceof Usage ? error.message : `error: ${error instanceof Error ? error.message : String(error)}`);
  process.exitCode = error instanceof Usage ? 2 : 1;
});
