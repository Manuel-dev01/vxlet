// The lines of results/s2-<run>.jsonl. Times are milliseconds from the moment named,
// sizes are bytes. Nothing here is worked out: the summary does that, from these.

import type { CheckResult, Marker } from "./checks.ts";

export type Mode = "cold" | "fork";

interface Line {
  /** The run id, the value of the label vxlet.dev/run. */
  run: string;
  /** One start of the program. Several share a run id. */
  invocation: string;
  at: string;
}

export interface Meta extends Line {
  type: "meta";
  command: string;
  mode?: Mode;
  n?: number;
  runs?: number;
  poll_ms: number;
  quiet_s: number;
  settle_s: number;
  work_requests: number;
  timeout_s: number;
  keep_free: number;
  image: { reference?: string; digest?: string; disk: string; command?: string[] };
  shape: { cpus: number; memory: number };
  hardware: { cpu: string; sockets?: number; cores?: number; threads: number; memory: number; disks: string[]; governor?: string; virtualization?: string };
  kernel: string;
  node: string;
  virtax: { build: string; rules: number; differing: readonly string[] };
  worker: { name: string; overcommit?: number | "disabled"; memory?: number; put_away?: number };
  ksm: string;
  thp: string;
  load_average: number[];
  /** Running machines that are not this run's. A clean measurement has none. */
  other_machines: number;
  git: { commit?: string; dirty?: boolean };
}

export interface MemoryReading {
  at: string;
  /** MemAvailable and swap from the host's /proc/meminfo. */
  host_available: number;
  host_swap_used: number;
  /** Cluster.Totals.memory_used, as the worker last reported it. */
  totals_used: number;
  /** This program's own memory, which the host figure includes. */
  harness_rss: number;
}

export interface Setup extends Line {
  type: "setup";
  source: { machine: string; name: string; ready_ms: number; marker: Marker };
  freeze: string;
  /** From the Capture call until it answered, and until Point.Ready answered. */
  capture_answered_ms: number;
  point_ready_ms: number;
  /** From the Pin call until every worker had the point whole. */
  pin_ms?: number;
  pin_error?: string;
  point: string;
  point_memory: number;
  /** Host memory and pool taken by the source and its point together. */
  host_taken: number;
  pool_taken: number;
}

export interface RunStart extends Line {
  type: "run_start";
  mode: Mode;
  n: number;
  sample: number;
}

export interface Failed {
  step: "copy" | "create" | "ready";
  code: string;
  message: string;
  /** What the machine said of itself, when it could be asked. */
  detail?: string;
}

export interface Replica extends Line {
  type: "replica";
  mode: Mode;
  n: number;
  sample: number;
  index: number;
  name: string;
  /** Not there when the machine was never made. */
  machine?: string;
  failed?: Failed;
  /** All from just before this replica's Disk.Copy. */
  copied_ms?: number;
  created_ms?: number;
  answered_ms?: number;
  ready_ms?: number;
  polls: number;
  poll_errors: number;
  marker?: Marker;
  check?: CheckResult;
  work?: { sent: number; ok: number; first_ms?: number; error?: string };
}

export interface Run extends Line {
  type: "run";
  mode: Mode;
  n: number;
  sample: number;
  poll_ms: number;
  settle_s: number;
  ready: number;
  /** From the first Disk.Copy to the last Ready. Not there unless every replica got there. */
  all_ready_ms?: number;
  /** Why the run was cut short, when it was. */
  stopped?: string;
  before?: MemoryReading;
  idle?: MemoryReading;
  worked?: MemoryReading;
  /** How far MemAvailable moved during the quiet before the run: the noise of the memory figures. */
  quiet_drift?: number;
  /** A 10 ms timer of this program, timed while the replicas started: about 10 when it keeps up, more when it is the bottleneck. */
  loop_delay_ms?: { p50: number; p99: number; max: number };
}

export interface Control extends Line {
  type: "control";
  /** The fork check run on a cold machine. It must fail, on the marker. */
  check: CheckResult;
  ok: boolean;
  error?: string;
}

export interface OldAddress extends Line {
  type: "old_address";
  address: string;
  watched_s: number;
  /** Packets from the source's address while the source sent: shows the watcher sees them. */
  seen_from_source: number;
  /** While the source was paused and no fork ran: shows the rest is silent. */
  seen_while_paused: number;
  /** While the fork ran and the source stayed paused. */
  seen_from_fork: number;
  /** Sockets in the fork still bound to the source's address: with none, there was nothing to test. */
  fork_sockets: number;
}

export interface Cleanup extends Line {
  type: "cleanup";
  removed: number;
  left: string[];
}

export interface Problem extends Line {
  type: "problem";
  message: string;
}

export type AnyRecord = Meta | Setup | RunStart | Replica | Run | Control | OldAddress | Cleanup | Problem;
/** A record before the writer adds what every line has. */
export type Unstamped<R = AnyRecord> = R extends AnyRecord ? Omit<R, keyof Line> : never;
