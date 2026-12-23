// A stand-in for a cluster, for the tests. Its times and sizes are made up: nothing
// that comes out of it is a measurement. It keeps to the rules S2 relies on: a copy
// carries on with the source's memory, a new machine does not, a point that is held
// keeps its disk, and a disk that is used cannot be removed.

import type { Client } from "virtax";
import type { Marker } from "./checks.ts";

const MiB = 1024 ** 2;

interface Thing {
  id: string;
  name?: string;
  labels?: { [key: string]: string };
}
interface FakeDisk extends Thing {
  frozen: boolean;
  from?: { disk: string } | { point: string };
}
interface FakeMachine extends Thing {
  phase: "running" | "stopped" | "paused";
  disk: string;
  ip: string;
  readyAt: number;
  app: Marker;
  cost: number;
  talking: boolean;
}
interface FakePoint extends Thing {
  of: string;
  app: Marker;
  talking: string | undefined;
  disks: { boot: string };
}

export interface Behaviour {
  coldMs: number;
  forkMs: number;
  coldCost: number;
  forkCost: number;
  /** Refuses a create with no-room once this many machines are there. */
  room?: number;
  /** Names that never get ready. */
  stuck?: (name: string) => boolean;
  /** Names whose calls are lost until they are ready. */
  loses?: (name: string) => boolean;
  /** What a machine says of itself, changed. */
  says?: (name: string, marker: Marker) => Marker;
  /** Fails the first removals of each disk, as one in use does. */
  stubborn?: number;
  /** The fork goes on sending from its source's address. */
  leaks?: boolean;
  /** Answers every list with everything, as if the labels were not looked at. */
  ignoresLabels?: boolean;
}

export class Refused extends Error {
  readonly failure: { code: string; message: string };
  constructor(code: string) {
    super(`refused: ${code}`);
    this.failure = { code, message: this.message };
  }
}

export function fakeCluster(given: Partial<Behaviour> = {}) {
  const how: Behaviour = { coldMs: 60, forkMs: 5, coldCost: 1000 * MiB, forkCost: 50 * MiB, ...given };
  const total = 64 * 1024 * MiB;
  const machines = new Map<string, FakeMachine>();
  const disks = new Map<string, FakeDisk>();
  const points = new Map<string, FakePoint>();
  const refusals = new Map<string, number>();
  let next = 0;
  const id = (kind: string) => `${kind}_${String((next += 1)).padStart(20, "0")}`;
  const soon = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
  const used = () => 2048 * MiB + [...machines.values()].filter((one) => one.phase !== "stopped").reduce((sum, one) => sum + one.cost, 0);
  const idOf = (thing: string | { id: string }) => (typeof thing === "string" ? thing : thing.id);
  const matching = <T extends Thing>(things: Map<string, T>, labels: { [key: string]: string } = {}) =>
    [...things.values()].filter((one) => how.ignoresLabels || Object.entries(labels).every(([key, value]) => one.labels?.[key] === value));
  const machine = (thing: string | { id: string }) => {
    const found = machines.get(idOf(thing));
    if (!found) throw new Refused("no-such-machine");
    return found;
  };
  const shown = (one: FakeMachine) => ({ ...one, kind: "oci", wanted: one.phase, devices: [{ kind: "block", name: "boot", disk: one.disk }, { kind: "net", name: "eth0", ip: one.ip }] });
  const answer = (code: number, output = "") => ({ code, output: new TextEncoder().encode(output), errors: new Uint8Array() });

  const image: FakeDisk = { id: id("dsk"), labels: { "vxlet.dev/run": "t1", "vxlet.dev/role": "image" }, frozen: false };
  disks.set(image.id, image);

  const client = {
    cluster: { totals: async () => ({ memoryUsed: used(), poolUsed: disks.size * MiB }) },
    disk: {
      copy: async (from: string, options: Thing) => {
        await soon();
        if (!disks.has(from)) throw new Refused("no-such-disk");
        const made: FakeDisk = { ...options, id: id("dsk"), frozen: false, from: { disk: from } };
        disks.set(made.id, made);
        return made;
      },
      list: async ({ labels }: { labels?: { [key: string]: string } }) => matching(disks, labels),
      remove: async (disk: string) => {
        await soon();
        const tries = refusals.get(disk) ?? 0;
        refusals.set(disk, tries + 1);
        if (tries < (how.stubborn ?? 0)) throw new Refused("disk-not-let-go");
        if ([...machines.values()].some((one) => one.disk === disk)) throw new Refused("disk-in-use");
        if (disks.get(disk)?.frozen) throw new Refused("disk-frozen");
        disks.delete(disk);
      },
    },
    point: {
      pin: async () => undefined,
      get: async (point: string) => ({ ...points.get(point), pinned: { on: ["worker-0"], workers: 1 } }),
      list: async ({ labels }: { labels?: { [key: string]: string } }) => matching(points, labels),
      remove: async (point: string) => {
        disks.delete(points.get(point)!.disks.boot);
        points.delete(point);
      },
    },
    waitForReady: async (thing: unknown) => thing,
    machine: {
      device: { net: (net: object) => ({ kind: "net", ...net }) },
      create: async (options: Thing & { from: { disk: string; point?: string } }) => {
        await soon();
        if (machines.size >= (how.room ?? Infinity)) throw new Refused("no-room");
        const point = options.from.point === undefined ? undefined : points.get(options.from.point)!;
        const made = id("mch");
        const ip = `10.64.0.${next}`;
        const boot_id = `boot-of-${point ? point.of : made}`;
        machines.set(made, {
          id: made,
          ...(options.name ? { name: options.name } : {}),
          ...(options.labels ? { labels: options.labels } : {}),
          phase: "running",
          disk: options.from.disk,
          ip,
          readyAt: performance.now() + (point ? how.forkMs : how.coldMs),
          app: point ? { ...point.app } : { marker: made.padStart(32, "x"), counter: 0, hostname: "", ip: "", pid: 1, boot_id },
          cost: point ? how.forkCost : how.coldCost,
          talking: point?.talking !== undefined,
        });
        return shown(machines.get(made)!);
      },
      get: async (thing: string) => shown(machine(thing)),
      list: async ({ labels }: { labels?: { [key: string]: string } }) => matching(machines, labels).map(shown),
      stop: async (thing: string) => void (machine(thing).phase = "stopped"),
      pause: async (thing: string) => {
        machine(thing).phase = "paused";
        return { arrived: machine(thing) };
      },
      remove: async (thing: string) => {
        if (machine(thing).phase !== "stopped") throw new Refused("wrong-phase");
        machines.delete(idOf(thing));
      },
      capture: async (thing: string, options: Thing) => {
        const of = machine(thing);
        const frozen: FakeDisk = { id: id("dsk"), frozen: true, from: { disk: of.disk }, ...(options.labels ? { labels: options.labels } : {}) };
        disks.set(frozen.id, frozen);
        const point: FakePoint = { ...options, id: id("pnt"), of: of.id, app: { ...of.app }, talking: of.talking ? of.ip : undefined, disks: { boot: frozen.id } };
        frozen.from = { point: point.id };
        points.set(point.id, point);
        return { ...point, kind: "oci", shape: { memory: 2048 * MiB } };
      },
      logs: async function* () {
        yield { line: "a made-up log line" };
      },
      spawn: async (thing: string, command: string[]) => {
        if (command.includes("talk")) machine(thing).talking = true;
        return { exit: new Promise(() => undefined) };
      },
      exec: async (thing: string, command: string[]) => {
        await soon();
        const one = machine(thing);
        const ready = performance.now() >= one.readyAt && !how.stuck?.(one.name ?? "");
        const words = command.join(" ");
        if (command[3] === "sniff") {
          const from = command[4];
          await new Promise((resolve) => setTimeout(resolve, Number(command[5]) * 75)); // The fork comes a second into a watch of 20 s.
          const senders = [...machines.values()].filter((other) => other.phase === "running" && other.talking && (other.ip === from || how.leaks));
          return answer(0, JSON.stringify({ packets: senders.length * 5 }));
        }
        if (command[3] === "sockets") return answer(0, JSON.stringify({ sockets: one.talking ? 1 : 0 }));
        if (!ready && how.loses?.(one.name ?? "")) return answer(128);
        if (!ready) return answer(7);
        one.app.counter += 1;
        if (words.endsWith("/marker")) {
          const marker = { ...one.app, hostname: one.name ?? "", ip: one.ip };
          return answer(0, JSON.stringify(how.says?.(one.name ?? "", marker) ?? marker));
        }
        if (words.startsWith("sh -c")) return answer(0, "200 0.010\n".repeat(Number(/-lt (\d+)/.exec(words)![1])));
        return answer(0, "{}");
      },
    },
  };
  return {
    client: client as unknown as Client,
    host: { memory: () => ({ total, available: total - used(), swapUsed: 0 }) },
    image: { kind: "oci", disk: image.id, defaults: { command: [], args: [], env: {} } } as never,
    machines,
    disks,
    points,
    imageId: image.id,
  };
}
