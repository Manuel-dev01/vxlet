// The old-address check: does a fork send anything from its source's address?
//
// The source holds a TCP connection to a peer and sends on it all the time. Its fork
// starts with that connection open, bound to an address that is no longer its own.
// The source would send the same packets, so it is paused before the fork starts, and
// what the peer still sees from that address can only come from the fork.

import { readFileSync } from "node:fs";
import type { MachineId } from "virtax";
import { labelsOf, output, sleep, startOne, type Bench } from "./harness.ts";

const PORT = "9000";
const WATCHED_S = 20;

export async function oldAddress(bench: Bench): Promise<void> {
  const { client, options, say, signal } = bench;
  const probe = readFileSync(new URL("./netprobe.py", import.meta.url), "utf8");
  const command = (...args: string[]) => ["python", "-c", probe, ...args];
  const ask = async (machine: MachineId, ...args: string[]) => JSON.parse(await output(client, machine, command(...args), signal)) as { packets: number; sockets: number };
  const keep = async (machine: MachineId, as: string, ...args: string[]) => {
    const kept = await client.machine.spawn(machine, command(...args), { keep: true, as });
    // It ends when its machine is removed; that is not an error of this check.
    kept.exit.catch(() => undefined);
  };

  say("old-address check: a source and a peer, both cold");
  const [source, peer] = await Promise.all(["source", "peer"].map((part) => startOne(bench, "cold", `s2-${options.run}-oa-${part}`, `oa-${part}`, signal)));
  if (signal.aborted) throw signal.reason;
  for (const one of [source!, peer!]) if (one.failed || !one.address) throw new Error(`${one.name} did not get ready with an address: ${JSON.stringify(one.failed)}`);
  const from = source!.machine as MachineId;
  const to = peer!.machine as MachineId;
  const address = source!.address!;

  await keep(to, "listen", "listen", PORT);
  await sleep(1_000, signal);
  await keep(from, "talk", "talk", peer!.address!, PORT);
  await sleep(1_000, signal);
  const seen_from_source = (await ask(to, "sniff", address, "3")).packets;
  say(`  ${seen_from_source} packets from ${address} while the source sent`);

  const point = await client.machine.capture(from, { name: `rp-${options.run}-oa`, labels: labelsOf(options, "ready-point", "oa-point") }, { wait: true, signal });
  if (point.kind !== "oci") throw new Error("the point is not of an oci machine");
  // Only now: a point fails when its machine stops before it is ready.
  const paused = await client.machine.pause(from, { wait: true, signal });
  if (!("arrived" in paused)) throw new Error("the source could not be paused");
  await sleep(1_000, signal);
  const seen_while_paused = (await ask(to, "sniff", address, "5")).packets;
  say(`  ${seen_while_paused} while it was paused`);

  const watching = ask(to, "sniff", address, String(WATCHED_S));
  watching.catch(() => undefined); // Awaited below; until then a failure must not end the program.
  await sleep(1_000, signal); // The watcher is there before the fork's first packet can be.
  const fork = await startOne(bench, point, `s2-${options.run}-oa-fork`, "oa-fork", signal);
  if (fork.failed) throw new Error(`the fork did not get ready: ${fork.failed.message}`);
  const fork_sockets = (await ask(fork.machine as MachineId, "sockets", address)).sockets;
  const seen_from_fork = (await watching).packets;
  bench.write({ type: "old_address", address, watched_s: WATCHED_S, seen_from_source, seen_while_paused, seen_from_fork, fork_sockets });
  say(`  ${seen_from_fork} while the fork ran, which held ${fork_sockets} socket(s) on that address`);
}
