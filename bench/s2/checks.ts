// The marker checks. They import nothing, so that they can be tested to fail.

export interface Marker {
  marker: string;
  counter: number;
  hostname: string;
  ip: string;
  pid: number;
  boot_id: string;
}

export interface CheckResult {
  ok: boolean;
  /** Which parts failed, each with what was seen. */
  failures: { part: "marker" | "counter" | "hostname" | "ip" | "unreadable"; saw: string }[];
  /** Recorded, never judged: S1 asks whether it changes. */
  boot_id_changed?: boolean;
}

export function parseMarker(text: string): Marker {
  const value = JSON.parse(text) as Partial<Marker>;
  if (typeof value.marker !== "string" || value.marker.length < 32) throw new Error("the answer has no marker");
  for (const key of ["hostname", "ip", "boot_id"] as const) if (typeof value[key] !== "string") throw new Error(`the answer has no ${key}`);
  for (const key of ["counter", "pid"] as const) if (typeof value[key] !== "number") throw new Error(`the answer has no ${key}`);
  return value as Marker;
}

/**
 * Is this machine a fork of that source, with an identity of its own? `source` is what the source said last before
 * the capture. `address` is the one the cluster gave the machine: comparing with it catches a guest that kept a
 * wrong address of any kind, not only the source's.
 */
export function checkFork(source: Marker, seen: Marker, name: string, address: string | undefined): CheckResult {
  const failures: CheckResult["failures"] = [];
  if (seen.marker !== source.marker) failures.push({ part: "marker", saw: `${seen.marker}, not the source's ${source.marker}` });
  if (!(seen.counter > source.counter)) failures.push({ part: "counter", saw: `${seen.counter}, the source was at ${source.counter}` });
  if (seen.hostname !== name) failures.push({ part: "hostname", saw: `${seen.hostname}, not ${name}` });
  if (seen.ip === source.ip) failures.push({ part: "ip", saw: `${seen.ip}, the source's own` });
  else if (address !== undefined && seen.ip !== address) failures.push({ part: "ip", saw: `${seen.ip}, the cluster gave ${address}` });
  return { ok: failures.length === 0, failures, boot_id_changed: seen.boot_id !== source.boot_id };
}

/** A cold machine must have a marker nobody had before. `known` is added to. */
export function checkCold(known: Set<string>, seen: Marker): CheckResult {
  const failures: CheckResult["failures"] = [];
  if (known.has(seen.marker)) failures.push({ part: "marker", saw: `${seen.marker}, which another machine has too` });
  known.add(seen.marker);
  return { ok: failures.length === 0, failures };
}

/** The negative control passes when the fork check fails on a cold machine, and fails because of the marker. */
export function controlHolds(check: CheckResult): boolean {
  return !check.ok && check.failures.some((failure) => failure.part === "marker");
}
