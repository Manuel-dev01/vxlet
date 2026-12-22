// What the measurement reads of the server it runs on. Node's own modules only.

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { arch, cpus, loadavg, release } from "node:os";

export interface HostMemory {
  total: number;
  available: number;
  swapUsed: number;
}

export interface Host {
  memory(): HostMemory;
}

export function parseMeminfo(text: string): HostMemory {
  const field = (name: string): number => {
    const found = new RegExp(`^${name}:\\s+(\\d+) kB$`, "m").exec(text);
    if (!found) throw new Error(`/proc/meminfo has no ${name}`);
    return Number(found[1]) * 1024;
  };
  return { total: field("MemTotal"), available: field("MemAvailable"), swapUsed: field("SwapTotal") - field("SwapFree") };
}

export const linux: Host = { memory: () => parseMeminfo(readFileSync("/proc/meminfo", "utf8")) };

/** A file's text or a command's output, or undefined: what describes the hardware must never stop a run. */
function maybe(read: () => string): string | undefined {
  try {
    return read().trim() || undefined;
  } catch {
    return undefined;
  }
}

const file = (path: string) => maybe(() => readFileSync(path, "utf8"));
const command = (name: string, ...args: string[]) => maybe(() => execFileSync(name, args, { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }));

export function hardware(memory: number) {
  const lscpu = command("lscpu") ?? "";
  const row = (name: string) => new RegExp(`^${name}:\\s+(.+)$`, "m").exec(lscpu)?.[1];
  const sockets = Number(row("Socket\\(s\\)")) || undefined;
  const each = Number(row("Core\\(s\\) per socket")) || undefined;
  const governor = file("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor");
  const virtualization = command("systemd-detect-virt");
  return {
    cpu: row("Model name") ?? cpus()[0]?.model ?? "unknown",
    ...(sockets ? { sockets } : {}),
    ...(sockets && each ? { cores: sockets * each } : {}),
    threads: cpus().length,
    memory,
    disks: (command("lsblk", "-dn", "-e", "7", "-o", "NAME,SIZE,MODEL") ?? "").split("\n").map((line) => line.trim().replace(/\s+/g, " ")).filter(Boolean),
    ...(governor ? { governor } : {}),
    ...(virtualization ? { virtualization } : {}),
  };
}

export const kernel = () => `${release()} ${arch()}`;
export const ksm = () => file("/sys/kernel/mm/ksm/run") ?? "not in this kernel";
export const thp = () => file("/sys/kernel/mm/transparent_hugepage/enabled") ?? "not in this kernel";
export const loadAverage = () => loadavg();

/** The commit, and whether anything but raw results differs from it. */
export function git(directory: string): { commit?: string; dirty?: boolean } {
  const commit = command("git", "-C", directory, "rev-parse", "HEAD");
  if (commit === undefined) return {};
  let dirty = true;
  try {
    dirty = execFileSync("git", ["-C", directory, "status", "--porcelain", "--", ":/", ":(top,exclude)bench/results"], { encoding: "utf8" }).trim() !== "";
  } catch {
    // Not known to be clean counts as dirty.
  }
  return { commit, dirty };
}
