// The same rules as bench/figures (Go), for the summary of S2. Both are tested with
// ../figures/testdata/vectors.json. This file imports nothing.

export const MANY_SAMPLES = 100;
export const OUTLIER_TIMES = 3;

export interface Summary {
  /** Every sample, those left out included. */
  n: number;
  /** Of the samples kept. */
  median: number;
  /** Of all samples, those left out included. */
  slowest: number;
  /** Of the samples kept. Only there at 100 samples or more. */
  percentiles?: { p50: number; p90: number; p99: number };
  /** The samples left out, smallest first. */
  outliers: number[];
}

function sortedCopy(samples: readonly number[]): number[] {
  if (samples.length === 0) throw new Error("no samples");
  if (!samples.every((x) => Number.isFinite(x))) throw new Error("a sample is not a finite number");
  return [...samples].sort((a, b) => a - b);
}

function at(sorted: readonly number[], p: number): number {
  const pos = p * (sorted.length - 1);
  const low = Math.floor(pos);
  const below = sorted[low]!;
  const above = sorted[Math.ceil(pos)]!;
  return below + (pos - low) * (above - below);
}

/** Linear interpolation between the two nearest samples, at position p * (n - 1). */
export function percentile(samples: readonly number[], p: number): number {
  const sorted = sortedCopy(samples);
  if (!(p >= 0 && p <= 1)) throw new Error("a percentile is asked for as a share from 0 to 1");
  return at(sorted, p);
}

export function summarize(samples: readonly number[]): Summary {
  const sorted = sortedCopy(samples);
  const limit = OUTLIER_TIMES * at(sorted, 0.5);
  // Three times a median of zero or less is no upper bound, so nothing is left out then.
  const kept = limit > 0 ? sorted.filter((x) => x <= limit) : sorted;
  const summary: Summary = {
    n: sorted.length,
    median: at(kept, 0.5),
    slowest: sorted[sorted.length - 1]!,
    outliers: sorted.slice(kept.length),
  };
  if (summary.n >= MANY_SAMPLES) summary.percentiles = { p50: summary.median, p90: at(kept, 0.9), p99: at(kept, 0.99) };
  return summary;
}
