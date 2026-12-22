import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { percentile, summarize, type Summary } from "./figures.ts";

// The Go package bench/figures is tested with the same file.
const vectors = JSON.parse(readFileSync(new URL("../figures/testdata/vectors.json", import.meta.url), "utf8")) as {
  percentile: { name: string; samples: number[]; p: number; want: number | null }[];
  summarize: { name: string; samples: number[]; want: Summary | null }[];
};
const near = (got: number, want: number) => assert.ok(Math.abs(got - want) < 1e-9, `got ${got}, want ${want}`);

for (const { name, samples, p, want } of vectors.percentile) {
  test(`percentile: ${name}`, () => {
    if (want === null) return void assert.throws(() => percentile(samples, p));
    const before = [...samples];
    near(percentile(samples, p), want);
    assert.deepEqual(samples, before, "the caller's samples were reordered");
  });
}

for (const { name, samples, want } of vectors.summarize) {
  test(`summarize: ${name}`, () => {
    if (want === null) return void assert.throws(() => summarize(samples));
    const got = summarize(samples);
    assert.equal(got.n, want.n);
    near(got.median, want.median);
    near(got.slowest, want.slowest);
    assert.deepEqual(got.outliers, want.outliers);
    assert.equal(got.percentiles === undefined, want.percentiles === undefined);
    for (const key of ["p50", "p90", "p99"] as const) if (want.percentiles) near(got.percentiles![key], want.percentiles[key]);
  });
}

test("what is not a finite number is refused", () => {
  for (const bad of [NaN, Infinity, -Infinity]) {
    assert.throws(() => summarize([1, bad]));
    assert.throws(() => percentile([1, bad], 0.5));
  }
  assert.throws(() => percentile([1], NaN));
});
