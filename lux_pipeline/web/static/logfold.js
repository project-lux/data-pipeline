// A log line the same as the one above it is counted on that line rather
// than added, as the console view's panel does: "the same" is the step,
// level and message, whichever worker logged it and whenever, so one error
// in every worker is one line naming them all. Pure functions; runs.js
// does the DOM.

// workers named on a folded line before the rest are counted (+N)
export const LABEL_WORKERS = 4;

// what makes two lines the same
export function lineKey(phase, level, cont, text) {
  return [phase || "", level, cont ? "1" : "0", text].join("\t");
}

// "w3", "driver", "w9,w10,w23", "w1,w2,w3 +5": workers as the page names
// them ("3", "driver"), numbers in order, the driver last
export function workerLabel(workers) {
  const names = workers.filter((w) => w !== "driver").map(Number)
    .sort((a, b) => a - b).map((n) => `w${n}`);
  if (workers.includes("driver")) names.push("driver");
  if (names.length > LABEL_WORKERS) {
    return names.slice(0, LABEL_WORKERS - 1).join(",") + ` +${names.length - LABEL_WORKERS + 1}`;
  }
  return names.join(",");
}

// the workers of two folded lines together, first seen first
export function joinWorkers(a, b) {
  const out = [...a];
  for (const w of b) if (!out.includes(w)) out.push(w);
  return out;
}
