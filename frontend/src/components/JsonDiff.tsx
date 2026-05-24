// Side-by-side structural diff of two JSON objects. Used by the HITL queue to
// show what an agent is attempting (right) against a baseline (left, usually an
// empty object — i.e. "nothing has run yet"), highlighting added / removed /
// changed leaves so a reviewer can scan the intent at a glance.

type Json = unknown;

interface DiffRow {
  path: string;
  before?: string;
  after?: string;
  kind: "added" | "removed" | "changed" | "same";
}

function flatten(value: Json, prefix = "", out: Record<string, string> = {}) {
  if (value === null || typeof value !== "object") {
    out[prefix || "(value)"] = JSON.stringify(value);
    return out;
  }
  if (Array.isArray(value)) {
    if (value.length === 0) out[prefix] = "[]";
    value.forEach((v, i) => flatten(v, `${prefix}[${i}]`, out));
    return out;
  }
  const entries = Object.entries(value as Record<string, Json>);
  if (entries.length === 0) out[prefix] = "{}";
  for (const [k, v] of entries) {
    flatten(v, prefix ? `${prefix}.${k}` : k, out);
  }
  return out;
}

function buildRows(before: Json, after: Json): DiffRow[] {
  const a = flatten(before);
  const b = flatten(after);
  const keys = Array.from(new Set([...Object.keys(a), ...Object.keys(b)])).sort();
  return keys.map((path) => {
    const hasA = path in a;
    const hasB = path in b;
    let kind: DiffRow["kind"] = "same";
    if (hasA && !hasB) kind = "removed";
    else if (!hasA && hasB) kind = "added";
    else if (a[path] !== b[path]) kind = "changed";
    return { path, before: a[path], after: b[path], kind };
  });
}

const SIDE_TONE: Record<DiffRow["kind"], string> = {
  added: "bg-good/10",
  removed: "bg-bad/10",
  changed: "bg-warn/10",
  same: "",
};

function Side({
  rows,
  pick,
  title,
}: {
  rows: DiffRow[];
  pick: "before" | "after";
  title: string;
}) {
  return (
    <div className="flex-1 overflow-hidden rounded-lg border border-edge bg-ink">
      <div className="border-b border-edge px-3 py-1.5 text-xs font-semibold text-slate-400">
        {title}
      </div>
      <div className="max-h-72 overflow-auto p-2 font-mono text-xs leading-relaxed">
        {rows.length === 0 && <div className="text-slate-600">— empty —</div>}
        {rows.map((row) => {
          const val = row[pick];
          const visible =
            pick === "after" ? row.kind !== "removed" : row.kind !== "added";
          return (
            <div
              key={`${pick}-${row.path}`}
              className={`flex gap-2 rounded px-1 ${
                visible ? SIDE_TONE[row.kind] : "opacity-30"
              }`}
            >
              <span className="shrink-0 text-slate-500">{row.path}:</span>
              <span className="break-all text-slate-200">
                {visible ? val ?? "" : ""}
              </span>
            </div>
          );
        })}
      </div>
    </div>
  );
}

export default function JsonDiff({
  before,
  after,
}: {
  before: Json;
  after: Json;
}) {
  const rows = buildRows(before, after);
  return (
    <div className="flex gap-3">
      <Side rows={rows} pick="before" title="Baseline (pre-execution)" />
      <Side rows={rows} pick="after" title="Proposed by agent" />
    </div>
  );
}
