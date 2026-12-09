"use strict";
let offset = 0,
  listRequest = 0,
  filterTimer;
const $ = (id) => document.getElementById(id);
const roles = { rs: "RootServer", ms: "MetaServer", cs: "ChunkServer" };
let serverClockOffset = 0;
const params = new URLSearchParams(location.search);
let linkedDisk = params.get("disk");
if (linkedDisk && /^[a-f0-9]{32}$/.test(linkedDisk)) {
  $("role").value = "cs";
  $("search").value = linkedDisk;
} else {
  linkedDisk = null;
}
let view,
  selected,
  tab = "status",
  cursor = "",
  boot = "",
  detailRequest = 0;
function make(tag, text, cls) {
  const n = document.createElement(tag);
  if (text != null) n.textContent = text;
  if (cls) n.className = cls;
  return n;
}
function fmt(n) {
  if (n == null) return "—";
  let i = 0;
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  while (n >= 1024 && i < units.length - 1) {
    n /= 1024;
    i++;
  }
  return n.toLocaleString(undefined, { maximumFractionDigits: 1 }) + " " + units[i];
}
function key(t) {
  return t.role + "/" + (t.disk || t.rpc);
}
function live(t) {
  return view.live && Date.parse(t.expires) > Date.now() + serverClockOffset;
}
function when(t) {
  return new Date(t).toLocaleTimeString();
}
function sampled(t) {
  return view.samples?.[key(t)];
}
function inventory() {
  if (!view) return;
  const visible = view.catalog.targets,
    counts = view.counts;
  $("stamp").textContent = view.catalog.cluster
    ? "Cluster " + view.catalog.cluster + " · directory updated " + when(view.catalog.at)
    : "Waiting for the cluster directory";
  $("history").hidden = !view.monitoring;
  $("notice").hidden = !view.problem;
  $("notice").textContent = view.problem || "";
  $("nodes").textContent = counts.nodes;
  $("disks").textContent = counts.live_disks + " / " + counts.cs;
  $("disknote").textContent = "Live / registered";
  $("space").textContent = counts.sampled_disks ? fmt(view.used_bytes) : "—";
  $("coverage").textContent = "Capacity sampled on " + counts.sampled_disks + " / " + counts.cs + " disks";
  $("control").textContent = counts.rs + " RS · " + counts.ms + " MS";
  $("range").textContent = view.matches
    ? offset + 1 + "–" + Math.min(view.matches, offset + view.page_size) + " of " + view.matches
    : "0 processes";
  $("prev").disabled = offset === 0;
  $("next").disabled = offset + view.page_size >= view.matches;
  const body = $("rows");
  body.replaceChildren();
  for (const t of visible) {
    const row = make("tr");
    let td = make("td"),
      button = make("button", roles[t.role], "link");
    button.onclick = () => open(t);
    td.append(button);
    if (t.disk) td.append(make("small", t.disk));
    row.append(td);
    td = make("td", t.rpc || "—");
    if (t.node) td.append(make("small", t.node));
    row.append(td);
    td = make("td");
    td.append(
      make("span", !view.live ? "Unconfirmed" : live(t) ? "Live" : "Expired", "badge " + (live(t) ? "ok" : "warn")),
    );
    row.append(td);
    const place =
      t.role !== "cs" ? "—" : t.policy !== "active" ? t.policy : !live(t) ? "—" : t.accepts ? "Eligible" : "Paused";
    row.append(make("td", place));
    const s = sampled(t);
    row.append(
      make("td", s?.usable_bytes != null ? fmt(s.used_bytes) + " / " + fmt(s.usable_bytes) : "—"),
      make("td", when(t.seen)),
    );
    body.append(row);
  }
  $("empty").hidden = visible.length > 0;
  $("empty").textContent = view.catalog.cluster ? "No matching processes." : "Waiting for inventory…";
}
async function refresh() {
  const serial = ++listRequest;
  try {
    const r = await fetch(
      "/api/v1/cluster?" + new URLSearchParams({ offset, role: $("role").value, q: $("search").value }),
    );
    if (!r.ok) throw Error("Console unavailable");
    const result = await r.json();
    if (serial !== listRequest) return;
    view = result;
    if (offset && offset >= view.matches) {
      offset = 0;
      return refresh();
    }
    serverClockOffset = Date.parse(view.now) - Date.now();
    inventory();
    if (linkedDisk) {
      const target = view.catalog.targets.find((t) => t.role === "cs" && t.disk === linkedDisk);
      if (target) open(target, params.get("tab") === "logs" ? "logs" : "status");
    }
  } catch (e) {
    $("notice").hidden = false;
    $("notice").textContent = e.message;
  }
}
function open(t, kind = "status") {
  linkedDisk = null;
  selected = t;
  tab = kind;
  cursor = "";
  $("detail").hidden = false;
  $("detail-role").textContent = roles[t.role];
  $("detail-title").textContent = t.disk || t.rpc;
  details();
  $("detail").scrollIntoView({ behavior: "smooth", block: "nearest" });
}
function table(head, rows) {
  const tbl = make("table"),
    tr = make("tr");
  head.forEach((s) => tr.append(make("th", s)));
  tbl.append(tr);
  for (const a of rows) {
    const r = make("tr");
    a.forEach((v) => r.append(make("td", v ?? "—")));
    tbl.append(r);
  }
  return tbl;
}
async function details(before = "") {
  if (!selected) return;
  const serial = ++detailRequest,
    body = $("detail-body");
  body.replaceChildren(make("p", "Loading…"));
  $("log-actions").hidden = tab !== "logs";
  $("older").disabled = true;
  document.querySelectorAll("[data-kind]").forEach((b) => b.classList.toggle("current", b.dataset.kind === tab));
  try {
    let path = "/api/v1/process/" + selected.role + "/" + encodeURIComponent(selected.disk || selected.rpc) + "/" + tab;
    if (before) path += "?" + new URLSearchParams({ before, instance: boot });
    const r = await fetch(path);
    if (!r.ok) {
      const text = await r.text();
      let msg = text;
      try {
        msg = JSON.parse(text).text;
      } catch {}
      throw Error(msg.trim());
    }
    if (tab === "metrics") {
      const text = await r.text();
      if (serial === detailRequest) body.replaceChildren(make("pre", text));
      return;
    }
    const d = await r.json();
    if (serial !== detailRequest) return;
    if (tab === "logs") {
      cursor = d.before;
      boot = r.headers.get("X-Kyte-Dashboard-Instance");
      body.replaceChildren(make("p", d.source || "Process log"), make("pre", d.text));
      $("older").disabled = !cursor;
    } else if (tab === "config") {
      body.replaceChildren(
        table(
          ["Setting", "Value", "Source", "Dynamic"],
          (d.settings || d).map((a) => [a[0], a[1], a[2], a[3] ? "Yes" : "No"]),
        ),
      );
    } else {
      body.replaceChildren(
        make("p", d.phase + " · " + (d.sample_ms ? "sampled " + when(d.sample_ms) : "awaiting first sample")),
        table(["Queue", "Source", "Depth", "Limit", "Peak", "Bytes", "Oldest (µs)"], d.queues),
      );
    }
  } catch (e) {
    if (serial === detailRequest) body.replaceChildren(make("p", e.message));
  }
}
$("refresh").onclick = refresh;
$("role").onchange = () => {
  linkedDisk = null;
  offset = 0;
  refresh();
};
$("search").oninput = () => {
  linkedDisk = null;
  offset = 0;
  clearTimeout(filterTimer);
  filterTimer = setTimeout(refresh, 180);
};
$("prev").onclick = () => {
  offset = Math.max(0, offset - view.page_size);
  refresh();
};
$("next").onclick = () => {
  offset += view.page_size;
  refresh();
};
$("close").onclick = () => {
  selected = null;
  ++detailRequest;
  $("detail").hidden = true;
};
document.querySelectorAll("[data-kind]").forEach(
  (b) =>
    (b.onclick = () => {
      tab = b.dataset.kind;
      cursor = "";
      details();
    }),
);
$("tail").onclick = () => details();
$("older").onclick = () => details(cursor);
refresh();
setInterval(refresh, 10000);
