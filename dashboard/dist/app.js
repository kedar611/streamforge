"use strict";
const $ = (s) => document.querySelector(s),
  fmt = (n) => Number(n || 0).toLocaleString(),
  esc = (s) =>
    String(s ?? "—").replace(/[&<>"']/g, (c) => "&#" + c.charCodeAt(0) + ";");
async function api(path, body) {
  const r = await fetch("/api/v1/" + path, {
    cache: "no-store",
    signal: AbortSignal.timeout(9000),
    ...(body === undefined
      ? {}
      : {
          method: "POST",
          headers: { "Content-Type": "application/x-yaml" },
          body,
        }),
  });
  const data = await r.json();
  if (!r.ok) throw Error(data.error || r.statusText);
  return data;
}
const tabs = {
  Overview: "layout-dashboard",
  Tasks: "network",
  Metrics: "activity",
  Checkpoints: "save",
  Recoveries: "history",
  Results: "database",
  Specification: "code-xml",
};
const icon = (name) =>
  `<svg aria-hidden="true"><use href="/icons.svg#${name}"></use></svg>`;
document
  .querySelectorAll("[data-icon]")
  .forEach((el) => el.insertAdjacentHTML("afterbegin", icon(el.dataset.icon)));
const clock = (t) => new Date(t).toLocaleTimeString("en-GB");
function badge(status = "UNKNOWN") {
  const tone = /^(FINISHED|ACTIVE|RUNNING|DONE|COMMITTED|COMPLETED)$/.test(
    status,
  )
    ? "good"
    : /FAILED|DEAD|ABORTED|LOST/.test(status)
      ? "bad"
      : /CANCEL|PENDING|UNPLACED/.test(status)
        ? "idle"
        : "";
  return `<em class="${tone}"><span class="dot"></span>${esc(status[0] + status.slice(1).toLowerCase())}</em>`;
}
function put(selector, html) {
  const el = $(selector);
  if (el.lastHTML === html) return;
  const left = el.querySelector(".scroll")?.scrollLeft || 0;
  el.innerHTML = el.lastHTML = html;
  if (left && el.querySelector(".scroll"))
    el.querySelector(".scroll").scrollLeft = left;
}
let job = "",
  tab = "Overview",
  kind = "main",
  seq = 0,
  busy = false,
  pending = false,
  paused = false,
  offline = false;
let workers = [],
  current,
  samples = [],
  nodes = [],
  metric = "rate",
  cursor = null,
  stage = "",
  search = "",
  records = [];
function message(id, text = "") {
  const el = $(id);
  el.hidden = !text;
  el.textContent = text;
}
function dialog(title, body) {
  $("#detailTitle").textContent = title;
  $("#details").innerHTML = body;
  $("#detail").showModal();
}
$("#dismiss").onclick = () => $("#detail").close();
function stats(items) {
  return items
    .map(
      ([symbol, label, value]) =>
        `<div class="stat"><div class="statname">${icon(symbol)}${label}</div><strong>${value}</strong></div>`,
    )
    .join("");
}
function headline(j) {
  const terminal = ["FINISHED", "CANCELLED", "FAILED"].includes(j.state);
  $(".actions").hidden = terminal;
  $("#checkpoint").disabled =
    pending || j.state !== "RUNNING" || !!j.active_checkpoint;
  $("#cancel").disabled = pending || terminal;
  put(
    "#headline",
    `<div class="info"><h1>${esc(j.id)}</h1>${badge(j.state)}</div><div class="meta">Started ${new Date(j.created_at).toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric" })} at ${clock(j.created_at)}<i></i>Attempt <b>${fmt(j.attempt)}</b><i></i>Parallelism <b>${fmt(j.parallelism)}</b></div>${j.error ? '<p class="warning">' + esc(j.error) + "</p>" : ""}`,
  );
  const s = Math.max(
    0,
    Math.floor(
      ((j.finished_at ? Date.parse(j.finished_at) : Date.now()) -
        Date.parse(j.created_at)) /
        1000,
    ),
  );
  const elapsed = [Math.floor(s / 3600), Math.floor(s / 60) % 60, s % 60]
    .map((v) => String(v).padStart(2, "0"))
    .join(":");
  put(
    "#stats",
    stats([
      ["database", "Committed rows", fmt(j.committed_records)],
      [
        "list-checks",
        "Tasks complete",
        fmt(j.tasks_done) + " <span>/ " + fmt(j.tasks_total) + "</span>",
      ],
      [
        "save",
        "Last checkpoint",
        j.last_committed_checkpoint
          ? "#" + fmt(j.last_committed_checkpoint)
          : "—",
      ],
      ["clock-3", "Duration", elapsed],
    ]),
  );
}
function cluster() {
  $("#active").textContent =
    workers.filter((w) => w.status === "ACTIVE").length +
    " of " +
    workers.length +
    " active";
  put(
    "#workers",
    workers
      .map((w) => {
        const count = Math.min(64, w.slots);
        return `<button class="worker" data-worker="${esc(w.id)}"><div class="line"><span class="wkname">${icon("server")}<b>${esc(w.id)}</b></span>${badge(w.status)}</div><div class="line slotrow"><span class="slots ${w.status === "DEAD" ? "lost" : ""}">${Array.from({ length: count }, (_, i) => '<i class="' + (i < (count * w.slots_used) / w.slots ? "used" : "") + '"></i>').join("")}</span>${fmt(w.slots_used)} / ${fmt(w.slots)} slots</div></button>`;
      })
      .join("") || '<div class="empty">Waiting for workers to register.</div>',
  );
}
$("#workers").onclick = (e) => {
  const w = workers.find(
    (x) => x.id === e.target.closest("button")?.dataset.worker,
  );
  if (w)
    dialog(
      w.id,
      `<dl><dt>Status</dt><dd>${badge(w.status)}</dd><dt>Endpoint</dt><dd>${esc(w.address)}</dd><dt>Last heartbeat</dt><dd>${new Date(w.last_heartbeat_at).toLocaleString()}</dd><dt>Slots used</dt><dd>${fmt(w.slots_used)} / ${fmt(w.slots)}</dd><dt>Tasks</dt><dd>${esc(w.tasks?.join(", ") || "None")}</dd></dl>`,
    );
};
const canvas = $("canvas");
function plot() {
  canvas.onpointermove = null;
  const w = canvas.clientWidth,
    h = canvas.clientHeight;
  if (!w) return;
  const rate = metric === "rate",
    color = rate ? "#bded76" : "#70cef4",
    unit = rate ? "events/s" : "records";
  $("#plotTitle").textContent = rate ? "Throughput" : "Queue depth";
  const values = samples.map((s) => Number(s[metric] || 0)),
    max = Math.max(0, ...values);
  put(
    "#legend",
    `<strong>${values.length ? fmt(Math.round(values.at(-1) * 10) / 10) : "—"}</strong>${unit}<span>Peak &nbsp;<b>${values.length ? fmt(Math.round(max * 10) / 10) : "—"}</b></span>`,
  );
  const scale = devicePixelRatio || 1;
  canvas.width = w * scale;
  canvas.height = h * scale;
  const ctx = canvas.getContext("2d");
  ctx.scale(scale, scale);
  $("#tip").hidden = true;
  message(
    "#noData",
    values.length
      ? ""
      : "No samples recorded yet. Short jobs can finish before the first sample.",
  );
  if (!values.length) return;
  const unitStep = 10 ** Math.max(0, Math.floor(Math.log10(max / 4 || 1)));
  const top =
      4 *
      unitStep *
      ([1, 2, 2.5, 5, 10].find(
        (n) => n * unitStep >= max / 4 && Number.isInteger(n * unitStep),
      ) || 10),
    left = 48,
    right = w - 27,
    bottom = h - 28;
  const time = samples.map((s) => Date.parse(s.ts)),
    span = time.at(-1) - time[0];
  const xs = time.map(
      (t) => left + (right - left) * (span ? (t - time[0]) / span : 0),
    ),
    ys = values.map((v) => bottom - (v / top) * (bottom - 10));
  ctx.font = "11px Inter, sans-serif";
  ctx.fillStyle = "#99a3ad";
  ctx.strokeStyle = "#30353a";
  for (let i = 0; i <= 4; i++) {
    const y = 10 + ((bottom - 10) * i) / 4;
    ctx.fillText(
      Intl.NumberFormat("en", {
        notation: "compact",
        maximumFractionDigits: 2,
      }).format((top * (4 - i)) / 4),
      3,
      y + 4,
    );
    ctx.beginPath();
    ctx.moveTo(left, y);
    ctx.lineTo(right, y);
    ctx.stroke();
  }
  ctx.textAlign = "center";
  let prev = -100;
  xs.forEach((x, i) => {
    if (x - prev > 68 && (right - x > 68 || i === xs.length - 1)) {
      ctx.fillText(clock(time[i]), x, h - 5);
      prev = x;
    }
  });
  const line = new Path2D();
  xs.forEach((x, i) => line.lineTo(x, ys[i]));
  ctx.strokeStyle = color;
  ctx.lineWidth = 2;
  ctx.lineJoin = "round";
  ctx.stroke(line);
  line.lineTo(xs.at(-1), bottom);
  line.lineTo(left, bottom);
  const fill = ctx.createLinearGradient(0, 10, 0, bottom);
  fill.addColorStop(0, color + "40");
  fill.addColorStop(1, color + "02");
  ctx.fillStyle = fill;
  ctx.fill(line);
  ctx.fillStyle = color;
  xs.forEach((x, i) => {
    if (xs.length < 45 || i === xs.length - 1) {
      ctx.beginPath();
      ctx.arc(x, ys[i], i === xs.length - 1 ? 3.5 : 2.3, 0, 2 * Math.PI);
      ctx.fill();
    }
  });
  if (cursor !== null) {
    cursor = Math.min(xs.length - 1, Math.max(0, cursor));
    const x = xs[cursor];
    ctx.fillRect(x, 8, 1, bottom - 8);
    ctx.beginPath();
    ctx.arc(x, ys[cursor], 5, 0, Math.PI * 2);
    ctx.fill();
    message(
      "#tip",
      clock(time[cursor]) + " · " + fmt(values[cursor]) + " " + unit,
    );
    $("#tip").style.left =
      Math.max(0, Math.min(x + 7, w - $("#tip").offsetWidth)) + "px";
  }
  canvas.onpointermove = (e) => {
    cursor = xs.reduce(
      (a, x, i) =>
        Math.abs(x - e.offsetX) < Math.abs(xs[a] - e.offsetX) ? i : a,
      0,
    );
    plot();
  };
}
canvas.onblur = canvas.onpointerleave = () => {
  cursor = null;
  plot();
};
canvas.onkeydown = (e) => {
  if (["ArrowLeft", "ArrowRight"].includes(e.key)) {
    e.preventDefault();
    cursor = (cursor ?? samples.length) + (e.key === "ArrowLeft" ? -1 : 1);
    plot();
  }
};
$("#units").onclick = (e) => {
  if (e.target.dataset.plot) {
    metric = e.target.dataset.plot;
    for (const b of $("#units").children)
      b.setAttribute("aria-pressed", b === e.target);
    plot();
  }
};
new ResizeObserver(plot).observe(canvas);

// Place logical stages in dependency order, with parallel branches in the same column.
function graph() {
  const available = $("#flow").clientWidth;
  if (!available || !nodes.length || !current) return;
  const groups = [],
    positions = new Map();
  for (const node of nodes.filter((n) => n.type !== "side_sink")) {
    const level =
      Math.max(
        -1,
        ...(node.inputs || []).map((k) => positions.get(k)?.level ?? -1),
      ) + 1;
    positions.set(node.id, { level });
    (groups[level] ??= []).push(node);
  }
  const vertical = available < 620;
  const rows = Math.max(1, ...groups.map((g) => g.length));
  const width = Math.max(
    available,
    vertical ? rows * 161 : groups.length * 198,
  );
  const height = vertical ? groups.length * 98 + 16 : rows * 87 + 43;
  const step = width / (vertical ? rows : groups.length),
    size = Math.min(step - (vertical ? 12 : 42), vertical ? 230 : 202);
  let buttons = "",
    wires = "";
  groups.forEach((group, col) =>
    group.forEach((n, i) => {
      const x = vertical
        ? (width * (i + 0.5)) / group.length
        : step * (col + 0.5);
      const y = vertical ? 57 + 98 * col : (height * (i + 0.5)) / group.length;
      Object.assign(positions.get(n.id), { x, y });
      const [symbol, tint, label] = new Map([
        ["jsonl", ["file-input", "#74cbff", "JSONL source"]],
        ["filter", ["funnel", "#c6a1ff", "Filter"]],
        ["keyBy", ["split", "#ffca7b", "Key by"]],
        ["tumbling", ["timer", "#79ddd3", "Tumbling window"]],
        ["checkpoint_file", ["file-output", "#bded76", "File sink"]],
        ["join", ["combine", "#79ddd3", "Join"]],
      ]).get(n.type) || ["workflow", "#c6a1ff", n.type];
      buttons += `<button class="node" data-node="${esc(n.id)}" title="${esc(n.id)} · ${esc(n.type)}" style="left:${x - size / 2}px;top:${y - 32}px;width:${size}px;--tint:${tint}"><span>${icon(symbol)}</span><div><b>${esc(n.id === "__sink" ? "Output" : n.id)}</b><small>${esc(label)}${n.parallelism ? " · ×" + fmt(n.parallelism) : ""}</small></div></button>`;
      for (const id of n.inputs || []) {
        const p = positions.get(id);
        if (!p) continue;
        const path = vertical
          ? `M${p.x} ${p.y + 32} C${p.x} ${(p.y + y) / 2} ${x} ${(p.y + y) / 2} ${x} ${y - 33}`
          : `M${p.x + size / 2} ${p.y} C${(p.x + x) / 2} ${p.y} ${(p.x + x) / 2} ${y} ${x - size / 2 - 1} ${y}`;
        wires += `<path class="${current.state === "RUNNING" ? "running" : ""}" stroke="${current.state === "RUNNING" ? "#bded76" : "#75818c"}" stroke-width="1.5" fill="none" d="${path}" marker-end="url(#arrow)"/>`;
      }
    }),
  );
  put(
    "#flow",
    `<div class="graph" style="height:${height}px;width:${width}px"><svg class="wires" aria-hidden="true"><defs><marker id="arrow" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto"><path fill="#94a1ac" d="M0 0L6 3L0 6Z"/></marker></defs>${wires}</svg>${buttons}</div>`,
  );
  const m = current.event_time || {};
  put(
    "#side",
    `${icon("git-fork")} Side outputs <button class="quiet" data-kind="late">Late · ${fmt(m.late_rejected)}</button><button class="quiet" data-kind="reject">Rejected · ${fmt(m.rejected)}</button>`,
  );
}
new ResizeObserver(graph).observe($("#flow"));
$("#flow").onclick = (e) => {
  const id = e.target.closest("button")?.dataset.node;
  if (!id) return;
  if (!current.tasks?.some((t) => t.node_id === id))
    return dialog(
      id,
      "<p>This logical stage has no separate worker tasks. Key partitioning runs on the channels between tasks.</p>",
    );
  select("Tasks", id);
};
$("#alltasks").onclick = () => select("Tasks");
function table(cols, rows, empty = "No records yet.") {
  if (!rows?.length) return '<div class="empty">' + esc(empty) + "</div>";
  return (
    '<div class="scroll"><table><thead><tr>' +
    cols.map((c) => "<th>" + c + "</th>").join("") +
    "</tr></thead><tbody>" +
    rows
      .map(
        (row) =>
          "<tr>" +
          row
            .map(
              (v, i) =>
                `<td class="${cols[i] === "Payload" ? "json" : ["Reason", "Error"].includes(cols[i]) ? "long" : ""}">${cols[i] === "Status" ? badge(v) : esc(v)}</td>`,
            )
            .join("") +
          "</tr>",
      )
      .join("") +
    "</tbody></table></div>"
  );
}
const panel = (title, tools, body) =>
  `<div class="surface"><div class="toolbar"><h2>${title}</h2>${tools}</div>${body}</div>`;
function taskRows() {
  const tasks = (current.tasks || []).filter(
    (t) =>
      (!stage || t.node_id === stage) &&
      [t.task_id, t.worker_id, t.status]
        .join(" ")
        .toLowerCase()
        .includes(search.toLowerCase()),
  );
  put(
    "#rows",
    table(
      ["Task", "Worker", "Status", "Read", "Processed", "Error"],
      tasks.map((t) => [
        t.task_id,
        t.worker_id,
        t.status,
        t.metrics?.events_read,
        t.metrics?.events_processed,
        t.error,
      ]),
      "No matching tasks.",
    ),
  );
}
function view(j, d) {
  const m = j.event_time || {};
  let out = "";
  switch (tab) {
    case "Overview":
      nodes = d.graph.nodes || [];
      samples = (d.metrics.samples || []).sort((a, b) => a.id - b.id);
      plot();
      graph();
      return;
    case "Tasks": {
      const options = [...new Set((j.tasks || []).map((t) => t.node_id))]
        .map((id) => `<option>${esc(id)}</option>`)
        .join("");
      put(
        "#view",
        panel(
          "Tasks",
          `<select id="stage" aria-label="Pipeline stage"><option value="">All stages</option>${options}</select><input id="search" type="search" placeholder="Search tasks or workers" aria-label="Search tasks or workers">`,
          '<div id="rows"></div>',
        ),
      );
      $("#stage").value = stage;
      $("#search").value = search;
      taskRows();
      return;
    }
    case "Metrics":
      out = `<div class="metricsStats surface">${stats([
        ["check-check", "Late accepted", fmt(m.late_accepted)],
        ["clock-3", "Late rejected", fmt(m.late_rejected)],
        ["triangle-alert", "Invalid records", fmt(m.rejected)],
        ["database", "State bytes", fmt(d.samples?.at(-1)?.state_bytes)],
      ])}</div>`;
      out += panel(
        "Source watermarks",
        "",
        table(
          ["Source task", "Worker", "Read", "Watermark (UTC)"],
          m.source_watermarks?.map((s) => [
            s.task_id,
            s.worker_id,
            fmt(s.events_read),
            s.watermark > 8.64e15
              ? "End"
              : s.watermark < -8.64e15
                ? "Waiting"
                : new Date(s.watermark).toISOString(),
          ]),
        ),
      );
      break;
    case "Checkpoints":
      out = panel(
        "Checkpoint history",
        "",
        table(
          [
            "ID",
            "Attempt",
            "Status",
            "Trigger",
            "Time (ms)",
            "Alignment (ms)",
            "Rows",
            "Error",
          ],
          d.checkpoints?.map((c) => [
            c.checkpoint_id,
            c.attempt,
            c.status,
            c.trigger,
            c.duration_ms,
            c.align_ms,
            fmt(c.records_committed),
            c.error,
          ]),
          "No checkpoints recorded.",
        ),
      );
      break;
    case "Recoveries":
      out = panel(
        "Recovery history",
        "",
        table(
          [
            "From attempt",
            "To attempt",
            "Restored checkpoint",
            "Time (ms)",
            "Reason",
          ],
          d.recoveries?.map((r) => [
            r.failed_attempt,
            r.new_attempt,
            r.restore_checkpoint,
            r.completed_at ? r.duration_ms : "Pending",
            r.reason,
          ]),
          "No recoveries recorded for this job.",
        ),
      );
      break;
    case "Results":
      records = d.records || [];
      out = panel(
        "Committed results",
        `<div class="seg">${["main", "late", "reject"].map((k) => `<button data-kind="${k}" aria-pressed="${kind === k}">${k === "main" ? "Main" : k === "late" ? "Late" : "Rejected"}</button>`).join("")}</div><small>Preview · up to 50 rows</small><button id="download" ${records.length ? "" : "disabled"}>${icon("download")} Export preview</button>`,
        table(
          ["Key", "Payload", "Record ID"],
          records.map((r) => [r.key, JSON.stringify(r.payload), r.id]),
          "No committed records in this output.",
        ),
      );
      break;
    case "Specification":
      out = panel(
        "Job specification",
        `<button id="download">${icon("download")} Download YAML</button>`,
        "<pre>" + esc(j.spec_yaml) + "</pre>",
      );
  }
  put("#view", out);
}
$("#view").oninput = (e) => {
  if (e.target.id === "search") {
    search = e.target.value;
    taskRows();
  }
};
$("#view").onchange = (e) => {
  if (e.target.id === "stage") {
    stage = e.target.value;
    taskRows();
  }
};
$("#side").onclick = $("#view").onclick = (e) => {
  const b = e.target.closest("button");
  if (!b) return;
  if (b.dataset.kind) {
    kind = b.dataset.kind;
    select("Results");
  }
  if (b.id === "download") {
    const spec = tab === "Specification",
      a = document.createElement("a");
    a.href = URL.createObjectURL(
      new Blob([spec ? current.spec_yaml : JSON.stringify(records, null, 2)]),
    );
    a.download = job + (spec ? ".yaml" : "-" + kind + ".json");
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  }
};

function sync() {
  $("#sync").className =
    "quiet " + (offline ? "offline" : paused ? "" : "online");
  $("#live").textContent = offline ? "Offline" : paused ? "Paused" : "Live";
  $("#sync").setAttribute(
    "aria-label",
    (paused ? "Resume" : "Pause") + " automatic updates",
  );
  put("#pause", icon(paused ? "play" : "pause"));
}
async function refresh() {
  const ticket = ++seq;
  busy = true;
  try {
    const [list, clusterData] = await Promise.all([
      api("jobs"),
      api("workers"),
    ]);
    if (ticket !== seq) return;
    const jobs = list.jobs || [];
    workers = clusterData.workers || [];
    cluster();
    if (!jobs.some((x) => x.id === job)) job = jobs.at(-1)?.id || "";
    put(
      "#choice",
      jobs.map((x) => "<option>" + esc(x.id) + "</option>").join("") ||
        "<option>No jobs</option>",
    );
    $("#choice").value = job || "No jobs";
    $("#choice").disabled = !job;
    $("#tabs").hidden = !job;
    const overview = tab === "Overview" || !job;
    $("#overview").hidden = !overview;
    $("#view").hidden = overview;
    for (const id of ["#stats", "#pipeline", ".telemetry"]) $(id).hidden = !job;
    $(".columns").style.display = job ? "" : "block";
    if (job) {
      const path = "jobs/" + encodeURIComponent(job);
      const suffix = {
        Metrics: "metrics",
        Checkpoints: "checkpoints",
        Recoveries: "recoveries",
        Results: "results?limit=50&kind=" + kind,
      }[tab];
      const data = overview
        ? Promise.all([api(path + "/graph"), api(path + "/metrics")]).then(
            ([graph, metrics]) => ({ graph, metrics }),
          )
        : suffix
          ? api(path + "/" + suffix)
          : null;
      const [j, d] = await Promise.all([api(path), data]);
      if (ticket !== seq) return;
      current = j;
      headline(j);
      view(j, d);
    } else {
      put(
        "#headline",
        "<h1>No jobs yet</h1><p>Submit a YAML or JSON specification to start monitoring your pipeline.</p>",
      );
      $(".actions").hidden = true;
    }
    offline = false;
    sync();
    message("#error");
    $("#updated").textContent = "Updated " + clock(Date.now());
  } catch (e) {
    if (ticket === seq) {
      offline = true;
      sync();
      message("#error", e.message + " · Displayed data may be stale.");
      $(".actions").hidden = true;
    }
  } finally {
    if (ticket === seq) busy = false;
  }
}
function select(name, node = "") {
  tab = name;
  stage = node;
  search = "";
  cursor = null;
  put(
    "#tabs",
    Object.entries(tabs)
      .map(
        ([name, symbol]) =>
          `<button data-tab="${name}" class="${tab === name ? "on" : ""}" ${tab === name ? 'aria-current="page"' : ""}>${icon(symbol)}${name}</button>`,
      )
      .join(""),
  );
  put("#view", '<div class="empty">Loading…</div>');
  const active = $("#tabs .on");
  active.scrollIntoView({ block: "nearest", inline: "nearest" });
  if (document.activeElement === document.body && window.scrollY > 0)
    active.focus({ preventScroll: true });
  refresh();
}
function changeJob(id) {
  job = id;
  kind = "main";
  nodes = [];
  samples = [];
  $(".actions").hidden = true;
  put("#headline", "<h1>" + esc(id) + "</h1>");
  put("#stats", "");
  put("#flow", "");
  put("#side", "");
  plot();
  select("Overview");
}
$("#tabs").onclick = (e) => {
  const b = e.target.closest("button");
  if (b) select(b.dataset.tab);
};
$("#choice").onchange = (e) => changeJob(e.target.value);
$("#sync").onclick = () => {
  paused = !paused;
  sync();
  if (!paused) refresh();
};
$("#refresh").onclick = refresh;
$("#create").onclick = () => {
  message("#problem");
  $("#submit").showModal();
};
$("#close").onclick = () => $("#submit").close();
$("#file").onchange = async (e) => {
  const f = e.target.files[0];
  if (f) {
    $("#spec").value = await f.text();
    $("#filename").textContent = f.name;
  }
};
$("#form").onsubmit = async (e) => {
  e.preventDefault();
  const b = e.submitter;
  b.disabled = true;
  try {
    const j = await api("jobs", $("#spec").value);
    $("#submit").close();
    $("#form").reset();
    $("#filename").textContent = "Choose YAML or JSON";
    changeJob(j.id);
  } catch (err) {
    message("#problem", err.message);
  } finally {
    b.disabled = false;
  }
};
async function action(name, id) {
  if (pending || job !== id) return;
  pending = true;
  headline(current);
  try {
    await api("jobs/" + encodeURIComponent(id) + "/" + name, "");
    if (job === id && name === "checkpoint") select("Checkpoints");
    message(
      "#toast",
      name === "checkpoint" ? "Checkpoint requested" : "Cancellation requested",
    );
  } catch (e) {
    message("#toast", e.message);
  } finally {
    pending = false;
    refresh();
    setTimeout(() => message("#toast"), 4500);
  }
}
$("#cancel").onclick = () => {
  const id = job;
  dialog(
    "Cancel job?",
    `<p>This will stop ${esc(id)} on all workers.</p><div class="line"><button id="keep">Keep running</button><button id="stop" class="danger">Cancel job</button></div>`,
  );
  $("#keep").onclick = () => $("#detail").close();
  $("#stop").onclick = () => {
    $("#detail").close();
    action("cancel", id);
  };
};
$("#checkpoint").onclick = () => action("checkpoint", job);
select("Overview");
setInterval(() => {
  if (!busy && !paused && !document.hidden) refresh();
}, 2000);
