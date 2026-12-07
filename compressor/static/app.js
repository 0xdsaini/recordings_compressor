const CHUNK = 16 * 1024 * 1024;

/** @type {{ file: File, id: string, row: HTMLElement }[]} */
const clientUploadQueue = [];
let uploadWorkerRunning = false;
let refreshTimer = null;
let encodePollTimer = null;
let pipelineFrozen = false;
let encodingJobId = null;
let canPickRunFirst = false;
let parkedSlotsFull = false;
let parkedCount = 0;

const $ = (id) => document.getElementById(id);

function localJobId() {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    const v = c === "x" ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

function selectedEncoder() {
  const el = document.querySelector('input[name="encoder"]:checked');
  return el?.value === "x264" ? "x264" : "x265";
}

function encoderLabel(enc) {
  if (enc === "x264") return "x264 · bigger, better quality";
  return "x265 · higher compression";
}

function fmtGb(b) {
  return (b / (1024 ** 3)).toFixed(2) + " GB";
}

function fmtPct(n) {
  return (n ?? 0).toFixed(1) + "%";
}

function expiresIn(iso) {
  const t = new Date(iso) - Date.now();
  if (t <= 0) return "expires soon";
  const d = Math.ceil(t / (86400 * 1000));
  return `expires in ${d} day${d === 1 ? "" : "s"}`;
}

function etaEncode(job) {
  if (job.status !== "encoding" || !job.speed_x || job.encode_percent <= 0) return "";
  const dur = job.input_duration_sec;
  if (!dur || dur <= 0) return "";
  const remainingSec = ((100 - job.encode_percent) / 100) * dur;
  const etaSec = remainingSec / Math.max(job.speed_x, 0.01);
  if (etaSec < 60) return `ETA ~${Math.max(1, Math.round(etaSec))}s`;
  const totalMin = Math.round(etaSec / 60);
  if (totalMin < 60) return `ETA ~${totalMin} min`;
  const h = Math.floor(totalMin / 60);
  const rm = totalMin % 60;
  return rm ? `ETA ~${h}h ${rm}m` : `ETA ~${h}h`;
}

async function api(path, opts = {}) {
  const r = await fetch(path, opts);
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(j.detail || j.message || r.statusText);
  return j;
}

async function refreshSystem() {
  const s = await api("/api/system");
  const free = s.disk_free_gb;
  const el = $("diskMeter");
  el.textContent = `${free} GB free / ${s.disk_total_gb} GB`;
  el.classList.toggle("low", free < s.min_free_disk_gb);
  $("maxGb").textContent = s.max_file_gb;
  $("maxGbIntro").textContent = s.max_file_gb;
  $("pausedBanner").classList.toggle("hidden", !s.paused);
  pipelineFrozen = !!s.pipeline_frozen;
  encodingJobId = s.current_job_id || null;
  parkedSlotsFull = !!s.parked_slots_full;
  parkedCount = (s.parked_job_ids || []).length;
  canPickRunFirst = pipelineFrozen && !encodingJobId;
  $("frozenBanner").classList.toggle(
    "hidden",
    !(canPickRunFirst && !parkedSlotsFull)
  );
  $("frozenSlotsBanner").classList.toggle(
    "hidden",
    !(canPickRunFirst && parkedSlotsFull)
  );
  $("frozenBusyBanner").classList.toggle(
    "hidden",
    !(pipelineFrozen && encodingJobId)
  );
  const showPause = !!s.current_job_id || (!pipelineFrozen && s.queue_length > 0);
  $("pauseAllBtn").classList.toggle("hidden", !showPause);
  return s;
}

function statusLabel(job) {
  const st = job.status;
  if (st === "waiting_external_ffmpeg") return "Waiting for other ffmpeg";
  if (st === "queued" && job.queue_position != null) {
    return `In queue (#${job.queue_position})`;
  }
  if (st === "encoding") return "Encoding now";
  if (st === "paused") return `Paused at ${fmtPct(job.encode_percent)}`;
  if (st === "uploading") return "Uploading";
  return st.replace(/_/g, " ");
}

function jobRowClass(job) {
  const st = job.status;
  if (st === "ready") return "state-ready";
  if (st === "encoding") return "state-encoding";
  if (st === "waiting_external_ffmpeg") return "state-waiting";
  if (st === "queued") return "state-queued";
  if (st === "uploading") return "state-uploading";
  if (st === "paused") return "state-paused";
  if (st === "failed") return "state-failed";
  if (st === "cancelled") return "state-cancelled";
  return "";
}

function renderJobItem(job) {
  const div = document.createElement("div");
  div.className = `job-item ${jobRowClass(job)}`;
  const inp = job.input_bytes || job.upload_bytes || 0;
  const out = job.output_bytes || 0;
  let actions = "";
  if (job.status === "ready") {
    actions += `<a class="btn primary" href="/api/jobs/${job.id}/download">Download</a>`;
  }
  if (job.can_resume) {
    actions += `<button type="button" class="btn primary" data-resume="${job.id}">Resume</button>`;
  } else if (job.can_run_first) {
    actions += `<button type="button" class="btn primary" data-run-first="${job.id}">Run this one first</button>`;
  } else if (canPickRunFirst && job.status === "queued" && parkedSlotsFull) {
    actions += `<button type="button" class="btn primary disabled" disabled title="Two files already paused — resume or cancel one first">Run this one first</button>`;
  } else if (canPickRunFirst && job.pause_slot_lost) {
    actions += `<span class="meta slot-lost">Pause lost — cancel to continue</span>`;
  }
  if (["uploading", "queued", "waiting_external_ffmpeg", "encoding", "paused"].includes(job.status)) {
    actions += `<button type="button" class="btn danger" data-cancel="${job.id}">Cancel</button>`;
  }
  actions += `<button type="button" class="btn ghost" data-delete="${job.id}">Delete</button>`;

  let err = "";
  if (job.error) {
    const pct = job.failed_at_percent != null ? ` at ${fmtPct(job.failed_at_percent)}` : "";
    err = `<p class="err">${escapeHtml(job.error)}${pct}</p>`;
  }

  let barHtml = "";
  if (job.status === "encoding" || job.status === "waiting_external_ffmpeg" || job.status === "paused") {
    const w = job.status === "waiting_external_ffmpeg" ? 0 : job.encode_percent;
    barHtml = `<div class="bar thin"><div class="fill encode" style="width:${Math.min(100, w)}%"></div></div>`;
  }

  const badgeClass = job.status;
  const badgeText = statusLabel(job);

  let metaExtra = "";
  if (job.status === "encoding") {
    metaExtra = ` · ${fmtPct(job.encode_percent)} ${etaEncode(job)}`;
  } else if (job.status === "queued") {
    metaExtra = job.queue_position ? ` · position ${job.queue_position} in line` : "";
  }

  div.innerHTML = `
    <div class="row">
      <span class="fname">${escapeHtml(job.original_name)}</span>
      <span class="badge ${badgeClass}">${escapeHtml(badgeText)}</span>
    </div>
    ${barHtml}
    <p class="meta">${fmtGb(inp)}${out ? " → " + fmtGb(out) : ""} · ${encoderLabel(job.encoder || "x265")} · ${expiresIn(job.expires_at)}${metaExtra}</p>
    ${err}
    <div>${actions}</div>`;

  div.querySelector("[data-delete]")?.addEventListener("click", () => deleteJob(job.id));
  div.querySelector("[data-cancel]")?.addEventListener("click", () => cancelJob(job.id));
  div.querySelector("[data-run-first]")?.addEventListener("click", () => runFirstJob(job.id));
  div.querySelector("[data-resume]")?.addEventListener("click", () => runFirstJob(job.id));

  return div;
}

function scheduleRefresh() {
  if (refreshTimer) return;
  refreshTimer = setTimeout(() => {
    refreshTimer = null;
    refreshList().catch(() => {});
  }, 500);
}

function updateEncodePoll(jobs) {
  const active = jobs.some((j) =>
    ["encoding", "waiting_external_ffmpeg", "queued", "uploading", "paused"].includes(j.status)
  ) || pipelineFrozen;
  if (active && !encodePollTimer) {
    encodePollTimer = setInterval(() => refreshList().catch(() => {}), 2000);
  } else if (!active && encodePollTimer) {
    clearInterval(encodePollTimer);
    encodePollTimer = null;
  }
}

function escapeHtml(s) {
  const d = document.createElement("div");
  d.textContent = s;
  return d.innerHTML;
}

async function refreshList() {
  await refreshSystem().catch(() => {});
  const { jobs } = await api("/api/files");
  const list = $("jobList");
  list.innerHTML = "";
  $("emptyList").classList.toggle("hidden", jobs.length > 0);
  for (const job of jobs) {
    list.appendChild(renderJobItem(job));
  }
  updateEncodePoll(jobs);
}

async function cancelJob(id) {
  if (!confirm("Cancel this job?")) return;
  await api(`/api/jobs/${id}/cancel`, { method: "POST" });
  refreshList();
}

async function pauseAllEncoding() {
  try {
    await api("/api/pipeline/pause", { method: "POST" });
    await refreshSystem();
    refreshList();
  } catch (err) {
    alert(err.message || "Could not pause encoding");
  }
}

async function runFirstJob(id) {
  try {
    await api(`/api/jobs/${id}/run-first`, { method: "POST" });
    await refreshSystem();
    refreshList();
  } catch (err) {
    alert(err.message || "Could not start this job");
  }
}

async function deleteJob(id) {
  if (!confirm("Delete input and all files for this job?")) return;
  await api(`/api/jobs/${id}`, { method: "DELETE" });
  refreshList();
}

function ensureUploadRow(localId, fileName) {
  const queue = $("uploadQueue");
  queue.classList.remove("hidden");
  const row = document.createElement("div");
  row.className = "upload-row";
  row.dataset.localId = localId;
  row.innerHTML = `
    <p class="fname">${escapeHtml(fileName)}</p>
    <div class="bar"><div class="fill"></div></div>
    <p class="meta upload-meta">Waiting…</p>`;
  queue.appendChild(row);
  return row;
}

async function uploadFile(file, localId) {
  const row = clientUploadQueue.find((x) => x.id === localId)?.row;
  const bar = row?.querySelector(".fill");
  const metaEl = row?.querySelector(".upload-meta");
  const total = file.size;
  const { job: created } = await api("/api/jobs", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      filename: file.name,
      total_bytes: total,
      encoder: selectedEncoder(),
    }),
  });
  const jobId = created.id;
  let offset = 0;
  const t0 = Date.now();
  while (offset < total) {
    const chunk = file.slice(offset, offset + CHUNK);
    const buf = await chunk.arrayBuffer();
    const resp = await fetch(`/api/jobs/${jobId}/upload`, {
      method: "PATCH",
      headers: { "upload-offset": String(offset) },
      body: buf,
    });
    if (!resp.ok) {
      const j = await resp.json().catch(() => ({}));
      throw new Error(j.detail || "Upload failed");
    }
    offset += buf.byteLength;
    const pct = (offset / total) * 100;
    if (bar) bar.style.width = pct + "%";
    const elapsed = (Date.now() - t0) / 1000;
    const bps = offset / Math.max(elapsed, 0.1);
    const left = (total - offset) / bps;
    const eta = left > 60 ? `~${Math.round(left / 60)} min left` : `~${Math.round(left)}s left`;
    if (metaEl) {
      metaEl.textContent = `Uploading ${fmtPct(pct)} · ${fmtGb(offset)} / ${fmtGb(total)} · ${eta}`;
    }
  }
  await api(`/api/jobs/${jobId}/finalize`, { method: "POST" });
  if (row) {
    row.classList.add("done");
    if (metaEl) metaEl.textContent = "Upload complete — queued for encoding";
    if (bar) bar.style.width = "100%";
  }
  scheduleRefresh();
}

async function drainUploadQueue() {
  if (uploadWorkerRunning) return;
  uploadWorkerRunning = true;
  while (clientUploadQueue.length > 0) {
    const next = clientUploadQueue[0];
    try {
      await uploadFile(next.file, next.id);
    } catch (err) {
      next.row.classList.add("error");
      const metaEl = next.row.querySelector(".upload-meta");
      if (metaEl) metaEl.textContent = err.message || "Upload failed";
    }
    clientUploadQueue.shift();
  }
  uploadWorkerRunning = false;
  if ($("uploadQueue").children.length === 0) {
    $("uploadQueue").classList.add("hidden");
  }
  refreshList();
}

function enqueueFiles(fileList) {
  const files = Array.from(fileList).filter((f) => f.size > 0);
  if (!files.length) return;
  for (const file of files) {
    const localId = localJobId();
    const row = ensureUploadRow(localId, file.name);
    clientUploadQueue.push({ file, id: localId, row });
  }
  drainUploadQueue().catch((err) => alert(err.message));
}

const drop = $("dropZone");
const input = $("fileInput");

drop.addEventListener("click", () => input.click());
drop.addEventListener("dragover", (e) => e.preventDefault());
drop.addEventListener("drop", (e) => {
  e.preventDefault();
  enqueueFiles(e.dataTransfer.files);
});
input.addEventListener("change", () => {
  enqueueFiles(input.files);
  input.value = "";
});

$("pauseAllBtn").addEventListener("click", () => {
  pauseAllEncoding().catch((err) => alert(err.message));
});

setInterval(() => {
  refreshSystem().catch(() => {});
  if (!encodePollTimer) refreshList().catch(() => {});
}, 5000);
refreshSystem();
refreshList();