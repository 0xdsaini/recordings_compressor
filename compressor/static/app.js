const CHUNK = 16 * 1024 * 1024;
let activeJobId = null;
let uploadEs = null;

const $ = (id) => document.getElementById(id);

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
  const remaining = (100 - job.encode_percent) / 100;
  const durGuess = job.encode_percent > 0 ? remaining / (job.encode_percent / 100) : null;
  if (durGuess == null) return "";
  const sec = durGuess * (100 / Math.max(job.speed_x, 0.1)) * (job.encode_percent / 100);
  const m = Math.round(sec / 60);
  if (m < 1) return "ETA < 1 min";
  return `ETA ~${m} min`;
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
  $("pausedBanner").classList.toggle("hidden", !s.paused);
  return s;
}

function statusLabel(st) {
  if (st === "waiting_external_ffmpeg") return "Waiting for other ffmpeg on this PC…";
  return st.replace(/_/g, " ");
}

function renderJobItem(job) {
  const div = document.createElement("div");
  div.className = "job-item";
  const inp = job.input_bytes || job.upload_bytes || 0;
  const out = job.output_bytes || 0;
  let actions = "";
  if (job.status === "ready") {
    actions += `<a class="btn primary" href="/api/jobs/${job.id}/download">Download</a>`;
  }
  if (["uploading", "queued", "waiting_external_ffmpeg", "encoding"].includes(job.status)) {
    actions += `<button type="button" class="btn danger" data-cancel="${job.id}">Cancel</button>`;
  }
  actions += `<button type="button" class="btn ghost" data-delete="${job.id}">Delete</button>`;
  let err = "";
  if (job.error) {
    const pct = job.failed_at_percent != null ? ` at ${fmtPct(job.failed_at_percent)}` : "";
    err = `<p class="err">${job.error}${pct}</p>`;
  }
  const prog =
    job.status === "encoding" || job.status === "waiting_external_ffmpeg"
      ? ` · ${fmtPct(job.encode_percent)} ${etaEncode(job)}`
      : "";
  div.innerHTML = `
    <div class="row">
      <span class="fname">${escapeHtml(job.original_name)}</span>
      <span class="badge ${job.status}">${job.status}</span>
    </div>
    <p class="meta">${fmtGb(inp)}${out ? " → " + fmtGb(out) : ""} · ${expiresIn(job.expires_at)}${prog}</p>
    ${err}
    <div>${actions}</div>`;
  div.querySelector("[data-delete]")?.addEventListener("click", () => deleteJob(job.id));
  div.querySelector("[data-cancel]")?.addEventListener("click", () => cancelJob(job.id));
  return div;
}

function escapeHtml(s) {
  const d = document.createElement("div");
  d.textContent = s;
  return d.innerHTML;
}

async function refreshList() {
  const { jobs } = await api("/api/files");
  const list = $("jobList");
  list.innerHTML = "";
  $("emptyList").classList.toggle("hidden", jobs.length > 0);
  let track = null;
  for (const job of jobs) {
    list.appendChild(renderJobItem(job));
    if (["uploading", "queued", "waiting_external_ffmpeg", "encoding"].includes(job.status)) {
      track = job;
    }
  }
  updateActivePanel(track);
}

function updateActivePanel(job) {
  const panel = $("activePanel");
  if (!job) {
    panel.classList.add("hidden");
    return;
  }
  panel.classList.remove("hidden");
  $("activeName").textContent = job.original_name;
  $("activeStatus").textContent = statusLabel(job.status) + (job.attempt ? ` (attempt ${job.attempt}/3)` : "");
  $("encodeBar").style.width = fmtPct(job.encode_percent);
  $("activeMeta").textContent =
    (job.status === "encoding" ? fmtPct(job.encode_percent) + " " + etaEncode(job) : statusLabel(job.status));
  activeJobId = job.id;
  $("cancelBtn").onclick = () => cancelJob(job.id);
  subscribeEvents(job.id);
}

function subscribeEvents(jobId) {
  if (uploadEs) return;
  if (window._sseJob === jobId && window._sse) return;
  window._sse?.close();
  window._sseJob = jobId;
  window._sse = new EventSource(`/api/jobs/${jobId}/events`);
  window._sse.onmessage = (ev) => {
    const data = JSON.parse(ev.data);
    if (data.gone) {
      window._sse.close();
      window._sse = null;
      refreshList();
      return;
    }
    if (data.job) {
      updateActivePanel(data.job);
      refreshList();
    }
  };
}

async function cancelJob(id) {
  if (!confirm("Cancel this job?")) return;
  await api(`/api/jobs/${id}/cancel`, { method: "POST" });
  refreshList();
}

async function deleteJob(id) {
  if (!confirm("Delete input and all files for this job?")) return;
  await api(`/api/jobs/${id}`, { method: "DELETE" });
  refreshList();
}

async function uploadFile(file) {
  const total = file.size;
  const { job: created } = await api("/api/jobs", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ filename: file.name, total_bytes: total }),
  });
  const jobId = created.id;
  $("uploadPanel").classList.remove("hidden");
  $("uploadName").textContent = file.name;
  let offset = 0;
  const t0 = Date.now();
  while (offset < total) {
    const chunk = file.slice(offset, offset + CHUNK);
    const buf = await chunk.arrayBuffer();
    await fetch(`/api/jobs/${jobId}/upload`, {
      method: "PATCH",
      headers: { "upload-offset": String(offset) },
      body: buf,
    }).then((r) => {
      if (!r.ok) throw new Error("Upload failed");
      return r.json();
    });
    offset += buf.byteLength;
    const pct = (offset / total) * 100;
    $("uploadBar").style.width = pct + "%";
    const elapsed = (Date.now() - t0) / 1000;
    const bps = offset / Math.max(elapsed, 0.1);
    const left = (total - offset) / bps;
    const eta = left > 60 ? `~${Math.round(left / 60)} min left` : `~${Math.round(left)}s left`;
    $("uploadMeta").textContent = `${fmtPct(pct)} · ${fmtGb(offset)} / ${fmtGb(total)} · ${eta}`;
  }
  await api(`/api/jobs/${jobId}/finalize`, { method: "POST" });
  $("uploadPanel").classList.add("hidden");
  $("uploadBar").style.width = "0%";
  refreshList();
}

const drop = $("dropZone");
const input = $("fileInput");

drop.addEventListener("click", () => input.click());
drop.addEventListener("dragover", (e) => {
  e.preventDefault();
});
drop.addEventListener("drop", (e) => {
  e.preventDefault();
  const f = e.dataTransfer.files[0];
  if (f) uploadFile(f).catch((err) => alert(err.message));
});
input.addEventListener("change", () => {
  const f = input.files[0];
  if (f) uploadFile(f).catch((err) => alert(err.message));
  input.value = "";
});

setInterval(() => {
  refreshSystem().catch(() => {});
  refreshList().catch(() => {});
}, 4000);
refreshSystem();
refreshList();