/* 配额演练台前端逻辑 */
const STATUS_TEXT = { running: "推进中", stuck: "走不下去", done: "已完成" };

let simId = null;
let lastState = null;

const $ = (sel) => document.querySelector(sel);
const toast = (msg, kind = "err") => {
  const el = $("#toast");
  el.textContent = msg;
  el.className = `toast ${kind === "info" ? "info" : ""}`;
  clearTimeout(toast._t);
  toast._t = setTimeout(() => el.classList.add("hidden"), 4000);
};

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || `请求失败 (${res.status})`);
  return data;
}

// ---------- 创建演练 ----------
$("#config-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(e.target);
  const body = Object.fromEntries(fd.entries());
  try {
    const state = await api("/api/simulations", {
      method: "POST",
      body: JSON.stringify(body),
    });
    simId = state.id;
    lastState = state;
    $("#dashboard").classList.remove("hidden");
    $("#new-quota").value = state.config.quota;
    render(state);
    $("#dashboard").scrollIntoView({ behavior: "smooth" });
  } catch (err) {
    toast(err.message);
  }
});

// ---------- 控制按钮 ----------
$("#btn-step").addEventListener("click", async () => {
  if (!simId) return;
  try { render(await api(`/api/simulations/${simId}/steps`, { method: "POST" })); }
  catch (err) { toast(err.message); }
});

$("#btn-run").addEventListener("click", async () => {
  if (!simId) return;
  try { render(await api(`/api/simulations/${simId}/run`, { method: "POST", body: "{}" })); }
  catch (err) { toast(err.message); }
});

$("#btn-reset").addEventListener("click", () => {
  simId = null;
  lastState = null;
  $("#dashboard").classList.add("hidden");
  $("#config-card").scrollIntoView({ behavior: "smooth" });
});

$("#quota-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  if (!simId) return;
  const quota = Number($("#new-quota").value);
  try {
    const state = await api(`/api/simulations/${simId}/quota`, {
      method: "POST",
      body: JSON.stringify({ quota }),
    });
    render(state);
    toast(
      state.status === "running" && lastState && lastState.status === "stuck"
        ? "配额已调整，阻塞解除，演练继续" : "配额已调整（时钟未推进）",
      "info"
    );
  } catch (err) {
    toast(err.message);
  }
});

// ---------- 渲染 ----------
function render(state) {
  lastState = state;

  // 横幅
  const badge = $("#status-badge");
  badge.textContent = STATUS_TEXT[state.status] || state.status;
  badge.className = `badge ${state.status}`;
  $("#status-reason").textContent = state.reason || "";

  // 指标
  $("#m-tick").textContent = state.time;
  $("#m-occ").textContent = `${state.occupancy}/${state.quota}`;
  $("#m-serve").textContent = state.serving;
  $("#m-start").textContent = state.starting;
  $("#m-term").textContent = state.terminating;
  $("#m-wait").textContent = state.total_wait_ticks;

  // 按钮可用性
  const finished = state.status === "done";
  $("#btn-step").disabled = finished;
  $("#btn-run").disabled = finished;

  renderPods(state.steps[state.steps.length - 1].pods);
  renderTable(state.steps);
}

function renderPods(pods) {
  const box = $("#pods");
  box.innerHTML = "";
  for (const p of pods) {
    const div = document.createElement("div");
    div.className = `pod ${p.phase} ${p.generation}`;
    const phaseText = {
      ready: "● 就绪接流量",
      starting: "◐ 启动中（不接流量）",
      terminating: "○ 退出中（占名额）",
    }[p.phase] || p.phase;
    div.innerHTML = `
      <div class="pid">${p.pod_id}</div>
      <div class="gen">${p.generation === "new" ? "新版本" : "旧版本"}</div>
      <div class="phase">${phaseText}</div>`;
    box.appendChild(div);
  }
}

function renderTable(steps) {
  const tbody = $("#steps-table tbody");
  tbody.innerHTML = "";
  const latestTick = steps[steps.length - 1].tick;
  for (const s of steps) {
    const tr = document.createElement("tr");
    if (s.status === "stuck") tr.classList.add("row-stuck");
    if (s.status === "done") tr.classList.add("row-done");
    if (s.tick === latestTick) tr.classList.add("row-latest");
    tr.innerHTML = `
      <td>${s.tick}</td>
      <td>${s.quota}</td>
      <td>${s.occupancy}</td>
      <td>${s.serving}</td>
      <td>${s.starting}</td>
      <td>${s.terminating}</td>
      <td>${s.new_created}</td>
      <td class="${s.wait_consecutive > 0 ? "wait-cell" : ""}">${s.wait_consecutive}</td>
      <td><span class="pill ${s.status}">${STATUS_TEXT[s.status] || s.status}</span></td>
      <td class="events">${(s.events || []).map(esc).join("<br>")}${
        s.status === "stuck" && s.reason ? `<br><b>${esc(s.reason)}</b>` : ""
      }</td>`;
    tbody.appendChild(tr);
  }
  tbody.parentElement.parentElement.scrollTop = tbody.parentElement.scrollHeight;
}

function esc(str) {
  return String(str).replace(/[&<>"]/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
}
