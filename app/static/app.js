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
  await applyQuota(quota);
});

// 采用诊断给出的最低配额：填入输入框并立即调额（不推进时钟，诊断当拍刷新）
$("#btn-adopt-quota").addEventListener("click", async () => {
  const q = Number($("#btn-adopt-quota").dataset.quota);
  if (!simId || !Number.isInteger(q) || q < 1) return;
  $("#new-quota").value = q;
  await applyQuota(q);
});

async function applyQuota(quota) {
  if (!simId) return;
  const wasStuck = lastState ? lastState.status === "stuck" : false;
  try {
    const state = await api(`/api/simulations/${simId}/quota`, {
      method: "POST",
      body: JSON.stringify({ quota }),
    });
    render(state);
    const d = state.diagnosis || {};
    if (state.status === "running" && wasStuck) {
      toast(`配额已调整为 ${quota}，阻塞解除，演练继续（诊断已当拍刷新）`, "info");
    } else if (state.status === "stuck") {
      toast(
        (d.advice && d.advice.quota && d.advice.quota > quota)
          ? `配额 ${quota} 仍不足以腾出名额，诊断建议至少 ${d.advice.quota}`
          : `配额已调整为 ${quota}（时钟未推进），诊断已刷新`,
        "err",
      );
    } else {
      toast(`配额已调整为 ${quota}（时钟未推进），诊断已刷新`, "info");
    }
  } catch (err) {
    toast(err.message);
  }
}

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
  renderDiagnosis(state.diagnosis);
}

// ---------- 发布诊断（影子投影） ----------
const DIAG_KIND_TEXT = {
  done: "已完成",
  blocked: "卡住 · 需调额",
  cap: "已到步数上限",
  cap_forecast: "步数上限预警",
  cap_forecast_block: "上限先于卡点",
  will_block: "预计将卡配额",
  on_track: "推进正常",
  running: "推进中",
};

function etaCard(key, eta) {
  const titles = {
    create: "下一次新建 Pod",
    terminate: "下一次旧 Pod 开始退出",
    complete: "发布完成",
  };
  if (!eta || !eta.available) {
    return `
      <div class="eta-card eta-na">
        <div class="eta-label">${titles[key] || key}</div>
        <div class="eta-value eta-dash">—</div>
        <div class="eta-text eta-reason">${esc((eta && eta.reason) || "暂不可预测")}</div>
      </div>`;
  }
  const capLate = eta.within_cap === false;
  return `
    <div class="eta-card eta-ok">
      <div class="eta-label">${titles[key] || eta.label || key}</div>
      <div class="eta-value">还需 <b>${eta.in_ticks}</b> 拍</div>
      <div class="eta-at">第 ${eta.at_tick} 拍${capLate ? '<span class="eta-late">（超出最大步数）</span>' : ""}</div>
      <div class="eta-text" title="${esc(eta.text || "")}">${esc(eta.text || "")}</div>
    </div>`;
}

function renderDiagnosis(d) {
  const tag = $("#diag-kind-tag");
  const headline = $("#diag-headline");
  if (!d) {
    tag.textContent = "—";
    tag.className = "diag-kind-tag";
    headline.textContent = "暂无诊断数据。";
    $("#diag-eta").innerHTML = "";
    $("#diag-flight").innerHTML = "";
    $("#diag-advice").classList.add("hidden");
    $("#diag-cap").classList.add("hidden");
    $("#diag-milestones").innerHTML = "";
    return;
  }

  tag.textContent = DIAG_KIND_TEXT[d.kind] || d.kind;
  tag.className = `diag-kind-tag kind-${d.kind}`;
  headline.textContent = d.headline || "";
  headline.className = `diag-headline kind-${d.kind}`;

  const eta = d.eta || {};
  $("#diag-eta").innerHTML = ["create", "terminate", "complete"]
    .map((k) => etaCard(k, eta[k]))
    .join("");

  // 当前在途 Pod 的倒计时（真实状态，非投影）
  const flight = [];
  for (const p of (d.in_flight && d.in_flight.starting) || []) {
    flight.push(`<span class="flight-chip starting">◐ ${esc(p.pod_id)} 启动中 · 还需 ${p.remaining_ticks} 拍就绪</span>`);
  }
  for (const p of (d.in_flight && d.in_flight.terminating) || []) {
    flight.push(`<span class="flight-chip terminating">○ ${esc(p.pod_id)} 退出中 · 还需 ${p.remaining_ticks} 拍彻底退出并释放名额</span>`);
  }
  $("#diag-flight").innerHTML = flight.join("");

  // 最低配额建议（投影验证）
  const advBox = $("#diag-advice");
  const adv = d.advice;
  if (adv && Number.isInteger(adv.quota)) {
    advBox.classList.remove("hidden");
    const atNow = adv.blocked_tick === d.as_of_tick;
    const verified = adv.verified
      ? `已用影子演练验证：调到 ${adv.quota} 后可跑到发布完成` +
        (adv.ticks_after_block != null ? `（卡点后约再 ${adv.ticks_after_block} 拍，第 ${adv.completes_at_tick} 拍完成）` : "。")
      : "自动验证未通过，请尝试更大的配额";
    const nowNote = adv.applies_now_verified
      ? "（即使现在就采用该配额，投影也验证可直接跑完全程）"
      : "";
    $("#diag-advice-text").innerHTML = `
      <div class="advice-line">
        ${atNow ? "当前已卡在配额上" : `按当前配额投影，第 <b>${adv.blocked_tick}</b> 拍等完在途变化后仍会卡在配额`}：
        占用 <b>${adv.occupancy_at_block}</b>/${adv.current_quota}，
        接流量 ${adv.serving_at_block} 个、就绪下限 ${adv.min_ready}。
      </div>
      <div class="advice-line advice-quota">到那时能续跑并完成发布的最低配额：<b>${adv.quota}</b>
        （当前 ${adv.current_quota}）${nowNote}
      </div>
      <div class="advice-line advice-verified ${adv.verified ? "ok" : "bad"}">${esc(verified)}</div>`;
    const btn = $("#btn-adopt-quota");
    btn.textContent = `采用建议配额 ${adv.quota}`;
    btn.dataset.quota = String(adv.quota);
  } else {
    advBox.classList.add("hidden");
    $("#btn-adopt-quota").dataset.quota = "";
  }

  // 步数上限提示
  const capBox = $("#diag-cap");
  if (d.cap_notice) {
    capBox.classList.remove("hidden");
    capBox.textContent = d.cap_notice;
    capBox.className = `diag-cap ${d.kind === "cap" ? "cap-hard" : "cap-warn"}`;
  } else {
    capBox.classList.add("hidden");
    capBox.textContent = "";
  }

  // 投影里程碑（明确标注为预测）
  const ms = (d.milestones || []).slice(0, 40);
  $("#diag-milestones").innerHTML = ms.map((m) => `
    <li class="ms-item">
      <span class="ms-tick">第 ${m.at_tick} 拍 · 还需 ${m.in_ticks} 拍</span>
      <span class="ms-label ms-${m.kind}">${esc(m.label || m.kind)}</span>
      <span class="ms-text">${esc(m.text || "")}</span>
      ${m.within_cap === false ? '<span class="ms-late">超出最大步数上限</span>' : ""}
    </li>`).join("") || '<li class="ms-empty">当前没有可投影的后续里程碑。</li>';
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
