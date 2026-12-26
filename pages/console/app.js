/* Douyin Console v0.5.12 - 暗夜科技风前端逻辑 */
const API = "/api/plug/astrbot_plugin_douyin";
const $ = (id) => document.getElementById(id);

// AstrBot 面板用 sandbox iframe 打开插件页（缺 allow-same-origin）：
// fetch 被 CORS 拦截、localStorage 抛 SecurityError，唯一可靠通道是父窗口 bridge。
function getBridge(timeoutMs) {
  return new Promise((resolve) => {
    const b = window.AstrBotPluginPage;
    if (b) { resolve(b); return; }
    const deadline = Date.now() + (timeoutMs || 4000);
    const timer = setInterval(() => {
      const bb = window.AstrBotPluginPage;
      if (bb || Date.now() > deadline) {
        clearInterval(timer);
        resolve(bb || null);
      }
    }, 100);
  });
}

async function fetchFallback(path, options) {
  try {
    const resp = await fetch(`${API}${path}`, options);
    return resp.json().catch(() => ({}));
  } catch (e) {
    return {};
  }
}

async function api(path, options = {}) {
  const method = (options.method || "GET").toUpperCase();
  const qi = path.indexOf("?");
  const rawPath = qi !== -1 ? path.substring(0, qi) : path;
  // bridge 父窗口会拼成 /api/plug/{插件名}/{endpoint}，endpoint 不带前导斜杠
  const cleanPath = rawPath.replace(/^\/+/, "");
  const query = qi !== -1 ? path.substring(qi + 1) : "";
  const bridge = await getBridge(3000);
  if (bridge && typeof bridge.apiGet === "function") {
    try {
      let data;
      if (method === "POST") {
        let body = {};
        try { body = options.body ? JSON.parse(options.body) : {}; } catch (e) { body = {}; }
        data = await bridge.apiPost(cleanPath, body);
      } else {
        const params = {};
        if (query) new URLSearchParams(query).forEach((v, k) => { params[k] = v; });
        data = await bridge.apiGet(cleanPath, params);
      }
      return data || {};
    } catch (e) {
      if (!window.self || window.self === window.top) return fetchFallback(path, options);
      return {};
    }
  }
  return fetchFallback(path, options);
}

function post(path, body = {}) {
  return api(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

// ============ Toast ============
function toast(msg, type = "ok") {
  let box = document.getElementById("toast-box");
  if (!box) {
    box = document.createElement("div");
    box.id = "toast-box";
    document.body.appendChild(box);
  }
  const t = document.createElement("div");
  t.className = "toast " + type;
  t.textContent = msg;
  box.appendChild(t);
  requestAnimationFrame(() => t.classList.add("show"));
  setTimeout(() => {
    t.classList.remove("show");
    setTimeout(() => t.remove(), 320);
  }, 2400);
}

function copyText(text) {
  const ta = document.createElement("textarea");
  ta.value = text;
  ta.style.position = "fixed";
  ta.style.opacity = "0";
  document.body.appendChild(ta);
  ta.select();
  try {
    document.execCommand("copy");
    toast("已复制到剪贴板");
  } catch (e) {
    toast("复制失败，请手动选择", "warn");
  }
  ta.remove();
}

function btnLoading(btn, on, label) {
  if (!btn) return;
  if (on) {
    btn.dataset.label = btn.textContent;
    btn.disabled = true;
    btn.textContent = label || "处理中…";
  } else {
    btn.disabled = false;
    btn.textContent = btn.dataset.label || btn.textContent;
  }
}

// ============ 导航 ============
function switchPage(page) {
  document.querySelectorAll(".nav-item").forEach((n) => {
    n.classList.toggle("active", n.dataset.page === page);
  });
  document.querySelectorAll(".page").forEach((p) => {
    p.classList.toggle("active", p.id === "page-" + page);
  });
  window.scrollTo({ top: 0, behavior: "smooth" });
  if (page === "dms" && !convsLoaded) loadConversations();
  if (page === "settings") loadAccounts();
}

document.querySelectorAll(".nav-item").forEach((n) => {
  n.addEventListener("click", () => switchPage(n.dataset.page));
});
document.querySelectorAll(".quick-item").forEach((q) => {
  q.addEventListener("click", () => switchPage(q.dataset.go));
});

// ============ 状态 ============
let lastAuth = null;
async function refreshStatus(silent) {
  const st = await api("/status");
  if (!st || typeof st.authenticated !== "boolean") {
    if (!silent) toast("状态接口无响应", "err");
    return;
  }
  const auth = st.authenticated;
  // 登录态变化时提示
  if (lastAuth !== null && lastAuth !== auth) {
    toast(auth ? "抖音登录成功，登录态已保存" : "已退出抖音登录", auth ? "ok" : "warn");
    if (auth) hideQr();
  }
  lastAuth = auth;

  const pill = $("loginPill");
  pill.className = "login-pill " + (auth ? "ok" : "err");
  pill.innerHTML = '<span class="dot"></span>' + (auth ? "已登录" : "未登录");

  const stAuth = $("st-auth");
  stAuth.textContent = auth ? "在线" : "离线";
  stAuth.className = "stat-big " + (auth ? "ok" : "err");
  $("st-auth-tip").textContent = auth ? "登录态有效，免扫码" : "点击左侧「扫码登录」";

  $("st-listen").textContent = st.listening ? "监听中" : "已停止";
  $("st-listen").className = "stat-big " + (st.listening ? "cyan" : "warn");
  $("st-interval").textContent = st.poll_interval ?? 20;
  $("st-conv").textContent = st.conversations_tracked ?? 0;
  $("st-bridge").textContent = st.bridge_enabled ? "已联动" : "已关闭";
  $("st-bridge").className = "stat-big " + (st.bridge_enabled ? "ok" : "err");

  if (st.vision) {
    $("vision-tag").textContent = st.vision_provider || "auto";
    $("vision-tag").className = "tag cyan";
    $("vision-desc").textContent = st.vision;
  }
}

// ============ 配置 ============
async function loadConfig() {
  const cfg = await api("/config");
  if (!cfg || typeof cfg.poll_interval !== "number") return;
  $("sw-reply").checked = !!cfg.reply_enabled;
  $("in-share-pool").value = cfg.share_video_pool || "";
  $("sw-bridge").checked = !!cfg.bridge_enabled;
  $("sw-autostart").checked = !!cfg.auto_start;
  $("sw-videoauto").checked = !!cfg.video_auto_analyze;
  $("sw-imgauto").checked = !!cfg.image_auto_analyze;
  $("sw-imgconvert").checked = cfg.image_auto_convert !== false;
  $("in-interval").value = cfg.poll_interval;
  $("in-maxlen").value = cfg.max_reply_len;
  $("sel-provider").value = cfg.vision_provider || "auto";
  $("in-vision-key").value = cfg.vision_api_key || "";
  $("in-vision-base").value = cfg.vision_base_url || "";
  $("in-vision-model").value = cfg.vision_model || "";
  $("sw-nurture").checked = cfg.nurture_enabled !== false;
  $("in-nurture-duration").value = cfg.nurture_duration || 30;
  $("in-nurture-like").value = cfg.nurture_like_prob ?? 0.3;
  $("in-nurture-comment").value = cfg.nurture_comment_prob ?? 0.1;
  $("in-nurture-follow").value = cfg.nurture_follow_prob ?? 0.05;
  $("in-nurture-collect").value = cfg.nurture_collect_prob ?? 0.15;
  $("in-nurture-share").value = cfg.nurture_share_prob ?? 0.03;
  $("in-nurture-cats").value = cfg.nurture_categories || "";
  $("in-nurture-maxlike").value = cfg.nurture_max_likes || 50;
  $("in-nurture-maxcomment").value = cfg.nurture_max_comments || 15;
  $("in-nurture-maxfollow").value = cfg.nurture_max_follows || 8;
  $("in-nurture-maxcollect").value = cfg.nurture_max_collects || 20;
  loadCommentAutoSettings(cfg);
}

async function saveConfig() {
  const btn = $("btn-save-config");
  btnLoading(btn, true, "保存中…");
  const body = {
    reply_enabled: $("sw-reply").checked,
    share_video_pool: $("in-share-pool").value.trim(),
    bridge_enabled: $("sw-bridge").checked,
    auto_start: $("sw-autostart").checked,
    video_auto_analyze: $("sw-videoauto").checked,
    image_auto_analyze: $("sw-imgauto").checked,
    image_auto_convert: $("sw-imgconvert").checked,
    poll_interval: parseInt($("in-interval").value, 10) || 20,
    max_reply_len: parseInt($("in-maxlen").value, 10) || 500,
    vision_provider: $("sel-provider").value,
    vision_api_key: $("in-vision-key").value.trim(),
    vision_base_url: $("in-vision-base").value.trim(),
    vision_model: $("in-vision-model").value.trim(),
    nurture_enabled: $("sw-nurture").checked,
    nurture_duration: parseInt($("in-nurture-duration").value, 10) || 30,
    nurture_like_prob: parseFloat($("in-nurture-like").value) || 0.3,
    nurture_comment_prob: parseFloat($("in-nurture-comment").value) || 0.1,
    nurture_follow_prob: parseFloat($("in-nurture-follow").value) || 0.05,
    nurture_collect_prob: parseFloat($("in-nurture-collect").value) || 0.15,
    nurture_share_prob: parseFloat($("in-nurture-share").value) || 0.03,
    nurture_categories: $("in-nurture-cats").value.trim(),
    nurture_max_likes: parseInt($("in-nurture-maxlike").value, 10) || 50,
    nurture_max_comments: parseInt($("in-nurture-maxcomment").value, 10) || 15,
    nurture_max_follows: parseInt($("in-nurture-maxfollow").value, 10) || 8,
    nurture_max_collects: parseInt($("in-nurture-maxcollect").value, 10) || 20,
  };
  const res = await post("/config", body);
  btnLoading(btn, false);
  if (res && res.ok) {
    toast(res.message || "配置已保存");
    refreshStatus(true);
  } else {
    toast("保存失败", "err");
  }
}

// ============ 联动/风控 ============
async function loadLink() {
  const st = await api("/link_status");
  if (!st || st.ok === false) {
    toast("联动状态读取失败", "err");
    return;
  }
  const owner = $("lk-owner");
  if (!owner) return;
  owner.textContent = st.owner_sec_uid ? "已绑定" : "未绑定";
  $("lk-owner-tip").textContent = st.owner_sec_uid
    ? (st.owner_name ? "昵称：" + st.owner_name : st.owner_sec_uid)
    : "发「绑定主人」或填写 sec_uid";
  $("lk-owner-sec").value = st.owner_sec_uid || "";
  $("lk-owner-name").value = st.owner_name || "";
  $("lk-white-sec").value = (st.whitelist_sec_uids || []).join(", ");
  $("lk-white-name").value = (st.whitelist_names || []).join(", ");
  $("lk-paused").checked = !!st.paused;
  $("lk-daily").textContent =
    (st.daily_count || 0) + " / " + (st.daily_limit || 0);
  $("lk-limit").textContent = st.daily_limit || 0;
  $("lk-daily-limit").value = st.daily_limit || 20;
  $("lk-min-interval").value = st.min_interval || 0;
  $("lk-paused-state").textContent = st.paused ? "已暂停" : "运行中";
  $("lk-proxy").textContent = st.ladder_enabled ? "已开启" : "未开启";
  $("lk-proxy-tip").textContent = st.ladder_proxy || "ladder 未启用";
  $("lk-status-line").textContent =
    "回复开关：" + (st.reply_enabled ? "开" : "关") +
    "；轮询：" + (st.poll_interval || 0) + "s" +
    "；互通桥：" + (st.bridge_enabled ? "开" : "关") +
    (st.ladder_updated_at ? "；代理更新：" + st.ladder_updated_at : "");
}

async function saveLink() {
  const btn = $("btn-save-link");
  btnLoading(btn, true, "保存中…");
  const body = {
    owner_sec_uid: $("lk-owner-sec").value.trim(),
    owner_name: $("lk-owner-name").value.trim(),
    whitelist_sec_uids: $("lk-white-sec").value
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean),
    whitelist_names: $("lk-white-name").value
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean),
    paused: $("lk-paused").checked,
    daily_limit: parseInt($("lk-daily-limit").value, 10) || 20,
    min_interval: parseInt($("lk-min-interval").value, 10) || 0,
  };
  const res = await post("/link_save", body);
  btnLoading(btn, false);
  if (res && res.ok) {
    toast(res.message || "已保存");
    loadLink();
  } else {
    toast((res && res.message) || "保存失败", "err");
  }
}

const btnSaveLink = $("btn-save-link");
if (btnSaveLink) btnSaveLink.addEventListener("click", saveLink);
const btnRefreshLink = $("btn-refresh-link");
if (btnRefreshLink) btnRefreshLink.addEventListener("click", loadLink);

// ============ 扫码登录 ============
let qrPolling = false;
function showQr() {
  $("qr-overlay").classList.remove("hidden");
}
function hideQr() {
  $("qr-overlay").classList.add("hidden");
  qrPolling = false;
}

function showCookiePanel() {
  $("qr-loading").classList.add("hidden");
  $("qr-img").classList.add("hidden");
  $("qr-mask").classList.add("hidden");
  $("qr-confirm").classList.add("hidden");
  $("qr-cookie").classList.remove("hidden");
  $("qr-tip").textContent = "或者粘贴 Cookie 直接登录（绕过服务器 IP 风控）";
  $("qr-tip").style.color = "";
}
function hideCookiePanel() {
  $("qr-cookie").classList.add("hidden");
  $("qr-tip").textContent = "用抖音 App 扫一扫";
}

async function genQr() {
  const btn = $("btn-qr");
  btnLoading(btn, true, "生成中…");
  showQr();
  $("qr-loading").classList.remove("hidden");
  $("qr-img").classList.add("hidden");
  $("qr-mask").classList.add("hidden");
  $("qr-confirm").classList.add("hidden");
  $("qr-cookie").classList.add("hidden");
  $("qr-missing").classList.add("hidden");
  $("qr-tip").style.color = "";
  $("qr-tip").textContent = "正在生成二维码，首次打开抖音页面可能需要十几秒…";

  let res = null;
  try {
    res = await withTimeout(api("/qr"), 50000);
  } catch (e) {
    res = null;
  }
  btnLoading(btn, false);
  if (res && res.ok && res.image) {
    $("qr-loading").classList.add("hidden");
    const img = $("qr-img");
    img.src = "data:image/png;base64," + res.image;
    img.classList.remove("hidden");
    $("qr-tip").textContent = res.tip || "用抖音 App 扫一扫";
    startQrPoll();
  } else if (res && res.already) {
    $("qr-loading").classList.add("hidden");
    $("qr-confirm").classList.remove("hidden");
    $("qr-tip").textContent = "当前账号已登录";
    refreshStatus(true);
  } else {
    const msg = (res && res.message) || "生成超时或接口无响应，请重试";
    $("qr-loading").classList.add("hidden");
    $("qr-img").classList.add("hidden");
    $("qr-tip").textContent = "生成失败：" + msg;
    $("qr-tip").style.color = "var(--red)";
    // 二维码未出现：显示引导提示 + 跳转远程浏览器按钮
    if (res && res.need_browser) {
      $("qr-missing-desc").textContent = "检测到服务器浏览器环境缺失，正在为你准备自动安装…";
      checkDeps();
    } else {
      $("qr-missing-desc").textContent = "页面可能被风控拦截，或需要手动操作验证滑块/验证码";
    }
    $("qr-missing").classList.remove("hidden");
  }
}

// ============ 浏览器依赖检测 / 自动安装 ============
let depsChecked = false;
async function checkDeps() {
  if (depsChecked) return;
  depsChecked = true;
  const d = await api("/deps");
  if (!d || typeof d.ok !== "boolean") return;
  if (d.ok) return;
  const tip = $("st-auth-tip");
  if (tip) {
    tip.textContent = "浏览器依赖缺失，点击左下角自动安装";
    tip.style.color = "var(--red)";
  }
  const pill = $("loginPill");
  if (pill) {
    pill.className = "login-pill warn";
    pill.innerHTML = '<span class="dot"></span>依赖缺失';
  }
  if (d.installing) return;
  // 自动触发安装
  toast("检测到浏览器依赖缺失，开始自动安装…", "warn");
  await post("/deps");
  pollDeps();
}

async function pollDeps() {
  // 每 5 秒查一次安装状态，完成后刷新状态
  let tries = 0;
  const timer = setInterval(async () => {
    tries++;
    const d = await api("/deps");
    if (!d) return;
    if (d.ok || d.installing === false) {
      clearInterval(timer);
      if (d.ok) {
        toast("浏览器依赖安装完成", "ok");
        refreshStatus(true);
      } else if (tries > 12) {
        toast("依赖安装失败，请查看服务器日志", "err");
      }
    }
  }, 5000);
}

function withTimeout(promise, ms) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("timeout")), ms);
    promise.then(
      (v) => { clearTimeout(timer); resolve(v); },
      (e) => { clearTimeout(timer); reject(e); }
    );
  });
}

function startQrPoll() {
  qrPolling = true;
  const mask = $("qr-mask");
  const maskText = $("qr-mask-text");
  const timer = setInterval(async () => {
    if (!qrPolling) { clearInterval(timer); return; }
    const st = await api("/status");
    if (st && st.authenticated) {
      clearInterval(timer);
      mask.classList.remove("hidden");
      maskText.textContent = "登录成功，登录态已保存";
      setTimeout(hideQr, 1200);
      refreshStatus(true);
    }
  }, 2000);
}

// ============ 退出登录 ============
async function doLogout() {
  const btn = $("btn-logout");
  btnLoading(btn, true, "退出中…");
  const res = await post("/logout");
  btnLoading(btn, false);
  if (res && res.ok) {
    toast(res.message || "已退出登录");
    refreshStatus(true);
  } else {
    toast("退出失败", "err");
  }
}

// ============ 搜索 ============
async function doSearch() {
  const kw = $("search-input").value.trim();
  if (!kw) { toast("请输入关键词", "warn"); return; }
  const box = $("search-result");
  box.innerHTML = '<div class="empty-hint">搜索中…</div>';
  const btn = $("btn-search");
  btnLoading(btn, true, "搜索中…");
  const res = await api("/search?kw=" + encodeURIComponent(kw) + "&n=10");
  btnLoading(btn, false);
  const list = (res && res.results) || [];
  if (!list.length) {
    box.innerHTML = '<div class="empty-hint">没有搜到结果，换个关键词试试</div>';
    return;
  }
  box.innerHTML = list.map((v) => {
    const title = escapeHtml(v.title || "（无标题）");
    const author = escapeHtml(v.author || "");
    const link = escapeHtml(v.link || "#");
    return `<div class="result-card">
      <div class="rc-thumb">🎬 抖音视频</div>
      <div class="rc-body">
        <div class="rc-title">${title}</div>
        <div class="rc-meta"><span>${author}</span><a class="rc-link" href="${link}" target="_blank" rel="noopener">打开 ↗</a></div>
      </div>
    </div>`;
  }).join("");
}

// ============ 热榜 ============
async function loadHot() {
  const box = $("hot-list");
  box.innerHTML = '<div class="empty-hint">加载中…</div>';
  const btn = $("btn-hot-refresh");
  btnLoading(btn, true, "刷新中…");
  const res = await api("/hot?n=10");
  btnLoading(btn, false);
  const list = (res && res.hot) || [];
  if (!list.length) {
    box.innerHTML = '<div class="empty-hint">热榜抓取失败，可能页面结构变动</div>';
    return;
  }
  box.innerHTML = list.map((h, i) => {
    const rank = h.rank || i + 1;
    const title = escapeHtml(h.title || "");
    const heat = h.hot_value ? `<span class="hot-val">${escapeHtml(h.hot_value)}</span>` : "";
    return `<div class="hot-item">
      <div class="hot-rank">${rank}</div>
      <div class="hot-title">${title}</div>
      ${heat}
    </div>`;
  }).join("");
}

// ============ 视频解析 ============
async function parseVideo() {
  const url = $("video-input").value.trim();
  if (!url) { toast("请粘贴视频链接", "warn"); return; }
  const box = $("video-result");
  box.innerHTML = '<div class="empty-hint">解析中，请稍候…</div>';
  const btn = $("btn-video");
  btnLoading(btn, true, "解析中…");
  const res = await api("/video?url=" + encodeURIComponent(url));
  btnLoading(btn, false);
  if (!res || !res.title) {
    box.innerHTML = '<div class="empty-hint">解析失败：' + escapeHtml((res && res.message) || "链接无效或页面未加载") + '</div>';
    return;
  }
  const cover = res.cover
    ? `<img class="vc-cover" src="${escapeHtml(res.cover)}" alt="封面" onerror="this.style.display='none'">`
    : "";
  const vision = res.vision
    ? `<div class="vc-vision">👁 画面识别：${escapeHtml(res.vision)}</div>`
    : "";
  box.innerHTML = `<div class="video-card">${cover}
    <div class="vc-body">
      <div class="vc-title">🎬 ${escapeHtml(res.title)}</div>
      ${res.description ? `<div class="vc-desc">${escapeHtml(res.description)}</div>` : ""}
      ${vision}
      <div class="vc-actions">
        <a class="btn" href="${escapeHtml(res.video_url || url)}" target="_blank" rel="noopener">打开原视频 ↗</a>
        <button class="btn" id="vc-dl">解析无水印直链</button>
      </div>
    </div>
  </div>`;
  const dlBtn = $("vc-dl");
  if (dlBtn) {
    dlBtn.addEventListener("click", () => {
      const box2 = $("download-result");
      $("download-input").value = url;
      switchPage("download");
      parseDownload();
    });
  }
}

// ============ 视频抽帧识别 ============
async function parseVideoFrames() {
  const url = $("video-input").value.trim();
  if (!url) { toast("请粘贴视频链接", "warn"); return; }
  const box = $("video-frames-result");
  box.innerHTML = '<div class="empty-hint">下载视频、抽帧、识别中，可能 20-60 秒…</div>';
  const btn = $("btn-video-frames");
  btnLoading(btn, true, "识别中…");
  const res = await api("/video_frames?url=" + encodeURIComponent(url));
  btnLoading(btn, false);
  if (!res || !res.ok) {
    box.innerHTML = '<div class="empty-hint">抽帧识别失败：' + escapeHtml((res && res.message) || "未知错误") + '</div>';
    return;
  }
  const frames = (res.frames || []).map((src, i) =>
    `<img class="frame-thumb" src="${src}" alt="第${i + 1}帧" />`
  ).join("");
  box.innerHTML = `<div class="video-card">
    <div class="vc-body">
      <div class="vc-title">🎞 ${escapeHtml(res.title || "抖音视频")} · 抽帧识别</div>
      <div class="frame-grid">${frames}</div>
      <div class="vc-vision">${escapeHtml(res.analysis || "").replace(/\n/g, "<br>")}</div>
    </div>
  </div>`;
}

// ============ 下载直链 ============
async function parseDownload() {
  const url = $("download-input").value.trim();
  if (!url) { toast("请粘贴视频链接", "warn"); return; }
  const box = $("download-result");
  box.innerHTML = '<div class="empty-hint">解析直链中，请稍候…</div>';
  const btn = $("btn-download");
  btnLoading(btn, true, "解析中…");
  const res = await api("/download?url=" + encodeURIComponent(url));
  btnLoading(btn, false);
  if (!res || (!res.play_url && !res.video_url)) {
    box.innerHTML = '<div class="empty-hint">直链解析失败：' + escapeHtml((res && res.message) || "视频可能失效") + '</div>';
    return;
  }
  const dl = res.play_url || res.video_url || "";
  const cover = res.cover
    ? `<img class="vc-cover" src="${escapeHtml(res.cover)}" alt="封面" style="max-height:220px" onerror="this.style.display='none'">`
    : "";
  box.innerHTML = `<div class="video-card">${cover}
    <div class="vc-body">
      ${res.title ? `<div class="vc-title">${escapeHtml(res.title)}</div>` : ""}
      <div class="link-box copyable" data-copy="${escapeHtml(dl)}">${escapeHtml(dl)}</div>
      <div class="vc-actions">
        <a class="btn primary" href="${escapeHtml(dl)}" target="_blank" rel="noopener">下载视频 ⬇</a>
      </div>
    </div>
  </div>`;
  const lb = box.querySelector(".copyable");
  if (lb) lb.addEventListener("click", () => copyText(lb.dataset.copy));
}

// ============ 评论 ============
async function loadComments() {
  const url = $("comments-input").value.trim();
  if (!url) { toast("请粘贴视频链接", "warn"); return; }
  const box = $("comments-result");
  box.innerHTML = '<div class="empty-hint">抓取评论中…</div>';
  const btn = $("btn-comments");
  btnLoading(btn, true, "抓取中…");
  const res = await api("/comments?url=" + encodeURIComponent(url) + "&n=10");
  btnLoading(btn, false);
  const list = (res && res.comments) || [];
  if (!list.length) {
    box.innerHTML = '<div class="empty-hint">没抓到评论，可能视频无评论或页面加载失败</div>';
    return;
  }
  box.innerHTML = list.map((c) => {
    const content = escapeHtml(c.content || c.raw || "");
    return `<div class="comment-item">${content}</div>`;
  }).join("");
}

async function replyComment() {
  const videoUrl = $("reply-video").value.trim();
  const target = $("reply-target").value.trim();
  const text = $("reply-text").value.trim();
  const hint = $("reply-comment-status");
  if (!videoUrl || !target || !text) {
    toast("视频链接/评论关键词/回复内容都要填", "warn");
    return;
  }
  const btn = $("btn-reply-comment");
  btnLoading(btn, true, "回复中…");
  const res = await post("/reply_comment", {
    video_url: videoUrl,
    target_text: target,
    reply_text: text,
  });
  btnLoading(btn, false);
  const msg = (res && (res.message || res.error)) || "未知结果";
  if (hint) {
    hint.textContent = (res && res.dry_run ? "[dry-run] " : "") + msg;
  }
  toast(msg, res && res.ok ? "ok" : "err");
}

const btnReplyComment = $("btn-reply-comment");
if (btnReplyComment) {
  btnReplyComment.addEventListener("click", replyComment);
}

function loadCommentAutoSettings(cfg) {
  if (!$("cm-auto-enabled")) return;
  $("cm-auto-enabled").checked = !!cfg.comment_auto_reply_enabled;
  $("cm-auto-dry").checked = cfg.comment_auto_reply_dry_run !== false;
  $("cm-auto-videos").value = cfg.comment_monitor_videos || "";
  $("cm-auto-interval").value = cfg.comment_monitor_interval || 600;
  $("cm-auto-hour").value = cfg.comment_auto_reply_per_hour || 3;
  $("cm-auto-day").value = cfg.comment_auto_reply_per_day || 10;
  $("cm-auto-min").value = cfg.comment_auto_reply_delay_min || 60;
  $("cm-auto-max").value = cfg.comment_auto_reply_delay_max || 180;
  $("cm-auto-minlen").value = cfg.comment_auto_reply_min_chars || 2;
  $("cm-auto-maxlen").value = cfg.comment_auto_reply_max_chars || 60;
}

async function saveCommentAuto() {
  const btn = $("btn-save-comment-auto");
  const hint = $("cm-auto-status");
  btnLoading(btn, true, "保存中…");
  const body = {
    comment_monitor_videos: $("cm-auto-videos").value.trim(),
    comment_monitor_interval: parseInt($("cm-auto-interval").value, 10) || 600,
    comment_auto_reply_enabled: $("cm-auto-enabled").checked,
    comment_auto_reply_dry_run: $("cm-auto-dry").checked,
    comment_auto_reply_per_hour: parseInt($("cm-auto-hour").value, 10) || 3,
    comment_auto_reply_per_day: parseInt($("cm-auto-day").value, 10) || 10,
    comment_auto_reply_delay_min: parseInt($("cm-auto-min").value, 10) || 60,
    comment_auto_reply_delay_max: parseInt($("cm-auto-max").value, 10) || 180,
    comment_auto_reply_min_chars: parseInt($("cm-auto-minlen").value, 10) || 2,
    comment_auto_reply_max_chars: parseInt($("cm-auto-maxlen").value, 10) || 60,
  };
  const res = await post("/config", body);
  btnLoading(btn, false);
  if (res && res.ok) {
    if (hint) hint.textContent = "已保存；下一轮评论监控生效";
    toast("自动回评设置已保存");
  } else {
    if (hint) hint.textContent = (res && res.error) || "保存失败";
    toast("保存失败", "err");
  }
}

const btnSaveCommentAuto = $("btn-save-comment-auto");
if (btnSaveCommentAuto) {
  btnSaveCommentAuto.addEventListener("click", saveCommentAuto);
}

// ============ 用户主页 ============
async function loadUser() {
  const url = $("user-input").value.trim();
  if (!url) { toast("请输入用户链接或 UID", "warn"); return; }
  const box = $("user-result");
  box.innerHTML = '<div class="empty-hint">抓取用户资料中…</div>';
  const btn = $("btn-user");
  btnLoading(btn, true, "抓取中…");
  const res = await api("/user?url=" + encodeURIComponent(url));
  btnLoading(btn, false);
  const profile = (res && res.profile) || {};
  const works = (res && res.works) || [];
  if (!profile.nickname && !works.length) {
    box.innerHTML = '<div class="empty-hint">用户抓取失败：' + escapeHtml((res && res.message) || "链接无效") + '</div>';
    return;
  }
  const head = `<div class="user-head">
    <div class="user-avatar">👤</div>
    <div>
      <div class="user-name">${escapeHtml(profile.nickname || "未知用户")}</div>
      ${profile.signature ? `<div class="user-sig">${escapeHtml(profile.signature)}</div>` : ""}
      <div class="user-stats">
        ${profile.fans ? `<span>粉丝 <b>${escapeHtml(profile.fans)}</b></span>` : ""}
        ${profile.works ? `<span>作品 <b>${escapeHtml(profile.works)}</b></span>` : ""}
        ${profile.likes ? `<span>获赞 <b>${escapeHtml(profile.likes)}</b></span>` : ""}
      </div>
    </div>
  </div>`;
  let worksHtml = "";
  if (works.length) {
    worksHtml = `<div class="result-grid" style="margin-top:14px">` + works.map((w) => {
      const title = escapeHtml(w.title || "（无标题）");
      const likes = w.likes ? escapeHtml(w.likes) : "";
      const link = escapeHtml(w.link || "#");
      const thumb = w.cover
        ? `<img class="rc-thumb" src="${escapeHtml(w.cover)}" alt="" loading="lazy" onerror="this.outerHTML='<div class=rc-thumb>🎬</div>'">`
        : `<div class="rc-thumb">🎬</div>`;
      return `<div class="result-card">${thumb}
        <div class="rc-body">
          <div class="rc-title">${title}</div>
          <div class="rc-meta"><span>❤️ ${likes || "—"}</span><a class="rc-link" href="${link}" target="_blank" rel="noopener">打开 ↗</a></div>
        </div>
      </div>`;
    }).join("") + `</div>`;
  }
  box.innerHTML = head + worksHtml;
}

// ============ 我的主页 ============
let meTab = "post";
let meLoaded = false;

async function loadMyProfile() {
  const box = $("me-profile");
  box.innerHTML = '<div class="empty-hint">加载中…</div>';
  const res = await api("/me");
  const profile = (res && res.profile) || {};
  if (!profile.nickname) {
    box.innerHTML = '<div class="empty-hint">拉取失败：' + escapeHtml((res && res.message) || "可能未登录") + '</div>';
    $("me-tabs").style.display = "none";
    return;
  }
  const avatar = profile.avatar
    ? `<img class="user-avatar-img" src="${escapeHtml(profile.avatar)}" alt="" onerror="this.outerHTML='<div class=user-avatar>👤</div>'">`
    : `<div class="user-avatar">👤</div>`;
  box.innerHTML = `<div class="user-head">
    ${avatar}
    <div>
      <div class="user-name">${escapeHtml(profile.nickname)}</div>
      ${profile.signature ? `<div class="user-sig">${escapeHtml(profile.signature)}</div>` : ""}
      <div class="user-stats">
        ${profile.fans ? `<span>粉丝 <b>${escapeHtml(profile.fans)}</b></span>` : ""}
        ${profile.works ? `<span>作品 <b>${escapeHtml(profile.works)}</b></span>` : ""}
        ${profile.likes ? `<span>获赞 <b>${escapeHtml(profile.likes)}</b></span>` : ""}
        ${profile.sec_uid ? `<span>UID <b>${escapeHtml(profile.sec_uid)}</b></span>` : ""}
      </div>
    </div>
  </div>`;
  $("me-tabs").style.display = "flex";
  if (!meLoaded) { meLoaded = true; loadMyWorks(meTab); }
}

async function loadMyWorks(tab) {
  meTab = tab;
  document.querySelectorAll(".me-tab").forEach((t) => {
    t.classList.toggle("active", t.dataset.tab === tab);
  });
  const box = $("me-works");
  const tabName = { post: "作品", like: "点赞", favorite: "收藏" }[tab] || "作品";
  box.innerHTML = '<div class="empty-hint">加载' + tabName + '中…</div>';
  const res = await api("/me/works?tab=" + tab + "&n=18");
  const works = (res && res.works) || [];
  if (!works.length) {
    box.innerHTML = '<div class="empty-hint">' + tabName + '列表为空（' + escapeHtml((res && res.message) || "可能页面没加载出来") + '）</div>';
    return;
  }
  box.innerHTML = works.map((w) => {
    const title = escapeHtml(w.title || "（无标题）");
    const likes = w.likes ? escapeHtml(w.likes) : "";
    const link = escapeHtml(w.link || "#");
    const thumb = w.cover
      ? `<img class="rc-thumb" src="${escapeHtml(w.cover)}" alt="" loading="lazy" onerror="this.outerHTML='<div class=rc-thumb>🎬</div>'">`
      : `<div class="rc-thumb">🎬</div>`;
    return `<div class="result-card">${thumb}
      <div class="rc-body">
        <div class="rc-title">${title}</div>
        <div class="rc-meta"><span>❤️ ${likes || "—"}</span><a class="rc-link" href="${link}" target="_blank" rel="noopener">打开 ↗</a></div>
      </div>
    </div>`;
  }).join("");
}

async function loadMyActivity() {
  const box = $("me-activity");
  const res = await api("/activity");
  const st = (res && res.activity) || {};
  if (!st || !Object.keys(st).length) {
    box.innerHTML = '<div class="empty-hint">暂无主动行为记录（养号引擎未运行或未产生行为）</div>';
    return;
  }
  const lines = [];
  if (st.running !== undefined) lines.push(`<span>引擎状态 <b>${st.running ? "运行中" : "已停止"}</b></span>`);
  if (st.total !== undefined) lines.push(`<span>累计行为 <b>${escapeHtml(String(st.total))}</b></span>`);
  if (st.today !== undefined) lines.push(`<span>今日 <b>${escapeHtml(String(st.today))}</b></span>`);
  if (st.last_action !== undefined && st.last_action !== null) lines.push(`<span>最近 <b>${escapeHtml(String(st.last_action))}</b></span>`);
  const detail = (st.details && st.details.length) ? st.details.map((d) => {
    const t = escapeHtml(d.time || "");
    const a = escapeHtml(d.action || "");
    const u = escapeHtml(d.target || "");
    return `<div class="act-item">${t ? `<span class="act-time">${t}</span>` : ""} ${a}${u ? ` → ${u}` : ""}</div>`;
  }).join("") : "";
  box.innerHTML = `<div class="user-stats">${lines.join("") || "引擎未产生统计数据"}</div>${detail ? `<div class="act-list">${detail}</div>` : ""}`;
}

async function renameMe() {
  const cur = ($("me-profile").querySelector(".user-name") || {}).textContent || "";
  const newName = prompt("输入新昵称（最多 20 字）：", cur || "");
  if (!newName || !newName.trim()) return;
  if (newName.trim().length > 20) {
    toast("昵称最多 20 个字", "err");
    return;
  }
  const btn = $("btn-me-rename");
  btnLoading(btn, true, "改中…");
  const res = await post("/update_profile", { nickname: newName.trim() });
  btnLoading(btn, false);
  if (res && res.ok) {
    toast(res.message || "昵称已修改，重新抓取资料");
    meLoaded = false;
    loadMyProfile();
  } else {
    toast((res && res.message) || "改名失败", "err");
  }
}

function initMePage() {
  loadMyProfile();
  loadMyActivity();
  document.querySelectorAll(".me-tab").forEach((t) => {
    t.addEventListener("click", () => loadMyWorks(t.dataset.tab));
  });
  $("btn-me-rename").addEventListener("click", renameMe);
}

// ============ 私信 ============
let convsLoaded = false;
let convCache = [];
let currentConv = null;

async function loadConversations() {
  const list = $("dm-list");
  list.innerHTML = '<div class="empty-hint">加载中…</div>';
  const btn = $("btn-dms-refresh");
  btnLoading(btn, true, "刷新中…");
  const res = await api("/conversations?n=20");
  btnLoading(btn, false);
  const convs = (res && res.conversations) || [];
  convCache = convs;
  if (!convs.length) {
    list.innerHTML = '<div class="empty-hint">没有会话，确认已登录且私信页有数据</div>';
    convsLoaded = true;
    return;
  }
  list.innerHTML = convs.map((c, i) => {
    const name = escapeHtml(c.name || "未知会话");
    const last = escapeHtml(c.last || "暂无消息");
    return `<div class="dm-item" data-idx="${i}">
      <div class="dm-item-name">${name}</div>
      <div class="dm-item-last">${last}</div>
    </div>`;
  }).join("");
  list.querySelectorAll(".dm-item").forEach((it) => {
    it.addEventListener("click", () => {
      const conv = convCache[parseInt(it.dataset.idx, 10)];
      if (conv && conv.name) openChat(conv.name);
    });
  });
  convsLoaded = true;
}

async function openChat(name) {
  currentConv = name;
  $("dm-chat-name").textContent = name;
  $("dm-list").classList.add("hidden");
  $("dm-chat").classList.remove("hidden");
  await loadMessages(name);
}

async function loadMessages(name) {
  const box = $("dm-msgs");
  box.innerHTML = '<div class="empty-hint">加载中…</div>';
  const res = await api("/messages?name=" + encodeURIComponent(name) + "&n=30");
  const msgs = (res && res.messages) || [];
  if (!msgs.length) {
    box.innerHTML = '<div class="empty-hint">暂无消息记录，或会话打开失败</div>';
    return;
  }
  box.innerHTML = msgs.map((m) => {
    const cls = m.self ? "dm-bubble self" : "dm-bubble";
    const tag = m.self ? "我" : "对方";
    return `<div class="dm-msg ${cls}">
      <span class="dm-tag">${tag}</span>
      <div class="dm-text">${escapeHtml(m.content)}</div>
    </div>`;
  }).join("");
  box.scrollTop = box.scrollHeight;
}

function backToList() {
  currentConv = null;
  $("dm-chat").classList.add("hidden");
  $("dm-list").classList.remove("hidden");
}

async function sendDmText() {
  const input = $("dm-send-text");
  const text = (input.value || "").trim();
  if (!text) return;
  if (!currentConv) { toast("先打开一个会话", "warn"); return; }
  const btn = $("btn-dm-send");
  btnLoading(btn, true, "发送中…");
  const res = await post("/send", { text, conversation: currentConv });
  btnLoading(btn, false);
  if (res && res.ok) {
    input.value = "";
    toast("已发送");
    loadMessages(currentConv);
  } else {
    toast((res && res.message) || "发送失败", "err");
  }
}

async function sendDmImage(file) {
  if (!file) return;
  if (!currentConv) { toast("先打开一个会话", "warn"); return; }
  if (file.size > 20 * 1024 * 1024) {
    toast("图片超过 20MB", "err");
    return;
  }
  const btn = document.querySelector(".dm-file-btn");
  btnLoading(btn, true, "上传中…");
  const reader = new FileReader();
  reader.onload = async () => {
    const data = String(reader.result || "");
    const b64 = data.includes(",") ? data.split(",")[1] : data;
    const res = await post("/send_image", {
      data_b64: b64,
      filename: file.name || "upload.png",
      conversation: currentConv,
    });
    btnLoading(btn, false);
    if (res && res.ok) {
      toast("图片已发送");
      loadMessages(currentConv);
    } else {
      toast((res && res.message) || "图片发送失败", "err");
    }
  };
  reader.onerror = () => {
    btnLoading(btn, false);
    toast("读取图片失败", "err");
  };
  reader.readAsDataURL(file);
}

const btnDmSend = $("btn-dm-send");
if (btnDmSend) btnDmSend.addEventListener("click", sendDmText);
const dmSendText = $("dm-send-text");
if (dmSendText) {
  dmSendText.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      sendDmText();
    }
  });
}
const dmImageFile = $("dm-image-file");
if (dmImageFile) {
  dmImageFile.addEventListener("change", () => {
    const file = dmImageFile.files && dmImageFile.files[0];
    sendDmImage(file);
    dmImageFile.value = "";
  });
}

// ============ 多账号 ============
async function loadAccounts() {
  const box = $("account-list");
  if (!box) return;
  box.innerHTML = '<div class="empty-hint">加载中…</div>';
  const res = await api("/accounts");
  const list = (res && res.accounts) || [];
  if (!list.length) {
    box.innerHTML = '<div class="empty-hint">还没有账号档案；先给当前账号起名保存</div>';
    return;
  }
  box.innerHTML = list.map((a) => {
    const name = encodeURIComponent(a.name || "");
    const when = a.saved_at ? new Date(a.saved_at * 1000).toLocaleString() : "";
    return `<div class="account-item${a.active ? " active" : ""}">
      <div class="account-info">
        <div class="account-name">${escapeHtml(a.name)}${a.active ? ' <span class="tag cyan">当前</span>' : ""}</div>
        <div class="account-meta">${escapeHtml(a.nickname || "未记录昵称")} ${escapeHtml(when)}</div>
      </div>
      <div class="btn-row">
        <button class="btn small" data-acc-switch="${name}">切换</button>
        <button class="btn small danger" data-acc-del="${name}">删除</button>
      </div>
    </div>`;
  }).join("");
  box.querySelectorAll("[data-acc-switch]").forEach((btn) => {
    btn.addEventListener("click", () =>
      switchAccount(decodeURIComponent(btn.dataset.accSwitch), btn)
    );
  });
  box.querySelectorAll("[data-acc-del]").forEach((btn) => {
    btn.addEventListener("click", () =>
      deleteAccount(decodeURIComponent(btn.dataset.accDel), btn)
    );
  });
}

async function saveAccount() {
  const input = $("account-name");
  const name = (input.value || "").trim();
  if (!name) { toast("先给账号起个名字", "warn"); return; }
  const btn = $("btn-account-save");
  btnLoading(btn, true, "保存中…");
  const res = await post("/accounts/save", { name });
  btnLoading(btn, false);
  toast((res && res.message) || (res && res.ok ? "已保存" : "保存失败"), res && res.ok ? "ok" : "err");
  if (res && res.ok) { input.value = ""; loadAccounts(); }
}

async function switchAccount(name, btn) {
  if (btn && btn.dataset.armed !== "1") {
    btn.dataset.armed = "1";
    const old = btn.textContent;
    btn.textContent = "再点确认";
    setTimeout(() => {
      btn.dataset.armed = "";
      btn.textContent = old;
    }, 3000);
    return;
  }
  toast("正在切换账号，浏览器会重启…", "warn");
  const res = await post("/accounts/switch", { name });
  toast((res && res.message) || (res && res.ok ? "已切换" : "切换失败"), res && res.ok ? "ok" : "err");
  refreshStatus(true);
  loadAccounts();
}

async function deleteAccount(name, btn) {
  if (btn && btn.dataset.armed !== "1") {
    btn.dataset.armed = "1";
    const old = btn.textContent;
    btn.textContent = "再点删除";
    setTimeout(() => {
      btn.dataset.armed = "";
      btn.textContent = old;
    }, 3000);
    return;
  }
  const res = await post("/accounts/delete", { name });
  toast((res && res.message) || (res && res.ok ? "已删除" : "删除失败"), res && res.ok ? "ok" : "err");
  loadAccounts();
}

const btnAccountSave = $("btn-account-save");
if (btnAccountSave) btnAccountSave.addEventListener("click", saveAccount);

// ============ 初始化 ============
$("btn-qr").addEventListener("click", genQr);
$("btn-qr-close").addEventListener("click", hideQr);
$("btn-qr-refresh").addEventListener("click", genQr);
$("btn-qr-cookie").addEventListener("click", showCookiePanel);
$("btn-cookie-back").addEventListener("click", hideCookiePanel);
$("btn-cookie-submit").addEventListener("click", async () => {
  const cookieStr = $("cookie-input").value.trim();
  if (!cookieStr) { toast("请先粘贴 Cookie", "err"); return; }
  const btn = $("btn-cookie-submit");
  btnLoading(btn, true, "登录中…");
  let res = null;
  try {
    res = await post("/cookie_login", { cookie: cookieStr });
  } catch (e) {
    res = null;
  }
  btnLoading(btn, false);
  if (res && res.ok) {
    toast("Cookie 登录成功，登录态已保存");
    hideQr();
    refreshStatus(true);
  } else {
    toast((res && res.message) || "Cookie 登录失败，请重试", "err");
  }
});
$("btn-qr-relogin").addEventListener("click", async () => {
  const btn = $("btn-qr-relogin");
  btnLoading(btn, true, "退出中…");
  const res = await post("/logout");
  btnLoading(btn, false);
  if (res && res.ok) {
    toast("已退出，正在生成新二维码");
    hideQr();
    setTimeout(genQr, 300);
  } else {
    toast("退出失败，请重试", "err");
  }
});
$("btn-qr-cancel").addEventListener("click", hideQr);
$("btn-logout").addEventListener("click", doLogout);
$("btn-refresh-status").addEventListener("click", () => refreshStatus(false));
$("btn-search").addEventListener("click", doSearch);
$("search-input").addEventListener("keydown", (e) => { if (e.key === "Enter") doSearch(); });
$("btn-hot-refresh").addEventListener("click", loadHot);
$("btn-video").addEventListener("click", parseVideo);
$("btn-video-frames").addEventListener("click", parseVideoFrames);
$("video-input").addEventListener("keydown", (e) => { if (e.key === "Enter") parseVideo(); });
$("btn-download").addEventListener("click", parseDownload);
$("download-input").addEventListener("keydown", (e) => { if (e.key === "Enter") parseDownload(); });
$("btn-comments").addEventListener("click", loadComments);
$("comments-input").addEventListener("keydown", (e) => { if (e.key === "Enter") loadComments(); });
$("btn-user").addEventListener("click", loadUser);
$("user-input").addEventListener("keydown", (e) => { if (e.key === "Enter") loadUser(); });
$("btn-save-config").addEventListener("click", saveConfig);
$("btn-dms-refresh").addEventListener("click", loadConversations);
$("btn-dm-back").addEventListener("click", backToList);
$("btn-dm-refresh").addEventListener("click", () => { if (currentConv) loadMessages(currentConv); });

// ============ 远程浏览器（真浏览器远程画面） ============
const BRW_W = 1440, BRW_H = 900; // 后端 viewport
let brwTimer = null;
let brwInfoTimer = null;
let brwDragging = false;
let brwDragStart = null;
let brwLastAuth = null;

function brwPosFromClient(clientX, clientY) {
  // 把指针在画面上的位置换算成后端浏览器坐标（考虑缩放后的实际显示尺寸）
  const img = $("brw-screen");
  const rect = img.getBoundingClientRect();
  const x = (clientX - rect.left) / rect.width * BRW_W;
  const y = (clientY - rect.top) / rect.height * BRW_H;
  return { x: Math.max(0, Math.min(BRW_W, x)), y: Math.max(0, Math.min(BRW_H, y)) };
}

function brwPos(e) {
  // touchend 时 touches 已清空，必须从 changedTouches 取最后一个触点
  const t = (e.touches && e.touches.length) ? e.touches[0]
    : ((e.changedTouches && e.changedTouches.length) ? e.changedTouches[0] : null);
  const cx = t ? t.clientX : e.clientX;
  const cy = t ? t.clientY : e.clientY;
  return brwPosFromClient(cx, cy);
}

async function brwAction(body) {
  const res = await post("/browser_action", body);
  if (res && res.ok) return res;
  return null;
}

// 缩放
let brwZoom = 1;
function brwApplyZoom() {
  const img = $("brw-screen");
  img.style.width = (100 * brwZoom) + "%";
  img.style.maxWidth = "none";
  $("brw-zoomval").textContent = Math.round(brwZoom * 100) + "%";
}
function brwZoomBy(d) {
  brwZoom = Math.max(0.5, Math.min(3, +(brwZoom + d).toFixed(2)));
  brwApplyZoom();
}
$("btn-brw-zoomin").addEventListener("click", () => brwZoomBy(0.25));
$("btn-brw-zoomout").addEventListener("click", () => brwZoomBy(-0.25));
$("btn-brw-zoomreset").addEventListener("click", () => { brwZoom = 1; brwApplyZoom(); });
// 画面事件：点击 / 拖动 / 滚轮（鼠标 + 触屏通用）
let brwTouchPinch = null; // 双指缩放
let brwLastClick = null;  // 最近一次点击的浏览器坐标，供文本输入定位
let brwLastClickTs = 0;   // 最近一次点击时间戳（用于双击检测）
function brwPointerDown(p, e) {
  brwDragging = true;
  const t = (e.touches && e.touches.length) ? e.touches[0] : e;
  // 同时记下屏幕像素坐标，用来区分点击/拖动（不受画面缩放影响）
  brwDragStart = { x: p.x, y: p.y, sx: t.clientX, sy: t.clientY };
  $("brw-tip").textContent = "已按下…松开完成";
}
function brwPointerUp(e) {
  if (!brwDragging) return;
  brwDragging = false;
  const end = brwPos(e);
  const t = (e.changedTouches && e.changedTouches.length) ? e.changedTouches[0] : e;
  // 用屏幕像素位移判断：15px 以内算点击，触屏轻点/手指微抖不会误判成拖动
  const dx = (t.clientX || 0) - brwDragStart.sx;
  const dy = (t.clientY || 0) - brwDragStart.sy;
  $("brw-tip").textContent = "单击 = 点击 · 快速连点两次 = 双击 · 按住拖动 = 拖拽（过滑块） · 滚轮/双指滑动 = 滚动 · ＋－缩放画面";
  if (Math.abs(dx) > 15 || Math.abs(dy) > 15) {
    // 拖动
    brwAction({
      type: "drag",
      x1: brwDragStart.x, y1: brwDragStart.y,
      x2: end.x, y2: end.y,
      steps: 14,
    }).then((ok) => { if (ok) toast("拖动已执行"); });
  } else {
    // 单击：用按下点坐标，手指微抖也不偏
    const cx = brwDragStart.x, cy = brwDragStart.y;
    const now = Date.now();
    const isDbl = brwLastClick && (now - brwLastClickTs < 400) && Math.abs(cx - brwLastClick.x) < 25 && Math.abs(cy - brwLastClick.y) < 25;
    brwLastClick = { x: cx, y: cy };
    brwLastClickTs = now;
    if (isDbl) {
      // 双击：连点两次（部分按钮需要先聚焦再触发，比如 iframe 里的验证码按钮）
      brwAction({ type: "click", x: cx, y: cy }).then(() => {
        setTimeout(() => {
          brwAction({ type: "click", x: cx, y: cy }).then((res) => {
            if (res) {
              const d = (res.diag || {});
              let msg = "双击 " + Math.round(cx) + ", " + Math.round(cy);
              if (d.tag) msg += " → " + d.tag + (d.text ? "「" + d.text + "」" : "");
              if (d.iframe) msg += " (iframe内)";
              toast(msg);
            } else {
              toast("双击发送失败", "err");
            }
            brwShotBurst();
          });
        }, 180);
      });
    } else {
      brwAction({ type: "click", x: cx, y: cy }).then((res) => {
        if (res) {
          const d = (res.diag || {});
          let msg = "已点击 " + Math.round(cx) + ", " + Math.round(cy);
          if (d.tag) {
            const elDesc = (d.text || d.id || d.cls || d.tag);
            msg += " → " + d.tag + (d.cls ? "." + d.cls : "") + (d.text ? "「" + d.text + "」" : "");
            if (d.disabled) msg += " ⚠️disabled";
            else if (d.iframe) msg += " (iframe内)";
            else if (!d.clickable) msg += " ⚠️不可点";
          }
          toast(msg);
          brwShotBurst();
        } else {
          toast("点击发送失败", "err");
        }
      });
    }
  }
  brwDragStart = null;
}

$("brw-stage").addEventListener("mousedown", (e) => {
  e.preventDefault();
  brwPointerDown(brwPos(e), e);
});
window.addEventListener("mousemove", (e) => {
  if (!brwDragging || !brwDragStart) return;
  const p = brwPos(e);
  $("brw-corner").textContent = Math.round(p.x) + ", " + Math.round(p.y);
});
window.addEventListener("mouseup", (e) => {
  if (brwDragging) brwPointerUp(e);
});
$("brw-stage").addEventListener("wheel", (e) => {
  e.preventDefault();
  const dy = e.deltaY > 0 ? 300 : -300;
  brwAction({ type: "scroll", dx: 0, dy });
}, { passive: false });

// 触屏
$("brw-stage").addEventListener("touchstart", (e) => {
  e.preventDefault();
  if (e.touches.length === 1) {
    brwTouchPinch = null;
    brwPointerDown(brwPos(e), e);
  } else if (e.touches.length === 2) {
    brwDragging = false;
    brwTouchPinch = Math.hypot(
      e.touches[0].clientX - e.touches[1].clientX,
      e.touches[0].clientY - e.touches[1].clientY
    );
  }
}, { passive: false });
window.addEventListener("touchmove", (e) => {
  if (brwTouchPinch && e.touches.length === 2) {
    e.preventDefault();
    const d = Math.hypot(
      e.touches[0].clientX - e.touches[1].clientX,
      e.touches[0].clientY - e.touches[1].clientY
    );
    const ratio = d / brwTouchPinch;
    if (Math.abs(ratio - 1) > 0.02) {
      brwZoom = Math.max(0.5, Math.min(3, +(brwZoom * ratio).toFixed(2)));
      brwApplyZoom();
      brwTouchPinch = d;
    }
    return;
  }
  if (!brwDragging || !brwDragStart) return;
  e.preventDefault();
  const p = brwPos(e);
  $("brw-corner").textContent = Math.round(p.x) + ", " + Math.round(p.y);
}, { passive: false });
window.addEventListener("touchend", (e) => {
  brwTouchPinch = null;
  if (brwDragging) brwPointerUp(e);
}, { passive: false });

async function brwShot() {
  try {
    const res = await withTimeout(api("/screenshot"), 10000);
    if (res && res.ok && res.image) {
      const img = $("brw-screen");
      if (img.src !== "data:image/jpeg;base64," + res.image) {
        img.src = "data:image/jpeg;base64," + res.image;
      }
      img.style.display = "block";
      $("brw-ph").style.display = "none";
      $("brw-conn").className = "bs-dot on";
      $("brw-conn-text").textContent = "已连接";
      return true;
    }
  } catch (e) {}
  // 未启动
  if (!$("brw-screen").style.display) {
    $("brw-ph").style.display = "flex";
    $("brw-ph").innerHTML = '<span class="dot"></span><span>浏览器未启动，点击「登录页」按钮打开</span>';
  }
  return false;
}

// 点击后连拍：抖音的验证码输入框/弹窗是点击后才发请求渲染的，
// 单次 700ms 截图经常抓到旧画面，这里在多个时间点各截一次。
let brwBurstTimer = null;
function brwShotBurst() {
  if (brwBurstTimer) { clearTimeout(brwBurstTimer); brwBurstTimer = null; }
  const shots = [700, 1600, 2600, 3800];
  shots.forEach((ms, i) => {
    brwBurstTimer = setTimeout(() => {
      brwShot();
      // 最后一次连拍时补一次状态（可能登录态变了）
      if (i === shots.length - 1) brwInfo();
    }, ms);
  });
}

async function brwInfo() {
  const info = await api("/browser_info");
  if (!info || typeof info.started !== "boolean") return;
  if (info.started) {
    $("brw-conn").className = "bs-dot on";
    $("brw-conn-text").textContent = "在线";
    $("brw-url").textContent = "URL: " + (info.url || "—");
    $("brw-url").title = info.url || "";
    if (info.title) $("brw-address").placeholder = info.title;
    if (info.url && !document.activeElement || document.activeElement !== $("brw-address")) {
      $("brw-address").value = info.url;
    }
    $("brw-cookie-info").textContent = "Cookie: " + (info.cookie_count || 0) + " 条";
    const authTxt = info.authenticated ? "已登录 ✓" : "未登录";
    $("brw-auth").textContent = "登录态: " + authTxt;
    $("brw-auth").style.color = info.authenticated ? "var(--ok)" : "var(--warn)";
    if (brwLastAuth === false && info.authenticated) {
      toast("检测到登录成功，点「抓取 Cookie」保存登录态");
    }
    brwLastAuth = info.authenticated;
  } else {
    $("brw-conn").className = "bs-dot off";
    $("brw-conn-text").textContent = "离线";
    $("brw-auth").textContent = "登录态: —";
    $("brw-cookie-info").textContent = "Cookie: —";
  }
}

function brwStartPoll() {
  if (brwTimer) clearInterval(brwTimer);
  brwTimer = setInterval(() => {
    if ($("brw-autorefresh").checked) brwShot();
  }, 2000);
  if (brwInfoTimer) clearInterval(brwInfoTimer);
  brwInfoTimer = setInterval(brwInfo, 3000);
}

// 工具栏
$("btn-brw-back").addEventListener("click", () => brwAction({ type: "back" }).then(() => setTimeout(brwShot, 800)));
$("btn-brw-fwd").addEventListener("click", () => brwAction({ type: "forward" }).then(() => setTimeout(brwShot, 800)));
$("btn-brw-reload").addEventListener("click", () => { brwAction({ type: "reload" }).then(() => setTimeout(brwShot, 1200)); });
$("btn-brw-shot").addEventListener("click", () => { toast("刷新画面…"); brwShotBurst(); });
$("btn-brw-home").addEventListener("click", () => brwAction({ type: "home" }).then(() => setTimeout(brwShot, 1500)));
$("btn-brw-open").addEventListener("click", async () => {
  const btn = $("btn-brw-open");
  btnLoading(btn, true, "打开中…");
  const res = await post("/open_login");
  btnLoading(btn, false);
  if (res && res.ok) {
    toast("已打开抖音登录页");
    setTimeout(brwShot, 2000);
  } else {
    toast((res && res.message) || "打开失败", "err");
  }
});
$("brw-address").addEventListener("keydown", (e) => {
  if (e.key === "Enter") {
    const url = $("brw-address").value.trim();
    if (!url) return;
    brwAction({ type: "nav", url }).then((ok) => {
      if (ok) toast("跳转中…");
      setTimeout(brwShot, 1800);
    });
  }
});

// 按键
$("btn-brw-enter").addEventListener("click", () => brwAction({ type: "key", key: "Enter" }));
$("btn-brw-esc").addEventListener("click", () => brwAction({ type: "key", key: "Escape" }));
$("btn-brw-tab").addEventListener("click", () => brwAction({ type: "key", key: "Tab" }));
$("btn-brw-up").addEventListener("click", () => brwAction({ type: "scroll", dx: 0, dy: -300 }));
$("btn-brw-down").addEventListener("click", () => brwAction({ type: "scroll", dx: 0, dy: 300 }));

// 文本输入：优先用自动聚焦的输入框，其次用画面点击的坐标（短信验证码/手机号等）
let brwFocusedInput = null; // 自动定位选中的输入框 {index, x, y, placeholder}

function brwSendText() {
  const input = $("brw-input");
  const text = (input.value || "").trim();
  if (!text) { toast("先输入要发送的文字", "err"); return; }
  if (brwFocusedInput) {
    // 优先：直接往已聚焦的输入框（索引直输，跨域 iframe 也能输）
    brwAction({ type: "type", index: brwFocusedInput.index, text }).then((ok) => {
      if (ok) {
        toast("已输入: " + text);
        input.value = "";
        brwShotBurst();
      } else {
        toast("输入失败", "err");
      }
    });
    return;
  }
  let x = 0, y = 0;
  if (brwLastClick) {
    x = brwLastClick.x;
    y = brwLastClick.y;
  } else {
    toast("先点「自动定位输入框」选一个输入框", "err");
    return;
  }
  brwAction({ type: "type", x, y, text }).then((ok) => {
    if (ok) {
      toast("已发送: " + text);
      input.value = "";
      brwShotBurst();
    } else {
      toast("发送失败", "err");
    }
  });
}
$("btn-brw-type").addEventListener("click", brwSendText);
$("brw-input").addEventListener("keydown", (e) => {
  if (e.key === "Enter") { e.preventDefault(); brwSendText(); }
});
$("btn-brw-clear").addEventListener("click", () => {
  brwAction({ type: "key", key: "Control+a" });
  setTimeout(() => brwAction({ type: "key", key: "Backspace" }), 200);
});

// 自动定位输入框：扫描页面所有输入框，列出可点击选择
async function brwFindInputs() {
  const btn = $("btn-brw-find");
  const listBox = $("brw-input-list");
  const wrap = $("brw-input-list-wrap");
  btnLoading(btn, true, "扫描中…");
  const res = await brwAction({ type: "find_inputs" });
  btnLoading(btn, false);
  const inputs = (res && res.inputs) || [];
  if (!inputs.length) {
    toast("没扫到输入框，确认页面已经弹出验证码/登录框", "err");
    return;
  }
  wrap.style.display = "flex";
  listBox.innerHTML = inputs.map((it, i) => {
    const ph = escapeHtml(it.placeholder || it.type || "输入框");
    let tag = "";
    if (it.frame_index > 0) {
      let host = "";
      try { host = new URL(it.frame_url || "").host; } catch (e) {}
      tag = ` <span class="brw-frame-tag">[iframe${it.frame_index}${host ? " · " + host : ""}]</span>`;
    }
    return `<button class="brw-btn small brw-input-item" data-idx="${it.index}">${i + 1}. ${ph}${tag}</button>`;
  }).join("");
  listBox.querySelectorAll(".brw-input-item").forEach((b) => {
    b.addEventListener("click", () => brwFocusInput(parseInt(b.dataset.idx, 10)));
  });
  toast(`找到 ${inputs.length} 个输入框，点一个聚焦`, "ok");
}

async function brwFocusInput(index) {
  const res = await brwAction({ type: "focus_input", index });
  const focus = (res && res.focus) || {};
  if (focus && focus.ok) {
    brwFocusedInput = { index, x: focus.x, y: focus.y, placeholder: (focus.info && focus.info.placeholder) || "" };
    brwLastClick = null;
    const tip = $("brw-focus-tip");
    if (tip) {
      tip.textContent = "✅ 已聚焦输入框 " + (index + 1) + (brwFocusedInput.placeholder ? "「" + brwFocusedInput.placeholder + "」" : "") + "，直接输入文字发送即可";
      tip.style.color = "var(--green)";
    }
    toast("已聚焦输入框，直接输入发送", "ok");
    brwShotBurst();
  } else {
    toast((focus && focus.err) || "聚焦失败，试试点画面里的输入框", "err");
  }
}
$("btn-brw-find").addEventListener("click", brwFindInputs);

// 抓取 Cookie
$("btn-brw-grab").addEventListener("click", async () => {
  const btn = $("btn-brw-grab");
  btnLoading(btn, true, "抓取中…");
  const res = await post("/grab_cookie");
  btnLoading(btn, false);
  if (res && res.ok) {
    toast(res.message || "Cookie 已保存");
    refreshStatus(true);
    brwInfo();
  } else {
    toast((res && res.message) || "抓取失败", "err");
  }
});

// 注入 Cookie（浏览器页面的备用通道）
$("btn-brw-cookie").addEventListener("click", async () => {
  const cookieStr = $("brw-cookie").value.trim();
  if (!cookieStr) { toast("请先粘贴 Cookie", "err"); return; }
  const btn = $("btn-brw-cookie");
  btnLoading(btn, true, "登录中…");
  const res = await post("/cookie_login", { cookie: cookieStr });
  btnLoading(btn, false);
  if (res && res.ok) {
    toast("Cookie 登录成功，登录态已保存");
    refreshStatus(true);
    setTimeout(brwShot, 1500);
  } else {
    toast((res && res.message) || "Cookie 登录失败，请重试", "err");
  }
});

// 切到浏览器页时启动轮询
const _origSwitch = switchPage;
switchPage = function (page) {
  _origSwitch(page);
  if (page === "me" && typeof initMePage === "function") {
    try { initMePage(); } catch (e) {}
  }
  if (page === "link" && typeof loadLink === "function") {
    try { loadLink(); } catch (e) {}
  }
  if (page === "browser") {
    brwStartPoll();
    brwShot();
    brwInfo();
  }
};

// 支持从外部带 hash 直达浏览器页，如 ./console#browser
window.addEventListener("hashchange", () => {
  const h = location.hash.replace("#", "");
  if (h === "browser") switchPage("browser");
});
if (location.hash === "#browser") switchPage("browser");

// 主题切换（沙箱 iframe 里 localStorage 可能被禁，失败就只做本次会话）
function initTheme() {
  const root = document.documentElement;
  const btn = $("themeToggle");
  const label = btn ? btn.querySelector(".tt-label") : null;
  const icon = btn ? btn.querySelector(".tt-ico") : null;
  function apply(theme) {
    root.dataset.dyTheme = theme;
    if (label) label.textContent = theme === "light" ? "浅色模式" : "深色模式";
    if (icon) icon.textContent = theme === "light" ? "☀" : "☾";
    if (btn) btn.setAttribute("aria-pressed", theme === "light" ? "true" : "false");
  }
  let theme = "dark";
  try {
    const saved = localStorage.getItem("dy-theme");
    if (saved === "light" || saved === "dark") theme = saved;
  } catch (e) {}
  apply(theme);
  if (btn) {
    btn.addEventListener("click", () => {
      theme = root.dataset.dyTheme === "light" ? "dark" : "light";
      apply(theme);
      try { localStorage.setItem("dy-theme", theme); } catch (e) {}
    });
  }
}

// 首屏初始化
initTheme();
refreshStatus(true);
loadConfig();
checkDeps();
setInterval(() => refreshStatus(true), 15000);