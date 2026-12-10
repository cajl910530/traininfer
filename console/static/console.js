/* 训推一体化平台 · 控制台共享库
 * 提供：API 客户端、状态徽章、轮询、格式化工具、顶栏环境指示。
 * 零依赖，所有页面共享。
 */
(function () {
  "use strict";

  // ---------- Token 管理 ----------
  let _token = null;

  function setToken(token) {
    _token = token || null;
    if (token) {
      try { sessionStorage.setItem("console_token", token); } catch (_) { /* 忽略 */ }
    } else {
      try { sessionStorage.removeItem("console_token"); } catch (_) { /* 忽略 */ }
    }
  }

  function getToken() {
    if (_token) return _token;
    try { return sessionStorage.getItem("console_token"); } catch (_) { return null; }
  }

  // ---------- API 客户端 ----------
  async function api(path, options) {
    const opts = options || {};
    const headers = Object.assign({}, opts.headers);
    const token = getToken();
    if (token) headers["Authorization"] = "Bearer " + token;
    const response = await fetch(path, Object.assign({}, opts, { headers }));
    let data = null;
    try { data = await response.json(); } catch (_) { /* 非 JSON 响应 */ }
    if (!response.ok) {
      // 401 时触发登录流程
      if (response.status === 401) {
        triggerLogin();
      }
      // 统一错误格式：data.error 是 {code, message, details} 对象；
      // 兼容旧格式：data.error 为字符串时直接采用。
      let message, code;
      const err = data && data.error;
      if (err && typeof err === "object") {
        code = err.code;
        message = err.message || ("HTTP " + response.status);
      } else if (err) {
        message = err;
      } else if (data && data.message) {
        message = data.message;
      } else {
        message = "HTTP " + response.status;
      }
      const error = new Error(message);
      error.status = response.status;
      error.code = code;
      error.data = data;
      throw error;
    }
    return data;
  }

  function post(path, body) {
    return api(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body ?? {}),
    });
  }
  function get(path) { return api(path); }

  // ---------- 登录流程 ----------
  let _loginPrompting = false;
  function triggerLogin() {
    if (_loginPrompting) return;
    _loginPrompting = true;
    const token = window.prompt("控制台需要认证，请输入访问 Token：");
    if (token) {
      setToken(token.trim());
      window.location.reload();
    }
    _loginPrompting = false;
  }

  // ---------- 状态徽章 ----------
  // 作业/部署/集群阶段 → 徽章语义
  const STATUS = {
    // 本地作业
    "已提交": "info", "运行中": "run", "取消中": "warn",
    "完成": "ok", "失败": "err", "已取消": "idle", "已中断": "warn",
    // 集群 TrainInferJob 阶段
    Pending: "idle", Admitting: "info", Initializing: "info",
    Running: "run", Recovering: "warn", Draining: "warn",
    Paused: "warn", Succeeded: "ok", Failed: "err",
    Canceled: "idle", Cancelled: "idle",
  };
  function statusClass(status) { return STATUS[status] || "idle"; }
  function badge(status, label) {
    return '<span class="badge ' + statusClass(status) + '">' +
      '<span class="dot"></span>' + (label || status) + "</span>";
  }
  // 是否为进行中状态（需要继续轮询）
  function isActive(status) {
    return ["已提交", "运行中", "取消中", "Admitting", "Initializing",
            "Running", "Recovering", "Draining"].includes(status);
  }

  // ---------- 轮询 ----------
  // 返回停止函数。interval 默认 3000ms。有活动项时快轮询，全空闲时降频。
  function poll(fn, opts) {
    const o = Object.assign({ interval: 3000, idleInterval: 8000,
                              onActivity: null }, opts || {});
    let timer = null, stopped = false, busy = false;
    async function tick() {
      if (stopped || busy) return;
      busy = true;
      let active = false;
      try { active = (await fn()) === true; } catch (_) { /* 错误由 fn 处理 */ }
      busy = false;
      if (stopped) return;
      if (o.onActivity) o.onActivity(active);
      schedule(active);
    }
    function schedule(active) {
      if (stopped) return;
      timer = setTimeout(tick, active ? o.interval : o.idleInterval);
    }
    tick();
    return function stop() { stopped = true; if (timer) clearTimeout(timer); };
  }

  // ---------- 格式化 ----------
  function fmtTime(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (isNaN(d)) return iso;
    return d.toLocaleString();
  }
  function fmtNum(v, digits) {
    if (v == null || isNaN(v)) return "—";
    const n = Number(v);
    return digits != null ? n.toFixed(digits) : String(n);
  }
  function fmtPct(v) { return v == null ? "—" : (v * 100).toFixed(1) + "%"; }
  function esc(s) {
    return String(s ?? "").replace(/[&<>"']/g, c =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  // ---------- DOM 工具 ----------
  const el = id => document.getElementById(id);
  function setNotice(id, type, text) {
    const node = el(id);
    if (!node) return;
    if (!text) { node.textContent = ""; node.className = node.dataset.baseClass || ""; return; }
    node.textContent = text;
    node.className = (node.dataset.baseClass ? node.dataset.baseClass + " " : "") +
      "notice " + (type || "info");
  }

  // ---------- 顶栏环境指示 + 集群连接管理 ----------
  let _clusterConfig = null; // 缓存 /api/cluster/config 结果

  async function refreshClusterConfig() {
    try {
      _clusterConfig = await get("/api/cluster/config");
    } catch (_) { _clusterConfig = null; }
    renderEnv();
  }

  function renderEnv() {
    const env = document.querySelector(".topbar .env");
    if (!env) return;
    const parts = [];
    const dot = on => '<span class="dot ' + (on ? "on" : "off") + '"></span>';
    const c = _clusterConfig;
    if (c && c.connected) {
      parts.push('<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
        dot(true) + "集群 " + esc(c.namespace) + " ▾</button>");
    } else if (c && c.context) {
      parts.push('<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
        dot(false) + "集群不可达 ▾</button>");
    } else {
      parts.push('<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
        dot(false) + "未连接集群 ▾</button>");
    }
    env.innerHTML = parts.join(" ");
    // 确保面板存在
    ensureClusterPanel();
  }

  function ensureClusterPanel() {
    if (document.getElementById("clusterPanel")) return;
    const panel = document.createElement("div");
    panel.id = "clusterPanel";
    panel.className = "cluster-panel";
    panel.innerHTML =
      '<div class="cp-head"><b>集群连接</b>' +
      '<button class="cp-close" onclick="window.Console.toggleClusterPanel()">×</button></div>' +
      '<div class="cp-body">' +
      '<label>KUBECONFIG 路径</label>' +
      '<input id="cpKubeconfig" type="text" placeholder="~/.kube/config（留空用默认）">' +
      '<div class="cp-row">' +
      '<div class="cp-field"><label>Context</label>' +
      '<select id="cpContext"><option value="">—</option></select></div>' +
      '<div class="cp-field"><label>Namespace</label>' +
      '<input id="cpNamespace" type="text" placeholder="default" value="default"></div>' +
      '</div>' +
      '<div class="cp-status" id="cpStatus"></div>' +
      '<div class="cp-actions">' +
      '<button class="btn" id="cpConnect" onclick="window.Console.connectCluster()">连接</button>' +
      '<button class="btn btn-ghost" id="cpDisconnect" onclick="window.Console.disconnectCluster()">断开</button>' +
      '</div>' +
      '</div>';
    document.querySelector(".topbar").appendChild(panel);
  }

  function toggleClusterPanel() {
    const panel = document.getElementById("clusterPanel");
    if (!panel) return;
    const open = panel.classList.toggle("open");
    if (open) {
      // 填充当前值
      if (_clusterConfig) {
        const kc = document.getElementById("cpKubeconfig");
        kc.value = _clusterConfig.kubeconfig || "";
        const ns = document.getElementById("cpNamespace");
        ns.value = _clusterConfig.namespace || "default";
        // 刷新 context 列表
        const sel = document.getElementById("cpContext");
        sel.replaceChildren();
        const empty = document.createElement("option");
        empty.value = ""; empty.textContent = "加载中…";
        sel.appendChild(empty);
        get("/api/cluster/config").then(cfg => {
          sel.replaceChildren();
          if (!cfg.contexts || !cfg.contexts.length) {
            const o = document.createElement("option");
            o.value = ""; o.textContent = "无可用 context";
            sel.appendChild(o);
          } else {
            for (const name of cfg.contexts) {
              const o = document.createElement("option");
              o.value = name; o.textContent = name;
              if (cfg.context === name) o.selected = true;
              sel.appendChild(o);
            }
          }
          if (cfg.context && !cfg.contexts.includes(cfg.context)) {
            const o = document.createElement("option");
            o.value = cfg.context; o.textContent = cfg.context + "（当前）";
            o.selected = true;
            sel.appendChild(o);
          }
          _clusterConfig = cfg;
        }).catch(() => {});
      }
    }
  }

  async function connectCluster() {
    const body = {
      context: document.getElementById("cpContext").value || null,
      namespace: document.getElementById("cpNamespace").value.trim() || null,
      kubeconfig: document.getElementById("cpKubeconfig").value.trim() || null,
    };
    const status = document.getElementById("cpStatus");
    if (!body.context || !body.namespace) {
      status.textContent = "请选择 context 并填写 namespace";
      status.className = "cp-status warn";
      return;
    }
    status.textContent = "连接中…";
    status.className = "cp-status";
    const btn = document.getElementById("cpConnect");
    btn.disabled = true;
    try {
      const result = await api("/api/cluster/config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      _clusterConfig = result;
      status.textContent = result.message || "已连接";
      status.className = "cp-status " + (result.connected ? "ok" : "warn");
      renderEnv();
    } catch (err) {
      status.textContent = "连接失败：" + ((err && err.message) || "网络错误");
      status.className = "cp-status err";
    } finally {
      btn.disabled = false;
    }
  }

  async function disconnectCluster() {
    const status = document.getElementById("cpStatus");
    try {
      const result = await api("/api/cluster/config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({}),
      });
      _clusterConfig = result;
      status.textContent = result.message || "已断开";
      status.className = "cp-status ok";
      renderEnv();
    } catch (err) {
      status.textContent = "断开失败：" + ((err && err.message) || "网络错误");
      status.className = "cp-status err";
    }
  }

  function initEnv() {
    const env = document.querySelector(".topbar .env");
    if (!env) return;
    // 先查 cluster config（含连通性），再补充 inference/tidal 状态
    get("/api/cluster/config").then(cfg => {
      _clusterConfig = cfg;
      get("/api/env").then(info => {
        const parts = [];
        const dot = on => '<span class="dot ' + (on ? "on" : "off") + '"></span>';
        if (cfg.connected) {
          parts.push('<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
            dot(true) + "集群 " + esc(cfg.namespace) + " ▾</button>");
        } else if (cfg.context) {
          parts.push('<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
            dot(false) + "集群不可达 ▾</button>");
        } else {
          parts.push('<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
            dot(false) + "未连接集群 ▾</button>");
        }
        if (info.inference) parts.push(dot(true) + "推理已配置");
        if (info.tidal) parts.push(dot(true) + "潮汐已配置");
        env.innerHTML = parts.join(" ");
        ensureClusterPanel();
      }).catch(() => {
        env.innerHTML = '<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
          '<span class="dot off"></span>未连接集群 ▾</button>';
        ensureClusterPanel();
      });
    }).catch(() => {
      env.innerHTML = '<button class="env-btn" onclick="window.Console.toggleClusterPanel()">' +
        '<span class="dot off"></span>未连接集群 ▾</button>';
      ensureClusterPanel();
    });
  }

  // 在 DOM 就绪后初始化（脚本放 body 末尾，直接执行亦可）。
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initEnv);
  } else {
    initEnv();
  }

  // ---------- 导出 ----------
  window.Console = {
    api, get, post,
    setToken, getToken,
    badge, statusClass, isActive,
    poll,
    fmtTime, fmtNum, fmtPct, esc,
    el, setNotice,
    toggleClusterPanel, connectCluster, disconnectCluster, refreshClusterConfig,
  };
})();
