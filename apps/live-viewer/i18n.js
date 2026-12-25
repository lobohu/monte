/* Zero-dependency zh-CN / en UI i18n for Static LiveViewer Order-Book Page. */
(function () {
  "use strict";

  const SUPPORTED_LANGS = Object.freeze(["en", "zh-CN"]);
  const DEFAULT_LANG = "en";
  const STORAGE_KEY = "live-viewer-lang";
  const URL_PARAM = "lang";

  const DICTS = {
    en: {
      "lang.toggle": "中文",
      "lang.toggleTitle": "Switch to Chinese (中文)",

      "header.addLadder": "Add ladder",
      "header.maxLevels": "Max book levels",
      "header.levels": "Levels",
      "header.toggleTheme": "Toggle dark mode",

      "status.starting": "starting",
      "status.conn.starting": "starting",
      "status.conn.connecting": "connecting",
      "status.conn.connected": "connected",
      "status.conn.disconnected": "disconnected",
      "status.conn.unknown": "unknown",
      "status.msg.starting": "starting",
      "status.msg.startingViewer": "starting viewer",
      "status.msg.receivingMarketData": "receiving market data",
      "status.msg.waitingForOpenLadders": "waiting for open ladders",
      "status.msg.waitingForDataLadders": "waiting for data on {count} ladders",
      "status.msg.eventStreamReconnecting": "event stream reconnecting",
      "status.msg.designReference": "design reference · simulated data",
      "status.msg.connecting": "connecting...",
      "status.msg.connected": "connected",
      "status.msg.disconnected": "disconnected",

      "ladders.empty": "0 ladders",
      "ladder.waitingForData": "waiting for data",
      "ladder.removeLadder": "Remove ladder",
      "ladder.colQty": "Qty",
      "ladder.colPrice": "Price",
      "ladder.colDepth": "Depth",
      "ladder.midPrefix": "mid {price}",
      "ladder.spreadFallback": "spread",
      "ladder.seqPrefix": "seq {seq}",

      "marketFilters.aria": "Market filters",
      "marketFilters.exchange": "Exchange",
      "marketFilters.family": "Product family",
      "marketFilters.allExchanges": "All exchanges",
      "marketFilters.allFamilies": "All product families",
      "marketFilters.countExchanges": "{count} exchanges",
      "marketFilters.countFamilies": "{count} product families",
      "marketFilters.clearExchange": "Clear exchange",
      "marketFilters.clearFamily": "Clear family",
      "marketFilters.searchExchange": "Search exchanges",
      "marketFilters.searchFamily": "Search product families",
      "marketFilters.deselectAll": "Deselect All",
      "marketFilters.selectAll": "Select All",
      "marketFilters.reset": "Reset",
      "marketFilters.only": "Only",
      "marketFilters.onlyAria": "Only {value}",
      "marketFilters.noMatches": "No matches",
      "marketFilters.all": "all",
      "marketFilters.otherFamily": "Other",
    },

    "zh-CN": {
      "lang.toggle": "EN",
      "lang.toggleTitle": "切换为英文 (EN)",

      "header.addLadder": "添加盘口",
      "header.maxLevels": "最大盘口档位数",
      "header.levels": "档位",
      "header.toggleTheme": "切换深色模式",

      "status.starting": "启动中",
      "status.conn.starting": "启动中",
      "status.conn.connecting": "连接中",
      "status.conn.connected": "已连接",
      "status.conn.disconnected": "已断开",
      "status.conn.unknown": "未知",
      "status.msg.starting": "启动中",
      "status.msg.startingViewer": "正在启动视图",
      "status.msg.receivingMarketData": "正在接收行情数据",
      "status.msg.waitingForOpenLadders": "等待打开盘口",
      "status.msg.waitingForDataLadders": "等待 {count} 个盘口的数据",
      "status.msg.eventStreamReconnecting": "事件流重连中",
      "status.msg.designReference": "设计参考 · 模拟数据",
      "status.msg.connecting": "连接中...",
      "status.msg.connected": "已连接",
      "status.msg.disconnected": "已断开",

      "ladders.empty": "0 个盘口",
      "ladder.waitingForData": "等待数据",
      "ladder.removeLadder": "移除盘口",
      "ladder.colQty": "数量",
      "ladder.colPrice": "价格",
      "ladder.colDepth": "深度",
      "ladder.midPrefix": "中间价 {price}",
      "ladder.spreadFallback": "价差",
      "ladder.seqPrefix": "序号 {seq}",

      "marketFilters.aria": "市场筛选",
      "marketFilters.exchange": "交易所",
      "marketFilters.family": "品种",
      "marketFilters.allExchanges": "全部交易所",
      "marketFilters.allFamilies": "全部品种",
      "marketFilters.countExchanges": "{count} 个交易所",
      "marketFilters.countFamilies": "{count} 个品种",
      "marketFilters.clearExchange": "清除交易所",
      "marketFilters.clearFamily": "清除品种",
      "marketFilters.searchExchange": "搜索交易所",
      "marketFilters.searchFamily": "搜索品种",
      "marketFilters.deselectAll": "全不选",
      "marketFilters.selectAll": "全选",
      "marketFilters.reset": "重置",
      "marketFilters.only": "仅此项",
      "marketFilters.onlyAria": "仅选择 {value}",
      "marketFilters.noMatches": "无匹配项",
      "marketFilters.all": "全部",
      "marketFilters.otherFamily": "其他",
    },
  };

  const STATIC_STATUS_MESSAGES = {
    "starting": "status.msg.starting",
    "starting viewer": "status.msg.startingViewer",
    "receiving market data": "status.msg.receivingMarketData",
    "waiting for open ladders": "status.msg.waitingForOpenLadders",
    "event stream reconnecting": "status.msg.eventStreamReconnecting",
    "design reference · simulated data": "status.msg.designReference",
    "connecting...": "status.msg.connecting",
    "connected": "status.msg.connected",
    "disconnected": "status.msg.disconnected",
  };

  const hasOwn = (obj, key) => Object.prototype.hasOwnProperty.call(obj, key);

  function normalizeLang(value) {
    if (typeof value !== "string") return null;
    const trimmed = value.trim();
    if (!trimmed) return null;
    if (hasOwn(DICTS, trimmed)) return trimmed;
    const lower = trimmed.toLowerCase();
    if (lower === "en") return "en";
    if (lower === "zh-cn" || lower === "zh") return "zh-CN";
    return null;
  }

  function readStorage() {
    try {
      return typeof localStorage !== "undefined" ? localStorage.getItem(STORAGE_KEY) : null;
    } catch (_) {
      return null;
    }
  }

  function writeStorage(lang) {
    try {
      if (typeof localStorage !== "undefined") localStorage.setItem(STORAGE_KEY, lang);
    } catch (_) { /* Storage may be unavailable in private browsing contexts. */ }
  }

  function readUrlLang() {
    try {
      if (typeof window === "undefined" || !window.location) return null;
      return new URLSearchParams(window.location.search).get(URL_PARAM);
    } catch (_) {
      return null;
    }
  }

  function syncDocumentLang(lang) {
    if (typeof document !== "undefined" && document.documentElement) {
      document.documentElement.lang = lang;
    }
  }

  function resolveInitialLang() {
    const fromUrl = normalizeLang(readUrlLang());
    if (fromUrl) {
      writeStorage(fromUrl);
      return fromUrl;
    }
    const fromStorage = normalizeLang(readStorage());
    if (fromStorage) return fromStorage;
    return DEFAULT_LANG;
  }

  let currentLang = resolveInitialLang();
  syncDocumentLang(currentLang);

  function getLang() {
    return currentLang;
  }

  function setLang(lang, options) {
    const opts = options || {};
    const next = normalizeLang(lang) || DEFAULT_LANG;
    currentLang = next;
    syncDocumentLang(next);
    writeStorage(next);
    if (opts.syncUrl !== false && typeof window !== "undefined" && window.location && window.history && typeof window.history.replaceState === "function") {
      try {
        const url = new URL(window.location.href);
        if (next === DEFAULT_LANG) url.searchParams.delete(URL_PARAM);
        else url.searchParams.set(URL_PARAM, next);
        if (url.href !== window.location.href) {
          window.history.replaceState(null, "", url);
        }
      } catch (_) { /* Ignore non-hierarchical URLs. */ }
    }
    return currentLang;
  }

  function toggleLang(options) {
    return setLang(currentLang === "zh-CN" ? "en" : "zh-CN", options);
  }

  function t(key, params) {
    const dict = hasOwn(DICTS, currentLang) ? DICTS[currentLang] : DICTS[DEFAULT_LANG];
    let text = hasOwn(dict, key)
      ? dict[key]
      : hasOwn(DICTS[DEFAULT_LANG], key)
        ? DICTS[DEFAULT_LANG][key]
        : String(key);
    if (params && typeof params === "object") {
      text = text.replace(/\{([a-zA-Z0-9_]+)\}/g, (match, name) =>
        hasOwn(params, name) && params[name] != null ? String(params[name]) : match,
      );
    }
    return text;
  }

  function applyDom(root) {
    const target = root || (typeof document !== "undefined" ? document : null);
    if (!target || typeof target.querySelectorAll !== "function") return;
    syncDocumentLang(currentLang);
    for (const el of target.querySelectorAll("[data-i18n]")) {
      el.textContent = t(el.dataset.i18n);
    }
    for (const el of target.querySelectorAll("[data-i18n-title]")) {
      el.title = t(el.dataset.i18nTitle);
    }
    for (const el of target.querySelectorAll("[data-i18n-placeholder]")) {
      el.placeholder = t(el.dataset.i18nPlaceholder);
    }
    for (const el of target.querySelectorAll("[data-i18n-aria-label]")) {
      el.setAttribute("aria-label", t(el.dataset.i18nAriaLabel));
    }
    const toggle = (typeof target.querySelector === "function" && target.querySelector("#lang-toggle"))
      || (typeof document !== "undefined" && typeof document.getElementById === "function" && document.getElementById("lang-toggle"));
    if (toggle) {
      const title = t("lang.toggleTitle");
      toggle.textContent = t("lang.toggle");
      toggle.title = title;
      toggle.setAttribute("aria-label", title);
      toggle.setAttribute("aria-pressed", String(currentLang === "zh-CN"));
      if (toggle.dataset) toggle.dataset.lang = currentLang;
    }
  }

  function translateConnection(conn) {
    const raw = String(conn || "unknown");
    const key = `status.conn.${raw}`;
    return hasOwn(DICTS[DEFAULT_LANG], key) ? t(key) : raw;
  }

  function translateStatusMessage(msg) {
    const raw = String(msg ?? "");
    if (!raw) return "";
    if (hasOwn(STATIC_STATUS_MESSAGES, raw)) return t(STATIC_STATUS_MESSAGES[raw]);
    const waitMatch = /^waiting for data on (\d+) ladders$/.exec(raw);
    if (waitMatch) return t("status.msg.waitingForDataLadders", { count: waitMatch[1] });
    return raw;
  }

  const api = {
    SUPPORTED_LANGS,
    DEFAULT_LANG,
    STORAGE_KEY,
    URL_PARAM,
    DICTS,
    normalizeLang,
    getLang,
    setLang,
    toggleLang,
    t,
    applyDom,
    translateConnection,
    translateStatusMessage,
  };

  if (typeof window !== "undefined") {
    window.MonteI18n = api;
  }
})();
