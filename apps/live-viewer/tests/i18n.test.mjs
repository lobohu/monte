import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const strategyI18nSource = readFileSync(new URL("../../../crates/live_viewer/src/ui/i18n.js", import.meta.url), "utf8");
const staticI18nSource = readFileSync(new URL("../i18n.js", import.meta.url), "utf8");
const viewerSource = readFileSync(new URL("../../../crates/live_viewer/src/ui/viewer.js", import.meta.url), "utf8");
const bodyHtml = readFileSync(new URL("../../../crates/live_viewer/src/ui/body.html", import.meta.url), "utf8");
const indexHtml = readFileSync(new URL("../index.html", import.meta.url), "utf8");
const marketFiltersSource = readFileSync(new URL("../market-filters.js", import.meta.url), "utf8");

function loadI18n(source, { search = "", storage = {}, throwStorage = false } = {}) {
  const store = new Map(Object.entries(storage));
  const localStorage = {
    getItem(key) {
      if (throwStorage) throw new Error("storage disabled");
      return store.has(key) ? store.get(key) : null;
    },
    setItem(key, val) {
      if (throwStorage) throw new Error("storage disabled");
      store.set(key, String(val));
    },
  };
  const docEl = { lang: "en" };
  const window = {
    location: { search, href: `http://127.0.0.1:8799/viewer${search}` },
    history: {
      replaceState(_s, _t, url) {
        const parsed = new URL(String(url), window.location.href);
        window.location.href = parsed.href;
        window.location.search = parsed.search;
      },
    },
  };
  const document = { documentElement: docEl };
  const context = vm.createContext({ window, document, localStorage, URL, URLSearchParams });
  vm.runInContext(source, context);
  return { i18n: window.MonteI18n, window, document, store };
}

function placeholdersOf(text) {
  return [...String(text).matchAll(/\{([a-zA-Z0-9_]+)\}/g)].map(m => m[1]).sort();
}

function extractHtmlKeys(html) {
  const keys = [];
  for (const match of html.matchAll(/data-i18n(?:-[a-z-]+)?="([^"]+)"/g)) {
    keys.push(match[1]);
  }
  return keys;
}

for (const [label, source] of [
  ["crates/live_viewer/src/ui/i18n.js", strategyI18nSource],
  ["apps/live-viewer/i18n.js", staticI18nSource],
]) {
  test(`${label}: en and zh-CN dictionaries have identical key sets, non-empty values, and matching placeholders`, () => {
    const { i18n } = loadI18n(source);
    const enKeys = Object.keys(i18n.DICTS.en).sort();
    const zhKeys = Object.keys(i18n.DICTS["zh-CN"]).sort();
    assert.deepEqual(zhKeys, enKeys, "en and zh-CN must have identical keys");
    for (const key of enKeys) {
      assert.equal(typeof i18n.DICTS.en[key], "string", `en[${key}] must be string`);
      assert.equal(typeof i18n.DICTS["zh-CN"][key], "string", `zh-CN[${key}] must be string`);
      assert.ok(i18n.DICTS.en[key].length > 0, `en[${key}] must be non-empty`);
      assert.ok(i18n.DICTS["zh-CN"][key].length > 0, `zh-CN[${key}] must be non-empty`);
      assert.deepEqual(
        placeholdersOf(i18n.DICTS["zh-CN"][key]),
        placeholdersOf(i18n.DICTS.en[key]),
        `placeholder mismatch for key "${key}"`,
      );
    }
  });

  test(`${label}: missing-key fallback, interpolation, and invalid language handling`, () => {
    const { i18n } = loadI18n(source);
    assert.equal(i18n.getLang(), "en");
    assert.equal(i18n.t("nonexistent.key"), "nonexistent.key");
    assert.equal(i18n.t("ladder.midPrefix", { price: "12.345" }), "mid 12.345");
    assert.equal(i18n.t("ladder.seqPrefix", { seq: 0 }), "seq 0");

    i18n.setLang("zh-CN");
    assert.equal(i18n.getLang(), "zh-CN");
    assert.equal(i18n.t("ladder.midPrefix", { price: "12.345" }), "中间价 12.345");
    // Missing key in zh-CN falls back to en, then to key itself.
    delete i18n.DICTS["zh-CN"]["ladder.colPrice"];
    assert.equal(i18n.t("ladder.colPrice"), "Price");
    assert.equal(i18n.t("still.missing"), "still.missing");

    // Invalid language inputs normalize to null and fall back to default "en".
    for (const bad of ["fr", "", "   ", null, undefined, "__proto__", "constructor", "toString", 123]) {
      assert.equal(i18n.normalizeLang(bad), null, `expected null for ${String(bad)}`);
    }
    assert.equal(i18n.normalizeLang("zh"), "zh-CN");
    assert.equal(i18n.normalizeLang("zh-cn"), "zh-CN");
    assert.equal(i18n.normalizeLang("EN"), "en");
    assert.equal(i18n.setLang("fr"), "en");
    assert.equal(i18n.getLang(), "en");
  });

  test(`${label}: localStorage persistence, throwing storage safety, and URL ?lang= sync`, () => {
    // 1. Storage restore
    const restored = loadI18n(source, { storage: { "live-viewer-lang": "zh-CN" } });
    assert.equal(restored.i18n.getLang(), "zh-CN");
    assert.equal(restored.document.documentElement.lang, "zh-CN");

    // 2. Invalid stored value falls back to "en"
    const corrupt = loadI18n(source, { storage: { "live-viewer-lang": "de-DE" } });
    assert.equal(corrupt.i18n.getLang(), "en");

    // 3. URL param overrides storage and persists
    const fromUrl = loadI18n(source, {
      search: "?markets=PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4&lang=zh-CN&levels=12",
      storage: { "live-viewer-lang": "en" },
    });
    assert.equal(fromUrl.i18n.getLang(), "zh-CN");
    assert.equal(fromUrl.store.get("live-viewer-lang"), "zh-CN");

    // 4. Toggle back to "en" deletes lang param while preserving all other params verbatim
    fromUrl.i18n.toggleLang();
    assert.equal(fromUrl.i18n.getLang(), "en");
    assert.equal(fromUrl.store.get("live-viewer-lang"), "en");
    const paramsEn = new URL(fromUrl.window.location.href).searchParams;
    assert.equal(paramsEn.has("lang"), false);
    assert.equal(paramsEn.get("markets"), "PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4");
    assert.equal(paramsEn.get("levels"), "12");

    // 5. Toggle to "zh-CN" sets ?lang=zh-CN while preserving other params
    fromUrl.i18n.toggleLang();
    const paramsZh = new URL(fromUrl.window.location.href).searchParams;
    assert.equal(paramsZh.get("lang"), "zh-CN");
    assert.equal(paramsZh.get("markets"), "PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4");

    // 6. Throwing localStorage never breaks boot or toggling
    const noStorage = loadI18n(source, { throwStorage: true });
    assert.equal(noStorage.i18n.getLang(), "en");
    assert.equal(noStorage.i18n.toggleLang(), "zh-CN");
    assert.equal(noStorage.i18n.getLang(), "zh-CN");
  });
}

test("shared marketFilters.* dictionary keys match identically between both frontends", () => {
  const { i18n: strat } = loadI18n(strategyI18nSource);
  const { i18n: stat } = loadI18n(staticI18nSource);
  const stratKeys = Object.keys(strat.DICTS.en).filter(k => k.startsWith("marketFilters.")).sort();
  const statKeys = Object.keys(stat.DICTS.en).filter(k => k.startsWith("marketFilters.")).sort();
  assert.deepEqual(statKeys, stratKeys);
  for (const key of stratKeys) {
    assert.equal(stat.DICTS.en[key], strat.DICTS.en[key], `en mismatch for ${key}`);
    assert.equal(stat.DICTS["zh-CN"][key], strat.DICTS["zh-CN"][key], `zh-CN mismatch for ${key}`);
  }
});

test("all static HTML data-i18n* keys exist in their respective dictionaries and read-only-tag contract stays intact", () => {
  const { i18n: strat } = loadI18n(strategyI18nSource);
  const { i18n: stat } = loadI18n(staticI18nSource);
  assert.ok(bodyHtml.includes('class="read-only-tag" hidden'), "ui.rs read-only substring contract must be intact");
  const bodyKeys = extractHtmlKeys(bodyHtml);
  assert.ok(bodyKeys.length > 20);
  for (const key of bodyKeys) {
    assert.ok(Object.prototype.hasOwnProperty.call(strat.DICTS.en, key), `missing body.html key in en: ${key}`);
    assert.ok(Object.prototype.hasOwnProperty.call(strat.DICTS["zh-CN"], key), `missing body.html key in zh-CN: ${key}`);
  }
  const indexKeys = extractHtmlKeys(indexHtml);
  assert.ok(indexKeys.length >= 5);
  for (const key of indexKeys) {
    assert.ok(Object.prototype.hasOwnProperty.call(stat.DICTS.en, key), `missing index.html key in en: ${key}`);
    assert.ok(Object.prototype.hasOwnProperty.call(stat.DICTS["zh-CN"], key), `missing index.html key in zh-CN: ${key}`);
  }
});

test("applyDom translates child text spans without clobbering sibling child controls and updates #lang-toggle", () => {
  const { i18n } = loadI18n(strategyI18nSource);
  const span = { dataset: { i18n: "strategies.heading" }, textContent: "Strategies" };
  const input = { dataset: { i18nPlaceholder: "ladders.addInstrument", i18nAriaLabel: "ladders.addInstrument" }, placeholder: "Add Instrument", attrs: {}, setAttribute(k, v) { this.attrs[k] = v; } };
  const summary = { dataset: { i18nTitle: "strategies.collapse" }, title: "Collapse strategies", children: [{ tag: "svg" }, span, { id: "strategy-count" }] };
  const toggle = { id: "lang-toggle", textContent: "中文", title: "", dataset: {}, attrs: {}, setAttribute(k, v) { this.attrs[k] = v; } };
  const fakeRoot = {
    querySelectorAll(sel) {
      if (sel === "[data-i18n]") return [span];
      if (sel === "[data-i18n-title]") return [summary];
      if (sel === "[data-i18n-placeholder]") return [input];
      if (sel === "[data-i18n-aria-label]") return [input];
      return [];
    },
    querySelector(sel) {
      return sel === "#lang-toggle" ? toggle : null;
    },
  };
  i18n.setLang("zh-CN");
  i18n.applyDom(fakeRoot);
  assert.equal(span.textContent, "策略");
  assert.equal(summary.title, "折叠策略面板");
  assert.equal(summary.children.length, 3, "sibling SVG and #strategy-count nodes preserved");
  assert.equal(input.placeholder, "添加合约");
  assert.equal(input.attrs["aria-label"], "添加合约");
  assert.equal(toggle.textContent, "EN");
  assert.equal(toggle.attrs["aria-pressed"], "true");
  assert.equal(toggle.dataset.lang, "zh-CN");
});

test("domain identifiers (VENUE.SYMBOL, positionId, token_id, PREDICT, LEGACY) and dynamic messages stay verbatim in zh-CN", () => {
  const { i18n } = loadI18n(strategyI18nSource);
  i18n.setLang("zh-CN");
  assert.equal(i18n.translateStatusMessage("waiting for open ladders"), "等待打开盘口");
  assert.equal(i18n.translateStatusMessage("event stream reconnecting"), "事件流重连中");

  const dynamicSamples = [
    "PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4",
    "bad envelope on PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4: positionId=pos_1 token_id=0xabc PREDICT LEGACY",
    "connecting to NATS at 127.0.0.1:4222",
  ];
  for (const sample of dynamicSamples) {
    assert.equal(i18n.translateStatusMessage(sample), sample);
  }
  assert.equal(i18n.translateMode("Normal"), "正常");
  assert.equal(i18n.translateMode("ReducePosition"), "减仓");
  assert.equal(i18n.translateMode("Stopped"), "已停止");
  assert.equal(i18n.translateMode("NormalOutsideTradingHours"), "正常(休市)");
  assert.equal(i18n.translateMode("FutureUnknownMode"), "FutureUnknownMode");
});

test("MarketFilters.classify keeps canonical exchange and family identifiers under zh-CN", () => {
  const { window } = loadI18n(staticI18nSource);
  window.MonteI18n.setLang("zh-CN");
  vm.runInNewContext(marketFiltersSource, { window });
  const proto = window.MarketFilters.prototype;
  const predict = proto.classify("PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4");
  assert.deepEqual({ ...predict }, {
    instrument: "PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4",
    exchange: "PREDICT",
    family: "BTC",
  });
  assert.equal(proto.classify("LEGACY.UNKNOWN_TOKEN").family, "Other");
});

test("strategy control payloads stay byte-for-byte canonical under zh-CN while alerts localize", () => {
  const { i18n } = loadI18n(strategyI18nSource);
  i18n.setLang("zh-CN");
  const handlers = {};
  const context = vm.createContext({
    els: { strategyPanel: { addEventListener: (type, handler) => { handlers[type] = handler; } } },
    strategies: new Map([["Strategy:predict_mm", { strategy_id: "Strategy:predict_mm", drawdown_reduce: 50, drawdown_shutdown: 100 }]]),
    strategyControlDrafts: new Map(),
    sent: [],
    alerts: [],
    markStrategyPanelInteraction() {},
  });
  context.window = {
    MonteI18n: i18n,
    alert: message => context.alerts.push(message),
  };
  context.sendStrategyControl = (_strategyId, payload) => context.sent.push(payload);
  for (const [start, end] of [
    ['els.strategyPanel.addEventListener("input"', 'els.strategyPanel.addEventListener("change"'],
    ['els.strategyPanel.addEventListener("click"', 'els.strategyPanel.addEventListener("focusout"'],
    ["function updateStrategyDraftField(", "async function sendStrategyControl("],
  ]) {
    vm.runInContext(viewerSource.slice(viewerSource.indexOf(start), viewerSource.indexOf(end)), context);
  }
  const target = (dataset, value) => ({
    value,
    closest: selector => (selector.includes("data-strategy-") ? { dataset } : null),
  });
  handlers.input({ target: target({ strategyId: "Strategy:predict_mm", strategyControl: "drawdown_shutdown" }, "") });
  handlers.click({ target: target({ strategyId: "Strategy:predict_mm", strategyAction: "set-drawdown" }) });
  assert.equal(context.sent.length, 0);
  assert.equal(context.alerts.length, 1);
  assert.equal(context.alerts[0], "请在两个回撤字段中均输入数字；输入 0 表示关闭该限制。");

  handlers.input({ target: target({ strategyId: "Strategy:predict_mm", strategyControl: "drawdown_shutdown" }, "0") });
  handlers.click({ target: target({ strategyId: "Strategy:predict_mm", strategyAction: "set-drawdown" }) });
  assert.equal(
    JSON.stringify(context.sent),
    '[{"command":"set_drawdown_params","drawdown_reduce":50,"drawdown_shutdown":0}]',
  );
});

test("ladder book headers and order totals render localized zh-CN labels and canonical English when en", () => {
  const { i18n } = loadI18n(strategyI18nSource);
  const strategy = {
    active_orders: [{
      internal_order_id: "o1",
      instrument: "PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4",
      side: "buy",
      price: 10,
      quantity: 3000,
      remaining_quantity: 3000,
      filled_quantity: 0,
      status: "resting",
    }],
  };
  const context = vm.createContext({
    window: { MonteI18n: i18n },
    strategies: new Map([["Strategy:predict_mm", strategy]]),
    books: new Map(),
    escapeHtml: String,
    now: 10_000,
    currentViewerUnixMs() { return context.now; },
    maxLevels: 5,
    serverBookDepth: 50,
  });
  for (const [start, end] of [
    ["function canonicalInstrument(", "function applySnapshot("],
    ["function renderOrderTotals(", "const ORDER_STATE_ORDER"],
    ["const ORDER_STATE_ORDER", "function formatPrice("],
    ["function formatPrice(", "function initialMaxLevels("],
  ]) {
    vm.runInContext(viewerSource.slice(viewerSource.indexOf(start), viewerSource.indexOf(end)), context);
  }
  const book = {
    mid: 10.5,
    spread_bps: 12.34,
    asks: [{ price: 11, quantity: 100 }],
    bids: [{ price: 10, quantity: 100 }],
    trades: [{ side: "buy", price: 11, quantity: 5, count: 2, last_trade_unix_ms: 10_000 }],
  };
  const orderLevels = context.orderLevelsForInstrument("PREDICT.BTC-UPDOWN-4H-1798128000_YES_A1B2C3D4");

  i18n.setLang("zh-CN");
  const zhHtml = context.renderBookRows(book, orderLevels);
  assert.match(zhHtml, /<th class="price">价格<\/th><th class="qty">数量<\/th><th class="trades"[^>]*>成交<\/th><th class="orders">挂单<\/th><th class="depth">深度<\/th>/);
  assert.match(zhHtml, /中间价 10\.5 · 12\.34 bps/);
  assert.match(zhHtml, /title="2 笔买入"/);
  assert.match(context.renderOrderTotals(orderLevels), /1 单 3000 量/);

  i18n.setLang("en");
  const enHtml = context.renderBookRows(book, orderLevels);
  assert.match(enHtml, /<th class="price">Price<\/th><th class="qty">Qty<\/th><th class="trades"[^>]*>Trades<\/th><th class="orders">Orders<\/th><th class="depth">Depth<\/th>/);
  assert.match(enHtml, /mid 10\.5 · 12\.34 bps/);
  assert.match(enHtml, /title="2 buys"/);
  assert.match(context.renderOrderTotals(orderLevels), /1 ord 3000 qty/);
});

test("translateStatusMessage localizes NATS ladder-count status and read-only control errors without touching diagnostics", () => {
  for (const source of [strategyI18nSource, staticI18nSource]) {
    const { i18n } = loadI18n(source);
    assert.equal(i18n.translateStatusMessage("waiting for data on 3 ladders"), "waiting for data on 3 ladders");
    i18n.setLang("zh-CN");
    assert.equal(i18n.translateStatusMessage("waiting for data on 3 ladders"), "等待 3 个盘口的数据");
    const diagnostic = "waiting for data on 2 ladders; not allowed by --subject: PREDICT.BTC-UPDOWN-4H";
    assert.equal(i18n.translateStatusMessage(diagnostic), diagnostic);
  }

  const { i18n } = loadI18n(strategyI18nSource);
  i18n.setLang("zh-CN");
  assert.equal(
    i18n.translateStatusMessage("strategy control is disabled: the viewer runs with --read-only"),
    "策略控制已禁用：当前视图以只读模式（--read-only）运行",
  );
  assert.equal(
    i18n.translateStatusMessage("strategy control requires a valid X-Control-Token header"),
    "策略控制需要有效的 X-Control-Token 请求头",
  );
  assert.equal(
    i18n.translateStatusMessage("read-only preview"),
    "只读预览模式不支持修改策略控制",
  );
  assert.equal(
    i18n.translateStatusMessage("NATS timeout on Strategy:predict_mm"),
    "NATS timeout on Strategy:predict_mm",
  );
  i18n.setLang("en");
  assert.equal(
    i18n.translateStatusMessage("strategy control is disabled: the viewer runs with --read-only"),
    "strategy control is disabled: the viewer runs with --read-only",
  );
});

test("sendStrategyControl localizes static read-only alert in zh-CN and keeps set_mode / reset_hwm payloads canonical", async () => {
  const { i18n } = loadI18n(strategyI18nSource);
  i18n.setLang("zh-CN");
  const handlers = {};
  const fetchCalls = [];
  const alerts = [];
  const context = vm.createContext({
    els: { strategyPanel: { addEventListener: (type, handler) => { handlers[type] = handler; } } },
    strategies: new Map([["Strategy:predict_mm", { strategy_id: "Strategy:predict_mm", mode: "Normal", drawdown_reduce: 50, drawdown_shutdown: 100 }]]),
    strategyControlDrafts: new Map(),
    strategyControlBusy: new Set(),
    viewerControlToken: "",
    markStrategyPanelInteraction() {},
    renderStrategyPanel() {},
    render() {},
    currentViewerUnixMs() { return 10_000; },
    fetch: async (url, init) => {
      fetchCalls.push({ url, body: JSON.parse(init.body) });
      return {
        ok: false,
        status: 403,
        statusText: "Forbidden",
        text: async () => JSON.stringify({
          accepted: false,
          message: "strategy control is disabled: the viewer runs with --read-only",
        }),
      };
    },
    window: {
      MonteI18n: i18n,
      alert: message => alerts.push(message),
    },
  });
  for (const [start, end] of [
    ['els.strategyPanel.addEventListener("change"', 'els.strategyPanel.addEventListener("pointerdown"'],
    ['els.strategyPanel.addEventListener("click"', 'els.strategyPanel.addEventListener("focusout"'],
    ["function updateStrategyDraftField(", "function renderStatus("],
  ]) {
    vm.runInContext(viewerSource.slice(viewerSource.indexOf(start), viewerSource.indexOf(end)), context);
  }
  const target = (dataset, value) => ({
    value,
    closest: selector => (selector.includes("data-strategy-") ? { dataset } : null),
  });
  handlers.change({ target: target({ strategyId: "Strategy:predict_mm", strategyControl: "mode" }, "ReducePosition") });
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(fetchCalls[0], {
    url: "/strategy-control",
    body: { strategy_id: "Strategy:predict_mm", command: "set_mode", mode: "ReducePosition" },
  });
  assert.equal(alerts[0], "策略控制已禁用：当前视图以只读模式（--read-only）运行");

  handlers.click({ target: target({ strategyId: "Strategy:predict_mm", strategyAction: "reset-hwm" }) });
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(fetchCalls[1], {
    url: "/strategy-control",
    body: { strategy_id: "Strategy:predict_mm", command: "reset_high_water_mark" },
  });
});

test("strategy_chart.js markoutHorizonLabel localizes under zh-CN and preserves English fallback without MonteI18n", () => {
  const chartSource = readFileSync(new URL("../../../crates/live_viewer/src/ui/strategy_chart.js", import.meta.url), "utf8");
  const { i18n } = loadI18n(strategyI18nSource);
  const ctxWithI18n = vm.createContext({ window: { MonteI18n: i18n } });
  vm.runInContext(chartSource, ctxWithI18n);
  assert.equal(ctxWithI18n.markoutHorizonLabel(0), "fill");
  assert.equal(ctxWithI18n.markoutHorizonLabel(4), "4s");
  i18n.setLang("zh-CN");
  assert.equal(ctxWithI18n.markoutHorizonLabel(0), "成交");
  assert.equal(ctxWithI18n.markoutHorizonLabel(4), "4秒");

  const ctxBare = vm.createContext({ window: {} });
  vm.runInContext(chartSource, ctxBare);
  assert.equal(ctxBare.markoutHorizonLabel(0), "fill");
  assert.equal(ctxBare.markoutHorizonLabel(16), "16s");
});
