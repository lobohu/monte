const URL_PARAM_LEVELS = "levels";
const URL_PARAM_MARKETS = "markets";
const MIN_LEVELS = 1;
const MAX_LEVELS = 200;
const DEFAULT_LEVELS = 15;

const viewerConfig = window.LIVE_VIEWER_CONFIG || {};
const backendUrl = normalizeBackendUrl(viewerConfig.backendUrl || "");
const withCredentials = viewerConfig.withCredentials !== false;

const books = new Map();
const feeds = new Map();
const ladders = new Set(initialMarkets());
let latestStatus = { connection: "starting", message: "starting" };
let serverBookDepth = 50;
let maxLevels = initialMaxLevels();
let maxLevelsIsUserSet = urlHasParam(URL_PARAM_LEVELS);
let renderedDatalistKey = "";
let pendingAvailableRender = false;
let emptyLaddersRendered = false;

const els = {
  form: document.getElementById("add-form"),
  input: document.getElementById("instrument-input"),
  options: document.getElementById("feed-options"),
  levelsInput: document.getElementById("levels-input"),
  available: document.getElementById("available"),
  ladders: document.getElementById("ladders"),
  statusText: document.getElementById("status-text"),
  statusDot: document.getElementById("status-dot"),
  themeToggle: document.getElementById("theme-toggle"),
  langToggle: document.getElementById("lang-toggle"),
};

function tr(key, fallback, params) {
  return typeof window !== "undefined" && window.MonteI18n ? window.MonteI18n.t(key, params) : fallback;
}

const marketFilters = new window.MarketFilters(els.available);

if (typeof window !== "undefined" && window.MonteI18n) {
  window.MonteI18n.applyDom(document);
  if (els.langToggle) {
    els.langToggle.addEventListener("click", () => {
      window.MonteI18n.toggleLang();
      window.MonteI18n.applyDom(document);
      marketFilters.applyI18n();
      emptyLaddersRendered = false;
      render();
    });
  }
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
}

els.themeToggle.addEventListener("click", () => {
  const current = document.documentElement.dataset.theme === "dark" ? "dark" : "light";
  applyTheme(current === "dark" ? "light" : "dark");
});
applyTheme("light");

els.levelsInput.value = String(maxLevels);

els.levelsInput.addEventListener("input", () => {
  maxLevels = parseMaxLevels(els.levelsInput.value) || MIN_LEVELS;
  maxLevelsIsUserSet = true;
  els.levelsInput.value = String(maxLevels);
  syncUrlParams();
  renderLadders();
});

els.form.addEventListener("submit", event => {
  event.preventDefault();
  const instrument = canonicalInstrument(els.input.value);
  if (!instrument) return;
  ladders.add(instrument);
  els.input.value = "";
  syncUrlParams();
  renderLadders();
});

els.input.addEventListener("blur", () => {
  if (pendingAvailableRender) {
    renderAvailable();
  }
});

els.available.addEventListener("click", event => {
  const button = event.target.closest("button[data-feed]");
  if (!button) return;
  ladders.add(button.dataset.feed);
  syncUrlParams();
  renderLadders();
});

els.ladders.addEventListener("pointerdown", event => {
  if (event.button !== 0) return;
  removeLadderFromEvent(event);
});

els.ladders.addEventListener("click", event => {
  removeLadderFromEvent(event);
});

function canonicalInstrument(value) {
  return String(value || "").trim().toUpperCase();
}

function applySnapshot(snapshot) {
  serverBookDepth = parseMaxLevels(snapshot.book_depth) || serverBookDepth;
  if (!maxLevelsIsUserSet) {
    maxLevels = Math.min(DEFAULT_LEVELS, serverBookDepth);
    els.levelsInput.value = String(maxLevels);
    if (ladders.size > 0 && !urlHasParam(URL_PARAM_LEVELS)) {
      syncUrlParams();
    }
  }
  latestStatus = snapshot.status || latestStatus;
  for (const instrument of snapshot.available_instruments || []) {
    if (!feeds.has(instrument)) feeds.set(instrument, { instrument, feed_id: instrument, channel: "default" });
  }
  books.clear();
  for (const feed of snapshot.feeds || []) {
    feeds.set(feed.instrument, feed);
  }
  for (const book of snapshot.books || []) {
    books.set(book.instrument, book);
    if (!feeds.has(book.instrument)) {
      feeds.set(book.instrument, {
        instrument: book.instrument,
        feed_id: book.instrument,
        channel: "default",
      });
    }
  }
  render();
}

function render() {
  renderStatus();
  renderAvailable();
  renderLadders();
}

function renderStatus() {
  const label = latestStatus.connection || "unknown";
  const i18n = typeof window !== "undefined" ? window.MonteI18n : null;
  const connText = i18n ? i18n.translateConnection(label) : label;
  const msgText = i18n ? i18n.translateStatusMessage(latestStatus.message || "") : (latestStatus.message || "");
  els.statusText.textContent = `${connText}: ${msgText}`;
  els.statusDot.classList.toggle("connected", label === "connected");
}

function renderAvailable() {
  const instruments = Array.from(feeds.keys()).sort();
  const feedListKey = instruments.join("\n");
  if (feedListKey !== renderedDatalistKey && document.activeElement === els.input) {
    pendingAvailableRender = true;
  } else if (feedListKey !== renderedDatalistKey) {
    els.options.innerHTML = instruments
      .map(instrument => `<option value="${escapeHtml(instrument)}"></option>`)
      .join("");
    renderedDatalistKey = feedListKey;
    pendingAvailableRender = false;
  }

  marketFilters.update(instruments);
}

function renderLadders() {
  const instruments = Array.from(ladders);
  if (instruments.length === 0) {
    if (!emptyLaddersRendered) {
      els.ladders.innerHTML = `<div class="empty">${escapeHtml(tr("ladders.empty", "0 ladders"))}</div>`;
      emptyLaddersRendered = true;
    }
    return;
  }
  emptyLaddersRendered = false;
  els.ladders.innerHTML = instruments.map(renderLadder).join("");
}

function removeLadderFromEvent(event) {
  const button = event.target.closest("button.remove[data-instrument]");
  if (!button) return;
  event.preventDefault();
  event.stopPropagation();
  ladders.delete(button.dataset.instrument);
  syncUrlParams();
  renderLadders();
}

function renderLadder(instrument) {
  const book = books.get(instrument);
  const feed = feeds.get(instrument) || {};
  const channel = (feed.channel || "").trim();
  const meta = [
    channel && channel.toLowerCase() !== "default" ? channel : null,
    book?.publisher_sequence != null ? tr("ladder.seqPrefix", `seq ${book.publisher_sequence}`, { seq: book.publisher_sequence }) : null,
    book?.mid != null ? tr("ladder.midPrefix", `mid ${formatPrice(book.mid)}`, { price: formatPrice(book.mid) }) : null,
    book?.spread_bps != null ? `${formatNumber(book.spread_bps, 2)} bps` : null,
  ].filter(Boolean).join(" · ");
  const body = book ? renderBookRows(book) : `<div class="waiting">${escapeHtml(tr("ladder.waitingForData", "waiting for data"))}</div>`;
  const removeLabel = escapeHtml(tr("ladder.removeLadder", "Remove ladder"));
  return `<section class="ladder">
    <div class="ladder-header">
      <div class="instrument">${escapeHtml(instrument)}</div>
      <button class="remove" type="button" data-instrument="${escapeHtml(instrument)}" title="${removeLabel}" aria-label="${removeLabel}">×</button>
      <div class="ladder-meta">${escapeHtml(meta || feed.feed_id || "")}</div>
    </div>
    ${body}
  </section>`;
}

function renderBookRows(book) {
  const depth = maxLevels || serverBookDepth;
  const asks = (book.asks || []).slice(0, depth).reverse();
  const bids = (book.bids || []).slice(0, depth);
  const levels = [...asks, ...bids];
  const qtyFractionDigits = maxFractionDigits(levels, level => formatQuantity(level.quantity));
  const priceFractionDigits = maxFractionDigits(levels, level => formatPrice(level.price));
  const maxQty = Math.max(1, ...asks.map(l => l.quantity || 0), ...bids.map(l => l.quantity || 0));
  const spacerRow = `<tr class="spacer-row" aria-hidden="true"><td colspan="3">&nbsp;</td></tr>`;
  const upperSpacers = spacerRow.repeat(Math.max(0, depth - asks.length));
  const lowerSpacers = spacerRow.repeat(Math.max(0, depth - bids.length));
  return `<div class="book-scroll"><table class="book-table">
    <thead><tr><th class="qty">${escapeHtml(tr("ladder.colQty", "Qty"))}</th><th class="price">${escapeHtml(tr("ladder.colPrice", "Price"))}</th><th class="depth">${escapeHtml(tr("ladder.colDepth", "Depth"))}</th></tr></thead>
    <tbody>
      ${upperSpacers}${asks.map(level => renderLevel(level, maxQty, "ask-row", qtyFractionDigits, priceFractionDigits)).join("")}
      <tr class="mid-row"><td colspan="3">${midLabel(book)}</td></tr>
      ${bids.map(level => renderLevel(level, maxQty, "bid-row", qtyFractionDigits, priceFractionDigits)).join("")}${lowerSpacers}
    </tbody>
  </table></div>`;
}

function renderLevel(level, maxQty, cls, qtyFractionDigits, priceFractionDigits) {
  const width = Math.max(2, Math.min(100, (Number(level.quantity || 0) / maxQty) * 100));
  return `<tr class="${cls}">
    <td class="qty">${renderAlignedNumber(formatQuantity(level.quantity), qtyFractionDigits)}</td>
    <td class="price">${renderAlignedNumber(formatPrice(level.price), priceFractionDigits)}</td>
    <td class="depth"><span class="bar" style="width:${width}%"></span></td>
  </tr>`;
}

function midLabel(book) {
  const parts = [];
  if (book.mid != null) parts.push(tr("ladder.midPrefix", `mid ${formatPrice(book.mid)}`, { price: formatPrice(book.mid) }));
  if (book.spread_bps != null) parts.push(`${formatNumber(book.spread_bps, 2)} bps`);
  return escapeHtml(parts.join(" · ") || tr("ladder.spreadFallback", "spread"));
}

function formatPrice(value) {
  return formatNumber(value, priceDecimals(value));
}

function formatQuantity(value) {
  return formatNumber(value, quantityDecimals(value));
}

function formatNumber(value, decimals) {
  if (!Number.isFinite(Number(value))) return "";
  return Number(value).toFixed(decimals).replace(/[.]?0+$/, "");
}

function maxFractionDigits(values, formatter) {
  return values.reduce((max, value) => {
    const formatted = formatter(value);
    const decimalIndex = formatted.indexOf(".");
    return Math.max(max, decimalIndex === -1 ? 0 : formatted.length - decimalIndex - 1);
  }, 0);
}

function renderAlignedNumber(formatted, fractionDigits) {
  if (!formatted) return "";
  const [integer, fraction = ""] = formatted.split(".");
  if (fractionDigits <= 0) {
    return `<span class="number"><span class="number-int">${escapeHtml(integer)}</span></span>`;
  }
  const dotClass = fraction ? "number-dot" : "number-dot number-placeholder";
  return `<span class="number number-decimal" style="--fraction-ch:${fractionDigits}ch"><span class="number-int">${escapeHtml(integer)}</span><span class="${dotClass}">.</span><span class="number-frac">${escapeHtml(fraction)}</span></span>`;
}

function priceDecimals(value) {
  const abs = Math.abs(Number(value));
  if (abs >= 1000) return 2;
  if (abs >= 1) return 5;
  return 8;
}

function quantityDecimals(value) {
  const abs = Math.abs(Number(value));
  if (abs >= 1000) return 1;
  if (abs >= 1) return 4;
  return 6;
}

function initialMaxLevels() {
  return parseMaxLevels(new URLSearchParams(window.location.search).get(URL_PARAM_LEVELS)) || DEFAULT_LEVELS;
}

function initialMarkets() {
  const params = new URLSearchParams(window.location.search);
  const rawMarkets = [
    params.get(URL_PARAM_MARKETS) || "",
    ...params.getAll("market"),
  ];
  return rawMarkets
    .flatMap(value => String(value).split(","))
    .map(canonicalInstrument)
    .filter(Boolean);
}

function parseMaxLevels(value) {
  const parsed = Number.parseInt(String(value ?? ""), 10);
  if (!Number.isFinite(parsed)) return null;
  return Math.max(MIN_LEVELS, Math.min(MAX_LEVELS, parsed));
}

function syncUrlParams() {
  syncLadderSubscriptions();
  const url = new URL(window.location.href);
  const levels = maxLevels || serverBookDepth;
  if (levels) {
    url.searchParams.set(URL_PARAM_LEVELS, String(levels));
  }
  const markets = Array.from(ladders);
  if (markets.length > 0) {
    url.searchParams.set(URL_PARAM_MARKETS, markets.join(","));
  } else {
    url.searchParams.delete(URL_PARAM_MARKETS);
  }
  url.searchParams.delete("market");
  if (url.href !== window.location.href) {
    window.history.replaceState(null, "", url);
  }
}

function urlHasParam(name) {
  return new URLSearchParams(window.location.search).has(name);
}

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, ch => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    "\"": "&quot;",
    "'": "&#39;",
  }[ch]));
}

function normalizeBackendUrl(value) {
  return String(value || "").trim().replace(/\/+$/, "");
}

function backendPath(path) {
  return `${backendUrl}${path}`;
}

let events;
let subscribedLadders;
function syncLadderSubscriptions() {
  const selection = Array.from(ladders).sort().join(",");
  if (selection === subscribedLadders) return;
  subscribedLadders = selection;
  if (events) events.close();
  for (const instrument of books.keys()) {
    if (!ladders.has(instrument)) books.delete(instrument);
  }
  const path = `/events?instruments=${encodeURIComponent(selection)}`;
  events = new EventSource(backendPath(path), { withCredentials });
  events.addEventListener("snapshot", event => applySnapshot(JSON.parse(event.data)));
  events.addEventListener("books", event => applySnapshot(JSON.parse(event.data)));
  events.addEventListener("status", event => applySnapshot(JSON.parse(event.data)));
  events.onerror = () => {
    latestStatus = { connection: "disconnected", message: "event stream reconnecting" };
    renderStatus();
  };
}
syncLadderSubscriptions();
