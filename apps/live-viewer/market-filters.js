/* Shared by the static frontend and the Rust server's embedded UI. */
window.MarketFilters = class MarketFilters {
  static families = [
    { key: "BTC", aliases: ["BTC", "CBBTC"] },
    { key: "ETH", aliases: ["ETH", "WETH"] },
    { key: "MON", aliases: ["MON"] },
    { key: "SOL", aliases: ["SOL"] },
    { key: "HYPE", aliases: ["HYPE"] },
    { key: "GOLD", aliases: ["GOLD", "XAU"] },
  ];

  constructor(root) {
    this.root = root;
    this.instruments = [];
    this.key = null;
    this.readUrl();
    root.innerHTML = `<div class="market-filters" aria-label="Market filters">
      ${["exchange", "family"].map(key => `<div class="market-filter" data-filter="${key}">
        <div class="filter-trigger"><button type="button" data-toggle aria-expanded="false" aria-controls="${key}-menu"></button><button type="button" data-clear aria-label="Clear ${key}" hidden>×</button></div>
        <div class="filter-menu" id="${key}-menu" hidden>
          <input type="search" aria-label="Search ${key === "exchange" ? "exchanges" : "product families"}" placeholder="Search ${key === "exchange" ? "exchanges" : "product families"}">
          <div class="filter-actions"><button type="button" data-bulk="none">Deselect All</button><button type="button" data-bulk="all">Select All</button></div>
          <div class="filter-options"></div>
        </div>
      </div>`).join("")}
      <button type="button" data-reset>Reset</button>
    </div><div class="feed-selector"></div>`;
    root.addEventListener("click", event => this.click(event));
    root.addEventListener("change", event => {
      const input = event.target.closest("input[data-value]");
      if (!input) return;
      const key = input.closest("[data-filter]").dataset.filter;
      if (input.checked) this.selected[key].add(input.dataset.value);
      else this.selected[key].delete(input.dataset.value);
      this.changed();
    });
    root.addEventListener("input", event => {
      if (event.target.type === "search") this.renderOptions(event.target.closest("[data-filter]"));
    });
    document.addEventListener("click", event => {
      if (!event.composedPath().includes(root)) this.close();
    });
    document.addEventListener("keydown", event => {
      if (event.key !== "Escape") return;
      const filter = this.root.querySelector('[aria-expanded="true"]')?.closest("[data-filter]");
      this.close();
      filter?.querySelector("[data-toggle]").focus();
    });
    window.addEventListener("popstate", () => { this.readUrl(); this.render(); });
    window.addEventListener("resize", () => this.position());
    this.applyI18n();
  }

  static t(key, fallback, params) {
    return typeof window !== "undefined" && window.MonteI18n ? window.MonteI18n.t(key, params) : fallback;
  }

  applyI18n() {
    const t = window.MarketFilters.t;
    const container = this.root.querySelector(".market-filters");
    if (container) container.setAttribute("aria-label", t("marketFilters.aria", "Market filters"));
    for (const filter of this.root.querySelectorAll("[data-filter]")) {
      const key = filter.dataset.filter;
      const isEx = key === "exchange";
      const clearBtn = filter.querySelector("[data-clear]");
      if (clearBtn) clearBtn.setAttribute("aria-label", t(isEx ? "marketFilters.clearExchange" : "marketFilters.clearFamily", `Clear ${key}`));
      const search = filter.querySelector("input[type=search]");
      if (search) {
        const searchLabel = t(isEx ? "marketFilters.searchExchange" : "marketFilters.searchFamily", `Search ${isEx ? "exchanges" : "product families"}`);
        search.setAttribute("aria-label", searchLabel);
        search.placeholder = searchLabel;
      }
      const noneBtn = filter.querySelector('[data-bulk="none"]');
      if (noneBtn) noneBtn.textContent = t("marketFilters.deselectAll", "Deselect All");
      const allBtn = filter.querySelector('[data-bulk="all"]');
      if (allBtn) allBtn.textContent = t("marketFilters.selectAll", "Select All");
    }
    const resetBtn = this.root.querySelector("[data-reset]");
    if (resetBtn) resetBtn.textContent = t("marketFilters.reset", "Reset");
    this.render();
  }

  readUrl() {
    const params = new URLSearchParams(window.location.search);
    this.selected = Object.fromEntries(["exchange", "family"].map(key => [key, new Set(params.getAll(key).filter(Boolean))]));
  }

  classify(instrument) {
    const [exchange, ...parts] = instrument.toUpperCase().split(".");
    const symbol = parts.pop() ?? "";
    const family = window.MarketFilters.families.find(group => group.aliases.some(alias => symbol.startsWith(alias)))?.key || "Other";
    return { instrument, exchange, family };
  }

  update(instruments) {
    const key = instruments.join("\n");
    if (this.key === key) return;
    this.key = key;
    this.instruments = instruments.map(instrument => this.classify(instrument));
    this.render();
  }

  matches(key, value) {
    return this.selected[key].size === 0 || this.selected[key].has(value);
  }

  options(key) {
    const other = key === "exchange" ? "family" : "exchange";
    const values = new Set([...this.instruments.map(item => item[key]), ...this.selected[key]]);
    if (key === "family") {
      window.MarketFilters.families.forEach(group => values.add(group.key));
      values.add("Other");
    }
    return [...values].map(value => ({ value, count: this.instruments.filter(item => item[key] === value && this.matches(other, item[other])).length }))
      .sort((a, b) => (key !== "exchange" && values.size < 20 ? b.count - a.count : 0) || a.value.localeCompare(b.value, undefined, { numeric: true }));
  }

  click(event) {
    if (event.target.closest("[data-reset]")) {
      this.selected.exchange.clear();
      this.selected.family.clear();
      const url = new URL(window.location.href);
      url.searchParams.delete("exchange");
      url.searchParams.delete("family");
      window.history.replaceState(null, "", url);
      this.close();
      this.render();
      return;
    }
    const filter = event.target.closest("[data-filter]");
    if (!filter) { this.close(); return; }
    const key = filter.dataset.filter;
    if (event.target.closest("[data-toggle]")) {
      const menu = filter.querySelector(".filter-menu");
      const opening = menu.hidden;
      this.close();
      if (opening) {
        menu.hidden = false;
        filter.querySelector("[data-toggle]").setAttribute("aria-expanded", "true");
        this.position();
        menu.querySelector("input").focus();
      }
      return;
    }
    const clear = event.target.closest("[data-clear]");
    const bulk = event.target.closest("[data-bulk]");
    const only = event.target.closest("[data-only]");
    if (clear || bulk || only) {
      this.selected[key] = new Set(only ? [only.dataset.only] : bulk?.dataset.bulk === "all" ? this.options(key).map(item => item.value) : []);
      this.changed();
    }
  }

  changed() {
    const url = new URL(window.location.href);
    for (const key of ["exchange", "family"]) {
      url.searchParams.delete(key);
      for (const value of this.selected[key].size ? [...this.selected[key]].sort() : [""]) url.searchParams.append(key, value);
    }
    window.history.replaceState(null, "", url);
    this.render();
  }

  close() {
    for (const filter of this.root.querySelectorAll("[data-filter]")) {
      filter.querySelector(".filter-menu").hidden = true;
      filter.querySelector("[data-toggle]").setAttribute("aria-expanded", "false");
      filter.querySelector("input[type=search]").value = "";
      this.renderOptions(filter);
    }
  }

  position() {
    for (const menu of this.root.querySelectorAll(".filter-menu:not([hidden])")) {
      menu.style.left = "0px";
      const rect = menu.getBoundingClientRect();
      menu.style.left = `${Math.min(0, window.innerWidth - rect.right - 12)}px`;
      menu.style.maxHeight = `${Math.max(120, window.innerHeight - rect.top - 12)}px`;
    }
  }

  displayValue(key, value) {
    return key === "family" && value === "Other"
      ? window.MarketFilters.t("marketFilters.otherFamily", "Other")
      : value;
  }

  renderOptions(filter) {
    const key = filter.dataset.filter;
    const search = filter.querySelector("input[type=search]").value.toLowerCase();
    const rows = this.options(key).filter(item =>
      item.value.toLowerCase().includes(search) || this.displayValue(key, item.value).toLowerCase().includes(search));
    const focused = document.activeElement;
    const focusValue = filter.contains(focused) ? focused.dataset.value : undefined;
    const focusOnly = filter.contains(focused) ? focused.dataset.only : undefined;
    const escape = window.MarketFilters.escape;
    const t = window.MarketFilters.t;
    const onlyLabel = escape(t("marketFilters.only", "Only"));
    filter.querySelector(".filter-options").innerHTML = rows.map(({ value, count }) => {
      const display = this.displayValue(key, value);
      const onlyAria = t("marketFilters.onlyAria", `Only ${display}`, { value: display });
      return `<div class="filter-option">
      <label><input type="checkbox" data-value="${escape(value)}" ${this.selected[key].has(value) ? "checked" : ""}><span>${escape(display)}</span><span class="filter-count">${count}</span></label>
      <button type="button" data-only="${escape(value)}" aria-label="${escape(onlyAria)}">${onlyLabel}</button>
    </div>`;
    }).join("") || `<div class="filter-no-matches">${escape(t("marketFilters.noMatches", "No matches"))}</div>`;
    if (focusValue !== undefined || focusOnly !== undefined) {
      [...filter.querySelectorAll('[data-value], [data-only]')].find(element =>
        focusValue !== undefined ? element.dataset.value === focusValue : element.dataset.only === focusOnly
      )?.focus({ preventScroll: true });
    }
  }

  render() {
    const t = window.MarketFilters.t;
    for (const filter of this.root.querySelectorAll("[data-filter]")) {
      const key = filter.dataset.filter;
      const isEx = key === "exchange";
      const selected = [...this.selected[key]];
      const plural = isEx ? "exchanges" : "product families";
      const summary = selected.length === 0
        ? t(isEx ? "marketFilters.allExchanges" : "marketFilters.allFamilies", `All ${plural}`)
        : selected.length === 1
          ? this.displayValue(key, selected[0])
          : t(isEx ? "marketFilters.countExchanges" : "marketFilters.countFamilies", `${selected.length} ${plural}`, { count: selected.length });
      const label = t(isEx ? "marketFilters.exchange" : "marketFilters.family", isEx ? "Exchange" : "Product family");
      const selectedList = selected.map(v => this.displayValue(key, v)).join(", ") || t("marketFilters.all", "all");
      filter.querySelector("[data-toggle]").textContent = `${summary} ▾`;
      filter.querySelector("[data-toggle]").setAttribute("aria-label", `${label}: ${selectedList}`);
      filter.querySelector("[data-clear]").hidden = !selected.length;
      filter.querySelector(".filter-trigger").classList.toggle("active", !!selected.length);
      this.renderOptions(filter);
    }
    const escape = window.MarketFilters.escape;
    this.root.querySelector(".feed-selector").innerHTML = this.instruments
      .filter(item => (this.selected.exchange.size > 0 || this.selected.family.size > 0)
        && this.matches("exchange", item.exchange) && this.matches("family", item.family))
      .map(item => `<button class="feed-chip" type="button" data-feed="${escape(item.instrument)}">${escape(item.instrument)}</button>`).join("");
    this.position();
  }

  static escape(value) {
    return String(value).replace(/[&<>"']/g, ch => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  }
};
