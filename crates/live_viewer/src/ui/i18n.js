/* Zero-dependency zh-CN / en UI i18n for LiveViewer Strategy Console. */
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

      "header.readOnly": "READ-ONLY",
      "header.switchToLight": "Switch to light mode",
      "header.switchToDark": "Switch to dark mode",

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

      "strategies.heading": "Strategies",
      "strategies.collapse": "Collapse strategies",
      "strategies.expand": "Expand strategies",
      "strategies.tableAria": "Strategy status",
      "strategies.resizeAria": "Resize strategy table",
      "strategies.resizeTitle": "Drag to resize; double-click to reset",
      "strategies.emptyFiltered": "No strategies match these filters",
      "strategies.emptyNone": "No strategy has published status yet",

      "col.strategy": "Strategy",
      "col.telemetry": "Telemetry",
      "col.state": "State",
      "col.controls": "Controls",
      "col.log": "Log",
      "col.instruments": "Instruments",
      "col.pnl": "PnL",
      "col.positions": "Positions",
      "col.fairValue": "Fair Value",
      "col.deltaMidBps": "Δ Mid bps",
      "col.deltaMidBpsTitle": "10s half-life EMA of (fair value − midpoint) / midpoint × 10,000. Positive = above midpoint.",
      "col.orders": "Orders",
      "col.subCxl": "Sub/Cxl",
      "col.subCxlTitle": "Submits / Cancels; sort by submits",
      "col.fills": "Fills",
      "col.rej": "Rej",
      "col.rejTitle": "Orders the venue rejected; refused cancels are not counted",
      "col.cxlRej": "CxlRej",
      "col.cxlRejTitle": "Cancels the venue refused, mostly orders that filled first",
      "col.volume": "Volume $",
      "col.volumeTitle": "Quote amount filled",
      "col.errors": "Errors",
      "col.errorsTitle": "Errors received by this page since the log was last opened, not counting cancels and modifies refused because the order had already filled",
      "col.gas": "Gas MON",
      "col.gasTitle": "MON this run's transactions have paid for gas",
      "col.moFill": "MO fill",
      "col.moFillTitle": "Fills marked to the PnL mark in effect when each was applied, in quote, net of fees: how far on the wrong side of the mark they already were",
      "col.mo1s": "MO 1s",
      "col.mo1sTitle": "Fills at least 1s old, marked to the PnL mark 1s after each, in quote, net of fees",
      "col.mo2s": "MO 2s",
      "col.mo2sTitle": "Fills at least 2s old, marked to the PnL mark 2s after each, in quote, net of fees",
      "col.mo4s": "MO 4s",
      "col.mo4sTitle": "Fills at least 4s old, marked to the PnL mark 4s after each, in quote, net of fees",
      "col.mo8s": "MO 8s",
      "col.mo8sTitle": "Fills at least 8s old, marked to the PnL mark 8s after each, in quote, net of fees",
      "col.mo16s": "MO 16s",
      "col.mo16sTitle": "Fills at least 16s old, marked to the PnL mark 16s after each, in quote, net of fees",

      "common.invalid": "invalid",

      "telemetry.Online": "Online",
      "telemetry.Stale": "Stale",
      "telemetry.Offline": "Offline",
      "telemetry.Unknown": "Unknown",
      "telemetry.noReceiveTime": "No strategy telemetry receive time",
      "telemetry.receivedAgo": "Strategy telemetry received {age}",

      "time.unknown": "unknown",
      "time.justNow": "just now",
      "time.ago": "{duration} ago",
      "time.now": "now",
      "time.sec": "{n}s",
      "time.min": "{n}m",
      "time.hour": "{n}h",

      "strategy.pnlMarkInvalid": "PnL mark invalid",
      "strategy.modeAria": "Mode",
      "strategy.modeReadOnlyTitle": "Run mode cannot be changed in read-only mode",
      "strategy.mode.Normal": "Normal",
      "strategy.mode.ReducePosition": "Reduce",
      "strategy.mode.NormalPaused": "NormalPaused",
      "strategy.mode.ReducePositionPaused": "ReducePositionPaused",
      "strategy.mode.NormalOutsideTradingHours": "NormalOutsideTradingHours",
      "strategy.mode.ReducePositionOutsideTradingHours": "ReducePositionOutsideTradingHours",
      "strategy.mode.Stopped": "Stopped",

      "feed.crossed": "crossed",
      "feed.crossedTitle": "Best bid above best ask on {feeds}; orders cancelled until it uncrosses",
      "feed.stale": "stale",
      "feed.staleTitle": "Data arriving too old on {feeds}; orders cancelled until it is fresh",
      "feed.gapped": "gapped",
      "feed.gappedTitle": "Messages lost on the way from the recorder on {feeds}; orders cancelled until the hold runs out",
      "feed.unseeded": "unseeded",
      "feed.unseededTitle": "Waiting for a snapshot on {feeds}",
      "feed.aFeed": "a feed",

      "action.details": "Details",
      "action.ladder": "Ladder",
      "action.chart": "Chart",
      "action.log": "Log",

      "wallet.unavailableInfo": "Wallet information unavailable",
      "wallet.unavailable": "unavailable",
      "wallet.label": "Wallet",
      "wallet.depositValue": "Deposit value ({currency})",
      "wallet.monGas": "MON balance (gas)",
      "wallet.balancesUnavailableLast": "Balances unavailable · last update {iso}",
      "wallet.balancesUnavailable": "Balances unavailable",
      "wallet.waiting": "Waiting for balances",
      "wallet.updatedUtc": "Updated {time} UTC",

      "detail.seq": "Seq",
      "detail.lastSeen": "Last Seen",
      "detail.highWater": "High Water",
      "detail.drawdown": "Drawdown",
      "detail.drawdownReduce": "Drawdown Reduce",
      "detail.drawdownShutdown": "Drawdown Shutdown",
      "detail.apply": "Apply",
      "detail.resetHwm": "Reset HWM",

      "actor.actor": "Actor",
      "actor.instrument": "Instrument",
      "actor.valuation": "Valuation",
      "actor.fairValue": "Fair Value",

      "alert.drawdownInvalid": "Enter a number in both drawdown fields; 0 turns a limit off.",
      "alert.controlRejected": "strategy control rejected",
      "alert.controlReadOnly": "strategy control is disabled: the viewer runs with --read-only",
      "alert.controlTokenRequired": "strategy control requires a valid X-Control-Token header",
      "alert.controlReadOnlyPreview": "read-only preview",

      "chart.title": "Chart",
      "chart.close": "Close",
      "chart.closeAria": "Close chart",
      "chart.thisRun": "{name} · this run",
      "chart.loading": "Loading history…",
      "chart.failed": "Failed to load history: {error}",
      "chart.collecting": "Collecting data: the viewer keeps a point every {seconds}s of this run.",
      "chart.pnlAria": "PnL over this run",
      "chart.markoutAria": "Cumulative markout net of fees by horizon over this run",
      "chart.noMarkouts": "This strategy reports no markouts.",
      "chart.pnl": "PnL",
      "chart.since": "since {time}",
      "chart.markoutHeading": "Cumulative markout, net of fees",
      "chart.moLabel": "MO {horizon}",
      "chart.horizonFill": "fill",
      "chart.horizonSec": "{seconds}s",
      "chart.collectingTicks": "collecting live ticks...",
      "chart.tipAsk": "Ask",
      "chart.tipBid": "Bid",
      "chart.tipFv": "FV ",
      "chart.tipOrders": "Orders",
      "chart.tipFills": "Fills",

      "log.title": "Log",
      "log.titleWithId": "Log · {id}",
      "log.errorsOnly": "Errors only",
      "log.follow": "Follow",
      "log.failed": "Failed to load log: {error}",
      "log.emptyErrors": "No errors yet for {id}",
      "log.emptyLines": "No log lines yet for {id}",

      "ladders.heading": "Ladders",
      "ladders.collapse": "Collapse ladders",
      "ladders.expand": "Expand ladders",
      "ladders.addInstrument": "Add Instrument",
      "ladders.howToAdd": "How to add instruments",
      "ladders.alreadyOpen": "Already open",
      "ladders.noMatchingInstruments": "No matching instruments",
      "ladders.viewAria": "Ladder view",
      "ladders.viewLadders": "Ladders",
      "ladders.viewLaddersTitle": "Show order-book ladders (click Chart on any ladder to expand)",
      "ladders.viewPrice": "Price",
      "ladders.viewPriceTitle": "Show all open instruments as a multi-chart price grid",
      "ladders.viewBoth": "Both",
      "ladders.viewBothTitle": "Show all open ladders with their price charts expanded",
      "ladders.windowAria": "Chart window",
      "ladders.window1mTitle": "Show last 1 minute of price & order history",
      "ladders.window5mTitle": "Show last 5 minutes of price & order history",
      "ladders.window15mTitle": "Show last 15 minutes of price & order history",
      "ladders.window30mTitle": "Show last 30 minutes of price & order history",
      "ladders.ordersToggle": "Orders",
      "ladders.ordersToggleTitle": "Toggle resting order lifetime lines and fill markers on charts",
      "ladders.sortAria": "Sort ladders",
      "ladders.sortAlphaTitle": "Sort currently open instruments alphabetically",
      "ladders.sortLive": "Traded First",
      "ladders.sortLiveTitle": "Move instruments with live running strategies to the front, preserving relative order",
      "ladders.levelsAria": "Book levels",
      "ladders.levelsLabel": "Levels",
      "ladders.levelsDecrease": "Show fewer levels",
      "ladders.levelsMaxAria": "Max book levels",
      "ladders.levelsIncrease": "Show more levels",
      "ladders.empty": "0 ladders",

      "ladder.selectStrategyTitle": "Select strategy for fair value & orders",
      "ladder.dragToReorder": "Drag to reorder",
      "ladder.dragToReorderLadders": "Drag to reorder ladders",
      "ladder.remove": "Remove",
      "ladder.removeLadder": "Remove ladder",
      "ladder.waitingForData": "waiting for data",
      "ladder.densityAria": "Ladder row density",
      "ladder.shrinkRows": "Shrink rows to show more ticks",
      "ladder.enlargeRows": "Enlarge rows to show fewer ticks",
      "ladder.hideChart": "Hide chart",
      "ladder.showChart": "Show live price & order-lifetime chart",
      "ladder.chartBtn": "Chart",
      "ladder.unseededNote": "not seeded · waiting for a snapshot",
      "ladder.fairValueTitle": "{actors} fair value",
      "ladder.orderTotalsTitle": "Open strategy orders across all price levels; quantities are remaining base-asset amounts. Includes submitted orders and pending cancels.",
      "ladder.bidsAria": "Bids",
      "ladder.offersAria": "Offers",
      "ladder.orderTotal": "{count} ord {qty} qty",
      "ladder.colPrice": "Price",
      "ladder.colQty": "Qty",
      "ladder.colTrades": "Trades",
      "ladder.colTradesTitle": "Market trades at each price in the last {seconds} seconds, buys in blue and sells in orange; each trade adds to its side's total and restarts its fade, and a trade on the other side replaces it. Trades inside the spread share the midpoint row.",
      "ladder.colOrders": "Orders",
      "ladder.colDepth": "Depth",
      "ladder.spreadRowTitle": "Trades and fills inside the spread",
      "ladder.rememberedQtyTitle": "Last known quantity; outside the current update range",
      "ladder.outsideAsk": " · ask {price} ↑",
      "ladder.outsideBid": " · bid {price} ↓",
      "ladder.midPrefix": "mid {price}",
      "ladder.spreadFallback": "spread",
      "ladder.seqPrefix": "seq {seq}",
      "ladder.tradeCountBuyOne": "{count} buy",
      "ladder.tradeCountBuyMany": "{count} buys",
      "ladder.tradeCountSellOne": "{count} sell",
      "ladder.tradeCountSellMany": "{count} sells",
      "ladder.tradeArrowBuy": "Buy trade at {price}",
      "ladder.tradeArrowSell": "Sell trade at {price}",
      "ladder.filledQtyTitle": "Filled quantity",
      "ladder.remainingQtyTitle": "Remaining quantity",
      "ladder.pendingCancelAria": "Pending cancel",
      "ladder.orderStateFilled": "Fully filled",
      "ladder.orderStateSubmitted": "Submitted, waiting for acknowledgement",
      "ladder.orderStatePendingCancel": "Pending cancel acknowledgement",
      "ladder.orderStateResting": "Submit acknowledged",

      "strategyFilters.aria": "Strategy filters",
      "strategyFilters.showAria": "Show strategies",
      "strategyFilters.viewAll": "All",
      "strategyFilters.viewOnline": "Online",
      "strategyFilters.viewRunning": "Running",
      "strategyFilters.labelInstrument": "Instrument",
      "strategyFilters.clear": "Clear {label}",
      "strategyFilters.search": "Search {label}",
      "strategyFilters.deselectAll": "Deselect All",
      "strategyFilters.selectAll": "Select All",
      "strategyFilters.reset": "Reset",
      "strategyFilters.only": "Only",
      "strategyFilters.onlyAria": "Only {value}",
      "strategyFilters.noMatches": "No matches",
      "strategyFilters.all": "All",
      "strategyFilters.selectedCount": "{count} selected",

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

      "header.readOnly": "只读",
      "header.switchToLight": "切换为浅色模式",
      "header.switchToDark": "切换为深色模式",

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

      "strategies.heading": "策略",
      "strategies.collapse": "折叠策略面板",
      "strategies.expand": "展开策略面板",
      "strategies.tableAria": "策略状态",
      "strategies.resizeAria": "调整策略表高度",
      "strategies.resizeTitle": "拖动调整高度；双击重置",
      "strategies.emptyFiltered": "没有符合筛选条件的策略",
      "strategies.emptyNone": "暂无策略发布状态",

      "col.strategy": "策略",
      "col.telemetry": "遥测",
      "col.state": "状态",
      "col.controls": "控制",
      "col.log": "日志",
      "col.instruments": "合约",
      "col.pnl": "盈亏",
      "col.positions": "持仓",
      "col.fairValue": "公允价",
      "col.deltaMidBps": "Δ 中间价",
      "col.deltaMidBpsTitle": "10秒半衰期 EMA：(公允价 − 中间价) / 中间价 × 10,000。正值表示高于中间价。",
      "col.orders": "挂单",
      "col.subCxl": "报/撤",
      "col.subCxlTitle": "报单 / 撤单数；按报单数排序",
      "col.fills": "成交",
      "col.rej": "拒单",
      "col.rejTitle": "交易所拒绝的订单数；被拒撤单不计入",
      "col.cxlRej": "撤拒",
      "col.cxlRejTitle": "交易所拒绝的撤单数（多为已先成交）",
      "col.volume": "成交额 $",
      "col.volumeTitle": "计价币种成交额",
      "col.errors": "错误",
      "col.errorsTitle": "自上次打开日志以来本页收到的错误数（不含因已成交导致的撤单/改单拒绝）",
      "col.gas": "Gas MON",
      "col.gasTitle": "本次运行交易支付的 MON Gas 费用",
      "col.moFill": "MO 成交",
      "col.moFillTitle": "按成交时生效的 PnL 标记价计算的净手续费成交标记损益（计价币种）",
      "col.mo1s": "MO 1秒",
      "col.mo1sTitle": "成交满 1 秒后按 1 秒后标记价计算的净手续费标记损益（计价币种）",
      "col.mo2s": "MO 2秒",
      "col.mo2sTitle": "成交满 2 秒后按 2 秒后标记价计算的净手续费标记损益（计价币种）",
      "col.mo4s": "MO 4秒",
      "col.mo4sTitle": "成交满 4 秒后按 4 秒后标记价计算的净手续费标记损益（计价币种）",
      "col.mo8s": "MO 8秒",
      "col.mo8sTitle": "成交满 8 秒后按 8 秒后标记价计算的净手续费标记损益（计价币种）",
      "col.mo16s": "MO 16秒",
      "col.mo16sTitle": "成交满 16 秒后按 16 秒后标记价计算的净手续费标记损益（计价币种）",

      "common.invalid": "无效",

      "telemetry.Online": "在线",
      "telemetry.Stale": "延迟",
      "telemetry.Offline": "离线",
      "telemetry.Unknown": "未知",
      "telemetry.noReceiveTime": "无策略遥测接收时间",
      "telemetry.receivedAgo": "策略遥测接收于 {age}",

      "time.unknown": "未知",
      "time.justNow": "刚刚",
      "time.ago": "{duration}前",
      "time.now": "现在",
      "time.sec": "{n}秒",
      "time.min": "{n}分",
      "time.hour": "{n}小时",

      "strategy.pnlMarkInvalid": "盈亏标记价无效",
      "strategy.modeAria": "模式",
      "strategy.modeReadOnlyTitle": "只读模式下不可修改运行模式",
      "strategy.mode.Normal": "正常",
      "strategy.mode.ReducePosition": "减仓",
      "strategy.mode.NormalPaused": "正常(暂停)",
      "strategy.mode.ReducePositionPaused": "减仓(暂停)",
      "strategy.mode.NormalOutsideTradingHours": "正常(休市)",
      "strategy.mode.ReducePositionOutsideTradingHours": "减仓(休市)",
      "strategy.mode.Stopped": "已停止",

      "feed.crossed": "交叉",
      "feed.crossedTitle": "{feeds} 出现买一高于卖一；订单已撤销直至恢复正常",
      "feed.stale": "过期",
      "feed.staleTitle": "{feeds} 行情数据过旧；订单已撤销直至数据刷新",
      "feed.gapped": "断序",
      "feed.gappedTitle": "{feeds} 存在行情消息丢包；订单已撤销直至暂停期结束",
      "feed.unseeded": "未初始化",
      "feed.unseededTitle": "等待 {feeds} 的行情快照",
      "feed.aFeed": "数据源",

      "action.details": "详情",
      "action.ladder": "盘口",
      "action.chart": "图表",
      "action.log": "日志",

      "wallet.unavailableInfo": "钱包信息不可用",
      "wallet.unavailable": "不可用",
      "wallet.label": "钱包",
      "wallet.depositValue": "保证金价值 ({currency})",
      "wallet.monGas": "MON 余额 (Gas)",
      "wallet.balancesUnavailableLast": "余额不可用 · 上次更新 {iso}",
      "wallet.balancesUnavailable": "余额不可用",
      "wallet.waiting": "等待余额数据",
      "wallet.updatedUtc": "更新于 {time} UTC",

      "detail.seq": "序号",
      "detail.lastSeen": "最近心跳",
      "detail.highWater": "历史高水位",
      "detail.drawdown": "当前回撤",
      "detail.drawdownReduce": "减仓回撤阈值",
      "detail.drawdownShutdown": "停机回撤阈值",
      "detail.apply": "应用",
      "detail.resetHwm": "重置高水位",

      "actor.actor": "执行器",
      "actor.instrument": "合约",
      "actor.valuation": "估值",
      "actor.fairValue": "公允价",

      "alert.drawdownInvalid": "请在两个回撤字段中均输入数字；输入 0 表示关闭该限制。",
      "alert.controlRejected": "策略控制指令被拒绝",
      "alert.controlReadOnly": "策略控制已禁用：当前视图以只读模式（--read-only）运行",
      "alert.controlTokenRequired": "策略控制需要有效的 X-Control-Token 请求头",
      "alert.controlReadOnlyPreview": "只读预览模式不支持修改策略控制",

      "chart.title": "图表",
      "chart.close": "关闭",
      "chart.closeAria": "关闭图表",
      "chart.thisRun": "{name} · 本次运行",
      "chart.loading": "正在加载历史数据…",
      "chart.failed": "历史数据加载失败：{error}",
      "chart.collecting": "正在收集数据：本次运行每 {seconds} 秒记录一个采样点。",
      "chart.pnlAria": "本次运行盈亏曲线",
      "chart.markoutAria": "本次运行各时间窗口累计净标记损益",
      "chart.noMarkouts": "该策略未上报标记损益数据。",
      "chart.pnl": "盈亏",
      "chart.since": "自 {time} 起",
      "chart.markoutHeading": "累计标记损益（净手续费）",
      "chart.moLabel": "MO {horizon}",
      "chart.horizonFill": "成交",
      "chart.horizonSec": "{seconds}秒",
      "chart.collectingTicks": "正在收集实时行情...",
      "chart.tipAsk": "卖一",
      "chart.tipBid": "买一",
      "chart.tipFv": "公允",
      "chart.tipOrders": "挂单",
      "chart.tipFills": "成交",

      "log.title": "日志",
      "log.titleWithId": "日志 · {id}",
      "log.errorsOnly": "仅看错误",
      "log.follow": "自动滚动",
      "log.failed": "日志加载失败：{error}",
      "log.emptyErrors": "{id} 暂无错误日志",
      "log.emptyLines": "{id} 暂无日志记录",

      "ladders.heading": "盘口阶梯",
      "ladders.collapse": "折叠盘口面板",
      "ladders.expand": "展开盘口面板",
      "ladders.addInstrument": "添加合约",
      "ladders.howToAdd": "如何添加合约",
      "ladders.alreadyOpen": "已打开",
      "ladders.noMatchingInstruments": "无匹配合约",
      "ladders.viewAria": "盘口视图",
      "ladders.viewLadders": "盘口",
      "ladders.viewLaddersTitle": "仅显示盘口阶梯（点击任意盘口上的图表可展开）",
      "ladders.viewPrice": "价格",
      "ladders.viewPriceTitle": "以多图价格网格显示所有已打开合约",
      "ladders.viewBoth": "双显",
      "ladders.viewBothTitle": "同时展开显示所有盘口及其价格图",
      "ladders.windowAria": "图表时间窗口",
      "ladders.window1mTitle": "显示最近 1 分钟价格与挂单历史",
      "ladders.window5mTitle": "显示最近 5 分钟价格与挂单历史",
      "ladders.window15mTitle": "显示最近 15 分钟价格与挂单历史",
      "ladders.window30mTitle": "显示最近 30 分钟价格与挂单历史",
      "ladders.ordersToggle": "挂单",
      "ladders.ordersToggleTitle": "切换图表上的挂单存续线与成交标记",
      "ladders.sortAria": "盘口排序",
      "ladders.sortAlphaTitle": "按合约名称字母顺序排列当前打开的盘口",
      "ladders.sortLive": "交易优先",
      "ladders.sortLiveTitle": "将有运行中策略的合约排在前面，保留相对顺序",
      "ladders.levelsAria": "盘口档位",
      "ladders.levelsLabel": "档位",
      "ladders.levelsDecrease": "减少显示档位",
      "ladders.levelsMaxAria": "最大盘口档位数",
      "ladders.levelsIncrease": "增加显示档位",
      "ladders.empty": "0 个盘口",

      "ladder.selectStrategyTitle": "选择用于显示公允价与挂单的策略",
      "ladder.dragToReorder": "拖动以重新排序",
      "ladder.dragToReorderLadders": "拖动以重新排序盘口",
      "ladder.remove": "移除",
      "ladder.removeLadder": "移除盘口",
      "ladder.waitingForData": "等待数据",
      "ladder.densityAria": "盘口行密度",
      "ladder.shrinkRows": "缩小行高以显示更多价位",
      "ladder.enlargeRows": "增大行高以显示更少价位",
      "ladder.hideChart": "隐藏图表",
      "ladder.showChart": "显示实时价格与挂单存续图",
      "ladder.chartBtn": "图表",
      "ladder.unseededNote": "未初始化 · 等待行情快照",
      "ladder.fairValueTitle": "{actors} 公允价",
      "ladder.orderTotalsTitle": "所有价位上的策略挂单汇总；数量为剩余基础资产数量（含已提交与待撤单）。",
      "ladder.bidsAria": "买单",
      "ladder.offersAria": "卖单",
      "ladder.orderTotal": "{count} 单 {qty} 量",
      "ladder.colPrice": "价格",
      "ladder.colQty": "数量",
      "ladder.colTrades": "成交",
      "ladder.colTradesTitle": "最近 {seconds} 秒各价位市场成交（买方蓝、卖方橙）；同方向累加并重置淡出，反方向替换；价差内成交合并显示在中间价行。",
      "ladder.colOrders": "挂单",
      "ladder.colDepth": "深度",
      "ladder.spreadRowTitle": "价差内的市场成交与策略成交",
      "ladder.rememberedQtyTitle": "上次已知数量；超出当前更新范围",
      "ladder.outsideAsk": " · 卖一 {price} ↑",
      "ladder.outsideBid": " · 买一 {price} ↓",
      "ladder.midPrefix": "中间价 {price}",
      "ladder.spreadFallback": "价差",
      "ladder.seqPrefix": "序号 {seq}",
      "ladder.tradeCountBuyOne": "{count} 笔买入",
      "ladder.tradeCountBuyMany": "{count} 笔买入",
      "ladder.tradeCountSellOne": "{count} 笔卖出",
      "ladder.tradeCountSellMany": "{count} 笔卖出",
      "ladder.tradeArrowBuy": "买入成交 @ {price}",
      "ladder.tradeArrowSell": "卖出成交 @ {price}",
      "ladder.filledQtyTitle": "已成交数量",
      "ladder.remainingQtyTitle": "剩余数量",
      "ladder.pendingCancelAria": "待撤单",
      "ladder.orderStateFilled": "完全成交",
      "ladder.orderStateSubmitted": "已提交，等待确认",
      "ladder.orderStatePendingCancel": "待撤单确认",
      "ladder.orderStateResting": "挂单已确认",

      "strategyFilters.aria": "策略筛选",
      "strategyFilters.showAria": "显示策略",
      "strategyFilters.viewAll": "全部",
      "strategyFilters.viewOnline": "在线",
      "strategyFilters.viewRunning": "运行中",
      "strategyFilters.labelInstrument": "合约",
      "strategyFilters.clear": "清除{label}",
      "strategyFilters.search": "搜索{label}",
      "strategyFilters.deselectAll": "全不选",
      "strategyFilters.selectAll": "全选",
      "strategyFilters.reset": "重置",
      "strategyFilters.only": "仅此项",
      "strategyFilters.onlyAria": "仅选择 {value}",
      "strategyFilters.noMatches": "无匹配项",
      "strategyFilters.all": "全部",
      "strategyFilters.selectedCount": "已选 {count} 项",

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
    "strategy control rejected": "alert.controlRejected",
    "strategy control is disabled: the viewer runs with --read-only": "alert.controlReadOnly",
    "strategy control requires a valid X-Control-Token header": "alert.controlTokenRequired",
    "read-only preview": "alert.controlReadOnlyPreview",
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

  function translateMode(mode) {
    const raw = String(mode ?? "");
    const key = `strategy.mode.${raw}`;
    return hasOwn(DICTS[DEFAULT_LANG], key) ? t(key) : raw;
  }

  function translateTelemetry(label) {
    const raw = String(label ?? "");
    const key = `telemetry.${raw}`;
    return hasOwn(DICTS[DEFAULT_LANG], key) ? t(key) : raw;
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
    translateMode,
    translateTelemetry,
  };

  if (typeof window !== "undefined") {
    window.MonteI18n = api;
  }
})();
