/* One chart session per timeframe and date selection. All times are UTC seconds. */
class GoldViewport {
  constructor(tf, dates){
    this.tf = tf;
    this.dates = dates;
    this.state = initMarketChart();
    this.scale = this.state.chart.timeScale();
    this.scale.applyOptions({timeVisible:tf !== 'D1', minBarSpacing:0.1});
    this.cache = new Map();
    this.cursor = null;
    this.events = new AbortController();
    const interact = event => {
      if (event.type === 'pointermove' && !event.buttons) return;
      this.interacted = true;
      this.queuePage();
    };
    for (const event of ['pointermove', 'wheel', 'touchmove']){
      $('#mainChart').addEventListener(event, interact, {passive:true, signal:this.events.signal});
    }
    this.onRange = () => this.rangeChanged();
    this.scale.subscribeVisibleLogicalRangeChange(this.onRange);
    this.rangeChanged();
  }

  pause(){
    clearTimeout(this.feedTimer);
    clearTimeout(this.pageTimer);
    clearTimeout(this.analysisTimer);
    this.feedRequest?.abort();
    this.pageRequest?.abort();
    this.analysisRequest?.abort();
    this.feedRequest = this.pageRequest = this.analysisRequest = null;
    this.pageTimer = this.analysisTimer = null;
    this.pageStatus = null;
  }

  resume(){
    this.key = null;
    this.rangeChanged();
    this.loadCandles();
  }

  dispose(){
    this.disposed = true;
    this.pause();
    this.events.abort();
    this.scale.unsubscribeVisibleLogicalRangeChange(this.onRange);
    this.state.chart.remove();
  }

  async get(path, params, controller){
    const response = await fetch(path + '?' + new URLSearchParams({tf:this.tf, ...params}),
      {signal:controller.signal});
    const data = await response.json();
    if (!response.ok || data.error) throw new Error(data.error || response.statusText);
    if (data.tf !== this.tf) throw new Error('返回的行情周期与图表不一致');
    for (const field of ['start', 'end', 'before']){
      if (params?.[field] != null && data[field] !== params[field]) throw new Error('返回的行情区间与图表不一致');
    }
    return data;
  }

  async loadCandles(){
    if (this.disposed || document.hidden || this.feedRequest) return;
    const controller = this.feedRequest = new AbortController();
    let retry = true;
    try {
      const data = await this.get('/api/gold/candles', this.dates, controller);
      if (controller.signal.aborted) return;
      this.seconds = data.period_seconds;
      this.feedStatus = data.sync_status;
      if (!this.hasSnapshot || data.next_before == null) this.cursor = data.next_before;
      else if (this.cursor != null) this.cursor = Math.min(this.cursor, data.next_before);
      this.hasSnapshot = true;
      this.merge(data.candles, {snapshot:true, asOf:data.end});
      retry = !this.dates || !this.settled(data.sync_status);
    } catch (error){
      if (!controller.signal.aborted) this.feedStatus = error.message;
    } finally {
      if (!controller.signal.aborted){
        this.feedRequest = null;
        this.updateStatus();
        if (retry) this.feedTimer = setTimeout(() => this.loadCandles(), 5000);
      }
    }
  }

  settled(status){
    return status === 'local' || status === 'ready';
  }

  updateStatus(){
    const label = status => syncLabels[status] || status;
    const details = [this.tf + ' · ' + label(this.feedStatus || '正在读取行情')];
    if (this.pageStatus) details.push('历史 · ' + label(this.pageStatus));
    for (const [period, status] of Object.entries(this.analysisStatus || {})){
      if (period !== this.tf || !this.settled(status)) details.push(period + ' · ' + label(status));
    }
    const omitted = Object.entries(this.omitted || {}).map(([p, n]) => p + '（' + n + ' 根）');
    if (omitted.length) details.push('未参与共振：' + omitted.join('、'));
    $('#goldStatus').textContent = details.join('　');
    $('#dirDot').classList.toggle('off', this.feedStatus !== 'ready');
  }

  nearStart(){
    const range = this.scale.getVisibleLogicalRange();
    if (this.cursor == null) return false;
    if (!range) return this.interacted && !this.state.bars.length;
    return range.from <= 25 && (this.interacted || !this.dates || range.from < -0.5);
  }

  queuePage(delay = 0){
    if (!this.nearStart()){
      clearTimeout(this.pageTimer);
      this.pageTimer = null;
      if (this.pageRequest){
        this.pageRequest.abort();
        this.pageRequest = null;
      }
      if (this.pageStatus){
        this.pageStatus = null;
        this.updateStatus();
      }
    } else if (!this.pageRequest && this.pageTimer == null){
      this.pageTimer = setTimeout(() => {
        this.pageTimer = null;
        this.loadPage();
      }, delay);
    }
  }

  async loadPage(){
    if (this.disposed || document.hidden || !this.nearStart()) return;
    const before = this.cursor;
    const controller = this.pageRequest = new AbortController();
    this.pageStatus = 'syncing';
    this.updateStatus();
    try {
      const data = await this.get('/api/gold/candles', {before}, controller);
      if (controller.signal.aborted || before !== this.cursor) return;
      this.cursor = data.next_before;
      this.pageStatus = this.settled(data.sync_status) ? null : data.sync_status;
      this.updateStatus();
      this.merge(data.candles);
    } catch (error){
      if (!controller.signal.aborted) this.pageStatus = error.message;
    } finally {
      if (!controller.signal.aborted){
        this.pageRequest = null;
        this.updateStatus();
        // An empty confirmed break advances the cursor. Pending pages retry the same one.
        this.queuePage(this.cursor === before ? 5000 : 0);
      }
    }
  }

  merge(incoming, {snapshot = false, fill = false, asOf} = {}){
    const state = this.state, previous = state.bars;
    const last = previous.at(-1);
    const byTime = new Map(previous.map(bar => [bar.time, bar]));
    const changed = [];
    for (const bar of incoming){
      const old = byTime.get(bar.time);
      if (old && !old.forming) continue;
      byTime.set(bar.time, bar);
      changed.push(bar);
    }
    // A busy collector may omit a still-open preview during history backfill.
    const removePreview = snapshot && last?.forming && asOf >= last.time + this.seconds
      && !incoming.some(bar => bar.time === last.time);
    if (removePreview) byTime.delete(last.time);
    if (changed.length || removePreview){
      const logical = this.scale.getVisibleLogicalRange();
      const bars = [...byTime.values()].sort((a,b) => a.time - b.time);
      const tailOnly = last && !removePreview && changed.every(bar => bar.time >= last.time);
      this.mutating = true;
      try {
        state.bars = bars;
        if (tailOnly){
          for (const bar of changed){
            state.candles.update(bar);
            state.volume.update(volumePoint(bar));
          }
        } else {
          state.candles.setData(bars);
          state.volume.setData(bars.map(volumePoint));
        }
        if (bars.length && (!last || (this.dates && (snapshot || fill) && !this.interacted))){
          const from = this.dates ? 0 : bars.length - 150;
          this.scale.setVisibleLogicalRange({from:Math.min(from, bars.length - 2), to:bars.length - 1});
        } else if (logical && bars.length){
          // Anchor the same candle and fractional offset across prepends and gap fills.
          const index = Math.min(previous.length - 1, Math.max(0, Math.ceil(logical.from)));
          const follow = !this.dates && snapshot && logical.to >= previous.length - 1 - 0.00001;
          const anchor = bars.findIndex(bar => bar.time >= previous[index].time);
          const shift = follow ? bars.length - previous.length
            : (anchor < 0 ? bars.length - 1 : anchor) - index;
          if (shift || !tailOnly || bars.length !== previous.length){
            this.scale.setVisibleLogicalRange({from:logical.from + shift, to:logical.to + shift});
          }
        }
      } finally { this.mutating = false; }
    }
    this.rangeChanged();
  }

  selection(){
    const range = this.scale.getVisibleLogicalRange(), bars = this.state.bars;
    // Logical coordinates are fractional. Include candle centers inside the plot.
    const first = range ? Math.max(0, Math.ceil(range.from - 0.00001)) : 0;
    const endIndex = range ? Math.min(bars.length, Math.floor(range.to + 0.00001) + 1) : 0;
    const visible = bars.slice(first, Math.max(first, endIndex));
    const closed = visible.filter(bar => !bar.forming);
    const start = closed[0]?.time, last = closed.at(-1);
    const end = last ? last.time + this.seconds : undefined;
    const params = {scope:'viewport', source:'gold', start, end, ...analysisOptions()};
    const key = JSON.stringify([this.tf, params, closed.length]);
    return {key, params, closed, last, visibleLast:visible.at(-1), range};
  }

  rangeChanged(){
    if (this.disposed || document.hidden || this.mutating) return;
    const view = this.selection();
    this.queuePage();
    this.state.visibleLast = view.visibleLast;
    const span = view.last ? beijingTime(view.params.start) + ' — ' + beijingTime(view.params.end) : '—';
    $('#chartHint').textContent = this.tf + ' · 北京时间 ' + span + ' · 已收盘 ' + view.closed.length + ' 根'
      + (view.visibleLast?.forming ? ' · 末根形成中' : '');
    const moved = view.range?.from !== this.logical?.from || view.range?.to !== this.logical?.to;
    this.logical = view.range;
    if (this.key === view.key){
      if (moved && this.debouncing) this.scheduleAnalysis(view, 300);
      showCandleValues(this.state);
      return;
    }
    this.key = view.key;
    this.analysisRequest?.abort();
    clearTimeout(this.analysisTimer);
    this.debouncing = false;
    this.analysisStatus = this.omitted = null;
    const averages = calcEMA(view.closed.map(bar => bar.close), 20);
    const points = view.closed.slice(19).map((bar, i) => ({time:bar.time, value:averages[i + 19]}));
    this.state.visibleEma = new Map(points.map(point => [point.time, point.value]));
    this.state.ema.setData(points);
    showCandleValues(this.state);
    if (this.cache.has(view.key)){
      this.render(this.cache.get(view.key), view);
      return;
    }
    const n = view.closed.length;
    const message = n < 60 ? '已收盘 ' + n + ' 根，缩小图表以查看更多 K 线（至少 60 根）' : '正在分析可见范围…';
    this.render({scope:'viewport', stock_name:'XAUUSD', stock_code:'XAUUSD', tf:this.tf,
      data_bars:n, current_price:view.last?.close, last_close:view.params.end, n_zones:0, zones:[], message}, view);
    if (view.last) this.scheduleAnalysis(view, 300);
  }

  scheduleAnalysis(view, delay){
    clearTimeout(this.analysisTimer);
    this.debouncing = delay === 300;
    this.analysisTimer = setTimeout(() => {
      this.debouncing = false;
      this.analyze(view);
    }, delay);
  }

  async analyze(view){
    const controller = this.analysisRequest = new AbortController();
    const current = () => !controller.signal.aborted && view.key === this.selection().key;
    try {
      const data = await this.get('/api/analyze', view.params, controller);
      if (!current()) return;
      if (data.data_bars !== view.closed.length || data.first_open !== data.start || data.last_close !== data.end){
        // The analysis request can confirm missing candles after the chart was read.
        const page = await this.get('/api/gold/candles', {start:data.start, end:data.end}, controller);
        if (!current()) return;
        this.merge(page.candles, {fill:true});
        if (current()) this.scheduleAnalysis(view, 5000);
        return;
      }
      if (Object.values(data.sync_status).every(status => this.settled(status))){
        this.cache.set(view.key, data);
        if (this.cache.size > 32) this.cache.delete(this.cache.keys().next().value);
      } else this.scheduleAnalysis(view, 5000);
      this.render(data, view);
    } catch (error){
      if (current()){
        this.analysisStatus = {[this.tf]:error.message};
        this.updateStatus();
        this.scheduleAnalysis(view, 5000);
      }
    }
  }

  render(data, view){
    renderPanels(data);
    const format = chartPriceFormat(this.state, data.current_price);
    const times = view.last ? [view.params.start, view.last.time] : [];
    updatePriceBands(this.state, data, times, format);
    referenceLine(this.state, data.current_price, '窗口收盘价');
    this.analysisStatus = data.sync_status;
    this.omitted = data.mtf_omitted;
    this.updateStatus();
  }
}
