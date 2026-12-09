const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const {test} = require('node:test');
const {runInNewContext} = require('node:vm');

const source = readFileSync(join(__dirname, '../static/gold-viewport.js'), 'utf8');
const GoldViewport = runInNewContext(source + '\nGoldViewport', {analysisOptions: () => ({})});

test('fractional pans include both edge candles reported by the chart', () => {
  const times = [1000, 1300, 1600, 4900, 5200, 5500];
  const bars = times.map((time, i) => ({time, forming: i === times.length - 1}));
  const range = {from: 1.65, to: 3.65};
  const view = Object.create(GoldViewport.prototype);
  view.scale = {getVisibleLogicalRange: () => range};
  view.tf = 'M5';
  view.seconds = 300;
  view.state = {bars, candles: {barsInLogicalRange(bounds) {
    // Lightweight Charts includes partially visible candles on either edge.
    return {from: times[Math.floor(bounds.from)], to: times[Math.ceil(bounds.to)]};
  }}};

  const past = view.selection();
  assert.deepEqual(past.closed.map(b => b.time), times.slice(1, 5));
  assert.equal(past.params.start, 1300);
  assert.equal(past.params.end, 5500);
  range.to = 4.65;
  const live = view.selection();
  assert.equal(live.visibleLast.forming, true);
  assert.equal(live.last.time, 5200);
  assert.equal(live.params.end, 5500);
  assert.equal(live.key, past.key);
});
