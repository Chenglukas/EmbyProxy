// Regression tests for the keepalive rule editor (request body / headers / verify)
// and the playback-summary renderer, driven straight against the inline admin script.
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const path = require('node:path');
const { test } = require('node:test');
const vm = require('node:vm');

const html = readFileSync(path.join(__dirname, '../static/index.html'), 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)?.[1];
assert.ok(script, 'admin inline script must exist');

function element() {
  const classes = new Set();
  return {
    value: '', checked: false, disabled: false, hidden: false, innerHTML: '', textContent: '', title: '',
    style: {}, dataset: {},
    addEventListener() {}, removeEventListener() {}, removeAttribute() {}, setAttribute() {},
    appendChild() {}, insertAdjacentHTML() {}, focus() {}, remove() {}, scrollIntoView() {},
    querySelectorAll: () => [], querySelector: () => null,
    classList: {
      add: (...names) => names.forEach(name => classes.add(name)),
      remove: (...names) => names.forEach(name => classes.delete(name)),
      toggle(name, force) {
        const on = force === undefined ? !classes.has(name) : !!force;
        if (on) classes.add(name); else classes.delete(name);
        return on;
      },
      contains: name => classes.has(name),
    },
  };
}

function createPage() {
  const elements = new Map();
  const toasts = [];
  const calls = [];
  const document = {
    getElementById(id) {
      if (!elements.has(id)) elements.set(id, element());
      return elements.get(id);
    },
    querySelector: () => null,
    querySelectorAll: () => [],
    createElement: () => element(),
    addEventListener() {},
    removeEventListener() {},
    body: element(),
  };
  const context = vm.createContext({
    localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    sessionStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    location: { origin: 'http://admin.test', href: 'http://admin.test/', hash: '', search: '' },
    navigator: { userAgent: 'node' },
    window: { addEventListener() {}, removeEventListener() {} },
    document,
    setTimeout: () => 0,
    clearTimeout() {},
    setInterval: () => 0,
    clearInterval() {},
    console,
    apiStub: async (action, data = {}) => { calls.push([action, data]); return { ok: true }; },
    toastStub: (message, type) => toasts.push([message, type]),
  });
  vm.runInContext(script, context, { filename: 'admin-inline.js' });
  vm.runInContext('api = apiStub; toast = toastStub;', context);
  return {
    context,
    toasts,
    calls,
    el: id => document.getElementById(id),
    run: code => vm.runInContext(code, context),
    json: code => JSON.parse(vm.runInContext(`JSON.stringify(${code})`, context)),
  };
}

test('a checkin rule renders body, body type and header inputs', () => {
  const page = createPage();
  const row = page.run(`keepaliveRuleRow({
    id: 'r1', kind: 'checkin', url: 'https://example.com/checkin', method: 'POST',
    bodyType: 'json', body: '{"sign":"{{date}}"}', headers: 'Referer: https://example.com/',
  }, 0)`);
  assert.match(row, /id="ka-bodytype-0"/);
  assert.match(row, /id="ka-body-0"/);
  assert.match(row, /id="ka-headers-0"/);
  assert.match(row, /<option value="json" selected>/, 'the saved body type stays selected');
  assert.match(row, /Referer: https:\/\/example.com\//, 'saved headers are rendered back');
  assert.match(row, /支持 \{\{unix\}\}/, 'the placeholder hint is visible');
  assert.match(row, /\{\{date\}\}/, 'templates are not expanded in the editor');
});

test('the play rule carries the verify switch and defaults to on', () => {
  const page = createPage();
  const on = page.run("keepaliveRuleRow({ id: 'p1', kind: 'play', playSeconds: 12 }, 0)");
  assert.match(on, /id="ka-verify-0"/);
  assert.match(on, /checked onchange="updateKeepaliveRule\(0,'verify'/);

  const off = page.run("keepaliveRuleRow({ id: 'p2', kind: 'play', verify: false }, 1)");
  assert.ok(!/checked onchange="updateKeepaliveRule\(1,'verify'/.test(off), 'an explicit opt-out stays unchecked');
});

test('edited fields are collected back into the rule payload', () => {
  const page = createPage();
  page.run("editingKeepaliveRules = [{ id: 'r1', kind: 'checkin' }];");
  page.run('keepaliveRuleRow(editingKeepaliveRules[0], 0);');
  page.el('ka-body-0').value = 'user=me&sign={{ms}}';
  page.el('ka-headers-0').value = 'X-Trace: 1\nReferer: https://a/';
  page.el('ka-bodytype-0').value = 'form';
  page.el('ka-method-0').value = 'patch';
  const rules = page.json('collectKeepaliveRules()');
  assert.equal(rules.length, 1);
  assert.equal(rules[0].body, 'user=me&sign={{ms}}');
  assert.equal(rules[0].headers, 'X-Trace: 1\nReferer: https://a/');
  assert.equal(rules[0].bodyType, 'form');
  assert.equal(rules[0].method, 'PATCH', 'the method is normalised to upper case');
});

// A browser applies the rendered checked/hidden attributes when it parses the row;
// the fake DOM does not, so copy them over before reading the row back.
function hydrate(page, row, idx) {
  const box = new RegExp(`<input id="ka-verify-${idx}" type="checkbox" checked`).test(row);
  page.el(`ka-verify-${idx}`).checked = box;
}

test('the verify switch survives a round trip', () => {
  const page = createPage();
  page.run("editingKeepaliveRules = [{ id: 'p1', kind: 'play' }];");
  hydrate(page, page.run('keepaliveRuleRow(editingKeepaliveRules[0], 0);'), 0);
  assert.equal(page.json('collectKeepaliveRules()')[0].verify, true, 'unset means verify');
  page.el('ka-verify-0').checked = false;
  assert.equal(page.json('collectKeepaliveRules()')[0].verify, false, 'unchecking is preserved');
});

test('an explicit opt-out is not turned back on by a reload', () => {
  const page = createPage();
  page.run("editingKeepaliveRules = [{ id: 'p2', kind: 'play', verify: false }];");
  hydrate(page, page.run('keepaliveRuleRow(editingKeepaliveRules[0], 0);'), 0);
  assert.equal(page.json('collectKeepaliveRules()')[0].verify, false);
});

// Regression: fillNodeForm used to drop body / bodyType / headers / verify when
// a node was opened for editing, so saving silently wiped them.
test('editing a node keeps its rule body, headers and verify choice', () => {
  const page = createPage();
  page.run(`fillNodeForm({
    name: 'n1', target: 'http://up.example', keepaliveRules: [{
      id: 'r1', kind: 'checkin', url: 'https://site.example/checkin', method: 'POST',
      body: '{"sign":"{{ms}}"}', bodyType: 'json', headers: 'X-Token: abc', verify: false,
    }],
  })`);
  const rules = page.json('editingKeepaliveRules');
  assert.equal(rules[0].body, '{"sign":"{{ms}}"}');
  assert.equal(rules[0].bodyType, 'json');
  assert.equal(rules[0].headers, 'X-Token: abc');
  assert.equal(rules[0].verify, false);

  page.run(`fillNodeForm({ name: 'n2', target: 'http://up.example', keepaliveRules: [{ id: 'r2', kind: 'play' }] })`);
  const legacy = page.json('editingKeepaliveRules');
  assert.equal(legacy[0].verify, true, 'a rule saved before verify existed stays verified');
  assert.equal(legacy[0].bodyType, 'auto');
});

test('a summary item without raw text still shows its lastPlayedTs', () => {
  const page = createPage();
  const out = page.run(`kaSummaryItemLine({
    name: '流浪地球', type: 'Movie', playCount: 1,
    lastPlayedTs: Date.UTC(2026, 5, 8, 2, 0, 0),
  })`);
  assert.match(out, /最近 /, 'the JSON lastPlayedTs field is rendered');
  assert.ok(!/Invalid Date/.test(out));
});

test('a summary with plays lists the titles and totals', () => {
  const page = createPage();
  const out = page.run(`kaSummaryHtml({
    node: 'HK', days: 7, user: 'alice', deviceId: 'abcdef0123456789',
    playedItems: 2, totalPlays: 5, runtimeMillis: 3600000,
    items: [{ name: '漫长的季节', type: 'Episode', seriesName: '漫长的季节', seasonNumber: 1, episodeNumber: 1, playCount: 3, runtimeTicks: 36000000000, lastPlayedRaw: '2026-06-08 10:00' }],
  }, 7)`);
  assert.match(out, /已播 2 条 · 累计 5 次 · 片长 1 小时 0 分/);
  assert.match(out, /漫长的季节 S01E01/);
  assert.match(out, /播放 3 次/);
  assert.match(out, /最近 2026-06-08 10:00/);
  assert.match(out, /设备 abcdef01/);
  assert.match(out, /账号 alice/);
  assert.ok(!/不算成功/.test(out), 'a recorded play must not warn about account retention');
});

test('an empty window is called out as not counting for playback retention', () => {
  const page = createPage();
  const out = page.run(`kaSummaryHtml({ node: 'HK', days: 3, playedItems: 0, totalPlays: 0, runtimeMillis: 0, items: [] }, 3)`);
  assert.match(out, /近 3 天上游没有任何播放记录/);
  assert.match(out, /这次不算成功/);
});

test('an upstream error is rendered instead of zeros', () => {
  const page = createPage();
  const out = page.run("kaSummaryHtml({ node: 'HK', days: 7, error: '登录失败' }, 7)");
  assert.match(out, /读取失败：登录失败/);
  assert.ok(!/没有任何播放记录/.test(out), 'a read failure is not reported as an empty window');
  assert.match(page.run('kaSummaryHtml(null, 7)'), /没有返回数据/);
});

test('ticks are rendered as hours and minutes', () => {
  const page = createPage();
  assert.equal(page.run('kaTicksLabel(36000000000)'), '1 小时 0 分');
  assert.equal(page.run('kaTicksLabel(54000000000)'), '1 小时 30 分');
  assert.equal(page.run('kaTicksLabel(600000000)'), '1 分');
  assert.equal(page.run('kaTicksLabel(0)'), '0 秒');
});

test('picking a window updates both selectors and the hint', () => {
  const page = createPage();
  const hint = () => page.el('tg-reportDaysHint').textContent;
  page.run('setReportDays(7)');
  assert.equal(page.el('tg-reportDays').value, '7');
  assert.equal(page.el('tg-previewDays').value, '7', 'the manual preview follows the saved window');
  assert.equal(hint(), '每周推送周报（近 7 天）');

  page.run('setReportDays(30)');
  assert.equal(hint(), '每月推送月报（近 30 天）');

  page.run('setReportDays(1)');
  assert.equal(hint(), '每日推送日报');

  page.el('tg-reportDays').value = '14';
  page.run('syncReportDaysHint()');
  assert.equal(hint(), '每 14 天推送一次（近 14 天）');
});
