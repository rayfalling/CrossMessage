// Run with: node --test Hub/tests/web/*.mjs
import assert from 'node:assert/strict';
import test from 'node:test';

const savedValues = new Map();
const storage = {
  getItem: (key) => (savedValues.has(key) ? savedValues.get(key) : null),
  setItem: (key, value) => { savedValues.set(key, String(value)); },
  removeItem: (key) => { savedValues.delete(key); },
};
globalThis.sessionStorage = storage;
globalThis.localStorage = storage;

const frames = new Map();
globalThis.requestAnimationFrame = (fn) => { frames.set(frames.size + 1, fn); return frames.size; };
globalThis.cancelAnimationFrame = (id) => frames.delete(id);
globalThis.EventSource = class {
  static CLOSED = 2;
  static opened = [];
  constructor(url) { this.url = url; this.readyState = 1; EventSource.opened.push(this); }
  close() { this.readyState = 2; }
};

const { store } = await import('../../web/js/store.js');
const { eventStream } = await import('../../web/js/api.js');

const failure = (seq) => ({ data: JSON.stringify({ seq, kind: 'tool.failed', data: { tool: 'Bash' } }) });

test('events buffered or delivered late by the old stream do not survive a clear', () => {
  store.setToken('t');
  store.selectAgent('a1');
  eventStream.connect('a1');
  const old = EventSource.opened.at(-1);
  old.onmessage(failure(1));

  eventStream.restart('a1');
  store.clearEvents();
  old.onmessage(failure(2));
  for (const fn of frames.values()) fn();

  assert.equal(store.state.aggregator.errors.length, 0);
  assert.equal(store.state.aggregator.tools.length, 0);
  const current = EventSource.opened.at(-1);
  assert.notEqual(current, old);
  assert.match(current.url, /after=0&/);
});

test('current model follows model.changed without waiting for usage', () => {
  store.clearEvents();
  const usage = (seq, model) => ({ seq, kind: 'usage.reported', data: { model, input_tokens: 1 } });
  store.pushEventBatch([usage(1, 'old')]);
  assert.equal(store.state.aggregator.model, 'old');
  store.pushEventBatch([{ seq: 2, kind: 'model.changed', data: { from: 'old', to: 'new' } }]);
  assert.equal(store.state.aggregator.model, 'new');
  store.pushEventBatch([usage(3, '<synthetic>'), usage(4, undefined)]);
  assert.equal(store.state.aggregator.model, 'new');
});

test('filters default to online-only and hide errors, and remember changes', async () => {
  assert.equal(store.state.filters.online, true);
  assert.equal(store.state.filters.hideErrors, true);

  store.toggleFilter('hideErrors');
  assert.equal(store.state.filters.hideErrors, false);
  const saved = JSON.parse(storage.getItem('cm-filters'));
  assert.equal(saved.hideErrors, false);
  assert.equal(saved.online, true);

  // A fresh store instance restores the saved selection; untouched filters keep defaults.
  const fresh = await import('../../web/js/store.js?persist-filter-test');
  assert.equal(fresh.store.state.filters.hideErrors, false);
  assert.equal(fresh.store.state.filters.online, true);
});
