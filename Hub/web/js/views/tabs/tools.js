import { h, setText, setClass, reconcileKeyed, fmtTs, fmtDuration, isNearBottom } from '../../dom.js';
import { t } from '../../i18n.js';

function formatPayload(val) {
  if (val == null || val === '') return '';
  if (typeof val === 'string') {
    try {
      const parsed = JSON.parse(val);
      return JSON.stringify(parsed, null, 2);
    } catch {
      return val;
    }
  }
  return JSON.stringify(val, null, 2);
}

export const toolsTab = {
  id: 'Tools',
  labelKey: 'tabTools',

  mount(viewRoot) {
    const expanded = new Set();
    let filterText = '';
    let lastAgg = null;

    const filterInput = h('input', {
      type: 'text',
      placeholder: t('filterKindPlaceholder'),
      onInput: () => {
        filterText = filterInput.value.trim().toLowerCase();
        if (lastAgg) render(lastAgg, { reset: false });
      },
    });
    const toolbar = h('div', { class: 'view-toolbar' }, filterInput);
    const listEl = h('div');
    const emptyEl = h('div', { class: 'empty-state', text: t('emptyTools') });
    viewRoot.replaceChildren(toolbar, emptyEl, listEl);

    listEl.addEventListener('click', (e) => {
      if (e.target.closest('.code-block')) return;
      const card = e.target.closest('.tool-card');
      if (!card) return;
      const key = card.__cmKey;
      if (expanded.has(key)) expanded.delete(key);
      else expanded.add(key);
      patchCard(card, card._item);
    });

    function createCard() {
      const chev = h('span', { class: 'chev', text: '›' });
      const toolName = h('span', { class: 'card-title', style: { color: 'var(--cyan-bright)' } });
      const status = h('span', { class: 'badge' });
      const dur = h('span', { class: 'card-meta' });
      const ts = h('span', { class: 'card-meta', style: { marginLeft: 'auto' } });
      const preview = h('div', { class: 'card-meta', style: { overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' } });

      const argsLabel = h('div', { class: 'tool-section-label' });
      const argsPre = h('pre', { class: 'code-block' });
      const argsWrap = h('div', { class: 'hidden' }, argsLabel, argsPre);

      const resLabel = h('div', { class: 'tool-section-label' });
      const resPre = h('pre', { class: 'code-block' });
      const resWrap = h('div', { class: 'hidden' }, resLabel, resPre);

      const errLabel = h('div', { class: 'tool-section-label fail-text' });
      const errPre = h('pre', { class: 'code-block fail-text' });
      const errWrap = h('div', { class: 'hidden' }, errLabel, errPre);

      const body = h('div', { class: 'tool-body hidden' }, argsWrap, resWrap, errWrap);
      const card = h(
        'div',
        { class: 'card tool-card' },
        h('div', { class: 'card-head' }, chev, toolName, status, dur, ts),
        preview,
        body,
      );
      card._refs = {
        chev, toolName, status, dur, ts, preview, body,
        argsWrap, argsLabel, argsPre,
        resWrap, resLabel, resPre,
        errWrap, errLabel, errPre,
      };
      return card;
    }

    function patchCard(card, tc) {
      card._item = tc;
      const r = card._refs;
      const isOpen = expanded.has(tc.key);
      setText(r.chev, isOpen ? '▾' : '›');
      setText(r.toolName, tc.tool);

      const stText = tc.status === 'ok' ? t('toolOk') : tc.status === 'failed' ? t('toolFailed') : t('toolRunning');
      const stCls = tc.status === 'ok' ? 'badge online' : tc.status === 'failed' ? 'badge fail-text' : 'badge busy';
      setText(r.status, stText);
      setClass(r.status, stCls);
      setText(r.dur, tc.durationMs != null ? fmtDuration(tc.durationMs) : '');
      setText(r.ts, fmtTs(tc.startedAt));

      const argsShort = tc.args ? String(typeof tc.args === 'string' ? tc.args : JSON.stringify(tc.args)).replace(/\s+/g, ' ').slice(0, 140) : '';
      r.preview.classList.toggle('hidden', isOpen || !argsShort);
      if (!isOpen && argsShort) setText(r.preview, argsShort);

      r.body.classList.toggle('hidden', !isOpen);
      if (isOpen) {
        const aText = formatPayload(tc.args);
        r.argsWrap.classList.toggle('hidden', !aText);
        if (aText) { setText(r.argsLabel, t('toolArgs')); setText(r.argsPre, aText); }

        const rText = formatPayload(tc.result);
        r.resWrap.classList.toggle('hidden', !rText);
        if (rText) { setText(r.resLabel, t('toolResult')); setText(r.resPre, rText); }

        const eText = tc.error ? String(tc.error) : '';
        r.errWrap.classList.toggle('hidden', !eText);
        if (eText) { setText(r.errLabel, t('toolError')); setText(r.errPre, eText); }
      }
    }

    function render(agg, { reset } = {}) {
      lastAgg = agg;
      if (reset) expanded.clear();
      const stick = isNearBottom(viewRoot);
      const list = filterText
        ? agg.tools.filter((tc) => `${tc.tool} ${tc.args || ''} ${tc.result || ''} ${tc.error || ''}`.toLowerCase().includes(filterText))
        : agg.tools;
      emptyEl.classList.toggle('hidden', list.length > 0);
      setText(emptyEl, t('emptyTools'));
      reconcileKeyed(listEl, list, (tc) => tc.key, createCard, patchCard);
      if (reset || stick) viewRoot.scrollTop = viewRoot.scrollHeight;
    }

    return {
      render,
      onLangChange(agg) {
        filterInput.placeholder = t('filterKindPlaceholder');
        render(agg, { reset: false });
      },
      unmount() {},
    };
  },
};
