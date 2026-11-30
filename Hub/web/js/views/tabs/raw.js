import { h, setText, reconcileKeyed, fmtTs, isNearBottom } from '../../dom.js';
import { t } from '../../i18n.js';

export const rawTab = {
  id: 'Raw',
  labelKey: 'tabRaw',

  mount(viewRoot) {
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
    const emptyEl = h('div', { class: 'empty-state', text: t('emptyRaw') });
    viewRoot.replaceChildren(toolbar, emptyEl, listEl);

    listEl.addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-copy]');
      if (!btn) return;
      const card = btn.closest('.card');
      if (card?._ev) {
        navigator.clipboard?.writeText(JSON.stringify(card._ev, null, 2));
        setText(btn, t('copied'));
        setTimeout(() => setText(btn, t('copyJson')), 1200);
      }
    });

    function createCard() {
      const seqEl = h('span', { class: 'card-meta' });
      const kindEl = h('span', { class: 'card-title' });
      const srcEl = h('span', { class: 'badge' });
      const tsEl = h('span', { class: 'card-meta' });
      const copyBtn = h('button', { class: 'btn sm', dataset: { copy: '1' }, style: { marginLeft: 'auto' }, text: t('copyJson') });
      const pre = h('pre', { class: 'code-block' });
      const card = h(
        'div',
        { class: 'card' },
        h('div', { class: 'card-head' }, seqEl, kindEl, srcEl, tsEl, copyBtn),
        pre,
      );
      card._refs = { seqEl, kindEl, srcEl, tsEl, copyBtn, pre };
      return card;
    }

    function render(agg, { reset } = {}) {
      lastAgg = agg;
      const stick = isNearBottom(viewRoot);
      const all = agg.events.slice(-200);
      const list = filterText
        ? all.filter((ev) => JSON.stringify(ev).toLowerCase().includes(filterText))
        : all;

      emptyEl.classList.toggle('hidden', list.length > 0);
      setText(emptyEl, t('emptyRaw'));

      reconcileKeyed(listEl, list, (ev) => ev.seq || ev.event_id, createCard, (card, ev) => {
        card._ev = ev;
        const r = card._refs;
        setText(r.seqEl, `#${ev.seq ?? '—'}`);
        setText(r.kindEl, ev.kind);
        setText(r.srcEl, ev.source || '—');
        setText(r.tsEl, fmtTs(ev.ts));
        setText(r.copyBtn, t('copyJson'));
        setText(r.pre, JSON.stringify(ev, null, 2));
      });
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
