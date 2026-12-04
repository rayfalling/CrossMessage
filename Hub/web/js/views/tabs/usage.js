import { h, setText, reconcileKeyed, fmtNum } from '../../dom.js';
import { t } from '../../i18n.js';

function statCard(label, subText = '') {
  const val = h('div', { class: 'value', text: '—' });
  const sub = subText ? h('div', { class: 'sub', text: subText }) : null;
  const el = h('div', { class: 'usage-card' }, h('div', { class: 'label', text: label }), val, sub);
  return { el, val };
}

function sparkSection(title, color) {
  const titleEl = h('div', { class: 'spark-title', text: title });
  const barsEl = h('div', { class: 'spark' });
  const wrap = h('div', { class: 'spark-wrap' }, titleEl, barsEl);
  function update(vals, label) {
    if (label) setText(titleEl, label);
    const maxVal = Math.max(...vals, 1);
    reconcileKeyed(
      barsEl,
      vals.map((v, i) => ({ i, v })),
      (x) => x.i,
      () => h('div', { class: 'bar', style: { background: color } }),
      (bar, x) => {
        const px = Math.max(2, Math.round((x.v / maxVal) * 36));
        bar.style.height = `${px}px`;
        bar.title = fmtNum(x.v);
      },
    );
  }
  return { wrap, update };
}

export const usageTab = {
  id: 'Usage',
  labelKey: 'tabUsage',

  mount(viewRoot) {
    const emptyEl = h('div', { class: 'empty-state', text: t('emptyUsage') });

    const cModel = statCard('Model');
    cModel.val.style.fontSize = '13px';
    const cTurns = statCard('Turns');
    const cInput = statCard('Input Tokens', 'total');
    const cOutput = statCard('Output Tokens', 'total');
    const cCache = statCard('Cache Read', 'tokens');
    cCache.val.style.color = 'var(--cyan-bright)';
    const cHit = statCard('Cache Hit Rate', 'read / (input + read)');

    const grid = h('div', { class: 'usage-grid' }, cModel.el, cTurns.el, cInput.el, cOutput.el, cCache.el, cHit.el);

    const spIn = sparkSection('Input tokens per turn', 'var(--blue-bright)');
    const spOut = sparkSection('Output tokens per turn', 'var(--accent-bright)');
    const spCache = sparkSection('Cache read tokens per turn', 'var(--cyan-bright)');

    const tableTitle = h('div', { class: 'spark-title', style: { marginTop: '16px' } });
    const tbody = h('tbody');
    const table = h(
      'table',
      { class: 'data-table' },
      h(
        'thead',
        null,
        h(
          'tr',
          null,
          h('th', { text: 'Turn' }),
          h('th', { text: 'Model' }),
          h('th', { class: 'num', text: 'Input' }),
          h('th', { class: 'num', text: 'Output' }),
          h('th', { class: 'num', text: 'Cache R' }),
          h('th', { class: 'num', text: 'Cache W' }),
        ),
      ),
      tbody,
    );

    const content = h('div', { class: 'hidden' }, grid, spIn.wrap, spOut.wrap, spCache.wrap, tableTitle, table);
    viewRoot.replaceChildren(emptyEl, content);

    function createRow() {
      const tdTurn = h('td', { style: { color: 'var(--text-muted)' } });
      const tdModel = h('td', { style: { color: 'var(--text-dim)' } });
      const tdIn = h('td', { class: 'num', style: { color: 'var(--blue-bright)' } });
      const tdOut = h('td', { class: 'num', style: { color: 'var(--accent-bright)' } });
      const tdCr = h('td', { class: 'num', style: { color: 'var(--cyan-bright)' } });
      const tdCw = h('td', { class: 'num', style: { color: 'var(--text-muted)' } });
      const tr = h('tr', null, tdTurn, tdModel, tdIn, tdOut, tdCr, tdCw);
      tr._refs = { tdTurn, tdModel, tdIn, tdOut, tdCr, tdCw };
      return tr;
    }

    function render(agg) {
      const list = agg.usage;
      const hasData = list.length > 0 || Boolean(agg.model);
      emptyEl.classList.toggle('hidden', hasData);
      content.classList.toggle('hidden', !hasData);
      setText(emptyEl, t('emptyUsage'));
      if (!hasData) return;

      let input = 0, output = 0, cacheRead = 0;
      for (const u of list) {
        input += u.input;
        output += u.output;
        cacheRead += u.cacheRead;
      }
      const denom = input + cacheRead;
      const hitRate = denom > 0 ? (cacheRead / denom) * 100 : null;
      const model = agg.model || '—';

      setText(cModel.val, model);
      setText(cTurns.val, String(list.length));
      setText(cInput.val, fmtNum(input));
      setText(cOutput.val, fmtNum(output));
      setText(cCache.val, fmtNum(cacheRead));
      setText(cHit.val, hitRate !== null ? hitRate.toFixed(1) + '%' : '—');
      cHit.val.style.color =
        hitRate === null ? 'var(--text-muted)'
          : hitRate >= 80 ? 'var(--green-bright)'
          : hitRate >= 50 ? 'var(--yellow-bright)'
          : 'var(--red-bright)';

      const recent = list.slice(-20);
      spIn.update(recent.map((u) => u.input), `Input tokens per turn (last ${recent.length})`);
      spOut.update(recent.map((u) => u.output));
      spCache.update(recent.map((u) => u.cacheRead));

      const rows = list.slice(-50).reverse();
      setText(tableTitle, `Per-turn detail (last ${rows.length})`);
      reconcileKeyed(
        tbody,
        rows,
        (u, idx) => `${u.turn}-${u.ts || idx}`,
        createRow,
        (tr, u) => {
          setText(tr._refs.tdTurn, u.turn);
          setText(tr._refs.tdModel, u.model || '—');
          setText(tr._refs.tdIn, fmtNum(u.input));
          setText(tr._refs.tdOut, fmtNum(u.output));
          setText(tr._refs.tdCr, fmtNum(u.cacheRead));
          setText(tr._refs.tdCw, fmtNum(u.cacheWrite));
        },
      );
    }

    return {
      render,
      onLangChange(agg) { render(agg); },
      unmount() {},
    };
  },
};
