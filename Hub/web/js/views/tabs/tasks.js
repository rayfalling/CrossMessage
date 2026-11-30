import { h, setText, setClass, reconcileKeyed, fmtTs, fmtDuration } from '../../dom.js';
import { t } from '../../i18n.js';

export const tasksTab = {
  id: 'Tasks',
  labelKey: 'tabTasks',

  mount(viewRoot) {
    const emptyEl = h('div', { class: 'empty-state', text: t('emptyTasks') });
    const tbody = h('tbody');
    const table = h(
      'table',
      { class: 'data-table hidden' },
      h(
        'thead',
        null,
        h(
          'tr',
          null,
          h('th', { text: 'Task' }),
          h('th', { text: 'Kind' }),
          h('th', { text: 'Status' }),
          h('th', { text: 'Duration' }),
          h('th', { text: 'Detail' }),
          h('th', { text: 'Started' }),
        ),
      ),
      tbody,
    );
    viewRoot.replaceChildren(emptyEl, table);

    function createRow() {
      const tdId = h('td');
      const tdKind = h('td', { style: { color: 'var(--text-dim)' } });
      const stBadge = h('span', { class: 'badge' });
      const tdSt = h('td', null, stBadge);
      const tdDur = h('td', { style: { color: 'var(--text-muted)' } });
      const tdDetail = h('td', { style: { color: 'var(--text-muted)' } });
      const tdTs = h('td', { style: { color: 'var(--text-dim)' } });
      const tr = h('tr', null, tdId, tdKind, tdSt, tdDur, tdDetail, tdTs);
      tr._refs = { tdId, tdKind, stBadge, tdDur, tdDetail, tdTs };
      return tr;
    }

    function render(agg) {
      const hasData = agg.tasks.length > 0;
      emptyEl.classList.toggle('hidden', hasData);
      table.classList.toggle('hidden', !hasData);
      setText(emptyEl, t('emptyTasks'));
      if (!hasData) return;

      reconcileKeyed(tbody, agg.tasks, (item) => item.key, createRow, (tr, item) => {
        const r = tr._refs;
        setText(r.tdId, item.taskId);
        setText(r.tdKind, item.kind);
        setText(r.stBadge, item.status);
        const cls = item.status === 'failed' ? 'badge fail-text'
          : item.status === 'running' ? 'badge busy' : 'badge online';
        setClass(r.stBadge, cls);
        setText(r.tdDur, item.durationMs != null ? fmtDuration(item.durationMs) : '—');
        setText(r.tdDetail, item.detail || '—');
        setText(r.tdTs, fmtTs(item.startedAt));
      });
    }

    return {
      render,
      onLangChange(agg) { render(agg); },
      unmount() {},
    };
  },
};
