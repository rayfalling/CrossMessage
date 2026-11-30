import { h, setText, setClass, reconcileKeyed, fmtTs, fmtUtc, fmtNum, fmtDuration, kindClass, isNearBottom } from '../../dom.js';
import { t } from '../../i18n.js';

function eventObj(ev) {
  const d = ev.data || {};
  const k = ev.kind || '';
  if (k.startsWith('tool.')) return d.tool || '';
  if (k.startsWith('turn.')) return d.turn != null ? `turn ${d.turn}` : '';
  if (k.startsWith('message.')) return d.room ? `#${d.room}` : (d.peer || d.delivery || '');
  if (k.startsWith('usage.')) return d.model || '';
  if (k.startsWith('subagent.')) return d.agent_type || '';
  if (k.startsWith('task.')) return d.kind || d.task_id || '';
  if (k.startsWith('launch.')) return 'proxy';
  return ev.source || '';
}

function eventSummary(ev) {
  const d = ev.data || {};
  switch (ev.kind) {
    case 'agent.connected': return { text: `role=${d.role || ''} · ${d.address || ''}`, tone: '' };
    case 'agent.disconnected': return { text: d.address || '', tone: '' };
    case 'agent.status': return { text: `status=${d.status || ''}`, tone: '' };
    case 'agent.renamed': return { text: `${d.previous_address || d.old_name || ''} → ${d.address || d.new_name || ''}`, tone: '' };
    case 'agent.question': {
      const qs = Array.isArray(d.questions) ? d.questions : [];
      const first = qs[0]?.question || '';
      return { text: `❓ ${first.slice(0, 110)}`, tone: '' };
    }
    case 'agent.question_answered': return { text: `✓ ${String(d.answer || '').replace(/\s+/g, ' ').slice(0, 110)}`, tone: 'ok' };
    case 'turn.started': return { text: String(d.prompt || '').replace(/\s+/g, ' ').slice(0, 120), tone: '' };
    case 'turn.message': return { text: String(d.text || '').replace(/\s+/g, ' ').slice(0, 120), tone: '' };
    case 'turn.completed': return { text: `${d.stop_reason || 'done'} · ${fmtDuration(d.duration_ms)}`, tone: 'ok' };
    case 'tool.started': {
      const a = typeof d.args === 'string' ? d.args : JSON.stringify(d.args ?? '');
      return { text: a.replace(/\s+/g, ' ').slice(0, 110), tone: '' };
    }
    case 'tool.completed':
      return d.ok === false
        ? { text: `failed · ${d.error || ''}`, tone: 'fail' }
        : { text: `ok · ${fmtDuration(d.duration_ms)}`, tone: 'ok' };
    case 'tool.failed': return { text: `failed · ${d.error || ''}`, tone: 'fail' };
    case 'message.sent': return { text: `→ ${d.room ? '#' + d.room : (d.peer || d.delivery || '')} · ${String(d.text || d.file?.name || '').replace(/\s+/g, ' ').slice(0, 90)}`, tone: '' };
    case 'message.received': return { text: `← ${d.peer || d.from || ''} · ${String(d.text || d.file?.name || '').replace(/\s+/g, ' ').slice(0, 90)}`, tone: '' };
    case 'message.acked': return { text: `acked ${(d.ids || []).length} direct / ${(d.rooms || []).length} rooms`, tone: 'ok' };
    case 'usage.reported': return { text: `in ${fmtNum(d.input_tokens)} · out ${fmtNum(d.output_tokens)} · cache ${fmtNum(d.cache_read_tokens)}`, tone: '' };
    case 'subagent.started': return { text: `child ${String(d.child_session || '').slice(0, 8)} · depth ${d.depth ?? 1}`, tone: '' };
    case 'subagent.completed': return { text: `${d.status || 'completed'} · ${fmtDuration(d.duration_ms)}`, tone: 'ok' };
    case 'task.started': return { text: d.detail || d.task_id || '', tone: '' };
    case 'task.completed': return { text: `${d.status || 'ok'} · ${fmtDuration(d.duration_ms)}`, tone: 'ok' };
    case 'operator.input': return { text: String(d.text || '').replace(/\s+/g, ' ').slice(0, 100), tone: '' };
    case 'error': return { text: `${d.code || ''} · ${d.message || ''}`, tone: 'fail' };
    default: return { text: JSON.stringify(d).slice(0, 110), tone: '' };
  }
}

export const timelineTab = {
  id: 'Timeline',
  labelKey: 'tabTimeline',

  mount(viewRoot) {
    const expanded = new Set();
    let filterText = '';
    let followTail = true;
    let focusIndex = -1;
    let lastVisible = [];
    let lastAgg = null;

    const filterInput = h('input', {
      type: 'text',
      placeholder: t('filterKindPlaceholder'),
      onInput: () => {
        filterText = filterInput.value.trim().toLowerCase();
        if (lastAgg) renderList(lastAgg, false);
      },
    });
    const followPill = h('span', {
      class: 'pill active',
      text: t('followTail'),
      onClick: () => {
        followTail = !followTail;
        setClass(followPill, followTail ? 'pill active' : 'pill');
        if (followTail) viewRoot.scrollTop = viewRoot.scrollHeight;
      },
    });
    const toolbar = h('div', { class: 'view-toolbar' }, filterInput, followPill);
    const listEl = h('div');
    const emptyEl = h('div', { class: 'empty-state', text: t('emptyTimeline') });

    viewRoot.replaceChildren(toolbar, emptyEl, listEl);

    listEl.addEventListener('click', (e) => {
      const copyBtn = e.target.closest('button[data-copy]');
      if (copyBtn) {
        e.stopPropagation();
        const row = copyBtn.closest('.timeline-row');
        const ev = row?._ev;
        if (ev) {
          navigator.clipboard?.writeText(JSON.stringify(ev, null, 2));
          setText(copyBtn, t('copied'));
          setTimeout(() => setText(copyBtn, t('copyJson')), 1200);
        }
        return;
      }
      const item = e.target.closest('.timeline-item');
      if (!item) return;
      const row = item.parentElement;
      const key = row?.__cmKey;
      if (!key) return;
      if (expanded.has(key)) expanded.delete(key);
      else expanded.add(key);
      patchRow(row, row._ev);
    });

    function onKey(e) {
      const tag = document.activeElement?.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
      if (!lastVisible.length) return;
      if (e.key === 'j') {
        e.preventDefault();
        focusIndex = Math.min(lastVisible.length - 1, focusIndex + 1);
        syncFocus();
      } else if (e.key === 'k') {
        e.preventDefault();
        focusIndex = Math.max(0, focusIndex - 1);
        syncFocus();
      } else if (e.key === 'Enter' && focusIndex >= 0 && focusIndex < lastVisible.length) {
        const ev = lastVisible[focusIndex];
        const key = String(ev.seq || ev.event_id);
        if (expanded.has(key)) expanded.delete(key); else expanded.add(key);
        const row = listEl.children[focusIndex];
        if (row) patchRow(row, ev);
      } else if (e.key === 'Escape' && expanded.size > 0) {
        expanded.clear();
        if (lastAgg) renderList(lastAgg, false);
      }
    }
    window.addEventListener('keydown', onKey);

    function syncFocus() {
      Array.from(listEl.children).forEach((row, idx) => {
        row.classList.toggle('focused', idx === focusIndex);
        if (idx === focusIndex) row.scrollIntoView({ block: 'nearest' });
      });
    }

    function createRow() {
      const chev = h('span', { class: 'chev', text: '›' });
      const ts = h('span', { class: 'ts' });
      const kind = h('span', { class: 'kind' });
      const obj = h('span', { class: 'obj' });
      const summary = h('span', { class: 'summary' });
      const item = h('div', { class: 'timeline-item' }, chev, ts, kind, obj, summary);

      const meta = h('span');
      const copyBtn = h('button', { class: 'btn sm', dataset: { copy: '1' }, text: t('copyJson') });
      const pre = h('pre');
      const drawer = h(
        'div',
        { class: 'detail-drawer hidden' },
        h('div', { class: 'detail-head' }, meta, h('span', { class: 'spacer' }), copyBtn),
        pre,
      );
      const row = h('div', { class: 'timeline-row' }, item, drawer);
      row._refs = { chev, ts, kind, obj, summary, drawer, meta, pre, copyBtn };
      return row;
    }

    function patchRow(row, ev) {
      row._ev = ev;
      const r = row._refs;
      const key = String(ev.seq || ev.event_id);
      const isOpen = expanded.has(key);
      setText(r.chev, isOpen ? '▾' : '›');
      setText(r.ts, fmtTs(ev.ts));
      r.ts.title = `${fmtUtc(ev.ts)} (${ev.ts})`;
      setClass(r.kind, `kind ${kindClass(ev.kind)}`);
      setText(r.kind, ev.kind || '');
      setText(r.obj, eventObj(ev));
      const sum = eventSummary(ev);
      setClass(r.summary, sum.tone === 'ok' ? 'summary ok-text' : sum.tone === 'fail' ? 'summary fail-text' : 'summary');
      setText(r.summary, sum.text);

      r.drawer.classList.toggle('hidden', !isOpen);
      if (isOpen) {
        setText(r.meta, `seq #${ev.seq ?? '—'} · source=${ev.source || '—'} · ${fmtUtc(ev.ts)}`);
        setText(r.copyBtn, t('copyJson'));
        setText(r.pre, JSON.stringify(ev.data ?? {}, null, 2));
      }
    }

    function renderList(agg, allowScroll) {
      lastAgg = agg;
      const stick = allowScroll && followTail && isNearBottom(viewRoot);
      const list = filterText
        ? agg.events.filter((ev) => {
            const hay = `${ev.kind} ${ev.source} ${JSON.stringify(ev.data || {})}`.toLowerCase();
            return hay.includes(filterText);
          })
        : agg.events;
      lastVisible = list;

      emptyEl.classList.toggle('hidden', list.length > 0);
      setText(emptyEl, t('emptyTimeline'));

      reconcileKeyed(listEl, list, (ev) => ev.seq || ev.event_id, createRow, patchRow);
      if (stick) viewRoot.scrollTop = viewRoot.scrollHeight;
    }

    return {
      render(agg, { reset }) {
        if (reset) { expanded.clear(); focusIndex = -1; }
        renderList(agg, true);
        if (reset && followTail) viewRoot.scrollTop = viewRoot.scrollHeight;
      },
      onLangChange(agg) {
        filterInput.placeholder = t('filterKindPlaceholder');
        setText(followPill, t('followTail'));
        renderList(agg, false);
      },
      unmount() {
        window.removeEventListener('keydown', onKey);
      },
    };
  },
};
