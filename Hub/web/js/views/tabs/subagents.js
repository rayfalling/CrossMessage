import { h, setText, setClass, reconcileKeyed, fmtTs, fmtDuration, shortId } from '../../dom.js';
import { t } from '../../i18n.js';

export const subagentsTab = {
  id: 'Subagents',
  labelKey: 'tabSubagents',

  mount(viewRoot) {
    const listEl = h('div');
    const emptyEl = h('div', { class: 'empty-state', text: t('emptySubagents') });
    viewRoot.replaceChildren(emptyEl, listEl);

    function createCard() {
      const typeEl = h('span', { class: 'card-title', style: { color: 'var(--purple-bright)' } });
      const idEl = h('span', { class: 'card-meta' });
      const depthEl = h('span', { class: 'badge' });
      const statusEl = h('span', { class: 'badge' });
      const durEl = h('span', { class: 'card-meta' });
      const tsEl = h('span', { class: 'card-meta', style: { marginLeft: 'auto' } });
      const card = h(
        'div',
        { class: 'card' },
        h('div', { class: 'card-head' }, typeEl, idEl, depthEl, statusEl, durEl, tsEl),
      );
      card._refs = { typeEl, idEl, depthEl, statusEl, durEl, tsEl };
      return card;
    }

    function patchCard(card, sub) {
      const r = card._refs;
      card.style.marginLeft = `${Math.max(0, (sub.depth - 1) * 18)}px`;
      setText(r.typeEl, sub.agentType || 'subagent');
      setText(r.idEl, shortId(sub.childSession));
      r.idEl.title = sub.childSession;
      setText(r.depthEl, `depth ${sub.depth ?? 1}`);
      setText(r.statusEl, sub.status);
      setClass(r.statusEl, sub.status === 'running' ? 'badge busy' : 'badge online');
      setText(r.durEl, sub.durationMs != null ? fmtDuration(sub.durationMs) : '');
      setText(r.tsEl, fmtTs(sub.startedAt));
    }

    function render(agg) {
      emptyEl.classList.toggle('hidden', agg.subagents.length > 0);
      setText(emptyEl, t('emptySubagents'));
      reconcileKeyed(listEl, agg.subagents, (s) => s.key, createCard, patchCard);
    }

    return {
      render,
      onLangChange(agg) { render(agg); },
      unmount() {},
    };
  },
};
