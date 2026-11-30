import { h, setText, setClass, reconcileKeyed, fmtTs, fmtNum, isNearBottom } from '../../dom.js';
import { t } from '../../i18n.js';

export const messagesTab = {
  id: 'Messages',
  labelKey: 'tabMessages',

  mount(viewRoot) {
    let dirFilter = 'all'; // all | sent | received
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

    const pills = [
      ['all', () => t('allKinds')],
      ['sent', () => t('msgSent')],
      ['received', () => t('msgReceived')],
    ].map(([id, labelFn]) => {
      const el = h('span', {
        class: id === 'all' ? 'pill active' : 'pill',
        text: labelFn(),
        onClick: () => {
          dirFilter = id;
          syncPills();
          if (lastAgg) render(lastAgg, { reset: false });
        },
      });
      return { id, labelFn, el };
    });

    function syncPills() {
      for (const p of pills) {
        setClass(p.el, p.id === dirFilter ? 'pill active' : 'pill');
        setText(p.el, p.labelFn());
      }
    }

    const toolbar = h('div', { class: 'view-toolbar' }, filterInput, ...pills.map((p) => p.el));
    const listEl = h('div');
    const emptyEl = h('div', { class: 'empty-state', text: t('emptyMessages') });
    viewRoot.replaceChildren(toolbar, emptyEl, listEl);

    function createMsgCard() {
      const dirBadge = h('span', { class: 'dir-badge' });
      const peer = h('span', { class: 'card-title' });
      const delivery = h('span', { class: 'badge' });
      const kind = h('span', { class: 'badge' });
      const ackBadge = h('span', { class: 'dir-badge ack hidden' });
      const offlineBadge = h('span', { class: 'badge warn-text hidden' });
      const ts = h('span', { class: 'card-meta', style: { marginLeft: 'auto' } });
      const bubble = h('div', { class: 'msg-bubble' });
      const card = h(
        'div',
        { class: 'card' },
        h('div', { class: 'card-head' }, dirBadge, peer, delivery, kind, ackBadge, offlineBadge, ts),
        bubble,
      );
      card._refs = { dirBadge, peer, delivery, kind, ackBadge, offlineBadge, ts, bubble };
      return card;
    }

    function patchMsgCard(card, msg) {
      const r = card._refs;
      const isSent = msg.direction === 'sent';
      setClass(r.dirBadge, isSent ? 'dir-badge sent' : 'dir-badge recv');
      setText(r.dirBadge, isSent ? `↗ ${t('msgSent')}` : `↙ ${t('msgReceived')}`);

      const targetLabel = msg.room
        ? `#${msg.room}${msg.peer ? ` (${msg.peer})` : ''}`
        : msg.delivery === 'broadcast'
          ? (isSent ? 'broadcast' : `${msg.peer || msg.from} (broadcast)`)
          : (msg.peer || msg.from || '—');
      setText(r.peer, targetLabel);
      setText(r.delivery, msg.delivery);
      setText(r.kind, msg.msgKind);

      r.ackBadge.classList.toggle('hidden', !msg.acked);
      if (msg.acked) setText(r.ackBadge, `✓ ${t('msgAcked')}`);

      r.offlineBadge.classList.toggle('hidden', !msg.offline);
      if (msg.offline) setText(r.offlineBadge, t('offlineQueued'));

      setText(r.ts, fmtTs(msg.ts));
      setClass(r.bubble, isSent ? 'msg-bubble sent' : 'msg-bubble recv');

      if (msg.file) {
        setText(r.bubble, `[file] ${msg.file.name} (${fmtNum(msg.file.size)} B · ${msg.file.file_id?.slice(0, 12) || ''})`);
      } else {
        const suffix = msg.truncated ? `\n[${t('truncated')}]` : '';
        setText(r.bubble, (msg.text || '(empty)') + suffix);
      }
    }

    function render(agg, { reset } = {}) {
      lastAgg = agg;
      const stick = isNearBottom(viewRoot);
      const list = agg.messages.filter((m) => {
        if (dirFilter !== 'all' && m.direction !== dirFilter) return false;
        if (filterText) {
          const hay = `${m.peer} ${m.room || ''} ${m.text} ${m.msgKind} ${m.delivery}`.toLowerCase();
          if (!hay.includes(filterText)) return false;
        }
        return true;
      });
      emptyEl.classList.toggle('hidden', list.length > 0);
      setText(emptyEl, t('emptyMessages'));
      reconcileKeyed(listEl, list, (m) => m.key, createMsgCard, patchMsgCard);
      if (reset || stick) viewRoot.scrollTop = viewRoot.scrollHeight;
    }

    return {
      render,
      onLangChange(agg) {
        filterInput.placeholder = t('filterKindPlaceholder');
        syncPills();
        render(agg, { reset: false });
      },
      unmount() {},
    };
  },
};
