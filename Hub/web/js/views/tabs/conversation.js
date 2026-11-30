import { h, setText, setClass, reconcileKeyed, fmtTs, fmtDuration, fmtNum, isNearBottom } from '../../dom.js';
import { t } from '../../i18n.js';

export const conversationTab = {
  id: 'Conversation',
  labelKey: 'tabConversation',

  mount(viewRoot) {
    const listEl = h('div');
    const emptyEl = h('div', { class: 'empty-state', text: t('emptyConversation') });
    viewRoot.replaceChildren(emptyEl, listEl);

    function createTurnCard() {
      const title = h('span', { class: 'card-title' });
      const time = h('span', { class: 'card-meta' });
      const dur = h('span', { class: 'card-meta' });
      const stop = h('span', { class: 'badge hidden' });
      const usage = h('span', { class: 'card-meta', style: { marginLeft: 'auto' } });

      const promptLabel = h('div', { class: 'tool-section-label' });
      const promptBubble = h('div', { class: 'msg-bubble user' });
      const promptWrap = h('div', { class: 'hidden' }, promptLabel, promptBubble);

      const toolsBar = h('div', { class: 'turn-tools-bar hidden' });
      const questionsBox = h('div', { class: 'turn-questions hidden' });

      const replyLabel = h('div', { class: 'tool-section-label' });
      const replyBubble = h('div', { class: 'msg-bubble assistant' });
      const replyWrap = h('div', { class: 'hidden' }, replyLabel, replyBubble);

      const card = h(
        'div',
        { class: 'card' },
        h('div', { class: 'card-head' }, title, time, dur, stop, usage),
        promptWrap,
        toolsBar,
        questionsBox,
        replyWrap,
      );
      card._refs = {
        title, time, dur, stop, usage,
        promptWrap, promptLabel, promptBubble,
        toolsBar,
        questionsBox,
        replyWrap, replyLabel, replyBubble,
      };
      return card;
    }

    function patchTurnCard(card, turn) {
      const r = card._refs;
      setText(r.title, `Turn #${turn.turn}`);
      setText(r.time, fmtTs(turn.startedAt));
      setText(r.dur, turn.durationMs != null ? fmtDuration(turn.durationMs) : (turn.completedAt ? '' : '…'));

      r.stop.classList.toggle('hidden', !turn.stopReason);
      if (turn.stopReason) setText(r.stop, turn.stopReason);

      if (turn.usage) {
        setText(r.usage, `in ${fmtNum(turn.usage.input)} · out ${fmtNum(turn.usage.output)}`);
      } else {
        setText(r.usage, '');
      }

      r.promptWrap.classList.toggle('hidden', !turn.prompt);
      if (turn.prompt) {
        setText(r.promptLabel, t('userLabel'));
        setText(r.promptBubble, turn.prompt);
      }

      r.toolsBar.classList.toggle('hidden', !turn.tools.length);
      if (turn.tools.length) {
        reconcileKeyed(
          r.toolsBar,
          turn.tools,
          (tc) => tc.key,
          () => h('span', { class: 'tool-chip' }),
          (chip, tc) => {
            setClass(chip, tc.status === 'failed' ? 'tool-chip fail' : 'tool-chip');
            const d = tc.durationMs != null ? ` ${fmtDuration(tc.durationMs)}` : (tc.status === 'running' ? ' …' : '');
            setText(chip, `${tc.tool}${d}`);
          },
        );
      }

      const qs = Array.isArray(turn.questions) ? turn.questions : [];
      r.questionsBox.classList.toggle('hidden', !qs.length);
      if (qs.length) {
        reconcileKeyed(
          r.questionsBox,
          qs,
          (q) => q.call_id || q.ts,
          () => {
            const head = h('div', { class: 'tool-section-label' });
            const body = h('div', { class: 'msg-bubble question' });
            const el = h('div', null, head, body);
            el._refs = { head, body };
            return el;
          },
          (qEl, q) => {
            const status = q.answer != null ? `✓ ${t('questionAnswered')}` : `❓ ${t('waitingInput')}`;
            setText(qEl._refs.head, `AskUserQuestion · ${status}`);
            const lines = [];
            for (const item of q.questions || []) {
              lines.push(`${item.header ? `[${item.header}] ` : ''}${item.question || ''}`);
              for (const opt of item.options || []) {
                lines.push(`  • ${opt.label}${opt.description ? ` — ${opt.description}` : ''}`);
              }
            }
            if (q.answer != null) lines.push(`\n→ ${q.answer}`);
            setText(qEl._refs.body, lines.join('\n'));
          },
        );
      }

      r.replyWrap.classList.toggle('hidden', !turn.reply);
      if (turn.reply) {
        setText(r.replyLabel, t('assistantLabel'));
        setText(r.replyBubble, turn.reply);
      }
    }

    function render(agg, { reset } = {}) {
      const stick = isNearBottom(viewRoot);
      emptyEl.classList.toggle('hidden', agg.turns.length > 0);
      setText(emptyEl, t('emptyConversation'));
      reconcileKeyed(listEl, agg.turns, (item) => item.key, createTurnCard, patchTurnCard);
      if (reset || stick) viewRoot.scrollTop = viewRoot.scrollHeight;
    }

    return {
      render,
      onLangChange(agg) { render(agg, { reset: false }); },
      unmount() {},
    };
  },
};
