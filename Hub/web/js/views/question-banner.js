import { h, setText, reconcileKeyed } from '../dom.js';
import { t, onLangChange } from '../i18n.js';
import { store } from '../store.js';
import { injectInput } from '../api.js';

export function mountQuestionBanner(root) {
  const titleEl = h('span', { class: 'qb-title' });
  const badgeEl = h('span', { class: 'badge qb-badge' });
  const hintEl = h('span', { class: 'qb-hint' });
  const header = h('div', { class: 'qb-head' }, titleEl, badgeEl, h('span', { class: 'spacer' }), hintEl);
  const bodyEl = h('div', { class: 'qb-body' });
  const box = h('div', { class: 'qb-box hidden' }, header, bodyEl);
  root.replaceChildren(box);

  function currentQuestion() {
    const aggQ = store.state.aggregator.pendingQuestion;
    if (aggQ) return aggQ;
    const agent = store.getSelectedAgent();
    if (agent?.online && agent.pending_question) return agent.pending_question;
    return null;
  }

  function createQuestionBlock() {
    const qHeader = h('span', { class: 'badge qb-qtag hidden' });
    const multi = h('span', { class: 'badge hidden' });
    const qText = h('div', { class: 'qb-question' });
    const optsEl = h('div', { class: 'qb-options' });
    const block = h(
      'div',
      { class: 'qb-item' },
      h('div', { class: 'qb-item-head' }, qHeader, multi),
      qText,
      optsEl,
    );
    block._refs = { qHeader, multi, qText, optsEl };
    return block;
  }

  function createOptionRow() {
    const idx = h('span', { class: 'qb-opt-idx' });
    const label = h('span', { class: 'qb-opt-label' });
    const desc = h('span', { class: 'qb-opt-desc' });
    const btn = h('button', { class: 'btn sm accent hidden' });
    const row = h('div', { class: 'qb-opt' }, idx, h('div', { class: 'qb-opt-text' }, label, desc), btn);
    row._refs = { idx, label, desc, btn };
    return row;
  }

  function render() {
    const q = currentQuestion();
    const agent = store.getSelectedAgent();
    const launch = store.getSelectedLaunch();
    const hasPty = Boolean(launch && launch.state === 'running');

    if (!agent || !q || !Array.isArray(q.questions) || !q.questions.length) {
      box.classList.add('hidden');
      return;
    }

    box.classList.remove('hidden');
    setText(titleEl, `❓ ${t('questionBannerTitle')}`);
    setText(badgeEl, 'AskUserQuestion');
    setText(hintEl, hasPty ? t('questionPtyHint') : t('questionCliHint'));

    reconcileKeyed(
      bodyEl,
      q.questions,
      (item, i) => `${q.call_id || 'q'}-${i}-${item.question || ''}`,
      createQuestionBlock,
      (block, item) => {
        const r = block._refs;
        r.qHeader.classList.toggle('hidden', !item.header);
        if (item.header) setText(r.qHeader, item.header);

        r.multi.classList.toggle('hidden', !item.multiSelect);
        if (item.multiSelect) setText(r.multi, t('questionMultiSelect'));

        setText(r.qText, item.question || '');

        const opts = Array.isArray(item.options) ? item.options : [];
        reconcileKeyed(
          r.optsEl,
          opts,
          (o, oi) => `${oi}-${o.label || ''}`,
          createOptionRow,
          (optEl, opt, oi) => {
            const or = optEl._refs;
            setText(or.idx, `${oi + 1}.`);
            setText(or.label, opt.label || '');
            setText(or.desc, opt.description ? ` — ${opt.description}` : '');
            or.btn.classList.toggle('hidden', !hasPty);
            if (hasPty) {
              setText(or.btn, t('sendBtn'));
              or.btn.onclick = async () => {
                try {
                  await injectInput(launch.launch_id, opt.label || String(oi + 1));
                } catch (e) {
                  alert(t('injectFailed') + e.message);
                }
              };
            }
          },
        );
      },
    );
  }

  render();
  const u1 = store.subscribe('selection', render);
  const u2 = store.subscribe('snapshot', render);
  const u3 = store.subscribe('events', render);
  const u4 = onLangChange(render);

  return () => { u1(); u2(); u3(); u4(); };
}
