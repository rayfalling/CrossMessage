import { h, setText, shortId, fmtTs, fmtNum, reconcileKeyed } from '../dom.js';
import { t, onLangChange } from '../i18n.js';
import { store } from '../store.js';

function kvRow(label) {
  const val = h('span', { class: 'v', text: '—' });
  const row = h('div', { class: 'kv' }, h('span', { class: 'k', text: label }), val);
  return { row, val };
}

export function mountInspector(root) {
  const hIdentity = h('h3', { text: t('inspectorIdentity') });
  const kvId = kvRow('agent_id');
  const kvAddr = kvRow('address');
  const kvRole = kvRow('role');
  const kvStatus = kvRow('status');
  const kvSeen = kvRow('last_seen');
  const secIdentity = h('section', null, hIdentity, kvId.row, kvAddr.row, kvRole.row, kvStatus.row, kvSeen.row);

  const hLaunch = h('h3', { text: t('inspectorLaunch') });
  const kvLaunchId = kvRow('launch_id');
  const kvLaunchState = kvRow('state');
  const kvLaunchHarness = kvRow('harness');
  const kvLaunchCwd = kvRow('cwd');
  const secLaunch = h('section', { class: 'hidden' }, hLaunch, kvLaunchId.row, kvLaunchState.row, kvLaunchHarness.row, kvLaunchCwd.row);

  const hStats = h('h3', { text: t('inspectorStats') });
  const kvEvents = kvRow('events');
  const kvTurns = kvRow('turns');
  const kvTools = kvRow('tools');
  const kvMsgs = kvRow('messages');
  const secStats = h('section', null, hStats, kvEvents.row, kvTurns.row, kvTools.row, kvMsgs.row);

  const hErrors = h('h3', { text: t('inspectorErrors') });
  const errEmpty = h('div', { style: { color: 'var(--text-dim)', fontSize: '12px' }, text: t('noErrors') });
  const errList = h('div');
  const secErrors = h('section', null, hErrors, errEmpty, errList);

  const wrap = h('div', { class: 'hidden' }, secIdentity, secLaunch, secStats, secErrors);
  root.replaceChildren(wrap);

  function renderMeta() {
    const agent = store.getSelectedAgent();
    const launch = store.getSelectedLaunch();
    if (!agent) {
      wrap.classList.add('hidden');
      return;
    }
    wrap.classList.remove('hidden');

    setText(hIdentity, t('inspectorIdentity'));
    setText(kvId.val, shortId(agent.id));
    kvId.val.title = agent.id;
    setText(kvAddr.val, agent.address);
    setText(kvRole.val, agent.role || 'member');
    setText(kvStatus.val, agent.status || (agent.online ? 'idle' : 'offline'));
    setText(kvSeen.val, agent.last_seen ? fmtTs(agent.last_seen) : '—');

    secLaunch.classList.toggle('hidden', !launch);
    if (launch) {
      setText(hLaunch, t('inspectorLaunch'));
      setText(kvLaunchId.val, shortId(launch.launch_id));
      kvLaunchId.val.title = launch.launch_id;
      setText(kvLaunchState.val, launch.state);
      setText(kvLaunchHarness.val, launch.harness);
      setText(kvLaunchCwd.val, launch.cwd || '—');
    }
  }

  function renderStats() {
    const agg = store.state.aggregator;
    setText(hStats, t('inspectorStats'));
    setText(kvEvents.val, fmtNum(agg.events.length));
    setText(kvTurns.val, fmtNum(agg.turns.length));
    setText(kvTools.val, fmtNum(agg.tools.length));
    setText(kvMsgs.val, fmtNum(agg.messages.length));

    setText(hErrors, t('inspectorErrors'));
    const hideErrors = store.state.filters.hideErrors;
    secErrors.classList.toggle('hidden', hideErrors);
    if (hideErrors) return;

    const recentErrs = agg.errors.slice(-6).reverse();
    errEmpty.classList.toggle('hidden', recentErrs.length > 0);
    setText(errEmpty, t('noErrors'));
    reconcileKeyed(
      errList,
      recentErrs,
      (ev) => ev.seq || ev.event_id,
      () => h('div', { class: 'warn-item' }),
      (el, ev) => {
        const d = ev.data || {};
        const msg = d.error || d.message || d.tool || ev.kind;
        setText(el, `${fmtTs(ev.ts)} ${ev.kind}: ${String(msg).slice(0, 120)}`);
      },
    );
  }

  renderMeta();
  renderStats();

  const u1 = store.subscribe('selection', () => { renderMeta(); renderStats(); });
  const u2 = store.subscribe('snapshot', renderMeta);
  const u3 = store.subscribe('events', renderStats);
  const u4 = onLangChange(() => { renderMeta(); renderStats(); });
  const u5 = store.subscribe('filter', renderStats);

  return () => { u1(); u2(); u3(); u4(); u5(); };
}
