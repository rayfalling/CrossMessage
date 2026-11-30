import { h, setText, setClass, fmtUptime, fmtNum } from '../dom.js';
import { t, onLangChange } from '../i18n.js';
import { store } from '../store.js';

export function mountStatusBar(root) {
  const connEl = h('span', { class: 'online' });
  const sseEl = h('span');
  const agentsEl = h('span');
  const launchesEl = h('span');
  const eventsEl = h('span');
  const hubEl = h('span');
  const clockEl = h('span');

  const sep = () => h('span', { class: 'sep', text: '|' });

  root.replaceChildren(
    connEl, sep(),
    sseEl, sep(),
    agentsEl, sep(),
    launchesEl, sep(),
    eventsEl, sep(),
    hubEl,
    h('span', { class: 'spacer' }),
    clockEl,
  );

  function render() {
    const st = store.state;
    setClass(connEl, st.connected ? 'online' : 'offline');
    setText(connEl, st.connected ? t('connected') : t('disconnected'));

    const sseLabel =
      st.sseState === 'live' ? t('sseLive')
        : st.sseState === 'reconnecting' ? t('sseReconnecting')
        : st.sseState;
    setText(sseEl, `sse: ${sseLabel}`);

    const online = st.agents.filter((a) => a.online || a.status !== 'offline').length;
    setText(agentsEl, t('agentsOnline', { online, total: st.agents.length }));
    setText(launchesEl, t('launchesCount', { n: st.launches.length }));
    setText(eventsEl, t('eventsCount', { n: fmtNum(st.totalEvents) }));

    const refLabel = st.refreshMs > 0 ? `${st.refreshMs / 1000}s` : t('refreshManual');
    if (st.health) {
      const liveUp = st.uptimeAtPoll + Math.max(0, Date.now() - st.lastPollAt);
      setText(hubEl, `hub v${st.health.version} · ${fmtUptime(liveUp)} · ${refLabel}`);
    } else {
      setText(hubEl, `refresh ${refLabel}`);
    }

    const now = new Date();
    setText(clockEl, `${now.toTimeString().slice(0, 8)} · ${now.toUTCString().slice(17, 25)} UTC`);
  }

  render();
  const timer = setInterval(render, 1000);
  const u1 = store.subscribe('snapshot', render);
  const u2 = store.subscribe('connection', render);
  const u3 = store.subscribe('sse', render);
  const u4 = store.subscribe('poll', render);
  const u5 = store.subscribe('refresh', render);
  const u6 = onLangChange(render);

  return () => {
    clearInterval(timer);
    u1(); u2(); u3(); u4(); u5(); u6();
  };
}
