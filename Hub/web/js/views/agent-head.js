import { h, setText, setClass } from '../dom.js';
import { t, onLangChange } from '../i18n.js';
import { store } from '../store.js';
import { stopLaunch, wakeAgent, clearAgentEvents } from '../api.js';

export function mountAgentHead(root, { onRefresh }) {
  const emptyMsg = h('div', { class: 'empty-state', style: { padding: '4px 0' }, text: t('selectAgent') });

  const nameEl = h('h1');
  const addrEl = h('span', { class: 'addr' });
  const roleBadge = h('span', { class: 'badge' });
  const statusBadge = h('span', { class: 'badge' });
  const ptyBadge = h('span', { class: 'badge pty hidden', text: 'pty ✓' });

  const cwdVal = h('span');
  const cwdWrap = h('span', { class: 'hidden' }, h('span', { class: 'k', text: 'cwd' }), cwdVal);
  const launchVal = h('span');
  const launchWrap = h('span', { class: 'hidden' }, h('span', { class: 'k', text: 'launch' }), launchVal);
  const roomsVal = h('span');
  const roomsWrap = h('span', { class: 'hidden' }, h('span', { class: 'k', text: 'rooms' }), roomsVal);

  const btnStop = h('button', {
    class: 'btn accent hidden',
    text: t('stop'),
    onClick: async () => {
      const launch = store.getSelectedLaunch();
      if (!launch) return;
      try { await stopLaunch(launch.launch_id); onRefresh(); } catch (e) { alert(e.message); }
    },
  });
  const btnWake = h('button', {
    class: 'btn hidden',
    text: t('wake'),
    onClick: async () => {
      const agent = store.getSelectedAgent();
      if (!agent) return;
      try { await wakeAgent(agent.id); onRefresh(); } catch (e) { alert(e.message); }
    },
  });
  const btnClear = h('button', {
    class: 'btn danger',
    text: t('clearEvents'),
    onClick: async () => {
      const agent = store.getSelectedAgent();
      if (!agent) return;
      if (!confirm(t('clearConfirm', { name: agent.name }))) return;
      try {
        await clearAgentEvents(agent.id);
        store.clearEvents();
        onRefresh();
      } catch (e) {
        alert(t('clearFailed') + e.message);
      }
    },
  });

  const detailBox = h(
    'div',
    { class: 'hidden' },
    h('div', { class: 'title-row' }, nameEl, addrEl, roleBadge, statusBadge, ptyBadge),
    h('div', { class: 'meta-row' }, cwdWrap, launchWrap, roomsWrap),
    h('div', { id: 'agent-actions' }, btnStop, btnWake, btnClear),
  );

  root.replaceChildren(emptyMsg, detailBox);

  function render() {
    const agent = store.getSelectedAgent();
    const launch = store.getSelectedLaunch();
    if (!agent) {
      emptyMsg.classList.remove('hidden');
      detailBox.classList.add('hidden');
      setText(emptyMsg, t('selectAgent'));
      return;
    }
    emptyMsg.classList.add('hidden');
    detailBox.classList.remove('hidden');

    const st = agent.status || (agent.online ? 'idle' : 'offline');
    setText(nameEl, agent.name);
    setText(addrEl, `${agent.machine} / ${agent.harness}`);
    setText(roleBadge, agent.role || 'member');
    setClass(roleBadge, `badge role-${agent.role || 'member'}`);
    setText(statusBadge, st);
    setClass(statusBadge, `badge ${st === 'idle' ? 'online' : st}`);

    const hasPty = launch && launch.state === 'running';
    ptyBadge.classList.toggle('hidden', !hasPty);

    const cwd = agent.cwd || launch?.cwd || '';
    cwdWrap.classList.toggle('hidden', !cwd);
    if (cwd) setText(cwdVal, cwd);

    launchWrap.classList.toggle('hidden', !launch);
    if (launch) setText(launchVal, `${launch.launch_id.slice(0, 8)} · ${launch.state}`);

    const rooms = Array.isArray(agent.rooms) && agent.rooms.length ? agent.rooms.join(', ') : '';
    roomsWrap.classList.toggle('hidden', !rooms);
    if (rooms) setText(roomsVal, rooms);

    const canStop = Boolean(launch && (launch.state === 'running' || launch.state === 'starting'));
    const canWake = Boolean(launch && !agent.online && (launch.state === 'stopped' || launch.state === 'exited'));
    btnStop.classList.toggle('hidden', !canStop);
    btnWake.classList.toggle('hidden', !canWake);
    setText(btnStop, t('stop'));
    setText(btnWake, t('wake'));
    setText(btnClear, t('clearEvents'));
  }

  render();
  const u1 = store.subscribe('selection', render);
  const u2 = store.subscribe('snapshot', render);
  const u3 = onLangChange(render);

  return () => { u1(); u2(); u3(); };
}
