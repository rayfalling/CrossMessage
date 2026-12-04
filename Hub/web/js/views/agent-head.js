import { h, setText, setClass } from '../dom.js';
import { t, onLangChange } from '../i18n.js';
import { store } from '../store.js';
import { stopLaunch, wakeAgent, clearAgentEvents, deleteAgent, eventStream } from '../api.js';

export function mountAgentHead(root, { onRefresh }) {
  const emptyMsg = h('div', { class: 'empty-state', style: { padding: '4px 0' }, text: t('selectAgent') });

  const nameEl = h('h1');
  const addrEl = h('span', { class: 'addr' });
  const roleBadge = h('span', { class: 'badge' });
  const statusBadge = h('span', { class: 'badge' });
  const bgBadge = h('span', { class: 'badge task-pill hidden' });
  const monBadge = h('span', { class: 'badge mon-pill hidden' });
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
        // The selection may have changed while the request was running.
        if (store.state.selectedAgentId === agent.id) {
          eventStream.restart(agent.id);
          store.clearEvents();
        }
        onRefresh();
      } catch (e) {
        alert(t('clearFailed') + e.message);
      }
    },
  });

  const btnDelete = h('button', {
    class: 'btn danger',
    text: t('deleteSession'),
    onClick: async () => {
      const agent = store.getSelectedAgent();
      if (!agent) return;
      if (!confirm(t('deleteConfirm', { name: agent.name }))) return;
      try {
        await deleteAgent(agent.id);
        store.selectAgent(null);
        onRefresh();
      } catch (e) {
        alert(t('deleteFailed') + e.message);
      }
    },
  });

  const detailBox = h(
    'div',
    { class: 'hidden' },
    h('div', { class: 'title-row' }, nameEl, addrEl, roleBadge, statusBadge, bgBadge, monBadge, ptyBadge),
    h('div', { class: 'meta-row' }, cwdWrap, launchWrap, roomsWrap),
    h('div', { id: 'agent-actions' }, btnStop, btnWake, btnClear, btnDelete),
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

    const online = Boolean(agent.online || (agent.status && agent.status !== 'offline'));
    const agg = store.state.aggregator;
    const activity = !online
      ? 'offline'
      : agg.liveActivity !== 'idle'
        ? agg.liveActivity
        : agent.activity || (agent.status === 'busy' ? 'thinking' : 'idle');
    const curTool = agg.currentTool || agent.current_tool;

    let stText = 'offline';
    let stCls = 'badge offline';
    if (online) {
      if (activity === 'waiting_input' || agent.pending_question || agg.pendingQuestion) {
        stText = `❓ ${t('waitingInput')}`;
        stCls = 'badge waiting';
      } else if (activity === 'tool') {
        stText = curTool ? `running · ${curTool}` : t('runningLabel');
        stCls = 'badge busy';
      } else if (activity === 'thinking' || agent.status === 'busy') {
        stText = t('runningLabel');
        stCls = 'badge busy';
      } else {
        stText = 'idle';
        stCls = 'badge online';
      }
    }

    setText(nameEl, agent.name);
    setText(addrEl, `${agent.machine} / ${agent.harness}`);
    setText(roleBadge, agent.role || 'member');
    setClass(roleBadge, `badge role-${agent.role || 'member'}`);
    setText(statusBadge, stText);
    setClass(statusBadge, stCls);

    const bgCount = online ? (agent.active_tasks || 0) : 0;
    const monCount = online ? (agent.active_monitors || 0) : 0;
    bgBadge.classList.toggle('hidden', bgCount <= 0);
    if (bgCount > 0) setText(bgBadge, `⚙ ${bgCount} bg`);
    monBadge.classList.toggle('hidden', monCount <= 0);
    if (monCount > 0) setText(monBadge, `◉ ${monCount} monitor`);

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
    setText(btnDelete, t('deleteSession'));
    btnDelete.disabled = online;
    btnDelete.title = online ? t('deleteOfflineOnly') : '';
  }

  render();
  const u1 = store.subscribe('selection', render);
  const u2 = store.subscribe('snapshot', render);
  const u3 = store.subscribe('events', render);
  const u4 = onLangChange(render);

  return () => { u1(); u2(); u3(); u4(); };
}
