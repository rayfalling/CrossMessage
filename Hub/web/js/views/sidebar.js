import { h, setText, setClass, reconcileKeyed, fmtCompact } from '../dom.js';
import { t, onLangChange } from '../i18n.js';
import { store } from '../store.js';
import { deleteAgent, deleteLaunch } from '../api.js';

const FILTER_DEFS = [
  ['hideErrors', 'filterHideErrors'],
  ['online', 'filterOnline'],
  ['waiting', 'filterWaiting'],
  ['errors', 'filterErrors'],
  ['subagents', 'filterSubagents'],
  ['active', 'filterActive'],
];

const ACTIVE_WINDOW_MS = 5 * 60 * 1000;

export function mountSidebar(root, { onRefresh } = {}) {
  const searchInput = h('input', {
    id: 'search',
    type: 'text',
    placeholder: t('searchPlaceholder'),
    onInput: () => store.setSearch(searchInput.value),
  });

  const chipEls = new Map();
  const filtersBar = h(
    'div',
    { id: 'filters' },
    ...FILTER_DEFS.map(([key, labelKey]) => {
      const chip = h('span', {
        class: 'filter-chip',
        dataset: { filter: key },
        text: t(labelKey),
      });
      chipEls.set(key, chip);
      return chip;
    }),
  );

  // Event delegation for filter chips
  filtersBar.addEventListener('click', (e) => {
    const chip = e.target.closest('.filter-chip[data-filter]');
    if (!chip) return;
    store.toggleFilter(chip.dataset.filter);
  });

  const treeEl = h('div', { id: 'tree' });
  const emptyEl = h('div', { class: 'empty-state hidden' });

  // Single delegated click listener for entire tree — zero listener leaks
  treeEl.addEventListener('click', (e) => {
    const delBtn = e.target.closest('.card-delete');
    if (delBtn) {
      e.stopPropagation();
      const agentCard = delBtn.closest('.agent-card[data-agent-id]');
      if (agentCard) {
        requestAgentDelete(agentCard);
        return;
      }
      const launchCard = delBtn.closest('.agent-card[data-launch-id]');
      if (launchCard) requestLaunchDelete(launchCard);
      return;
    }
    const header = e.target.closest('.group-header[data-key]');
    if (header) {
      store.toggleGroup(header.dataset.key);
      return;
    }
    const card = e.target.closest('.agent-card[data-agent-id]');
    if (card) {
      store.selectAgent(card.dataset.agentId, card.dataset.launchId || null);
    }
  });

  async function requestAgentDelete(card) {
    const agentId = card.dataset.agentId;
    const name = card.querySelector('.agent-name')?.textContent || agentId;
    if (!confirm(t('deleteConfirm', { name }))) return;
    try {
      await deleteAgent(agentId);
      if (store.state.selectedAgentId === agentId) store.selectAgent(null);
      onRefresh?.();
    } catch (err) {
      alert(t('deleteFailed') + err.message);
    }
  }

  async function requestLaunchDelete(card) {
    const launchId = card.dataset.launchId;
    const name = card.querySelector('.agent-name')?.textContent || launchId;
    if (!confirm(t('deleteConfirm', { name }))) return;
    try {
      await deleteLaunch(launchId);
      onRefresh?.();
    } catch (err) {
      alert(t('deleteFailed') + err.message);
    }
  }

  root.replaceChildren(searchInput, filtersBar, treeEl, emptyEl);

  function syncChips() {
    for (const [key, labelKey] of FILTER_DEFS) {
      const chip = chipEls.get(key);
      setText(chip, t(labelKey));
      setClass(chip, store.state.filters[key] ? 'filter-chip active' : 'filter-chip');
    }
  }

  function filterAgents(agents) {
    const q = store.state.search.trim().toLowerCase();
    const f = store.state.filters;
    const now = Date.now();
    return agents.filter((a) => {
      if (f.online && !a.online && a.status === 'offline') return false;
      if (f.waiting && a.activity !== 'waiting_input' && !a.pending_question) return false;
      if (f.errors && !(a.error_count > 0)) return false;
      if (f.subagents && !a.has_subagents) return false;
      if (f.active) {
        const ref = Math.max(a.last_event_at || 0, a.last_seen || 0);
        if (now - ref > ACTIVE_WINDOW_MS) return false;
      }
      if (q) {
        const hay = `${a.name} ${a.machine} ${a.harness} ${a.address} ${a.cwd || ''}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }

  function createAgentCard() {
    const dot = h('span', { class: 'status-dot' });
    const name = h('span', { class: 'agent-name' });
    const status = h('span', { class: 'agent-status' });
    const role = h('span');
    const launch = h('span', { class: 'launch-state' });
    const qBadge = h('span', { class: 'question-badge hidden' });
    const bgBadge = h('span', { class: 'task-badge hidden' });
    const monBadge = h('span', { class: 'mon-badge hidden' });
    const err = h('span', { class: 'err-badge hidden' });
    const sub = h('span', { class: 'sub-badge hidden' });
    const evCount = h('span', { class: 'ev-count' });
    const del = h('button', { class: 'card-delete hidden', text: '✕' });
    const el = h(
      'div',
      { class: 'agent-card' },
      h('div', { class: 'agent-row1' }, dot, name, status, del),
      h('div', { class: 'agent-row2' }, role, launch, qBadge, bgBadge, monBadge, err, sub, evCount),
    );
    el._refs = { dot, name, status, role, launch, qBadge, bgBadge, monBadge, err, sub, evCount, del };
    return el;
  }

  function patchAgentCard(el, { agent, launch }) {
    const r = el._refs;
    const isSel = store.state.selectedAgentId === agent.id;
    const online = Boolean(agent.online || (agent.status && agent.status !== 'offline'));
    const activity = !online
      ? 'offline'
      : isSel && store.state.aggregator.liveActivity !== 'idle'
        ? store.state.aggregator.liveActivity
        : agent.activity || (agent.status === 'busy' ? 'thinking' : 'idle');
    const curTool = isSel && store.state.aggregator.currentTool
      ? store.state.aggregator.currentTool
      : agent.current_tool;
    const hasQuestion = online && (activity === 'waiting_input' || Boolean(agent.pending_question));

    let dotCls = 'offline';
    let stCls = 'offline';
    let stLabel = 'offline';
    if (online) {
      if (hasQuestion) {
        dotCls = 'waiting';
        stCls = 'waiting';
        stLabel = `? ${t('waitingInput')}`;
      } else if (activity === 'tool') {
        dotCls = 'busy';
        stCls = 'busy';
        stLabel = curTool ? `running · ${curTool}` : t('runningLabel');
      } else if (activity === 'thinking' || agent.status === 'busy') {
        dotCls = 'busy';
        stCls = 'busy';
        stLabel = t('runningLabel');
      } else {
        dotCls = 'online';
        stCls = 'idle';
        stLabel = 'idle';
      }
    }

    el.dataset.agentId = agent.id;
    el.dataset.launchId = launch ? launch.launch_id : '';
    setClass(el, isSel ? (hasQuestion ? 'agent-card selected waiting' : 'agent-card selected') : (hasQuestion ? 'agent-card waiting' : 'agent-card'));
    setClass(r.dot, `status-dot ${dotCls}`);
    setText(r.name, agent.name);
    setClass(r.status, `agent-status ${stCls}`);
    setText(r.status, stLabel);
    setText(r.role, agent.role || 'member');
    setText(r.launch, launch ? `· ${launch.state}` : '');
    if (hasQuestion) {
      r.qBadge.classList.remove('hidden');
      setText(r.qBadge, '❓ AskUserQuestion');
    } else {
      r.qBadge.classList.add('hidden');
    }
    const bgCount = online ? (agent.active_tasks || 0) : 0;
    const monCount = online ? (agent.active_monitors || 0) : 0;
    if (bgCount > 0) {
      r.bgBadge.classList.remove('hidden');
      setText(r.bgBadge, `⚙${bgCount} bg`);
    } else {
      r.bgBadge.classList.add('hidden');
    }
    if (monCount > 0) {
      r.monBadge.classList.remove('hidden');
      setText(r.monBadge, `◉${monCount} mon`);
    } else {
      r.monBadge.classList.add('hidden');
    }
    if (agent.error_count > 0 && !store.state.filters.hideErrors) {
      r.err.classList.remove('hidden');
      setText(r.err, `✕${agent.error_count}`);
    } else {
      r.err.classList.add('hidden');
    }
    if (agent.has_subagents) {
      r.sub.classList.remove('hidden');
      setText(r.sub, '⑂');
    } else {
      r.sub.classList.add('hidden');
    }
    setText(r.evCount, agent.event_count > 0 ? fmtCompact(agent.event_count) : '');
    r.del.title = online ? t('deleteOfflineOnly') : t('deleteSession');
    r.del.classList.toggle('hidden', online);
  }

  function createHarnessGroup() {
    const arrow = h('span', { class: 'arrow', text: '▾' });
    const label = h('span');
    const count = h('span', { class: 'count' });
    const header = h('div', { class: 'group-header' }, arrow, label, count);
    const body = h('div', { class: 'group-body' });
    const el = h('div', { class: 'harness-group' }, header, body);
    el._refs = { header, label, count, body };
    return el;
  }

  function createMachineGroup() {
    const arrow = h('span', { class: 'arrow', text: '▾' });
    const label = h('span');
    const count = h('span', { class: 'count' });
    const header = h('div', { class: 'group-header' }, arrow, label, count);
    const body = h('div', { class: 'group-body' });
    const el = h('div', { class: 'machine-group' }, header, body);
    el._refs = { header, label, count, body };
    return el;
  }

  function createUnboundCard() {
    const name = h('span', { class: 'agent-name' });
    const st = h('span', { class: 'agent-status' });
    const cwd = h('span');
    const del = h('button', { class: 'card-delete hidden', text: '✕' });
    const el = h(
      'div',
      { class: 'agent-card' },
      h('div', { class: 'agent-row1' }, h('span', { class: 'status-dot offline' }), name, st, del),
      h('div', { class: 'agent-row2' }, cwd),
    );
    el._refs = { name, st, cwd, del };
    return el;
  }

  function render() {
    syncChips();
    const allAgents = store.state.agents;
    const launches = store.state.launches;
    const visibleAgents = filterAgents(allAgents);

    const launchByAgent = new Map();
    for (const l of launches) {
      if (l.agent_id) launchByAgent.set(l.agent_id, l);
    }
    const allAgentIds = new Set(allAgents.map((a) => a.id));

    const machineMap = new Map();
    for (const a of visibleAgents) {
      if (!machineMap.has(a.machine)) machineMap.set(a.machine, { harnesses: new Map(), unbound: [] });
      const m = machineMap.get(a.machine);
      if (!m.harnesses.has(a.harness)) m.harnesses.set(a.harness, []);
      m.harnesses.get(a.harness).push({ agent: a, launch: launchByAgent.get(a.id) || null });
    }
    if (!store.state.search.trim() && !store.state.filters.online) {
      for (const l of launches) {
        if (!l.agent_id || !allAgentIds.has(l.agent_id)) {
          if (!machineMap.has(l.machine)) machineMap.set(l.machine, { harnesses: new Map(), unbound: [] });
          machineMap.get(l.machine).unbound.push(l);
        }
      }
    }

    const machines = [...machineMap.entries()].sort((a, b) => a[0].localeCompare(b[0]));

    if (!machines.length) {
      reconcileKeyed(treeEl, [], (x) => x, () => h('div'));
      emptyEl.classList.remove('hidden');
      setText(emptyEl, allAgents.length ? t('noMatchingAgents') : t('noAgents'));
      return;
    }
    emptyEl.classList.add('hidden');

    reconcileKeyed(
      treeEl,
      machines,
      ([mName]) => mName,
      createMachineGroup,
      (mEl, [mName, mData]) => {
        const mk = 'm:' + mName;
        const collapsed = store.state.collapsedGroups.has(mk);
        const total = [...mData.harnesses.values()].reduce((s, arr) => s + arr.length, 0) + mData.unbound.length;
        mEl._refs.header.dataset.key = mk;
        setClass(mEl._refs.header, collapsed ? 'group-header collapsed' : 'group-header');
        setText(mEl._refs.label, mName);
        setText(mEl._refs.count, String(total));
        mEl._refs.body.classList.toggle('hidden', collapsed);
        if (collapsed) return;

        const subGroups = [...mData.harnesses.entries()]
          .sort((a, b) => a[0].localeCompare(b[0]))
          .map(([hName, items]) => ({ kind: 'harness', key: `h:${mName}/${hName}`, label: hName, items }));
        if (mData.unbound.length) {
          subGroups.push({ kind: 'unbound', key: `u:${mName}`, label: t('unboundLaunches'), items: mData.unbound });
        }

        reconcileKeyed(
          mEl._refs.body,
          subGroups,
          (g) => g.key,
          createHarnessGroup,
          (hEl, g) => {
            const hCollapsed = store.state.collapsedGroups.has(g.key);
            hEl._refs.header.dataset.key = g.key;
            setClass(hEl._refs.header, hCollapsed ? 'group-header collapsed' : 'group-header');
            setText(hEl._refs.label, g.label);
            setText(hEl._refs.count, String(g.items.length));
            hEl._refs.body.classList.toggle('hidden', hCollapsed);
            if (hCollapsed) return;

            if (g.kind === 'harness') {
              // Deterministic stable sort: online first, then alphabetical by name, then id.
              // Never sort online agents by last_seen so heartbeats don't shuffle the list.
              const sorted = [...g.items].sort((x, y) => {
                const xo = x.agent.online ? 0 : 1;
                const yo = y.agent.online ? 0 : 1;
                if (xo !== yo) return xo - yo;
                const byName = String(x.agent.name || '').localeCompare(String(y.agent.name || ''));
                if (byName !== 0) return byName;
                return String(x.agent.id).localeCompare(String(y.agent.id));
              });
              reconcileKeyed(hEl._refs.body, sorted, (x) => x.agent.id, createAgentCard, patchAgentCard);
            } else {
              const sortedUnbound = [...g.items].sort((a, b) =>
                String(a.launch_id).localeCompare(String(b.launch_id)),
              );
              reconcileKeyed(hEl._refs.body, sortedUnbound, (l) => l.launch_id, createUnboundCard, (uEl, l) => {
                setText(uEl._refs.name, l.name || l.harness);
                setText(uEl._refs.st, l.state);
                setText(uEl._refs.cwd, l.cwd || '');
                uEl.dataset.launchId = l.launch_id;
                const terminal = ['exited', 'failed', 'stopped', 'unreachable'].includes(l.state);
                uEl._refs.del.title = terminal ? t('deleteSession') : t('deleteOfflineOnly');
                uEl._refs.del.classList.toggle('hidden', !terminal);
              });
            }
          },
        );
      },
    );
  }

  render();
  let lastLiveSig = '';
  const u1 = store.subscribe('snapshot', render);
  const u2 = store.subscribe('selection', render);
  const u3 = store.subscribe('filter', render);
  const u4 = store.subscribe('events', ({ agg }) => {
    const sig = `${agg.liveActivity}:${agg.currentTool || ''}:${agg.pendingQuestion?.call_id || ''}`;
    if (sig !== lastLiveSig) {
      lastLiveSig = sig;
      render();
    }
  });
  const u5 = onLangChange(() => {
    searchInput.placeholder = t('searchPlaceholder');
    render();
  });

  return () => { u1(); u2(); u3(); u4(); u5(); };
}
