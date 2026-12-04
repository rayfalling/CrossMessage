/**
 * Reactive Store + Incremental EventAggregator.
 * Decouples 3s snapshot polling from SSE event stream.
 */

const MAX_EVENTS = 2000;

function isInternalPrompt(s) {
  const t = String(s || '').trimStart();
  return (
    t.startsWith('<command-name>') ||
    t.startsWith('<command-message>') ||
    t.startsWith('<local-command-') ||
    t.startsWith('<system-reminder>') ||
    t.startsWith('[Request interrupted by user')
  );
}

const THINKING_STALE_MS = 120_000;

export function createAggregator() {
  return {
    events: [],
    seenKeys: new Set(),
    lastSeq: 0,
    turns: [],        // [{ key, turn, startedAt, completedAt, durationMs, prompt, reply, stopReason, tools: [], usage }]
    tools: [],        // [{ key, callId, tool, status, startedAt, completedAt, durationMs, args, result, error }]
    toolByCallId: new Map(),
    messages: [],     // [{ key, seq, ts, direction, msgId, peer, room, delivery, msgKind, text, file, acked, offline, truncated }]
    msgById: new Map(),
    usage: [],        // [{ turn, input, output, cacheRead, cacheWrite, model, contextWindow, ts }]
    model: null,      // current model, from usage.reported or model.changed
    subagents: [],    // [{ key, childSession, parentSession, agentType, depth, status, startedAt, completedAt, durationMs }]
    subById: new Map(),
    tasks: [],        // [{ key, taskId, kind, status, detail, startedAt, completedAt, durationMs }]
    taskById: new Map(),
    errors: [],       // recent error events (max 50)
    activeTools: new Map(), // call_id -> tool_name
    inTurn: false,
    lastActivityTs: 0,
    pendingQuestion: null,  // { call_id, ts, questions } | null
    liveActivity: 'idle',   // idle | thinking | tool | waiting_input
    currentTool: null,
    counts: {
      Timeline: 0,
      Conversation: 0,
      Tools: 0,
      Messages: 0,
      Usage: 0,
      Subagents: 0,
      Tasks: 0,
      Raw: 0,
    },
  };
}

function ingestOne(agg, ev) {
  const dedupKey = ev.seq ? `s:${ev.seq}` : `id:${ev.event_id}`;
  if (agg.seenKeys.has(dedupKey)) return false;
  agg.seenKeys.add(dedupKey);
  if (ev.seq && ev.seq > agg.lastSeq) agg.lastSeq = ev.seq;

  agg.events.push(ev);
  if (agg.events.length > MAX_EVENTS) {
    agg.events.shift();
  }

  const d = ev.data || {};
  const kind = ev.kind || '';

  if (kind === 'turn.started') {
    if (isInternalPrompt(d.prompt)) {
      return true;
    }
    const turnNum = d.turn ?? agg.turns.length + 1;
    agg.inTurn = true;
    if (ev.ts) agg.lastActivityTs = ev.ts;
    agg.turns.push({
      key: `turn-${ev.seq || ev.event_id}`,
      turn: turnNum,
      startedAt: ev.ts,
      completedAt: null,
      durationMs: null,
      prompt: d.prompt || '',
      reply: d.reply || '',
      stopReason: null,
      tools: [],
      questions: [],
      usage: null,
    });
  } else if (kind === 'turn.message') {
    agg.inTurn = true;
    if (ev.ts) agg.lastActivityTs = ev.ts;
    let cur = agg.turns[agg.turns.length - 1];
    if (!cur || cur.completedAt != null) {
      cur = {
        key: `turn-${ev.seq || ev.event_id}`,
        turn: d.turn ?? agg.turns.length + 1,
        startedAt: ev.ts,
        completedAt: null,
        durationMs: null,
        prompt: '',
        reply: '',
        stopReason: null,
        tools: [],
        questions: [],
        usage: null,
      };
      agg.turns.push(cur);
    }
    const piece = d.text || d.reply || '';
    if (piece) cur.reply = cur.reply ? `${cur.reply}\n\n${piece}` : piece;
  } else if (kind === 'turn.completed') {
    let cur = agg.turns[agg.turns.length - 1];
    if (!cur || cur.completedAt != null) {
      cur = {
        key: `turn-${ev.seq || ev.event_id}`,
        turn: d.turn ?? agg.turns.length + 1,
        startedAt: ev.ts,
        completedAt: null,
        durationMs: null,
        prompt: '',
        reply: '',
        stopReason: null,
        tools: [],
        questions: [],
        usage: null,
      };
      agg.turns.push(cur);
    }
    cur.completedAt = ev.ts;
    cur.durationMs = d.duration_ms ?? (cur.startedAt ? Math.max(0, ev.ts - cur.startedAt) : null);
    if (d.stop_reason) cur.stopReason = d.stop_reason;
    if (d.reply || d.assistant_text || d.response) {
      cur.reply = d.reply || d.assistant_text || d.response;
    }
    if (d.stop_reason !== 'tool_use') {
      agg.inTurn = false;
      agg.activeTools.clear();
      agg.pendingQuestion = null;
    }
  } else if (kind === 'tool.started') {
    agg.inTurn = true;
    if (ev.ts) agg.lastActivityTs = ev.ts;
    const callId = d.call_id || `seq-${ev.seq}`;
    const toolName = d.tool || 'unknown';
    agg.activeTools.set(callId, toolName);
    const item = {
      key: `tool-${callId}-${ev.seq}`,
      callId,
      tool: toolName,
      status: 'running',
      startedAt: ev.ts,
      completedAt: null,
      durationMs: null,
      args: d.args ?? d.input ?? null,
      result: null,
      error: null,
    };
    agg.tools.push(item);
    if (d.call_id) agg.toolByCallId.set(d.call_id, item);
    const curTurn = agg.turns[agg.turns.length - 1];
    if (curTurn && curTurn.completedAt == null) curTurn.tools.push(item);
    if (toolName === 'AskUserQuestion' && !agg.pendingQuestion) {
      let parsed = null;
      if (typeof item.args === 'string') {
        try { parsed = JSON.parse(item.args); } catch {}
      } else if (item.args && typeof item.args === 'object') {
        parsed = item.args;
      }
      if (parsed && Array.isArray(parsed.questions) && parsed.questions.length) {
        agg.pendingQuestion = { call_id: callId, ts: ev.ts, questions: parsed.questions };
      }
    }
  } else if (kind === 'tool.completed' || kind === 'tool.failed') {
    if (ev.ts) agg.lastActivityTs = ev.ts;
    const failed = kind === 'tool.failed' || d.ok === false;
    if (d.call_id) {
      agg.activeTools.delete(d.call_id);
      if (agg.pendingQuestion && agg.pendingQuestion.call_id === d.call_id) {
        agg.pendingQuestion = null;
      }
    } else {
      agg.activeTools.clear();
    }
    const existing = d.call_id ? agg.toolByCallId.get(d.call_id) : null;
    if (existing) {
      existing.status = failed ? 'failed' : 'ok';
      existing.completedAt = ev.ts;
      existing.durationMs = d.duration_ms ?? (existing.startedAt ? Math.max(0, ev.ts - existing.startedAt) : null);
      if (d.result !== undefined) existing.result = d.result;
      if (d.error !== undefined) existing.error = d.error;
    } else {
      const item = {
        key: `tool-${d.call_id || ev.seq}`,
        callId: d.call_id || `seq-${ev.seq}`,
        tool: d.tool || 'unknown',
        status: failed ? 'failed' : 'ok',
        startedAt: ev.ts,
        completedAt: ev.ts,
        durationMs: d.duration_ms ?? null,
        args: d.args ?? null,
        result: d.result ?? null,
        error: d.error ?? null,
      };
      agg.tools.push(item);
    }
    if (failed) pushError(agg, ev);
  } else if (kind === 'agent.question') {
    agg.inTurn = true;
    const qEntry = {
      call_id: d.call_id || `q-${ev.seq}`,
      ts: ev.ts,
      questions: Array.isArray(d.questions) ? d.questions : [],
      answer: null,
    };
    agg.pendingQuestion = qEntry;
    const curTurn = agg.turns[agg.turns.length - 1];
    if (curTurn) curTurn.questions.push(qEntry);
  } else if (kind === 'agent.question_answered') {
    const cid = d.call_id || null;
    if (!cid || (agg.pendingQuestion && agg.pendingQuestion.call_id === cid)) {
      agg.pendingQuestion = null;
    }
    for (let i = agg.turns.length - 1; i >= 0; i--) {
      const hit = agg.turns[i].questions?.find((q) => !cid || q.call_id === cid);
      if (hit) { hit.answer = d.answer ?? ''; break; }
    }
  } else if (kind === 'agent.disconnected') {
    agg.inTurn = false;
    agg.activeTools.clear();
    agg.pendingQuestion = null;
  } else if (kind === 'agent.status') {
    if (d.status === 'idle' && agg.activeTools.size === 0 && !agg.pendingQuestion) {
      agg.inTurn = false;
    }
  } else if (kind === 'message.sent' || kind === 'message.received') {
    const item = {
      key: `msg-${ev.seq || ev.event_id}`,
      seq: ev.seq,
      ts: ev.ts,
      direction: kind === 'message.sent' ? 'sent' : 'received',
      msgId: d.msg_id || '',
      from: d.from || '',
      peer: d.peer || d.from || '',
      room: d.room || null,
      delivery: d.delivery || 'direct',
      msgKind: d.msg_kind || d.kind || 'text',
      text: d.text ?? '',
      file: d.file || null,
      ackRequired: Boolean(d.ack_required),
      acked: false,
      offline: Boolean(d.offline),
      truncated: Boolean(d.truncated),
    };
    agg.messages.push(item);
    if (item.msgId) agg.msgById.set(item.msgId, item);
  } else if (kind === 'message.acked') {
    const ids = Array.isArray(d.ids) ? d.ids : [];
    for (const id of ids) {
      const m = agg.msgById.get(id);
      if (m) m.acked = true;
    }
  } else if (kind === 'usage.reported') {
    const entry = {
      turn: d.turn ?? agg.usage.length + 1,
      input: Number(d.input_tokens || 0),
      output: Number(d.output_tokens || 0),
      cacheRead: Number(d.cache_read_tokens || 0),
      cacheWrite: Number(d.cache_write_tokens || 0),
      contextWindow: d.context_window ? Number(d.context_window) : null,
      model: d.model || '—',
      ts: ev.ts,
    };
    agg.usage.push(entry);
    setModel(agg, d.model);
    const curTurn = agg.turns[agg.turns.length - 1];
    if (curTurn && !curTurn.usage) curTurn.usage = entry;
  } else if (kind === 'model.changed') {
    setModel(agg, d.to);
  } else if (kind === 'subagent.started') {
    const cid = d.child_session || d.agent_id || `sub-${ev.seq}`;
    const item = {
      key: `sub-${cid}`,
      childSession: cid,
      parentSession: d.parent_session || '',
      agentType: d.agent_type || 'subagent',
      depth: d.depth ?? 1,
      status: 'running',
      startedAt: ev.ts,
      completedAt: null,
      durationMs: null,
    };
    agg.subagents.push(item);
    agg.subById.set(cid, item);
  } else if (kind === 'subagent.completed') {
    const cid = d.child_session || d.agent_id || '';
    const existing = cid ? agg.subById.get(cid) : null;
    if (existing) {
      existing.status = d.status || 'completed';
      existing.completedAt = ev.ts;
      existing.durationMs = d.duration_ms ?? Math.max(0, ev.ts - existing.startedAt);
    } else {
      agg.subagents.push({
        key: `sub-${cid || ev.seq}`,
        childSession: cid || String(ev.seq),
        parentSession: d.parent_session || '',
        agentType: d.agent_type || 'subagent',
        depth: d.depth ?? 1,
        status: d.status || 'completed',
        startedAt: ev.ts,
        completedAt: ev.ts,
        durationMs: d.duration_ms ?? null,
      });
    }
  } else if (kind.startsWith('task.')) {
    const tid = d.task_id || `task-${ev.seq}`;
    let existing = agg.taskById.get(tid);
    if (!existing) {
      existing = {
        key: `task-${tid}`,
        taskId: tid,
        kind: d.kind || 'task',
        status: d.status || (kind === 'task.completed' ? 'completed' : 'running'),
        detail: d.detail || '',
        startedAt: ev.ts,
        completedAt: null,
        durationMs: null,
      };
      agg.tasks.push(existing);
      agg.taskById.set(tid, existing);
    } else {
      if (d.status) existing.status = d.status;
      if (kind === 'task.completed') {
        existing.status = d.status || 'completed';
        existing.completedAt = ev.ts;
        existing.durationMs = d.duration_ms ?? Math.max(0, ev.ts - existing.startedAt);
      }
      if (d.detail) existing.detail = d.detail;
    }
  } else if (kind === 'error' || kind === 'launch.failed') {
    pushError(agg, ev);
  }

  return true;
}

function setModel(agg, model) {
  // Claude Code labels locally generated messages "<synthetic>".
  if (model && model !== 'unknown' && model !== '<synthetic>') agg.model = model;
}

function pushError(agg, ev) {
  agg.errors.push(ev);
  if (agg.errors.length > 50) agg.errors.shift();
}

function refreshCounts(agg) {
  agg.counts.Timeline = agg.events.length;
  agg.counts.Conversation = agg.turns.length;
  agg.counts.Tools = agg.tools.length;
  agg.counts.Messages = agg.messages.length;
  agg.counts.Usage = agg.usage.length;
  agg.counts.Subagents = agg.subagents.length;
  agg.counts.Tasks = agg.tasks.length;
  agg.counts.Raw = agg.events.length;

  if (agg.pendingQuestion) {
    agg.liveActivity = 'waiting_input';
    agg.currentTool = 'AskUserQuestion';
  } else if (agg.activeTools.size > 0) {
    agg.liveActivity = 'tool';
    let last = null;
    for (const v of agg.activeTools.values()) last = v;
    agg.currentTool = last;
  } else if (agg.inTurn && (Date.now() - agg.lastActivityTs) < THINKING_STALE_MS) {
    agg.liveActivity = 'thinking';
    agg.currentTool = null;
  } else {
    agg.liveActivity = 'idle';
    agg.currentTool = null;
  }
}

// ── Store ──────────────────────────────────────────────────────────────

/** Agent filters shown in the sidebar. Errors are hidden by default. */
const FILTER_DEFAULTS = {
  hideErrors: true,
  online: true,
  waiting: false,
  errors: false,
  subagents: false,
  active: false,
};

function loadFilters() {
  const out = { ...FILTER_DEFAULTS };
  try {
    const saved = JSON.parse(localStorage.getItem('cm-filters') || 'null');
    if (saved && typeof saved === 'object') {
      for (const key of Object.keys(FILTER_DEFAULTS)) {
        if (typeof saved[key] === 'boolean') out[key] = saved[key];
      }
    }
  } catch {
    // Corrupt or unavailable storage: fall back to defaults.
  }
  return out;
}

class Store {
  constructor() {
    this.state = {
      token: sessionStorage.getItem('cm-token') || '',
      connected: true,
      sseState: 'idle', // idle | connecting | live | reconnecting
      agents: [],
      launches: [],
      proxies: [],
      totalEvents: 0,
      health: null,
      lastPollAt: 0,
      uptimeAtPoll: 0,
      refreshMs: (() => {
        const raw = localStorage.getItem('cm-refresh-ms');
        if (raw === null) return 3000;
        const n = Number(raw);
        return Number.isFinite(n) && n >= 0 ? n : 3000;
      })(),
      selectedAgentId: null,
      selectedLaunchId: null,
      activeTab: 'Timeline',
      search: '',
      filters: loadFilters(),
      collapsedGroups: new Set(),
      aggregator: createAggregator(),
    };
    this._subs = new Map(); // slice -> Set<fn>
    this._agentSig = '';
    this._launchSig = '';
  }

  subscribe(slice, fn) {
    if (!this._subs.has(slice)) this._subs.set(slice, new Set());
    this._subs.get(slice).add(fn);
    return () => this._subs.get(slice)?.delete(fn);
  }

  emit(slice, payload) {
    const set = this._subs.get(slice);
    if (!set) return;
    for (const fn of set) fn(payload, this.state);
  }

  setToken(token) {
    this.state.token = token || '';
    if (this.state.token) sessionStorage.setItem('cm-token', this.state.token);
    else sessionStorage.removeItem('cm-token');
    this.emit('auth', this.state.token);
  }

  setConnected(ok) {
    if (this.state.connected === ok) return;
    this.state.connected = ok;
    this.emit('connection', ok);
  }

  setRefreshMs(ms) {
    const val = Number.isFinite(Number(ms)) && Number(ms) >= 0 ? Number(ms) : 3000;
    if (this.state.refreshMs === val) return;
    this.state.refreshMs = val;
    localStorage.setItem('cm-refresh-ms', String(val));
    this.emit('refresh', val);
  }

  setSseState(s) {
    if (this.state.sseState === s) return;
    this.state.sseState = s;
    this.emit('sse', s);
  }

  applySnapshot(snap, health) {
    const now = Date.now();
    this.state.lastPollAt = now;
    if (health) {
      this.state.health = health;
      if (health.uptime_ms != null) this.state.uptimeAtPoll = health.uptime_ms;
    }
    this.state.totalEvents = snap.total_events ?? 0;
    this.state.proxies = snap.proxies || [];

    const agents = snap.agents || [];
    const launches = snap.launches || [];
    const aSig = JSON.stringify(agents);
    const lSig = JSON.stringify(launches);
    const changed = aSig !== this._agentSig || lSig !== this._launchSig;
    if (changed) {
      this._agentSig = aSig;
      this._launchSig = lSig;
      this.state.agents = agents;
      this.state.launches = launches;
      // Refresh selected launch pointer if bound
      if (this.state.selectedAgentId) {
        const l = launches.find(x => x.agent_id === this.state.selectedAgentId);
        this.state.selectedLaunchId = l ? l.launch_id : null;
      }
      this.emit('snapshot', { agents, launches });
    }
    this.emit('poll', { now, health: this.state.health });
  }

  selectAgent(agentId, launchId = null) {
    if (this.state.selectedAgentId === agentId && (!launchId || this.state.selectedLaunchId === launchId)) {
      return false;
    }
    this.state.selectedAgentId = agentId;
    const launch = launchId
      ? this.state.launches.find(l => l.launch_id === launchId)
      : this.state.launches.find(l => l.agent_id === agentId);
    this.state.selectedLaunchId = launch ? launch.launch_id : null;
    this.state.aggregator = createAggregator();
    this.emit('selection', { agentId, launchId: this.state.selectedLaunchId });
    this.emit('events', { reset: true, batch: [], agg: this.state.aggregator });
    return true;
  }

  setActiveTab(tabId) {
    if (this.state.activeTab === tabId) return;
    this.state.activeTab = tabId;
    this.emit('tab', tabId);
  }

  setSearch(q) {
    this.state.search = q;
    this.emit('filter', null);
  }

  toggleFilter(key) {
    this.state.filters[key] = !this.state.filters[key];
    this._saveFilters();
    this.emit('filter', key);
  }

  _saveFilters() {
    try {
      localStorage.setItem('cm-filters', JSON.stringify(this.state.filters));
    } catch {
      // Persistence is best-effort; the in-memory value still applies.
    }
  }

  toggleGroup(groupKey) {
    if (this.state.collapsedGroups.has(groupKey)) this.state.collapsedGroups.delete(groupKey);
    else this.state.collapsedGroups.add(groupKey);
    this.emit('filter', groupKey);
  }

  pushEventBatch(batch) {
    const agg = this.state.aggregator;
    const accepted = [];
    for (const ev of batch) {
      if (ingestOne(agg, ev)) accepted.push(ev);
    }
    if (!accepted.length) return;
    refreshCounts(agg);
    this.emit('events', { reset: false, batch: accepted, agg });
  }

  clearEvents() {
    this.state.aggregator = createAggregator();
    this.emit('events', { reset: true, batch: [], agg: this.state.aggregator });
  }

  getSelectedAgent() {
    if (!this.state.selectedAgentId) return null;
    return this.state.agents.find(a => a.id === this.state.selectedAgentId) || null;
  }

  getSelectedLaunch() {
    const agent = this.getSelectedAgent();
    if (this.state.selectedLaunchId) {
      const hit = this.state.launches.find(l => l.launch_id === this.state.selectedLaunchId);
      if (hit) return hit;
    }
    return agent ? this.state.launches.find(l => l.agent_id === agent.id) || null : null;
  }
}

export const store = new Store();
