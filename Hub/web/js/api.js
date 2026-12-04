/**
 * Hub REST client & resilient SSE stream manager (batched via rAF, resumes from lastSeq).
 */

import { store } from './store.js';

function authHeaders(extra = {}) {
  const h = { ...extra };
  if (store.state.token) h.Authorization = 'Bearer ' + store.state.token;
  return h;
}

export class AuthError extends Error {
  constructor(status) {
    super(`auth ${status}`);
    this.status = status;
  }
}

async function requestJson(url, opts = {}) {
  const res = await fetch(url, {
    ...opts,
    headers: authHeaders(opts.headers || {}),
  });
  if (res.status === 401 || res.status === 403) {
    throw new AuthError(res.status);
  }
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new Error(body?.error?.message || `HTTP ${res.status}`);
  }
  return res.json();
}

export function verifyToken(token) {
  return fetch('/api/ui/snapshot', {
    headers: { Authorization: 'Bearer ' + token },
  });
}

export function fetchSnapshot() {
  return requestJson('/api/ui/snapshot');
}

export async function fetchHealth() {
  const res = await fetch('/health');
  if (!res.ok) return null;
  return res.json();
}

export function stopLaunch(launchId) {
  return requestJson(`/api/launches/${launchId}/stop`, { method: 'POST' });
}

export function wakeAgent(agentId) {
  return requestJson(`/api/agents/${agentId}/wake`, { method: 'POST' });
}

export function injectInput(launchId, text) {
  return requestJson(`/api/launches/${launchId}/input`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ text }),
  });
}

export function clearAgentEvents(agentId) {
  return requestJson(`/api/agents/${agentId}/events`, { method: 'DELETE' });
}

export function deleteAgent(agentId) {
  return requestJson(`/api/agents/${agentId}`, { method: 'DELETE' });
}

export function deleteLaunch(launchId) {
  return requestJson(`/api/launches/${launchId}`, { method: 'DELETE' });
}

export function triggerAuditDownload() {
  const today = new Date();
  const date =
    String(today.getFullYear()) +
    String(today.getMonth() + 1).padStart(2, '0') +
    String(today.getDate()).padStart(2, '0');
  const url = `/api/ui/audit?date=${date}&token=${encodeURIComponent(store.state.token)}`;
  const a = document.createElement('a');
  a.href = url;
  a.download = `audit-${date}.jsonl`;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
}

// ── SSE Stream Controller ──────────────────────────────────────────────

class AgentEventStream {
  constructor() {
    this._agentId = null;
    this._source = null;
    this._pending = [];
    this._raf = 0;
    this._retryTimer = 0;
  }

  connect(agentId) {
    if (this._agentId === agentId && this._source && this._source.readyState !== EventSource.CLOSED) {
      return;
    }
    this.disconnect();
    if (!agentId || !store.state.token) return;
    this._agentId = agentId;
    this._open(0);
  }

  disconnect() {
    this._agentId = null;
    if (this._retryTimer) { clearTimeout(this._retryTimer); this._retryTimer = 0; }
    if (this._raf) { cancelAnimationFrame(this._raf); this._raf = 0; }
    this._pending = [];
    if (this._source) {
      this._source.close();
      this._source = null;
    }
    store.setSseState('idle');
  }

  /** Drop buffered events and re-read the Hub ring after it was cleared. */
  restart(agentId) {
    this.disconnect();
    this.connect(agentId);
  }

  _open(afterSeq) {
    const agentId = this._agentId;
    if (!agentId || !store.state.token) return;
    if (this._source) { this._source.close(); this._source = null; }

    store.setSseState(afterSeq > 0 ? 'reconnecting' : 'connecting');
    const url = `/api/agents/${agentId}/events?after=${afterSeq}&token=${encodeURIComponent(store.state.token)}`;
    const src = new EventSource(url);
    this._source = src;

    src.onopen = () => {
      if (this._source !== src) return;
      store.setSseState('live');
    };

    src.onmessage = (e) => {
      if (this._source !== src || this._agentId !== agentId) return;
      try {
        const ev = JSON.parse(e.data);
        this._pending.push(ev);
        if (!this._raf) {
          this._raf = requestAnimationFrame(() => {
            this._raf = 0;
            if (!this._pending.length) return;
            const batch = this._pending;
            this._pending = [];
            store.pushEventBatch(batch);
          });
        }
      } catch {
        // ignore malformed frames
      }
    };

    src.onerror = () => {
      if (this._source !== src) return;
      src.close();
      this._source = null;
      store.setSseState('reconnecting');
      if (this._retryTimer) clearTimeout(this._retryTimer);
      this._retryTimer = setTimeout(() => {
        this._retryTimer = 0;
        if (this._agentId === agentId) {
          this._open(store.state.aggregator.lastSeq || 0);
        }
      }, 2000);
    };
  }
}

export const eventStream = new AgentEventStream();
