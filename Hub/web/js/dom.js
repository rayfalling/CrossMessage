/**
 * Safe DOM builders (textContent-only, zero innerHTML) & Keyed List Reconciler.
 */

export function h(tag, props = null, ...children) {
  const el = document.createElement(tag);
  if (props) {
    for (const [k, v] of Object.entries(props)) {
      if (v == null || v === false) continue;
      if (k === 'class' || k === 'className') el.className = v;
      else if (k === 'text') el.textContent = String(v);
      else if (k === 'style' && typeof v === 'object') Object.assign(el.style, v);
      else if (k === 'dataset' && typeof v === 'object') {
        for (const [dk, dv] of Object.entries(v)) {
          if (dv != null) el.dataset[dk] = String(dv);
        }
      } else if (k.startsWith('on') && typeof v === 'function') {
        el.addEventListener(k.slice(2).toLowerCase(), v);
      } else if (v === true) {
        el.setAttribute(k, '');
      } else if (k in el && k !== 'list' && k !== 'type') {
        try { el[k] = v; } catch { el.setAttribute(k, String(v)); }
      } else {
        el.setAttribute(k, String(v));
      }
    }
  }
  appendChildren(el, children);
  return el;
}

function appendChildren(parent, children) {
  for (const child of children) {
    if (child == null || child === false) continue;
    if (Array.isArray(child)) appendChildren(parent, child);
    else if (child instanceof Node) parent.appendChild(child);
    else parent.appendChild(document.createTextNode(String(child)));
  }
}

export function setText(el, val) {
  const s = val == null ? '' : String(val);
  if (el && el.textContent !== s) el.textContent = s;
}

export function setClass(el, cls) {
  if (el && el.className !== cls) el.className = cls;
}

export function setAttr(el, name, val) {
  if (!el) return;
  if (val == null || val === false) {
    if (el.hasAttribute(name)) el.removeAttribute(name);
  } else {
    const s = val === true ? '' : String(val);
    if (el.getAttribute(name) !== s) el.setAttribute(name, s);
  }
}

export function clearEl(el) {
  while (el.firstChild) el.removeChild(el.firstChild);
}

/**
 * Reconciles keyed children in-place without recreating existing DOM nodes.
 * Preserves local DOM state (expanded drawers, hover, focus, scroll).
 */
export function reconcileKeyed(container, items, getKey, createNode, patchNode) {
  const existing = new Map();
  for (const node of Array.from(container.children)) {
    const k = node.__cmKey;
    if (k !== undefined) existing.set(k, node);
    else node.remove();
  }

  const nextKeys = new Set();
  const ordered = [];
  for (let i = 0; i < items.length; i++) {
    const item = items[i];
    const key = String(getKey(item, i));
    nextKeys.add(key);
    let node = existing.get(key);
    if (!node) {
      node = createNode(item, i);
      node.__cmKey = key;
    }
    if (patchNode) patchNode(node, item, i);
    ordered.push(node);
  }

  for (const [key, node] of existing) {
    if (!nextKeys.has(key)) node.remove();
  }

  let cursor = container.firstChild;
  for (const node of ordered) {
    if (node === cursor) {
      cursor = cursor.nextSibling;
    } else {
      container.insertBefore(node, cursor);
    }
  }
}

// ── Shared Formatters ──────────────────────────────────────────────────

export function fmtTs(ms) {
  if (!ms) return '—';
  const d = new Date(ms);
  return d.toTimeString().slice(0, 8) + '.' + String(d.getMilliseconds()).padStart(3, '0');
}

export function fmtUtc(ms) {
  if (!ms) return '';
  return new Date(ms).toISOString();
}

export function fmtNum(n) {
  return n != null && Number.isFinite(Number(n)) ? Number(n).toLocaleString() : '—';
}

export function fmtCompact(n) {
  if (n == null) return '0';
  if (n >= 1000) return (n / 1000).toFixed(1) + 'k';
  return String(n);
}

export function fmtDuration(ms) {
  if (ms == null || !Number.isFinite(Number(ms))) return '—';
  const v = Number(ms);
  if (v < 1000) return `${Math.round(v)}ms`;
  if (v < 60000) return `${(v / 1000).toFixed(1)}s`;
  const m = Math.floor(v / 60000);
  const s = Math.round((v % 60000) / 1000);
  return `${m}m ${s}s`;
}

export function fmtUptime(ms) {
  if (!ms) return '—';
  const s = Math.floor(ms / 1000);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  if (h > 0) return `${h}h ${m}m`;
  if (m > 0) return `${m}m ${sec}s`;
  return `${sec}s`;
}

export function shortId(id) {
  return id ? String(id).slice(0, 8) + '…' : '—';
}

export function kindClass(kind) {
  if (!kind) return '';
  if (kind === 'agent.question' || kind === 'agent.question_answered') return 'operator';
  if (kind.startsWith('agent.')) return 'conn';
  if (kind.startsWith('turn.')) return 'turn';
  if (kind.startsWith('tool.')) return 'tool';
  if (kind.startsWith('message.')) return 'msg';
  if (kind.startsWith('usage.') || kind === 'cache.hit') return 'usage';
  if (kind.startsWith('subagent.')) return 'subagent';
  if (kind.startsWith('task.')) return 'task';
  if (kind.startsWith('launch.')) return 'launch';
  if (kind === 'error') return 'error';
  if (kind.startsWith('operator.')) return 'operator';
  return '';
}

export function isNearBottom(el, threshold = 80) {
  return el.scrollHeight - el.scrollTop - el.clientHeight < threshold;
}
