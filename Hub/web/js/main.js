import { h, setText } from './dom.js';
import { t, getLang } from './i18n.js';
import { store } from './store.js';
import { verifyToken, fetchSnapshot, fetchHealth, eventStream, AuthError } from './api.js';
import { mountTopbar } from './views/topbar.js';
import { mountSidebar } from './views/sidebar.js';
import { mountAgentHead } from './views/agent-head.js';
import { mountQuestionBanner } from './views/question-banner.js';
import { mountInspector } from './views/inspector.js';
import { mountInputPanel } from './views/input-panel.js';
import { mountStatusBar } from './views/statusbar.js';
import { mountTabSystem, TABS } from './views/tabs/registry.js';
import { createCommandPalette } from './views/command-palette.js';

document.documentElement.lang = getLang() === 'zh' ? 'zh-CN' : 'en';

const topbarRoot = document.getElementById('topbar');
const mainRoot = document.getElementById('main');
const statusbarRoot = document.getElementById('statusbar');
const modalRoot = document.getElementById('modal-root');

let pollTimer = 0;
let polling = false;
let pollAgain = false;
let unmountConsole = null;

const palette = createCommandPalette(modalRoot, { tabs: TABS });

mountTopbar(topbarRoot, {
  onRefresh: () => poll(),
  onOpenPalette: () => palette.open(),
  onLogout: () => logout(),
});

mountStatusBar(statusbarRoot);

function stopPolling() {
  if (pollTimer) { clearInterval(pollTimer); pollTimer = 0; }
}

function schedulePollTimer() {
  stopPolling();
  const ms = store.state.refreshMs;
  if (ms > 0 && store.state.token) {
    pollTimer = setInterval(poll, ms);
  }
}

function startPolling() {
  poll();
  schedulePollTimer();
}

store.subscribe('refresh', () => {
  schedulePollTimer();
});

async function poll(force = false) {
  // A snapshot already in flight may predate the action being refreshed.
  if (polling && force === true) pollAgain = true;
  if (polling || !store.state.token) return;
  polling = true;
  try {
    const [snap, health] = await Promise.all([fetchSnapshot(), fetchHealth()]);
    store.setConnected(true);
    store.applySnapshot(snap, health);
    // Auto-select first online agent if nothing is selected yet
    if (!store.state.selectedAgentId && snap.agents?.length) {
      const first = snap.agents.find((a) => a.online) || snap.agents[0];
      if (first) store.selectAgent(first.id);
    }
  } catch (err) {
    if (err instanceof AuthError) {
      logout();
    } else {
      store.setConnected(false);
    }
  } finally {
    polling = false;
    if (pollAgain) { pollAgain = false; poll(); }
  }
}

function logout() {
  stopPolling();
  eventStream.disconnect();
  store.setToken('');
  store.selectAgent(null);
  mountLoginView();
}

function mountLoginView() {
  if (unmountConsole) { unmountConsole(); unmountConsole = null; }

  const inp = h('input', { type: 'password', placeholder: 'Bearer token...' });
  const errEl = h('div', { class: 'login-err' });
  const btn = h('button', { class: 'btn accent', style: { padding: '8px 16px' }, text: t('loginBtn') });

  async function tryLogin() {
    const raw = inp.value.trim();
    if (!raw) return;
    btn.disabled = true;
    setText(errEl, '');
    try {
      const res = await verifyToken(raw);
      if (res.ok) {
        store.setToken(raw);
        mountConsoleView();
        startPolling();
      } else {
        setText(errEl, res.status === 401 || res.status === 403 ? t('loginInvalid') : `HTTP ${res.status}`);
      }
    } catch (e) {
      setText(errEl, e.message);
    } finally {
      btn.disabled = false;
    }
  }

  btn.addEventListener('click', tryLogin);
  inp.addEventListener('keydown', (e) => { if (e.key === 'Enter') tryLogin(); });

  mainRoot.replaceChildren(
    h(
      'div',
      { class: 'login-box' },
      h('div', { class: 'title', text: '▚ CrossMessage Hub' }),
      h('div', { class: 'sub', text: t('loginPrompt') }),
      h('div', { class: 'login-row' }, inp, btn),
      errEl,
    ),
  );
  requestAnimationFrame(() => inp.focus());
}

function mountConsoleView() {
  if (unmountConsole) return;

  const sidebarEl = h('aside', { id: 'sidebar' });
  const agentHeadEl = h('div', { id: 'agent-head' });
  const questionBannerEl = h('div', { id: 'question-banner' });
  const tabsEl = h('nav', { id: 'tabs' });
  const viewEl = h('section', { id: 'view' });
  const inputPanelEl = h('div', { id: 'input-panel' });
  const contentEl = h('div', { id: 'content' }, agentHeadEl, questionBannerEl, tabsEl, viewEl, inputPanelEl);
  const inspectorEl = h('aside', { id: 'inspector' });

  mainRoot.replaceChildren(sidebarEl, contentEl, inspectorEl);

  const cleanups = [
    mountSidebar(sidebarEl, { onRefresh: () => poll() }),
    mountAgentHead(agentHeadEl, { onRefresh: () => poll(true) }),
    mountQuestionBanner(questionBannerEl),
    mountTabSystem(tabsEl, viewEl),
    mountInputPanel(inputPanelEl),
    mountInspector(inspectorEl),
    // SSE lifecycle bound strictly to agent selection — never reset by 3s snapshot poll
    store.subscribe('selection', ({ agentId }) => {
      if (agentId) eventStream.connect(agentId);
      else eventStream.disconnect();
    }),
  ];

  unmountConsole = () => {
    for (const fn of cleanups) fn?.();
  };
}

// ── Boot ───────────────────────────────────────────────────────────────
if (store.state.token) {
  mountConsoleView();
  startPolling();
} else {
  mountLoginView();
}
