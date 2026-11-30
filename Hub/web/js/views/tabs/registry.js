import { h, setText, setClass, fmtCompact } from '../../dom.js';
import { t, onLangChange } from '../../i18n.js';
import { store } from '../../store.js';

import { timelineTab } from './timeline.js';
import { conversationTab } from './conversation.js';
import { toolsTab } from './tools.js';
import { messagesTab } from './messages.js';
import { usageTab } from './usage.js';
import { subagentsTab } from './subagents.js';
import { tasksTab } from './tasks.js';
import { rawTab } from './raw.js';

export const TABS = [
  timelineTab,
  conversationTab,
  toolsTab,
  messagesTab,
  usageTab,
  subagentsTab,
  tasksTab,
  rawTab,
];

const TAB_MAP = new Map(TABS.map((tab) => [tab.id, tab]));

export function mountTabSystem(tabsRoot, viewRoot) {
  const tabEls = new Map();

  const items = TABS.map((tab) => {
    const label = h('span', { text: t(tab.labelKey) });
    const count = h('span', { class: 'n hidden' });
    const el = h('div', { class: 'tab', dataset: { tab: tab.id } }, label, count);
    el._refs = { label, count };
    tabEls.set(tab.id, el);
    return el;
  });
  tabsRoot.replaceChildren(...items);

  tabsRoot.addEventListener('click', (e) => {
    const tabEl = e.target.closest('.tab[data-tab]');
    if (!tabEl) return;
    store.setActiveTab(tabEl.dataset.tab);
  });

  let activeInstance = null;
  let activeTabId = null;

  function syncTabBar() {
    const counts = store.state.aggregator.counts;
    for (const tab of TABS) {
      const el = tabEls.get(tab.id);
      setClass(el, store.state.activeTab === tab.id ? 'tab active' : 'tab');
      setText(el._refs.label, t(tab.labelKey));
      const n = counts[tab.id] || 0;
      if (n > 0) {
        el._refs.count.classList.remove('hidden');
        setText(el._refs.count, fmtCompact(n));
      } else {
        el._refs.count.classList.add('hidden');
      }
    }
  }

  function mountCurrentView() {
    if (activeInstance?.unmount) activeInstance.unmount();
    activeInstance = null;
    viewRoot.replaceChildren();

    if (!store.state.selectedAgentId) {
      activeTabId = null;
      viewRoot.appendChild(h('div', { class: 'empty-state', text: t('selectAgentHint') }));
      return;
    }

    const tab = TAB_MAP.get(store.state.activeTab) || TABS[0];
    activeTabId = tab.id;
    activeInstance = tab.mount(viewRoot, store);
    activeInstance?.render?.(store.state.aggregator, { reset: true, batch: [] });
  }

  syncTabBar();
  mountCurrentView();

  const u1 = store.subscribe('tab', () => {
    syncTabBar();
    mountCurrentView();
  });

  const u2 = store.subscribe('selection', () => {
    syncTabBar();
    mountCurrentView();
  });

  const u3 = store.subscribe('events', (payload) => {
    syncTabBar();
    if (!store.state.selectedAgentId) return;
    if (activeTabId !== store.state.activeTab || !activeInstance) {
      mountCurrentView();
      return;
    }
    activeInstance.render?.(payload.agg, payload);
  });

  const u4 = onLangChange(() => {
    syncTabBar();
    if (!store.state.selectedAgentId) {
      mountCurrentView();
    } else {
      activeInstance?.onLangChange?.(store.state.aggregator);
    }
  });

  return () => {
    activeInstance?.unmount?.();
    u1(); u2(); u3(); u4();
  };
}
