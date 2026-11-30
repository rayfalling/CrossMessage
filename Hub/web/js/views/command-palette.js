import { h, setText, setClass, reconcileKeyed } from '../dom.js';
import { t, setLang } from '../i18n.js';
import { store } from '../store.js';

export function createCommandPalette(modalRoot, { tabs }) {
  let open = false;
  let activeIdx = 0;
  let currentItems = [];

  const input = h('input', { type: 'text' });
  const listEl = h('div', { class: 'palette-list' });
  const emptyEl = h('div', { class: 'empty-state hidden', style: { padding: '12px' } });

  const backdrop = h(
    'div',
    {
      class: 'modal-backdrop hidden',
      onClick: (e) => { if (e.target === backdrop) close(); },
    },
    h('div', { class: 'palette' }, input, listEl, emptyEl),
  );

  modalRoot.appendChild(backdrop);

  function buildCommands(query) {
    const q = query.trim().toLowerCase();
    const items = [];
    for (const a of store.state.agents) {
      items.push({
        key: `agent:${a.id}`,
        title: a.name,
        tag: a.address,
        search: `${a.name} ${a.address} ${a.machine} ${a.harness}`.toLowerCase(),
        run: () => store.selectAgent(a.id),
      });
    }
    for (const tab of tabs) {
      const label = t(tab.labelKey);
      items.push({
        key: `tab:${tab.id}`,
        title: `Tab: ${label}`,
        tag: tab.id,
        search: `tab ${tab.id} ${label}`.toLowerCase(),
        run: () => store.setActiveTab(tab.id),
      });
    }
    for (const [id, name] of [
      ['gruvbox-dark', 'Theme: Gruvbox Dark'],
      ['gruvbox-light', 'Theme: Gruvbox Light'],
      ['solarized-dark', 'Theme: Solarized Dark'],
      ['dracula', 'Theme: Dracula'],
    ]) {
      items.push({
        key: `theme:${id}`,
        title: name,
        tag: 'theme',
        search: `${name} ${id}`.toLowerCase(),
        run: () => {
          document.documentElement.setAttribute('data-theme', id);
          localStorage.setItem('cm-theme', id);
        },
      });
    }
    items.push(
      { key: 'lang:zh', title: 'Language: 中文', tag: 'i18n', search: 'zh chinese 中文', run: () => setLang('zh') },
      { key: 'lang:en', title: 'Language: English', tag: 'i18n', search: 'en english', run: () => setLang('en') },
    );
    return q ? items.filter((it) => it.search.includes(q)) : items.slice(0, 30);
  }

  function renderList() {
    currentItems = buildCommands(input.value);
    if (activeIdx >= currentItems.length) activeIdx = 0;

    emptyEl.classList.toggle('hidden', currentItems.length > 0);
    setText(emptyEl, t('cmdNoResults'));

    reconcileKeyed(
      listEl,
      currentItems,
      (it) => it.key,
      () => {
        const title = h('span');
        const tag = h('span', { class: 'tag' });
        const el = h('div', { class: 'palette-item' }, title, tag);
        el._refs = { title, tag };
        return el;
      },
      (el, it, idx) => {
        el.dataset.idx = String(idx);
        setClass(el, idx === activeIdx ? 'palette-item active' : 'palette-item');
        setText(el._refs.title, it.title);
        setText(el._refs.tag, it.tag);
      },
    );
  }

  listEl.addEventListener('click', (e) => {
    const row = e.target.closest('.palette-item');
    if (!row) return;
    const item = currentItems[Number(row.dataset.idx)];
    if (item) { close(); item.run(); }
  });

  input.addEventListener('input', () => { activeIdx = 0; renderList(); });
  input.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') { e.preventDefault(); close(); }
    else if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (currentItems.length) { activeIdx = (activeIdx + 1) % currentItems.length; renderList(); }
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      if (currentItems.length) { activeIdx = (activeIdx - 1 + currentItems.length) % currentItems.length; renderList(); }
    } else if (e.key === 'Enter') {
      e.preventDefault();
      const item = currentItems[activeIdx];
      if (item) { close(); item.run(); }
    }
  });

  function show() {
    open = true;
    backdrop.classList.remove('hidden');
    input.placeholder = t('cmdPlaceholder');
    input.value = '';
    activeIdx = 0;
    renderList();
    requestAnimationFrame(() => input.focus());
  }

  function close() {
    open = false;
    backdrop.classList.add('hidden');
  }

  function onGlobalKey(e) {
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
      e.preventDefault();
      if (open) close(); else show();
      return;
    }
    if (open) return;
    const tag = document.activeElement?.tagName;
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
    if (e.key === '/') {
      e.preventDefault();
      document.getElementById('search')?.focus();
    }
  }

  window.addEventListener('keydown', onGlobalKey);
  return {
    open: show,
    close,
    destroy: () => {
      window.removeEventListener('keydown', onGlobalKey);
      backdrop.remove();
    },
  };
}
