import { h, setText, setClass, fmtUptime } from '../dom.js';
import { t, getLang, setLang, onLangChange } from '../i18n.js';
import { store } from '../store.js';
import { triggerAuditDownload } from '../api.js';

const THEMES = [
  ['gruvbox-dark', 'Gruvbox Dark'],
  ['gruvbox-light', 'Gruvbox Light'],
  ['solarized-dark', 'Solarized Dark'],
  ['dracula', 'Dracula'],
];

const REFRESH_OPTIONS = [
  [3000, '3s'],
  [5000, '5s'],
  [10000, '10s'],
  [30000, '30s'],
  [0, null], // manual
];

export function mountTopbar(root, { onRefresh, onOpenPalette, onLogout }) {
  const savedTheme = localStorage.getItem('cm-theme') || 'gruvbox-dark';
  document.documentElement.setAttribute('data-theme', savedTheme);

  const liveDot = h('span', { class: 'dot' });
  const liveAge = h('span', { text: '—' });
  const liveBox = h('div', { class: 'live' }, liveDot, h('span', { text: 'live · ' }), liveAge);

  const btnRefresh = h('button', { class: 'btn', text: t('refresh'), onClick: () => onRefresh() });
  const manualOpt = h('option', { value: '0', text: t('refreshManual') });
  const refreshSelect = h(
    'select',
    {
      class: 'btn',
      title: t('refreshTitle'),
      style: { padding: '4px 8px', cursor: 'pointer' },
      onChange: () => store.setRefreshMs(Number(refreshSelect.value)),
    },
    ...REFRESH_OPTIONS.map(([ms, label]) =>
      ms === 0 ? manualOpt : h('option', { value: String(ms), text: label }),
    ),
  );
  refreshSelect.value = String(store.state.refreshMs);
  const btnAudit = h('button', {
    class: 'btn',
    text: t('auditExport'),
    title: t('auditTitle'),
    onClick: () => triggerAuditDownload(),
  });

  const btnZh = h('button', {
    class: getLang() === 'zh' ? 'active' : '',
    text: '中',
    onClick: () => setLang('zh'),
  });
  const btnEn = h('button', {
    class: getLang() === 'en' ? 'active' : '',
    text: 'EN',
    onClick: () => setLang('en'),
  });
  const langToggle = h('div', { class: 'lang-toggle' }, btnZh, btnEn);

  const themeSelect = h(
    'select',
    {
      class: 'btn',
      style: { padding: '4px 8px', cursor: 'pointer' },
      onChange: () => {
        document.documentElement.setAttribute('data-theme', themeSelect.value);
        localStorage.setItem('cm-theme', themeSelect.value);
      },
    },
    ...THEMES.map(([val, label]) => h('option', { value: val, text: label, selected: val === savedTheme })),
  );

  const btnToken = h('button', {
    class: 'btn',
    title: t('tokenForget'),
    onClick: () => {
      if (!store.state.token) return;
      if (confirm(t('tokenForget') + '?')) onLogout();
    },
  });

  const kbd = h('span', { class: 'kbd', text: 'Ctrl K', onClick: () => onOpenPalette() });

  root.replaceChildren(
    h('div', { class: 'logo' }, '▚ CrossMessage ', h('span', { text: 'hub' })),
    liveBox,
    h('div', { class: 'spacer' }),
    btnRefresh,
    refreshSelect,
    btnAudit,
    langToggle,
    themeSelect,
    btnToken,
    kbd,
  );

  function updateTokenLabel() {
    const tok = store.state.token;
    if (!tok) {
      btnToken.classList.add('hidden');
      btnAudit.classList.add('hidden');
      btnRefresh.classList.add('hidden');
      refreshSelect.classList.add('hidden');
    } else {
      btnToken.classList.remove('hidden');
      btnAudit.classList.remove('hidden');
      btnRefresh.classList.remove('hidden');
      refreshSelect.classList.remove('hidden');
      const tail = tok.length >= 4 ? tok.slice(-4) : tok;
      setText(btnToken, `${t('tokenPrefix')}····${tail}`);
    }
  }

  function updateLive() {
    setClass(liveBox, store.state.connected ? 'live' : 'live stale');
    if (store.state.uptimeAtPoll > 0) {
      const live = store.state.uptimeAtPoll + (Date.now() - store.state.lastPollAt);
      setText(liveAge, fmtUptime(live));
    } else if (store.state.lastPollAt > 0) {
      setText(liveAge, Math.round((Date.now() - store.state.lastPollAt) / 1000) + 's');
    } else {
      setText(liveAge, '—');
    }
  }

  function updateLabels() {
    setText(btnRefresh, t('refresh'));
    setText(manualOpt, t('refreshManual'));
    refreshSelect.title = t('refreshTitle');
    setText(btnAudit, t('auditExport'));
    btnAudit.title = t('auditTitle');
    btnToken.title = t('tokenForget');
    setClass(btnZh, getLang() === 'zh' ? 'active' : '');
    setClass(btnEn, getLang() === 'en' ? 'active' : '');
    updateTokenLabel();
  }

  updateTokenLabel();
  updateLive();

  const timer = setInterval(updateLive, 1000);
  const u1 = store.subscribe('auth', updateTokenLabel);
  const u2 = store.subscribe('connection', updateLive);
  const u3 = store.subscribe('poll', updateLive);
  const u4 = store.subscribe('refresh', (ms) => { refreshSelect.value = String(ms); });
  const u5 = onLangChange(updateLabels);

  return () => {
    clearInterval(timer);
    u1(); u2(); u3(); u4(); u5();
  };
}
