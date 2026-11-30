import { h, setText } from '../dom.js';
import { t, onLangChange } from '../i18n.js';
import { store } from '../store.js';
import { injectInput } from '../api.js';

export function mountInputPanel(root) {
  const textarea = h('textarea', {
    id: 'input-box',
    placeholder: t('inputPlaceholder'),
    disabled: true,
  });
  const sendBtn = h('button', {
    id: 'send-btn',
    text: t('sendBtn'),
    disabled: true,
  });
  const hint = h('div', { id: 'input-hint', text: t('inputHint') });

  async function doSend() {
    const launch = store.getSelectedLaunch();
    const text = textarea.value;
    if (!launch || launch.state !== 'running' || !text.trim()) return;
    textarea.value = '';
    sendBtn.disabled = true;
    try {
      await injectInput(launch.launch_id, text);
    } catch (e) {
      alert(t('injectFailed') + e.message);
    }
  }

  textarea.addEventListener('input', () => {
    const launch = store.getSelectedLaunch();
    const can = Boolean(launch && launch.state === 'running' && textarea.value.trim());
    sendBtn.disabled = !can;
  });
  textarea.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && !e.shiftKey && !sendBtn.disabled) {
      e.preventDefault();
      doSend();
    }
  });
  sendBtn.addEventListener('click', doSend);

  root.replaceChildren(
    h('div', { class: 'input-row' }, textarea, sendBtn),
    hint,
  );

  function sync() {
    const launch = store.getSelectedLaunch();
    const canInput = Boolean(launch && launch.state === 'running');
    textarea.disabled = !canInput;
    textarea.placeholder = t('inputPlaceholder');
    setText(sendBtn, t('sendBtn'));
    setText(hint, canInput ? t('inputHint') : t('inputDisabledHint'));
    sendBtn.title = canInput ? '' : t('inputDisabledHint');
    sendBtn.disabled = !canInput || !textarea.value.trim();
  }

  sync();
  const u1 = store.subscribe('selection', sync);
  const u2 = store.subscribe('snapshot', sync);
  const u3 = onLangChange(sync);

  return () => { u1(); u2(); u3(); };
}
