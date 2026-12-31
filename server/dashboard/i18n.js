// SPDX-License-Identifier: GPL-3.0-only
// German source strings double as the offline fallback.
const choices = {de: 'Deutsch', en: 'English', 'zh-CN': '简体中文'};
const preference = 'stqr.dashboard.language';

export function resolveLanguage(saved, languages) {
  if (Object.hasOwn(choices, saved)) return saved;
  for (const tag of languages) {
    const base = tag.toLowerCase().split(/[-_]/)[0];
    if (base === 'zh' || base === 'cmn') return 'zh-CN';
    if (base === 'de' || base === 'en') return base;
  }
  return 'de';
}

// Flat gettext catalogs with quoted continuation lines. Never evaluate PO text.
export function parsePO(source) {
  const messages = new Map();
  let id = '', value = '', field = '';
  function commit() {
    if (id && value) messages.set(id, value);
    id = value = field = '';
  }
  for (const line of source.split(/\r?\n/)) {
    if (!line.trim() || line.startsWith('#')) continue;
    if (line.startsWith('msgid ')) {
      commit();
      id = JSON.parse(line.slice(6));
      field = 'id';
    } else if (line.startsWith('msgstr ')) {
      value = JSON.parse(line.slice(7));
      field = 'value';
    } else if (line.startsWith('"') && field) {
      if (field === 'id') id += JSON.parse(line);
      else value += JSON.parse(line);
    } else throw Error('Invalid PO entry');
  }
  commit();
  return messages;
}

const browser = /^https?:/.test(import.meta.url);
let saved, messages = new Map();
if (browser) {
  try { saved = localStorage.getItem(preference); } catch { /* Storage disabled. */ }
}
const preferred = browser ? (navigator.languages?.length ? navigator.languages : [navigator.language]) : [];
export const locale = resolveLanguage(saved, preferred);
if (browser) {
  try {
    const response = await fetch(new URL('./po/' + locale + '.po', import.meta.url));
    if (!response.ok) throw Error(response.statusText);
    messages = parsePO(await response.text());
  } catch (error) {
    console.warn('STQR PO', locale, error);
  }
}

export function gettext(id, ...values) {
  const text = messages.get(id) ?? id;
  return values.length ? text.replace(/\{(\d+)\}/g, (_, i) => String(values[i])) : text;
}

// Only the bundled HTML is walked, before any server data or user content
// is rendered. Dynamically rendered UI uses explicit gettext calls.
export function setupLanguage() {
  document.documentElement.lang = locale;
  const walker = document.createTreeWalker(document, NodeFilter.SHOW_TEXT);
  while (walker.nextNode()) {
    const node = walker.currentNode;
    const id = node.data.trim();
    if (messages.has(id)) node.data = node.data.replace(id, () => gettext(id));
  }
  for (const attr of ['aria-label', 'title', 'placeholder', 'alt']) {
    for (const el of document.querySelectorAll('[' + attr + ']')) {
      el.setAttribute(attr, gettext(el.getAttribute(attr)));
    }
  }
  for (const select of document.querySelectorAll('[data-language]')) {
    select.add(new Option(gettext("Automatisch") + ' · ' + choices[resolveLanguage(null, preferred)], ''));
    for (const [id, label] of Object.entries(choices)) select.add(new Option(label, id));
    select.value = Object.hasOwn(choices, saved) ? saved : '';
    select.onchange = () => {
      try {
        if (select.value) localStorage.setItem(preference, select.value);
        else localStorage.removeItem(preference);
      } catch {
        select.value = saved || '';
        return;
      }
      location.reload();
    };
  }
}
