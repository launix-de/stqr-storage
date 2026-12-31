// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {fileURLToPath} from 'node:url';
import {gettext, parsePO, resolveLanguage} from './dashboard/i18n.js';

test('manual setting, preferred browser languages, regional variants and fallback', () => {
  assert.equal(resolveLanguage('de', ['en-US']), 'de');
  assert.equal(resolveLanguage('invalid', ['fr-CA','zh-Hans-CN','en']), 'zh-CN');
  assert.equal(resolveLanguage('', ['cmn-Hans']), 'zh-CN');
  assert.equal(resolveLanguage(null, ['en-GB','de-AT']), 'en');
  assert.equal(resolveLanguage(null, ['de-CH','en']), 'de');
  assert.equal(resolveLanguage(null, ['fr']), 'de');
  assert.equal(resolveLanguage(null, []), 'de');
});

test('gettext handles continuation lines and inserts untrusted values exactly once', () => {
  const po = parsePO('msgid "A"\n"B"\nmsgstr "X"\n"Y"\n');
  assert.equal(po.get('AB'), 'XY');
  assert.equal(gettext('{1} {0} {1}', 'x', '$&{0}'), '$&{0} x $&{0}');
});

test('each dashboard catalog covers the extracted template and preserves placeholders', () => {
  const script = fileURLToPath(new URL('../tools/dashboard-po.py', import.meta.url));
  const template = execFileSync('python3', [script], {encoding:'utf8'});
  const ids = new Set([...template.matchAll(/^msgid (".+")$/gm)].map(m => JSON.parse(m[1])));
  const slots = text => (text.match(/\{\d+\}/g) ?? []).sort();
  for (const locale of ['de','en','zh-CN']) {
    const source = readFileSync(new URL('./dashboard/po/'+locale+'.po', import.meta.url),'utf8');
    const messages = parsePO(source);
    assert.deepEqual(new Set(messages.keys()), ids, locale);
    assert.doesNotMatch(source, /^#,.*fuzzy/m);
    for (const [id, text] of messages) {
      assert.deepEqual(slots(text), slots(id), locale+' '+id);
      // Some labels also occur inside double-quoted attributes.
      assert.doesNotMatch(text, /[<>"]/, locale+' '+id);
    }
  }
});
