// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
const {chromium} = createRequire(import.meta.url)(process.env.STQR_TEST_BROWSER_MODULE);
let input = '';
for await (const chunk of process.stdin) input += chunk;
const cfg = JSON.parse(input);
const browser = await chromium.launch({executablePath:process.env.STQR_TEST_BROWSER_EXECUTABLE, args:['--no-sandbox']});
try {
  const page = await browser.newPage({locale:'en-GB'});
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on('pageerror', e => errors.push(e.message));
  const check = async (lang, text) => {
    await page.locator('html[lang="' + lang + '"] [data-language] option').first().waitFor({state:'attached'});
    assert.equal(await page.locator('#login-form h2').textContent(), text);
  };
  const change = async (where, value) => {
    await Promise.all([page.waitForNavigation(),page.locator(where+' [data-language]').selectOption(value)]);
  };
  await page.goto(cfg.url);
  await check('en','Welcome back.');
  await change('#login','zh-CN');
  await check('zh-CN','欢迎回来。');
  assert.equal(await page.locator('#volume-search').getAttribute('placeholder'),'搜索存储卷…');
  await page.locator('#username').fill(cfg.username);
  await page.locator('#password').fill(cfg.password);
  await page.locator('#login-form button[type=submit]').click();
  await page.locator('[data-view="groups"]').click();
  assert.equal(await page.locator('#breadcrumb-current').textContent(),'放置组');
  await change('.topbar','de');
  await check('de','Willkommen zurück.');
  await page.locator('#app').waitFor();
  await page.reload();
  await check('de','Willkommen zurück.');
  await change('.topbar','');
  await check('en','Welcome back.');
  assert.deepEqual(errors,[]);
  const chinese = await browser.newPage({locale:'zh-TW'});
  await chinese.goto(cfg.url);
  await chinese.getByRole('button',{name:'登录'}).waitFor();
  assert.equal(await chinese.locator('html').getAttribute('lang'),'zh-CN');
} finally {
  await browser.close();
}
