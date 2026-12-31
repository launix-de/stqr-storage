// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { createHash } from "node:crypto";
const require = createRequire(import.meta.url),
  { chromium } = require(process.env.STQR_TEST_BROWSER_MODULE);
let input = "";
for await (const chunk of process.stdin) input += chunk;
const cfg = JSON.parse(input);
const browser = await chromium.launch({
  executablePath:
    process.env.STQR_TEST_BROWSER_EXECUTABLE ?? "/usr/bin/google-chrome",
  headless: true,
  args: ["--no-sandbox"],
});
try {
  const page = await browser.newPage({locale:'de-DE'}),
    errors = [],
    violations = [];
  const waitUntil = async (predicate) => {
    for (let i = 0; i < 300; i++) {
      if (await predicate()) return;
      await page.waitForTimeout(50);
    }
    throw Error("Plugin state did not settle");
  };
  page.setDefaultTimeout(15000);
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("console", (m) => {
    if (m.type() === "error") console.log("Browser console:", m.text());
  });
  await page.addInitScript(() =>
    document.addEventListener("securitypolicyviolation", (e) => {
      (window.cspViolations ??= []).push(e.violatedDirective);
    }),
  );
  await page.goto(cfg.url);
  await page.locator("#username").fill(cfg.username);
  await page.locator("#password").fill(cfg.password);
  await page.locator("#login-form button[type=submit]").click();
  await page.locator('[data-view="buckets"]').click();
  const row = (format) => page.locator(`[data-bucket="${cfg.ids[format]}"]`),
    open = async (format) => {
      await row(format).locator("[data-format-bucket]").click();
      await page.locator("dialog.plugin-window").last().waitFor();
    },
    current = () => page.locator("dialog.plugin-window").last(),
    close = async () => {
      await current().locator(":scope > .dialog-heading button").click();
    };
  const saveForm = async (label = "Speichern") => {
    const dialog = await current().elementHandle();
    await current().getByRole("button", { name: label, exact: true }).click();
    await waitUntil(() => dialog.evaluate((el) => !el.isConnected || !!el.querySelector(".error")?.textContent));
    const failure = await dialog.evaluate((el) =>
      el.isConnected ? el.querySelector(".error")?.textContent : "",
    );
    assert.equal(failure, "");
  };
  for (const format of ["admin", "unknown"]) {
    await row(format).waitFor();
    assert.equal(await row(format).locator("[data-format-bucket]").count(), 0);
  }
  await row("badcss").locator("[data-format-bucket]").click();
  await page
    .locator(".toast")
    .filter({ hasText: "Plugin-CSS benötigt den Prefix" })
    .waitFor();
  assert.equal(await page.locator("dialog.plugin-window").count(), 0);
  await open("custom");
  await current().locator("input[type=search]").fill("latest");
  await current().getByText("latest", { exact: true }).waitFor();
  assert.equal(
    await current()
      .locator(".custom-output")
      .evaluate((e) => getComputedStyle(e).color),
    "rgb(12, 34, 56)",
  );
  await page.waitForTimeout(1300);
  assert.equal(await current().locator("tbody").textContent(), "latest");
  await close();
  await open("fs");
  await current().locator("summary").filter({ hasText: "docs" }).click();
  await current()
    .getByRole("button", { name: "hello.txt", exact: true })
    .waitFor();
  const download = page.waitForEvent("download");
  await current()
    .getByRole("button", { name: "hello.txt", exact: true })
    .click();
  const file = await download;
  const stream = await file.createReadStream();
  let downloaded = "";
  for await (const part of stream) downloaded += part;
  assert.equal(downloaded, "plugin filesystem download\n");
  const largeDownload = page.waitForEvent("download");
  await current()
    .getByRole("button", { name: "segmented.bin", exact: true })
    .click();
  const large = await largeDownload,
    largeStream = await large.createReadStream(),
    hash = createHash("sha256");
  for await (const part of largeStream) hash.update(part);
  assert.equal(hash.digest("hex"), cfg.largeSHA256);
  await close();
  console.log("FS tree and downloads passed");
  await open("s3");
  const s3Window = current();
  await s3Window.locator("tbody tr").first().waitFor();
  assert.ok((await s3Window.locator("tbody tr").count()) <= 50);
  await s3Window.locator("input[type=search]").fill("object-064");
  const target = s3Window
    .locator("tbody tr")
    .filter({ hasText: "folder/object-064.txt" });
  await waitUntil(async () =>
    (await s3Window.locator("tbody tr").count()) === 1 &&
    (await s3Window.locator("tbody").textContent()).includes("folder/object-064.txt"));
  await target.waitFor();
  assert.equal(await s3Window.locator("tbody tr").count(), 1);
  await target.getByRole("button", { name: "Details", exact: true }).click();
  await current().locator("pre").waitFor();
  assert.ok(
    (await current().locator("pre").textContent()).includes("<script>"),
  );
  assert.equal(await page.evaluate(() => !!window.pluginInjected), false);
  assert.ok((await current().textContent()).includes("plugin-test"));
  const s3Download = page.waitForEvent("download");
  await current()
    .getByRole("button", { name: "Payload herunterladen", exact: true })
    .click();
  const s3File = await s3Download,
    s3Stream = await s3File.createReadStream();
  let s3Text = "";
  for await (const part of s3Stream) s3Text += part;
  assert.equal(
    s3Text,
    "object 064 <script>window.pluginInjected=true</script>",
  );
  await current().getByLabel("Objekt-ACL").selectOption("public");
  await current()
    .getByRole("button", { name: "ACL speichern", exact: true })
    .click();
  await target.filter({ hasText: "Öffentlich lesbar" }).waitFor();
  await s3Window.locator("input[type=search]").fill("pixel");
  const pixel = s3Window.locator("tbody tr").filter({ hasText: "pixel.png" });
  await pixel.waitFor();
  await pixel.getByRole("button", { name: "Details", exact: true }).click();
  await current().locator("img").waitFor();
  await waitUntil(() => current().locator("img").evaluate((img) => img.complete && img.naturalWidth > 0));
  assert.ok(
    await current()
      .locator("img")
      .evaluate((img) => img.src.startsWith("blob:")),
  );
  await close();
  await close();
  console.log("S3 search, ACL, previews and download passed");
  await open("bd");
  const bdWindow = current(),
    original = bdWindow.locator("tbody tr").filter({ hasText: "original" });
  await original.waitFor();
  await original
    .getByRole("button", { name: "Größe ändern", exact: true })
    .click();
  await current().locator("input[name=size]").fill("4M");
  await saveForm();
  await original.filter({ hasText: "4194304 Bytes" }).waitFor();
  await original
    .getByRole("button", { name: "Umbenennen", exact: true })
    .click();
  await current().locator("input[name=name]").fill("renamed");
  await saveForm();
  await bdWindow.locator("tbody tr").filter({ hasText: "renamed" }).waitFor();
  await bdWindow
    .getByRole("button", { name: "Volume erstellen", exact: true })
    .click();
  await current().locator("input[name=name]").fill("temporary");
  await current().locator("input[name=size]").fill("1M");
  await saveForm();
  const temporary = bdWindow
    .locator("tbody tr")
    .filter({ hasText: "temporary" });
  await temporary.waitFor();
  await temporary.getByRole("button", { name: "Löschen", exact: true }).click();
  await saveForm("Volume endgültig löschen");
  await temporary.waitFor({ state: "detached" });
  await close();
  // Lifecycle: all plugin windows close and loaded styles disappear on logout.
  await open("s3");
  await page.evaluate(() => document.getElementById("logout").click());
  await page.locator("#login").waitFor();
  assert.equal(await page.locator("dialog.plugin-window").count(), 0);
  assert.deepEqual(await page.evaluate(() => window.cspViolations ?? []), []);
  assert.deepEqual(errors, []);
  console.log(
    "Plugin browser interoperability passed: FS tree/download/indexes; S3 paging/search/metadata/ACL/text/image; BD create/resize/rename/delete; CSP and logout cleanup.",
  );
} finally {
  await browser.close();
}
