// SPDX-License-Identifier: GPL-3.0-only
const {gettext} = await import(import.meta.url.startsWith('file:') ? '../dashboard/i18n.js' : '/assets/i18n.js');
// Flat log format: filename bytes are the object ID, payload has no header.
export const apiVersion = 1;
const utf8 = new TextEncoder(), text = new TextDecoder();
const hex = b => Array.from(b, v => v.toString(16).padStart(2, "0")).join("");
export function filenameID(name) {
  const b = utf8.encode(name);
  if (!b.length || b.length > 32 || name === "." || name === ".." || /[\0/]/.test(name))
    throw Error(gettext("Dateiname: 1–32 Bytes, ohne Schrägstrich oder Nullbyte."));
  const id = new Uint8Array(32); id.set(b); return hex(id);
}
export function filename(id) {
  if (!/^[0-9a-f]{64}$/.test(id)) throw Error(gettext("Ungültige Objekt-ID."));
  const b = Uint8Array.from(id.match(/../g), h => parseInt(h, 16));
  let end = b.indexOf(0); if (end < 0) end = 32;
  if (!end || b.subarray(end).some(v => v !== 0) || b.subarray(0, end).includes(47))
    throw Error(gettext("Ungültiger fs-log-Dateiname."));
  const name = text.decode(b.subarray(0, end));
  if (name === "." || name === "..") throw Error(gettext("Ungültiger fs-log-Dateiname."));
  return name;
}
export async function listPage(client, after, limit, query, options) {
  const page = await client.scanObjects(after, limit, options);
  return { items: page.objects.map(o => ({...o, name: filename(o.id)}))
    .filter(o => o.name.includes(query)), next: page.next };
}
export async function open({bucket, connect, windows, ui, signal}) {
  const view = windows.open({title: gettext("Logs · {0}", bucket.name), signal});
  const client = await connect();
  if (view.signal.aborted) return;
  const options = {signal: view.signal};
  const toolbar = document.createElement("div"); toolbar.className = "plugin-toolbar";
  const name = document.createElement("input"); name.placeholder = gettext("Dateiname");
  name.setAttribute("aria-label", gettext("Neue Logdatei"));
  toolbar.append(name, ui.button(gettext("Anlegen"), async () => {
    await client.append(filenameID(name.value), new Uint8Array(), {...options, absent: true});
    name.value = ""; await list.load();
  }, options), ui.button(gettext("Synchronisieren"), () => client.sync(options), options));
  view.root.append(toolbar);
  const details = object => {
    const detail = windows.open({title: object.name, signal: view.signal});
    const opts = {signal: detail.signal};
    const pre = document.createElement("pre");
    const input = document.createElement("textarea"); input.setAttribute("aria-label", gettext("Text anhängen"));
    const buttons = document.createElement("div"); buttons.className = "plugin-toolbar";
    buttons.append(ui.button(gettext("Letzte 64 KiB lesen"), async () => {
      const info = await client.stat(object.id, opts);
      const offset = info.length > 65536n ? info.length - 65536n : 0n;
      const {data} = await client.getRange(object.id, offset, 65536n, opts);
      pre.textContent = text.decode(data);
    }, opts), ui.button(gettext("Anhängen"), async () => {
      await client.append(object.id, utf8.encode(input.value), opts);
      input.value = ""; await list.load();
    }, opts));
    detail.root.append(buttons, pre, input);
  };
  const list = ui.createList({container: view.root, root: view.scrollRoot,
    columns: [gettext("Datei"), gettext("Größe"), gettext("Aktionen")], key: o => o.id, signal: view.signal,
    placeholder: gettext("Dateiname suchen …"),
    fetchPage: (a,n,q,o) => listPage(client,a,n,q,o),
    renderRow: object => {
      const row = document.createElement("tr");
      for (const value of [object.name, gettext("{0} Bytes", object.info.length)]) {
        const cell = document.createElement("td"); cell.textContent = value; row.append(cell);
      }
      const actions = document.createElement("td");
      actions.append(ui.button(gettext("Öffnen"), () => details(object), options), ui.button(gettext("Löschen"), async () => {
        if (!await ui.confirm({message: gettext("„{0}“ löschen?", object.name), signal: view.signal})) return;
        await client.delete(object.id, options); await list.load();
      }, options));
      row.append(actions); return row;
    }});
  await list.load();
}
