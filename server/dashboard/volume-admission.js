// SPDX-License-Identifier: GPL-3.0-only
export async function admitVolume(connection, retry, newID, confirm) {
  try {
    return await connection.addVolume(retry.request, retry.id);
  } catch (error) {
    const token = error.status === 409 && /; format-if=([0-9a-f]{64})$/.exec(error.message);
    if (!token) throw error;
    if (!await confirm(retry.request)) return null;
    // Keep this exact request and ID if the confirmation response gets lost.
    retry.request = {...retry.request, formatIf: token[1]};
    retry.id = newID();
    return connection.addVolume(retry.request, retry.id);
  }
}
