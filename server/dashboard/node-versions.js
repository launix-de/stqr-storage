// SPDX-License-Identifier: GPL-3.0-only
import {gettext} from './i18n.js';
export const versionWarning=v=>!!(v&&(v.outdated||v.incompatible||v.restricted));
export function versionLabel(v){
 if(v?.incompatible)return gettext("Version inkompatibel");
 if(v?.restricted)return gettext("Teilweise inkompatibel");
 if(v?.outdated)return gettext("Veraltetes Protokoll");
 return '';
}
export const protocolLabel=v=>gettext("Protokoll {0}", v?.profile?.protocol_version??gettext("unbekannt"));
