# STQR – Architektur- und Implementierungsspezifikation

**Status:** Architekturentwurf v0.9 · **Sprache der Implementierung:** Go · **Stand:** 20. November 2026

**Projektname:** **STQR** – Anspielung auf *store* und **SPQR**.

**Zweck:** Schlanker, hochskalierbarer, verteilbarer Object Store als universelle persistente Storage-Schicht für Datenbanken, Anwendungen, Dateisysteme und Virtualisierung.

**Normative Sprache:** **MUSS**, **SOLL**, **KANN** bezeichnen Verbindlichkeitsgrade. Mit **ENTSCHEIDUNG** markierte Punkte gelten für die Referenzarchitektur; **OFFEN** bezeichnet bewusst noch nicht abschließend entschiedene Details.

> **Entwurfsprinzip:** Ein einzelner STQR-Node ist ein vollständiger Object Store. Durch Hinzufügen von gleichberechtigten Nodes wächst er ohne Wechsel der Client-API zu einem verteilten Cluster. Clients berechnen Objekt-Hashes lokal, finden die zuständige Hash-Range in einer kleinen, versionierten Placement-Map und sprechen den Storage-Node direkt an. Die physische Datenplatzierung ist nicht durch den Hash festgeschrieben; Splits, Merges und Migrationen werden geplant und möglichst spät umgesetzt.

---

## 1. Ziele, Nichtziele und Randbedingungen

### 1.1 Produktziele

1. **Effiziente Speicherung unterschiedlicher Objektgrößen:** Beispiel-Workloads mit **2–250 KiB** großen Payloads (z. B. Spaltenwerte, Binärobjekte und Anwendungspayloads) begründen insbesondere das eigene Storage-Format statt einer OS-Datei je Objekt. Diese Größen sind **keine Objektgrößenbeschränkung**. STQR besitzt intern kein festes Objektgrößenlimit; große Objekte werden über Extents/Records und Streaming verarbeitet. CPU-, Speicher-, Index-, Netzwerk- und Write-Amplification sollen gering bleiben.
2. **Durability:** Für HDD-/SSD-Buckets ist eine erfolgreich bestätigte schreibende Operation nach dem definierten Durability-/Redundanzvertrag persistent; Verlust durch gewöhnlichen Prozessabsturz, OS-Neustart oder Stromausfall darf nicht durch fehlende Flushes entstehen. Geräte, die Flush-/FUA-Garantien verletzen, sind davon nicht abgedeckt. RAM-Buckets erhalten Daten solange mindestens eine gültige RAM-Replik lebt und stellen neu gestartete lokale Kopien aus diesen Replikaten wieder her; CACHE erlaubt später jederzeitigen Verlust (§8.1).
3. **Atomare Einzelobjektoperationen**, insbesondere vollständiges und ranged `PUT`, `DELETE`, `TRUNC` und ein **atomares `APPEND`**, für Transaktionslogs, Journale und andere append-lastige Anwendungen. STQR führt **keine Multi-Object-Datenbanktransaktionen** aus.
4. **Single-Node-first:** Betrieb auf einem Node und einer Volume-Datei ohne künstliche Mindestzahl an Nodes; später dynamisches Wachstum.
5. **Direktes Routing:** Client-SDKs können anhand lokal gespeicherter Placement-Maps direkt mit den zuständigen Nodes kommunizieren. Kein dauerhafter zentraler Datenproxy.
6. **Adaptive Hash-Ranges:** Binäres Splitten, Zusammenführen benachbarter Ranges, bytegenaue Kapazitäts- und lastbasierte Placement-Entscheidungen.
7. **Lazy Migration und Generationen:** Maximal `CURRENT` und `NEXT`; ohne Rebuild-Grund keine Migration. Rebalancing bezieht nur Online-Nodes ein; das Placement von Offline-Nodes bleibt unverändert. Während eines Rebuilds sammelt der Koordinator weitere Gründe in `needrebuild`. Ausführbare Folgegründe starten nach Abschluss den nächsten Lauf; von Offline-Nodes abhängige Gründe bleiben bis zu deren Wiederkehr vorgemerkt. Nur ein administrativer Forceful Disconnect darf die Mitgliedschaft unter Verlustannahme ändern.
8. **Gleichberechtigte Nodes:** Kein dauerhaft bevorzugter Master. Ein nur für die Generation gewählter Plan-Koordinator; der laufende Datenpfad ist unabhängig von ihm.
9. **Buckets und Multi-Tenancy:** Admin-gesteuerte zentrale PG-Storage-Policies, Bucket-bezogene User-Freigaben und Quotas, HDD-/SSD-/RAM-Basisspeicher, optionale RAM-Read-Caches und später Erasure Coding.
10. **HTTP-Daemon mit Basic Auth**, integriertem Dashboard, administrativer HTTP-API und WebSocket-Upgrade. Jede binäre WebSocket-Nachricht enthält genau eine STQR-Nachricht; ein gemeinsamer Codec dient Clients, Admin und Nodes.
11. **Go-Implementierung** mit C-, Rust- und Go-Clientbibliotheken, FUSE-Frontend, direkt integriertem S3-HTTP-Endpunkt, einer Blockdevice-Library zur späteren QEMU-Einbindung, optionalem NBD-Frontend sowie Admin-Dashboard.
12. **Umfassende automatisierte Verifikation:** Unit-, Property-, Recovery-, Fault-Injection-, Last- und Stresstests einschließlich sehr kleiner Test-Volumes im MiB-Bereich.

### 1.2 Nichtziele der ersten Iteration

- STQR ist **keine SQL-/KV-Datenbank** und bietet keine Abfrage- oder Multi-Object-Transaktionsengine.
- Keine verteilten Transaktionen über mehrere Objekte/Buckets.
- Eigene optimierte FUSE-/S3-/Blockdevice-Libs sind verbindlicher Umfang. Fremde Storage-ABI-/Wire-Drop-in-Kompatibilität ist kein Projektziel. Der integrierte S3-Endpunkt umfasst zunächst PUT/GET/HEAD/DELETE und LIST einschließlich Prefix/Pagination sowie Range-GET. Multipart mit Cleanup/Recovery, CopyObject/UploadPartCopy, Sammellöschen, Bucket-Abfragen sowie aktuelle Checksum-/Chunk-Signaturen gehören zum erweiterten S3-Umfang.
- Keine Garantie unbegrenzter Schreibverfügbarkeit bei Netzwerkpartitionen (Konsistenz und Durable Ownership haben Vorrang).
- Erasure Coding, komplexe Multi-Reader-Cache-Kohärenz und vollständige POSIX-Semantik sind zunächst **vorbereitet**, aber nicht Voraussetzung für ein erstes Release.
- „Zero Overhead“ ist ein **Optimierungsziel**, kein wörtlich erreichbarer Zustand: Authentifizierung, Framing, Checksummen, Index, Kopiergrenzen und Persistenz verursachen unvermeidliche Kosten.

### 1.3 Begriffe

| Begriff | Bedeutung |
|---|---|
| **Node** | Gleichberechtigter STQR-Serverprozess mit 128-Bit-Node-ID und optionalen Volumes. |
| **Volume** | Persistente Datei/Raw-Device mit STQR-Format oder als Volume gemessener flüchtiger RAM-Pool; RAMCACHE ist eine getrennte zusätzliche Read-Cache-Ressource. |
| **Bucket** | Isolierter Objektnamensraum samt Policy, Nutzungsstatistik und Zugriffsrechten. |
| **Object Key** | Innerhalb des Buckets eindeutiger, binärer Objektschlüssel. |
| **Object Hash** | Deterministisch aus Bucket-ID und Object Key berechnete 256-Bit-Adresse. |
| **Range** | Zusammenhängendes Hashintervall, beschrieben durch den **inklusiven Startwert**; das Ende ergibt sich aus dem nächsten Startwert. |
| **Range-Group** | Alle Locations/Replikate/Fragmente/Caches derselben Range. |
| **Placement-Map** | Versionierte, sortierte Zuordnung von (Bucket, Range) zu einer Storage-Policy und ihren Locations. |
| **Generation** | Geplanter, kontrollierter Wechsel von Placement und wirksamen PG-Storage-Policy-Versionen, einschließlich Migration. |
| **Placement Group (PG)** | Zentrale versionierte Storage-Policy mit Node-/Volume-Maske, gemeinsam von vielen Buckets referenziert. |
| **Ownership Epoch** | Monoton steigender Fencing-Stand für die Schreibautorität einer Range. |
| **CURRENT/NEXT** | Gegenwärtige autoritative Placement-Generation und vorbereitete Zielgeneration. |
| **Durable Replica** | Persistente Kopie, die zur zugesagten Redundanz zählt. |
| **Read Cache** | Entbehrliche, flüchtige oder sekundäre Kopie, die nicht zur Durability zählt. |

---

## 2. Architekturübersicht

```text
                       native apps / databases / VMs
                         |       |       |
                       Go SDK  C/Rust   S3 (Node-HTTP) / FUSE / NBD
                         \       |       /
                          STQR native client
                                 |
               HTTP Basic + bucket policy + adaptive Range-Map
                                 |
              H(bucket-id || key) -> Range -> Replica/Primary
                                 |
                     direkter WebSocket-Datenpfad
                 +---------------+---------------+
                 |               |               |
               Node A          Node B          Node C
              HDD/SSD         HDD/SSD       SSD/RAMCACHE
                 |               |               |
            Segment+Index  Segment+Index   Segment+Index
                 \               |               /
                  | verteilte Steuerungsmetadaten |
                  +---------------+---------------+
                                  |
                        temporärer Koordinator
                 (Planung nur bei Generationenwechsel)
```

### 2.1 Komponenten eines Nodes

- **Transport/Protocol Server:** Go-HTTP-Server, Intranet-Basic-Auth, Dashboard/API, WebSocket-Nachrichten, Requests, Pushes und Streaming.
- **Object Engine:** atomare `GET`/`PUT`/`DELETE`/`APPEND`, Hash-Index, Disksegmente/RAM-Extents, Checkpoints, Group Commit und CAS.
- **Volume Manager:** Online-/Offline-Lifecycle, Volume-Header, Klasse, freier Speicher, Gesundheit, Flush, lokale Verteilung.
- **Range Owner:** persistente Epochs, explizites Fencing bei Übergaben, ALL-Replikation und Read-Kohärenz; keine zeitbasierte automatische Ablösung.
- **Migration Worker:** Snapshot/Copy, Änderungsnachlauf, sichere Umschaltung, Cleanup.
- **Statistics Collector:** pro Range, pro Volume, pro Node und Bucket Nutzdaten- und I/O-Messwerte.
- **Control-Plane Participant:** Membership, konsistente Metadaten, Wahl des Plan-Koordinators, Map-Publikation.
- **Admin-/Metrics-Endpunkte:** HTTP-API und WebSocket direkt im Daemon; eingebettetes Dashboard, identische Handler und Statistikstrukturen.

### 2.2 Verteilung von Zuständigkeiten

- Alle Nodes sind gleichberechtigt. Ein temporärer Generationskoordinator plant außerhalb des normalen Objekt-I/O-Pfads.
- **ENTWURFSFESTLEGUNG: kooperatives ALL-Protokoll**, kein Raft mit zeitgetriebener Leader-Neuwahl. Für einen PG-Rebuild umfasst ALL die fest gebundene PG-Teilnehmermenge (§4.1/§4.3); globale Membership-/Admin-Entscheidungen benötigen weiterhin alle erforderlichen Mitglieder (§4.5). Es handelt sich nicht um eine wechselnde Mehrheit. Der konkrete Race-Algorithmus der Koordinatorwahl einschließlich sicherer Teilnehmerbindung ist ausdrücklich bis nach Stresstests zurückgestellt (§4.2, §20.5). Statistik-Snapshots, Plan-Freigaben und Ownership-Entscheidungen sind wiederaufnehmbar.
- Ein Node genügt. Fehlende Mitglieder anderer PGs blockieren das Rebalancing einer vollständig erreichbaren PG nicht; ihr Placement wird unverändert übernommen. Ein fehlender erforderlicher Teilnehmer einer bereits gebundenen Runde oder einer globalen Kontrollentscheidung blockiert dagegen deren Abschluss. Objekt-I/O kann auf unveränderten erreichbaren Replica-Sets weiterlaufen; abhängige Operationen warten.
- Nichterreichbarkeit entzieht niemals selbsttätig Mitgliedschaft, Ownership oder einen Koordinatorstatus. Es gibt keinen Failure-Timeout mit automatischem Ausschluss. Verbindungsfehler, Reconnect-Backoff und anwendungsseitige Cancellation sind zulässig und ändern diesen Vertrag nicht.
- Join, geplanter Leave und Forceful Disconnect wechseln die Membership-Epoch nach §4.5. Ein ausgeschlossener Node darf mit alter Epoch nicht wieder als gültiges Mitglied auftreten.

---

## 3. Node-Identität, Cluster-Join und Leave

### 3.1 Konfiguration und automatischer Start

```yaml
node:
  id: "92d6b5ef-c0ad-45ca-91f4-d731dc3e55ae"
  listen: ":7419"
  advertise: "http://192.0.2.10:7419"
  data_dir: "/var/lib/stqr"
auth:
  cluster_token: "<automatisch erzeugtes Cluster-Secret im Klartext>"
  bootstrap_admin:
    username: "admin"
    password: "<automatisch erzeugtes Passwort im Klartext>"
ram_bytes: 1073741824
peers:
  - node_id: "3ac67634-92fa-4338-a063-2beb89095e1b"
    url: "http://192.0.2.11:7419"
volumes:
  - path: "/srv/stqr/data.vol"
    class: ssd
    size_bytes: 1073741824
ramcache_bytes: 0
```

- Die lokale Einstellungsdatei beschreibt vor allem die eigene Node, ihre Volumes und einige bekannte Peers. Fehlt sie, legt der Daemon eine leere Datei an, ergänzt persistente Node-ID/Defaults und speichert nachfolgende lokale Änderungen atomar. Cluster-Token und initiales Admin-Passwort werden beim neuen Cluster automatisch erzeugt und **im Klartext in dieser lokalen Konfiguration** gespeichert; neue Accounts und weitere Admins werden als Passwortverifier im System-Bucket geführt (§5.7). Beim Join wird das vorhandene Cluster-Token in der Config verwendet; es wird kein abweichendes neues Cluster-Secret oder zweiter Bootstrap-Admin angelegt. Keine Credentials in veröffentlichten Maps.
- `stqr` startet den Daemon. Ohne bestehende Clusteridentität, bekannte Peers oder `--connect http://host:port` entsteht automatisch ein neuer Single-Node-Cluster; ein gesondertes `init` ist nicht nötig.
- Sind Peers konfiguriert, ist `--connect` gesetzt oder liegt bereits eine persistente Clusteridentität vor, verbindet sich die Node mit diesem Cluster bzw. wartet auf dessen Wiederkehr. Unerreichbare Peers dürfen **keinen versehentlichen neuen Cluster** auslösen. **`--connect` ist nur ein Helfer für die erste Kontaktaufnahme, kein Primary und keine dauerhaft bevorzugte Anlaufstelle.** Der entdeckte Peer-Stand liegt als normales Objekt im System-Bucket und ist beim Wiederanlauf maßgeblich; die lokale Config enthält höchstens einen abgeleiteten Cache bzw. anfängliche Kontaktinformationen. Nach Peer-Connect werden Identität/Adressen an die übrigen Nodes weiterverteilt. Nach komplettem Cluster-Stopp müssen beliebige verfügbare bekannte Nodes den Wiederverbund ermöglichen, auch wenn der ursprüngliche Initiator noch ausgeschaltet ist. Peer-Erkennung allein ändert keine committed Membership und reaktiviert insbesondere keine ausgeschlossene Node.
- Dashboard/API können Volumes direkt hinzufügen; validieren/formatieren/mounten und Speichern der Konfiguration geschehen im Daemon (§8.2). Ein separates Admin-CLI oder Map-Agent gehört nicht zu v1.

### 3.2 Bootstrap, Join und Wiederkehr

1. Ein neuer Single-Node-Cluster erhält Cluster-ID, Membership-Epoch 1 und eine persistente Metadatenbasis. Neue Buckets starten mit einer Range ab 0 auf der eigenen Node.
2. `--connect` bzw. konfigurierte Peers lösen einen authentifizierten `NODE_HELLO`/`JOIN` aus. Node-ID und Cluster-ID sind stabile Identitäten, URLs nur Kontaktadressen.
3. Der Seed pusht bekannte Membership/Generation/Policy-Stände. Der Join wird von allen bisherigen Mitgliedern bestätigt; der neue Node ist erst im committed Folgestand Mitglied und frühestens im nächsten Placement-Plan reguläres Storage-Ziel. System-/EVERYWHERE-Buckets werden gemäß §5.6/§5.7 vor ihrer Mitgliedsaktivierung vorab synchronisiert.
4. Nach Neustart wird der lokale Kontrollstand gelesen und mit `RESUME_STATE` der Peers abgeglichen. Diese teilen insbesondere mit, ob die Node Koordinator war und welche Fragmente/Plan-/Cutover-Entscheidungen vorliegen. Eine fehlende In-Memory-Erinnerung ist kein Grund zur Neuwahl.
5. Verlorener persistenter Kontrollzustand wird von übereinstimmenden Peer-Belegen wiederhergestellt, bevor die Node Autorität ausübt. Bei widersprüchlichen Belegen wird gewartet und ein administrativer Fehler gemeldet.

### 3.3 Geplanter Austritt und interner Draining-Zustand

- Ein **Graceful Leave** kann jederzeit angefordert werden, auch während einer laufenden Generation.
- Die Node setzt bei einem Abmeldewunsch ihren **internen Node-Zustand `DRAINING`**. Dies ist eine Planungsinformation; bestehendes Placement, Ownership und die Bedienung gültiger Requests bleiben zunächst wirksam. Der Zustand allein löst weder Redirects noch einen sofortigen Ownership-Wechsel aus.
- Der nächste **Generationen-Builder** erhält diesen Zustand gemeinsam mit den Load- und Storage-Statistiken bei deren Einsammlung (§7.1). Er plant die Entleerung der Node und weist ihr im Zielplan keine neuen Ranges, Cache-Kopien oder Primary-Rollen zu.
- Trifft der Abmeldewunsch während einer bereits geplanten oder laufenden Generation ein, wird er für den nächsten regulären Planungslauf vorgemerkt; der bestehende Plan wird dadurch nicht nachträglich geändert. Nichterreichbarkeit bedeutet Warten (§3.5); eine Membership-Änderung erfordert administrative Freigabe.
- Sobald der abmeldende Node den committed Übergangs-/Replikationsplan erhalten hat, arbeitet er bestehende Operationen kontrolliert ab. Für bereits abgegebene oder lokal nicht mehr gehaltene Ranges antwortet er mit 301/302 und einem gültigen Routing-Hinweis (§12.2). Noch vorhandene Daten darf er unter den dortigen Konsistenzregeln weiterhin ausliefern.
- Sobald alle benötigten Daten sicher abgegeben und alle laufenden Operationen beendet sind, sendet er auf allen Client-Verbindungen `GOAWAY` mit Grund `DRAINED`, aktueller Map-Version und Kontaktalternativen und schließt die Verbindungen kontrolliert.
- `LEAVE_COMPLETE` wird erst bestätigt, nachdem alle autoritativen und vertraglich erforderlichen Daten/Kopien sicher ersetzt beziehungsweise migriert wurden und die Membership konsistent angepasst ist.
- Ein **Forceful Disconnect** ist eine ausdrückliche administrative Verlustentscheidung nach §3.5; ein Ausfall allein löst ihn nicht aus.
- Ein Abmeldewunsch kann in jeder Generation erfasst werden; seine Umsetzung erfolgt anhand des nächsten darauf aufbauenden Generationsplans. Wenn kein sicherer Zielort verfügbar ist, bleibt der Austritt ausstehend oder erfordert ausdrücklich autorisierte Datenverlust-/Degradations-Policy.

### 3.4 Failure Domains

Node, Host, Rack und Zone sind optionale, administrativ gesetzte Failure-Domain-Tags. Repliken bzw. EC-Fragmente müssen entsprechend der wirksamen PG-Policy auf verschiedene Failure Domains verteilt werden. Ein Node mit mehreren HDDs liefert dadurch nicht automatisch Host-Redundanz.

---

### 3.5 Shutdown-Modi und Forceful Disconnect

**Standard bei Prozess-/Systemende ist immer `SHORT` („Warte auf mich“):**
`SIGTERM`, `SIGINT`, `pm2 restart`/`pm2 stop` und das reguläre Herunterfahren
des Node-Linux-Systems lösen niemals selbst einen Drain aus. Daten, Placement
und Membership bleiben erhalten; erforderliche Zugriffe warten auf die Rückkehr,
wobei Reads erreichbare gültige Replikate bevorzugen. Unabhängige Zugriffe auf
andere Nodes laufen weiter. `DRAIN` darf ausschließlich durch einen expliziten,
autorisierten Admin-Command bzw. das Dashboard angefordert werden. Ein bereits
administrativ angeforderter Drain bleibt über einen Prozessneustart vorgemerkt
und wird danach fortgesetzt; das Stoppsignal selbst fordert keinen neuen an.

| Modus | Ablauf und Wirkung |
|---|---|
| `DRAIN` | Intern `DRAINING` setzen, Rebuild-Grund melden; nächster Plan evakuiert die Node. Nach sicherer Übergabe inklusive späterer Subscriptions `GOAWAY`, Verbindungen schließen, Membership-Leave abschließen. |
| `SHORT` | Wartungszustand `PAUSED` persistent ankündigen, neue lokale Mutationen anhalten, laufende Commits abschließen/flushen und herunterfahren. Placement/Membership/Koordinator bleiben erhalten. Peers und Clients warten bzw. verbinden erneut; kein Rebalance. Nach Start `RESUME_STATE` abgleichen und weiterarbeiten. |
| `CLUSTER` | Alle Mitglieder bestätigen eine gemeinsame Shutdown-ID, stoppen neue Mutationen, schließen laufende Commits ab, flushen Kontroll-/Datenzustand und melden `READY`. Erst nach allen READYs wird `STOP` verteilt und alle fahren im selben Shutdown-Lauf herunter. Keine Evakuierung und keine Membership-Änderung; bei teilweise zugestelltem STOP bleibt der Rest angehalten und verteilt STOP nach Reconnect erneut. |
| `FORCE_DISCONNECT` | Admin bestimmt ausgeschlossene Node(s), akzeptiert den Verlust aller ausschließlich dort verfügbaren Daten und bestätigt die neue Membership. Kein automatischer Timeout. Verfügbare gültige Replikate werden nach dem neuen Plan ergänzt; nicht rekonstruierbare Ranges werden `LOST` und antworten 410 statt scheinbar leerem 404. |

Ein SHORT/CLUSTER-Shutdown kann bei ausstehenden Commits oder fehlenden Mitgliedern warten; bestehende Operationen werden nicht durch einen Timeout als sicher abgeschlossen behauptet. Netzwerk-/Hardwarefehler isolieren fehlerhafte lokale I/O, ersetzen aber keine Verlustentscheidung. Nach FORCE_DISCONNECT müssen ausgeschlossene Instanzen **extern gestoppt oder vom Client-/Peer-Netz gefenced** sein, bevor die Restseite schreibend weiterläuft: eine Nachricht an erreichbare Peers kann einen isolierten alten Primary nicht abschalten. Die Admin-Anfrage enthält die bestätigte Fencing-/Verlustfreigabe. In diesem Ausnahmeweg koordiniert die niedrigste verbleibende Node-ID die Kontrollentscheidung; eine ausgeschlossene bisherige Anlaufstelle wird dafür nicht benötigt. Wiederkehrer werden mit alter Membership-Epoch abgewiesen und dürfen nur kontrolliert neu beitreten.

---

## 4. Quorum, Koordinatorwahl und Generationenablauf

### 4.1 Persistenter Kontrollstand

**Scope-Regel:** Jeder Daten-Bucket gehört genau einem Rebuild-Zuständigkeitsbereich:
bei gesetzter PG ausschließlich dieser PG, andernfalls dem globalen `NULL`-Scope.
Der globale Rebuild plant und migriert keine PG-Buckets. Die reservierte System-PG
bleibt Teil der globalen Membership-/Metadatenverwaltung. Globale
Membership-/Admin-Entscheidungen besitzen weiterhin eine gemeinsame Sequenz-/Hashkette;
sie sind von den unabhängig fortschreitenden PG-Rebuilds getrennt.

Jede PG besitzt CURRENT/NEXT, eine eigene persistente Generationsfolge, Vorgänger-ID,
RoundID, feste Teilnehmermenge und einen eigenen Worker. Ein Generationszähler allein
identifiziert keine Runde: Belege binden zusätzlich PG-ID, Membership-Epoch,
Maskenversion, Plan-Digest sowie vollständige bisherige Range-Grenzen/Owner-Epochs.
Gleiche Zähler verschiedener PGs stehen in keiner Ordnung zueinander und werden nach
einem Netzwerksplit weder addiert noch durch ein globales Maximum ersetzt. Dies sind
Placement-Runden, keine Objekt-Inhaltsversionen. Ein Lauf kann begrenzte Teilpläne
umsetzen; die noch offenen Gründe bleiben persistent für Folgerunden erhalten.

ALL bedeutet im PG-Lauf die fest gebundenen zugelassenen Mitglieder dieser PG, nicht
alle Cluster-Mitglieder. Die Teilnehmer werden aus committed Membership und PG-Maske
bestimmt; während freigegebener Maskenwechsel müssen alte und neue Teilnehmer gemeinsam
gebunden bleiben. Nichterreichbarkeit verkleinert diese Menge nicht. Zwei vollständig
innerhalb ihrer jeweiligen Netzwerkfraktion liegende PGs dürfen daher unabhängig
Rebuilds ausführen, obwohl die andere Fraktion offline ist. Eine PG mit erforderlichen
Teilnehmern auf beiden Seiten wartet. `node_selection=all` umfasst sämtliche Mitglieder;
für unabhängige Teilcluster sind entsprechend beschränkte PG-Masken erforderlich.

Disjunkte PGs benötigen getrennte Koordinator-Slots, Peer-Verarbeitung und Worker,
auch wenn sie dieselbe Node nutzen. Reguläre globale Katalogänderungen sperren nur
ihre ausdrücklich betroffenen Buckets und den NULL-Scope. Die unveränderten
Quota-Basen und Journal-Watermarks anderer PGs bleiben erhalten, sodass deren Credits
und Range-Übergaben weiterlaufen können. Membership-Wechsel, Cluster-Shutdown und
autorisierte Ausschlüsse sind dagegen ausdrücklich globale Barrieren; ein Drain-Wunsch
allein verlangt keine globale Daten-I/O-Sperre.

Nach Reconnect werden persistierte PG-Runden und bestätigte Range-Übergaben automatisch
seitenweise abgeglichen. Jede PG übernimmt ausschließlich eine lückenlose Vorgängerkette.
Widersprüchliche Belege derselben PG werden abgewiesen. Die Vereinigung bestätigter
disjunkter Range-Patches ergibt die gemeinsame Placement-Map; verspätete Kind-/Eltern-
Belege müssen unabhängig von ihrer Ankunftsreihenfolge kausal angewendet werden.
Ein alter Gesamt-Snapshot darf eine neuere Übergabe nicht zurückrollen.

Die Implementierung verwendet derzeit die niedrigste zugelassene PG-Node-ID als
stabile Anlaufstelle für ihre Runde. Ein persistiertes Quellangebot geht dem ersten
entfernten Reservieren voraus; alle PG-Teilnehmer bestätigen Vorbereitung und Start.
Der Quellnode wird beim Abschluss zuletzt freigegeben. Verlorene Antworten werden
mit demselben Plan wiederholt, auch wenn der Koordinator bereits lokal abgeschlossen
hat. Es gibt keine zeitgetriebene Neuwahl. Das spätere allgemeinere Push-Wahlmodell in
§4.2 ersetzt diese Bindung erst nach eigener Verifikation.

```go
type RoundID struct { MembershipEpoch, Generation uint64; Initiator [16]byte; Attempt uint64 }
type ControlState struct {
    MembershipEpoch, CurrentGeneration uint64
    Round RoundID
    Coordinator [16]byte
    Phase uint8 // IDLE, ELECTING, COLLECTING, SEALED, PREPARED, MIGRATING, FINALIZING
    NeedRebuild bool
    SnapshotDigest, PlanDigest [32]byte
    DecisionSequence uint64
}
```

Der Zustand liegt in einem replaybaren Kontrolljournal im Node-Datenverzeichnis; kein flüchtiges Dashboard-Objekt. Jeder Snapshot-/Kontrollbeleg bindet Membership-Epoch, Ausgangsgeneration, RoundID und Hash der Daten. Zusätzliche Race-/Wahlzustände werden erst nach den Stresstests spezifiziert. Kontrollentscheidungen besitzen eine monotone Sequenz und den Hash ihres Vorgängers. Eine Node bestätigt nie widersprüchliche Entscheidungen derselben Sequenz.

Zum persistenten Rundenzustand gehören außerdem die gebundene Teilnehmermenge, eingefrorene Placement-Bereiche und die noch offenen Rebuild-Gründe samt Offline-Abhängigkeiten (§4.3). Das obige Strukturbeispiel und die vorläufigen Wire-Layouts sind dafür noch zu erweitern; `NeedRebuild` allein kann diese Informationen nicht ausdrücken.

Der eigene **Auftrag als Koordinator** wird getrennt vom eigenen Teilnehmer-Slot persistiert, und zwar vor der ersten entfernten Reservierung. Er bindet RoundID, Ausgangsstand, feste Teilnehmermenge und Änderungsart. Nach lokaler READY-Zusage werden der vorbereitete System-Manifest-Verweis und die öffentliche Ergebnisantwort gespeichert, niemals der rohe Passwort-Request. Ein Absturz vor diesem gespeicherten Vorbereitungsabschluss führt zur wiederholbaren Absage auf **allen** gebundenen Teilnehmern, auch solchen ohne bereits erteilte Reservierung; deren persistierte Absage verhindert das Wiederaufleben durch verspätete Nachrichten. Ein bereits committed Teilnehmer darf niemals abgesagt werden. Ab gespeicherter Vorbereitung wird derselbe Auftrag nach Wiederkehr zu Ende geführt. Nach ALL-APPLIED werden die entfernten Slots und zuletzt der eigene Slot freigegeben; der Koordinator vergisst den Auftrag erst nach allen dauerhaften Freigabebelegen. Abgeschlossene Teilnehmer behalten wiederholbar abrufbare Belege, auch wenn der Koordinator mit dieser Entscheidung aus der Membership ausscheidet. Eine spätere Journalbereinigung benötigt bestätigte Aufbewahrungs-Watermarks.

### 4.2 Auslöser und Push-Wahl: funktionaler Vertrag, Race-Algorithmus später

1. In IDLE passiert ohne Rebuild-Grund keine Migration. Hat ein Peer einen Grund und kennt keinen laufenden Rebuild, bietet er sich direkt per REBUILD_OFFER an und beginnt mit der Vorbereitung.
2. Peers senden ihre Statistik-/Zustandsfragmente selbständig an den bekannten Kandidaten. Bei konkurrierenden Kandidaten gilt die niedrigste Node-ID als gewünschte Präferenz; sobald ein Kandidat alle erforderlichen Fragmente besitzt und der Lauf als gebunden veröffentlicht ist, soll er nicht mehr abgewählt werden.
3. **Die konkrete Behandlung konkurrierender Angebote, überkreuzter Fragmente und der Bindungsgrenze wird noch nicht algorithmisch festgelegt.** Zuerst werden reproduzierbare Stresstests und Messungen durchgeführt, erst danach der Race-Algorithmus entworfen. Der zuvor vorgegebene exklusive Grant-/ABORT-Algorithmus ist gestrichen; dafür gibt es noch keinen bewiesenen Doppelkoordinator-Ausschluss.
4. Der Testaufbau variiert gleichzeitige Auslöser, Broadcast-/Statistikverzögerungen, Duplikate, unterbrochene und wiederkehrende Peers, Node-ID-Verteilungen und Clustergrößen. Gemessen werden Konfliktrate, Zeit bis eindeutiger Koordinatorbindung, Nachrichten-/Flushaufwand, Wiederholungen und konkurrierende Planversuche. Baseline-Abläufe/Instrumentierung dienen der Messung, sind kein vorweggenommenes finales Wahlprotokoll.
5. Unverändert gelten die Sicherheitsziele: kein widersprüchlicher aktivierter Plan, keine doppelte Schreibautorität, nach Bindung kein automatischer Koordinatorwechsel und bei Crash Warten/Wiederaufnahme. Die Implementierung darf diese Ziele erst nach Entwurf und Verifikation des gewählten Algorithmus als garantiert deklarieren.

**Erster Messbaustein:** `server/rebuild_race_test.go` simuliert Angebote, Präferenzwechsel, Statistikfragmente, Duplikate und Pause/Wiederkehr mit reproduzierbaren Seeds und den Codecs aus `client/rebuild.go`. Er zählt mögliche konkurrierende Bindungen, ohne einer Kandidatin tatsächlich Autorität zu geben. Die Scheduler-Ticks sind virtuelle Zeit; echte Peer-/Netzwerk-/Crash-Messungen stehen noch aus. Der Harness legt ausdrücklich noch keinen Bindungs-/Wahlalgorithmus fest. Messaufruf und Baseline-Befunde stehen in `docs/server.md`.

Broadcast ist Fan-out über Peer-Verbindungen, kein Netzwerk-Broadcast. Die unten reservierten Wahl-/Konfliktnachrichten sind vorläufige Katalogeinträge; ihre Feldfolgen können nach der Messphase geändert oder entfernt werden. ALL-Plan-/Cutover-Barrieren beziehen sich auf die gebundene Teilnehmermenge aus §4.1/§4.3. Eine spätere Online-Teilmengenauswahl darf die bestehende sichere PG-Bindung nicht durch eine Zeitüberschreitung ersetzen.

### 4.3 Plan, Migration und Folgegründe

Der folgende Ablauf gilt **pro Scope**. „Maximal CURRENT/NEXT“ bedeutet einen aktuellen und einen vorbereiteten Stand je betroffenem Scope; mehrere disjunkte Scopes dürfen gleichzeitig einen solchen Übergang haben. Eine Node darf Teilnehmer mehrerer disjunkter Scopes sein. Sie hält dafür getrennte persistente Rundenzustände und Rebuild-Gründe statt eines einzigen clusterweiten Koordinator-Slots. Membership-/Admin-Commits und globale Policy-Freigaben bleiben nach §4.5 geordnet. Änderungen an einer PG müssen über freigegebene Zielpolicy-/PG-Versionen den jeweiligen Ranges eindeutig zugeordnet bleiben, bis auch zurückgestellte Bereiche umgestellt sind.

```text
IDLE -> OFFER/COLLECT -> SEALED -> PLAN -> PREPARE_ALL
     -> MIGRATING/CATCH_UP -> CUTOVER_ALL -> CLEANUP -> FINALIZE_ALL
     -> ausführbarer Rebuild-Grund ? nächste Runde beim bisherigen Koordinator : IDLE
```

- **Teilnehmer und eingefrorenes Placement:** Ein PG-Lauf bindet die zugelassenen Mitglieder nach §4.1. Fehlt eines davon, wartet diese PG; andere PGs planen unabhängig weiter. Der NULL-Bereich bindet seine expliziten Quell-/Zielteilnehmer ohne PG-Buckets einzubeziehen. ALL bei Plan, Cutover und Finalize bedeutet sämtliche Teilnehmer der jeweiligen Runde. Die Cluster-Membership bleibt unverändert. Eine gebundene Teilnehmermenge darf nicht aufgrund eines Verbindungsfehlers verkleinert werden (§4.4). Eine spätere Optimierung auf kleinere Online-Teilmengen innerhalb einer PG braucht einen eigenen verifizierten Bindungs-/Recovery-Vertrag und ist keine zeitgetriebene Ausfallentscheidung.
- Der Koordinator plant deterministisch aus den vollständig eingesandten Snapshots der Teilnehmer. **Jede Range-Group mit einer Location auf einer nicht teilnehmenden Node wird vollständig unverändert von CURRENT nach NEXT übernommen**, einschließlich Range-Grenzen, Locations, Rollen, Layout und Ownership-Epoch. Das gilt auch für READ_CACHE-Locations. Keine Evakuierung, Ersatzplatzierung, Replica-Reduktion, Split-/Merge- oder Ownership-Änderung dieser Gruppen. Unabhängige, vollständig online befindliche Range-Groups dürfen umverteilt werden; Ziele müssen Teilnehmer sein und geeignete Online-Volumes besitzen. Offline-Volumes teilnehmender Nodes werden ebenfalls nicht umplatziert; betroffene Range-Groups bleiben eingefroren. Veraltete Kapazitätsbilder sind keine Quelle freier Zielkapazität.
- Physische Reservierungen werden beim PREPARE auf den Zielvolumes erneut geprüft, da Statistikwerte keine Kapazitätslocks sind. Der Plan soll **so wenig Nutzdaten wie möglich bewegen, idealerweise null**. Bestehende zulässige Zuordnungen bleiben erhalten; Splits/Merges dürfen rein logisch sein. Redundanz, garantierte Reserven und erforderliche Drain-Vorgaben sind harte Constraints. Nicht online ausführbare Drain-/Policy-Anpassungen bleiben ausstehend; eine teilweise Umsetzung darf nicht als vollständig erfüllt gemeldet werden.
- `PLAN_PREPARE` enthält vollständige NEXT-Map, bereits verbindlich freigegebene Zielpolicies, Teilnehmermenge, unverändert übernommene Bereiche, Reservierungen und Planhash. Jeder Teilnehmer validiert und persistiert diese, bevor er `PLAN_READY` pusht. Erst nach ALL-READY persistiert/verteilt der Koordinator `PLAN_COMMIT` samt Belegen; jeder Teilnehmer pusht `PLAN_APPLIED`. Bulk-Copy startet erst nach ALL-APPLIED. Der Rebuild ersetzt keine global erforderliche Policy-/Membership-Freigabe nach §4.5.
- Writes bleiben bis zum expliziten Range-Cutover beim bisherigen Owner. Der Source stoppt neue Mutationen kurz, flusht und fencet sich persistent, Ziel bestätigt Daten-/Dedupe-/Subscription-Stand. Alle Rundenteilnehmer persistieren denselben Ownership-Epoch-Wechsel (`CUTOVER_PREPARE/READY/COMMIT/APPLIED`). Erst nach ALL-APPLIED bedient das Ziel neue autoritative Operationen. Keine zeitlich ablaufende Lease ist nötig, weil der alte Owner selbst persistent stillgelegt wird. Ist ein erforderlicher Beteiligter inzwischen nicht erreichbar, wird gewartet oder FORCE_DISCONNECT mit externem Fencing verlangt.
- **Während eines aktiven Laufs:** Jeder neue Grund wird mit `REBUILD_NEEDED` an den bekannten Koordinator gepusht. Dieser setzt vor Bestätigung weiterer Kontrollfortschritte persistent `needrebuild=true`; Detailgründe können zusätzlich gesammelt werden. Der Sender behält seinen Grund bis er in einem Snapshot einer folgenden Runde berücksichtigt ist. Eine verlorene Push-Nachricht kann so nach Reconnect wiederholt werden.
- **Vorgemerkte Gründe:** Rebuild-Gründe werden persistent mit ihrem betroffenen Node-/Volume-/Range-/Policy-Umfang geführt; `needrebuild` ist deren Sammelindikator. Bloße Erfassung in einem Snapshot erledigt keinen wegen Offline-Ressourcen zurückgestellten Grund. Er bleibt bis zur erfolgreichen Umsetzung erhalten, ebenso auf dem Sender bis zur bestätigten Übernahme bzw. Erledigung. Offline-Abhängigkeiten dürfen weder einen ausführbaren Online-Rebuild blockieren noch eine endlose Folge wirkungsloser Generationen auslösen.
- Nach Cleanup werden alle FINALIZE-Belege der Runde persistiert. Gibt es ausführbare Folgegründe, beginnt der bisherige Koordinator unmittelbar die nächste Runde mit aktuellen Fragmenten. Sind nur Offline-Abhängigkeiten übrig, geht der Cluster mit persistent gesetztem `needrebuild` nach IDLE. Nach Wiederkehr und Zustandsabgleich einer betroffenen Node bzw. eines Volumes wird die Ausführbarkeit erneut geprüft und bei ausführbarem Grund eine neue Generation ausgelöst. Eine während der Runde wiederkehrende Node wird erst in einer Folgerunde Teilnehmer; der laufende Plan bleibt unverändert.
- Kontrollphasen dürfen Nachrichten bündeln und unabhängige Ranges parallel abwickeln. Persistenz-/ALL-Barrieren innerhalb der gebundenen Teilnehmermenge bleiben zwingend; Push statt Request/Response entfernt keine notwendigen Zustimmungen.

### 4.4 Crash und Wiederaufnahme

- Bei Koordinator-Crash warten die Peers. Sie halten RoundID, Snapshots und Plan-/Cutover-Belege vor; es gibt keine Crash-getriebene Neuwahl.
- Nach Reconnect pusht jeder Peer `RESUME_STATE`, insbesondere die bekannte Koordinatorrolle. Der wiederkehrende Koordinator rekonstruiert den gemeinsamen Stand aus Journal und Belegen und setzt denselben Lauf idempotent fort. Noch nicht zugestellte Fragmente/READYs/APPLIEDs werden erneut gepusht.
- Eine zuvor nicht teilnehmende Offline-Node übernimmt nach Reconnect die inzwischen committed Generationen und Belege in ihrer Reihenfolge, bevor sie an neuen Kontrollentscheidungen oder Rebuilds teilnimmt. Ihr unverändertes Placement und ihre Ownership-Epoch bleiben gültig; unabhängiges Objekt-I/O auf diesen unveränderten Zuständigkeiten verlangt keine globale Rebuild-Barriere. Zurückgestellte Rebuild-Gründe werden erneut gemeldet und können in einer Folgerunde umgesetzt werden.
- Bei Verlust der Koordinator-Node kann nur ein ausdrücklich administrativer Membership-Reset unter FORCE_DISCONNECT die blockierte Runde ersetzen. Bereits verbindliche Cutover-/Commitstände dürfen dabei nicht rückgängig gemacht werden. Widersprüche blockieren den Recovery-Pfad bis zur Klärung.

### 4.5 Membership und administrative Kontrolländerungen

- Join/Leave: Die bisherige Membership bestätigt den Übergang vollständig, beim Join bestätigt auch das neue Mitglied seinen initialen Zustand. Erst dann gilt Epoch e+1. Ein geplanter Leave endet erst nach Evakuierung.
- FORCE_DISCONNECT: Alle **verbleibenden** Mitglieder bestätigen eine neue Epoch einschließlich Ausschlussliste, Fencing-/Verlustfreigabe und letztem rekonstruierbarem Kontrollstand. Es gibt keinen Beleg des ausgeschlossenen Mitglieds; dies ist eine administrative Ausnahme unter akzeptiertem Datenverlust, kein normaler Quorum-Failover.
- Bucket-/User-/Quota-/Credential-Änderungen werden als geordnete `CONTROL_CHANGE` im selben Journal committed. Pro Kontrollsequenz genau ein Digest und ALL-READY/APPLIED. Eine globale administrative Kontrollrunde benötigt unabhängig von parallel laufenden Range-Scopes eine eindeutige Koordinatorzuordnung und die Zustimmung aller erforderlichen Mitglieder. Sie stimmt Policy-/Membership-Freigaben und Map-Checkpoints mit laufenden Scopes ab; deren Bulk-Copy allein erfordert keine globale Daten-I/O-Sperre. Die Race-Behandlung wird gemeinsam mit §4.2 nach den Stresstests entworfen. Nach Abschluss gibt der Koordinator den Slot mit FINALIZE frei, ohne Plan/Migration zu starten, sofern kein Rebuild-Grund vorliegt. Es gibt keine dauerhaft bevorzugte Admin-Master-Node. Lokales Volume-Add und lokale Statistikmessung benötigen diesen globalen Commitweg nicht.
- Berechtigungsentzug gilt nach Veröffentlichung der gemeinsamen Kontrollentscheidung; laufende bereits linearisiert autorisierte Operationen dürfen enden. Neue Operationen müssen den neuen Stand prüfen. Ausschlüsse brauchen das zusätzliche externe Fencing aus §3.5.

---

## 5. Buckets, User und Policies

### 5.1 Namespace und Hash

- Bucket hat eine unveränderliche **128-Bit-Bucket-ID**, einen vom Admin verwaltbaren Namen und einen Policy-Verweis.
- Native Objektadresse ist `(bucket_id, object_id[32])`; **256 Bit gelten per STQR-Definition als eindeutige Objekt-ID**. SDKs dürfen IDs aus binären Keys ableiten; identische Keys in unterschiedlichen Buckets sind unabhängig.
- Hashwert: `H = SHA-256(domain-separator || bucket-id || encoded-key)` mit eindeutig längenkodiertem Key.
- Frontends speichern Namen und fachliche Metadaten bei Bedarf selbst in normalen Objekten; das native Disk-/Wire-Format benötigt dafür keinen vollständigen Key.
- Standardmäßig besitzt jeder Bucket seinen **eigenen logischen 256-Bit-Hashraum** (initial eine Range ab 0), damit Policies und Lastbalancing unabhängig bleiben. Leere Buckets können intern Default-Maps teilen; nach außen bleibt die Semantik bucketbezogen.

### 5.1.1 Clientseitiges Bucket-Format

Jeder Bucket besitzt ein persistentes, zunächst leeres Textfeld `format`.
Das erste autorisierte Öffnen legt den vom Client angegebenen Wert atomar im
Cluster fest; spätere Öffnungen prüfen ihn. Der Server behandelt das Format als
opaken, case-sensitiven Text (1–255 UTF-8-Bytes ohne Steuerzeichen oder äußere
Leerzeichen) und kennt weiterhin nur Objekte. Native Clients ohne Format werden
mit HTTP 400, abweichende Formate mit HTTP 409 abgewiesen.
Die mitgelieferten FS-, BD- und S3-Clients geben `fs`, `bd` beziehungsweise
`s3` an; andere Clients dürfen eigene Strings verwenden, etwa `memcp`.
Es gibt keine serverseitige Liste erlaubter Formate. Clone/COW übernimmt das Format;
Leeren eines Buckets setzt es nicht zurück. Die Dashboard-Liste zeigt es je
Bucket an, bei unbenutzten Buckets `-`.

Die entfernten Disk-Verwaltungsnachrichten 0x011e, 0x011f, 0x203e und 0x203f
und ihre Capability 65536 bleiben reserviert und werden nicht mehr angeboten.

`BUCKET_FORMAT_OPEN` (0x0120) öffnet auf einem authentifizierten Admin-WebSocket
einen Bucket mit explizitem Format (`bucket:ID,format:Text`); vor Objektzugriffen
ist diese Deklaration erforderlich. Peer-Nachricht 0x10b0 koordiniert ausschließlich
die autorisierte Erstbindung im globalen Metadaten-Commit. Sie ist von den
COW-Transferbefehlen ab 0x1090 getrennt. Bei fehlenden Pflichtteilnehmern bleibt
das Format ungesetzt und der Aufbau ist mit 503 wiederholbar.

Die generische Referenzkoordination `OBJECT_REFERENCE` nutzt getrennt davon
Opcode 0x0121 und Capability-Bit 18 (262144); die Formatbindung nutzt Bit 17
(131072). Auch Referenzzugriffe benötigen den explizit geöffneten Bucket.
Diese Koordination legt kein Anwendungsformat fest und führt keine entfernte
Dashboard-Diskverwaltung wieder ein.
Die explizite Admin-Reparatur `OBJECT_REFERENCE` Aktion 9 entfernt ausschließlich
normale PINs gelöschter Accounts aus genau dem angegebenen Referenzwurzelobjekt.
Lebende/deaktivierte Accounts, Claims und dauerhafte Dependencies bleiben erhalten.
Die Account-Abwesenheit wird beim geschützten CAS erneut gegen denselben aktuellen
RAM-Index geprüft; unklare oder replizierte Zuständigkeit wird mit 503 abgelehnt.
Nicht-Admins werden vor dem Lesen der Referenzdaten mit 403 abgewiesen. Es gibt
keinen normalen Volume-Scan und keine zeitbasierte Freigabe. Binärformat und
Software-Contract sind in `docs/reclamation.md` beschrieben.

### 5.2 Bucket-Konfiguration und zentrale PG-Storage-Policy

```yaml
bucket:
  id: "a3446c68-7593-4fda-a684-0da84b1e3737"
  name: "application-data"
  format: ""
  state: active
  placement_group: "b7446c68-7593-4fda-a684-0da84b1e3737"
  limits:
    quota_accounting: logical # logical | physical; Volume-Admission immer physical
    metadata_reserve_ppm: 150000 # Schätzaufschlag für logische Zusicherungen
    guaranteed_quota_bytes: 2TiB # Zusicherung in quota_accounting-Einheiten
    absolute_quota_bytes: 10TiB  # harte Grenze in quota_accounting-Einheiten; unlimited erlaubt
  access:
    users:
      - id: "user-17"
        permissions: [read, write, append]
  policy_version: 12
```

Die Storage-Einstellungen liegen zentral in der referenzierten PG, nicht als unabhängige Werte oder Overrides im Bucket:

```yaml
placement_group:
  id: "b7446c68-7593-4fda-a684-0da84b1e3737"
  name: "hosting-db"
  version: 7
  storage_strategy: ssd  # hdd | ssd | ram | cache
  compression: raw  # raw | gzip | lz4 | xz
  placement_mode: count # count | everywhere; everywhere = eine Kopie auf jeder Mitgliedsnode
  redundancy:
    mode: replication  # single | replication | erasure
    replicas: 3         # bei everywhere implizit alle Mitglieder; kein Integer-unendlich
    ack: all            # v1: all; Quorum-Varianten erst mit vollständigem Protokoll
    ec_k: null
    ec_m: null
  read_acceleration:
    enabled: true
    cache_class: ramcache
    max_copies_per_hot_range: 4
    cache_bytes_budget: 8GiB
  failure_domains: [host]
  node_selection: all # all | list; list verwendet die Node-/Volume-Maske aus §5.8
  nodes: []
```

**Zuständigkeiten:** Die PG definiert Speicherklasse, Platzierungsmodus, Replikation/ACK bzw. später EC, Failure Domains, Kompression und Read-Cache-Einstellungen sowie die Node-/Volume-Auswahl. Beim Bucket bleiben ID, Name, clientseitiger Formatstring, optionale Kundenzuordnung, Zustand, PG-Referenz, individuelle Quotas und Zugriffsrechte. Das Cache-Budget der PG ist eine gemeinsame Obergrenze für alle zugeordneten Buckets und wird nicht mit deren Anzahl multipliziert. Es gibt zunächst weder Storage-Overrides pro Bucket/Range noch eine zusätzliche Storage-Profil-Ebene. Die Range-Map enthält die tatsächlich wirksamen Layouts, Locations und zugehörigen PG-Versionen.

**Zentraler Hosting-Betrieb:** Hunderte oder tausende Kunden-Buckets können dieselbe PG referenzieren. Beispielsweise verwenden PHP-Dateien die PG `hosting-php` und direkt durch memcp verwendete Datenbanken `hosting-db`. Pro Kunde können zwei Buckets bestehen; alternativ liegen PHP-Dateien in einem gemeinsamen Bucket, während jede Datenbank einen eigenen Bucket erhält. Eine Änderung an `hosting-db` gilt für alle dort zugeordneten Datenbank-Buckets, ohne Einzelkonfigurationen nachzuführen. Abweichende Storage-Verträge werden durch eine andere PG ausgedrückt.

**Nur Administratoren** dürfen Buckets erstellen, löschen, umbenennen oder konfigurieren, einschließlich Rechte, Quotas und Tier-/Redundanz-Policies. Normale Benutzer bekommen **explizite Einzel-Bucket-Freigaben**. Administrative Benutzer können ergänzend nur lesende Dashboard-Rechte besitzen; v1 kennt mindestens `ADMIN` und `USER`.

### 5.3 Policy-Änderungen

- Admin schreibt eine neue **Desired-PG-Version** mit auslösendem Rebuild-Grund. Eine PG-Änderung erfasst alle referenzierenden Buckets; deren Konfiguration wird nicht einzeln überschrieben. Auch ein Wechsel der PG-Referenz eines Buckets ist eine Storage-Policy-Änderung. Globale Freigaben folgen §4.5; ihre physische Umsetzung folgt den jeweiligen Rebuild-Scopes.
- Die `CURRENT Storage Policy` bleibt für existierende Daten maßgeblich, bis die nächste Generation erfolgreich umgesetzt ist. Rechte/Sperren (§4.5) und die gesonderte Quota-Admission (§5.5) folgen ihren eigenen Wirksamkeitsregeln.
- Während HDD→SSD, Replication→EC oder `copies=2→3` können `CURRENT` und `NEXT` unterschiedliche Layouts haben; Storage-Locations tragen eindeutig kodierte Layout-/Fragmentversionsinformationen.
- Die Änderung wird erst als **erfüllt** gemeldet, wenn alle notwendigen Payloads/Kopien/Fragmente gemäß Zielstrategie gesichert (HDD/SSD persistent, RAM auf allen erforderlichen lebenden Kopien) und die Cutovers veröffentlicht sind.
- Gewünschte und wirksame PG-ID/-Version werden je Bucket und bei teilweise umgestellten Buckets je Range eindeutig geführt. Die alte PG-Version bleibt für noch nicht umgestellte Bereiche verfügbar; neue Zielwerte dürfen deren ACK-, Layout- oder Kompressionsvertrag nicht rückwirkend ändern. Bucket-Konfigurationsrevision und PG-Version sind getrennte Zähler.
- Eine PG-Änderung ist erst insgesamt erfüllt, wenn alle betroffenen Buckets/Ranges die Zielversion sicher umgesetzt haben. Online-Bereiche dürfen vorangehen; wegen Offline-Nodes eingefrorene Bereiche behalten ihre wirksame Version und einen persistenten Rebuild-Grund (§4.3). Das Dashboard zeigt den Fortschritt pro PG und Bucket einschließlich wartender Bereiche. Während einer Umstellung neu angelegte Buckets referenzieren die freigegebene Zielversion; ihre Aktivierung erfordert deren vollständige Erfüllung.
- PGs und Versionen dürfen nicht gelöscht werden, solange sie wirksam oder als Ziel referenziert werden. Ein PG-Wechsel eines Buckets entfernt keine noch benötigte Quellversion.
- Änderungen an Klasse, Redundanz oder Maske prüfen die physischen Garantiereserven aller betroffenen Buckets sowie den Übergangsbedarf. Bestehende individuelle Quotas werden nicht automatisch erhöht oder abgesenkt; eine nicht erfüllbare Zielversion darf nicht als erfüllt veröffentlicht werden (§5.5).
- Verfügbarkeits- und Abrechnungszusagen müssen zwischen `requested`, `migrating`, `fulfilled`, `degraded` unterscheiden.

#### 5.3.1 Zweiphasiger Aufbau der Ziel-Map

Der Planner erzeugt zuerst in einem linearen Durchlauf die erforderlichen
Range-Grenzen und Layout-Anforderungen, einschließlich der benötigten Kopien.
Dieser Schritt weist noch keine Ziel-Node und kein Ziel-Volume zu. Rein logische
Splits/Merges bleiben von der anschließenden physischen Platzierung getrennt.
Offline-Bereiche bleiben gemäß §4.3 vollständig unverändert.

Anschließend löst ein gemeinsamer Greedy-Solver die Placement-Entscheidungen:
Die Range mit den knappsten verbleibenden Möglichkeiten wird zuerst festgelegt.
PG-Node-/Volume-Masken, Speicherklasse, Replica-/Failure-Domain-Anforderungen,
physischer Platz einschließlich Übergangsbedarf, individuelle Bucket-Quotas und
geschützte Garantien sind harte Constraints. Gültige vorhandene Kopien werden
bevorzugt; eine neue Generation allein rechtfertigt keine Payload-Verschiebung.
Nach jeder Entscheidung werden nur die davon betroffenen Prioritäten und
Kapazitätsgrenzen aktualisiert. Ein wiederholtes vollständiges Bewerten aller
Ranges nach jedem Move und damit quadratisches Verhalten ist unzulässig.

Indexierte binäre Heaps verwenden zusammenhängende Arrays mit höchstens zwei
Integer-Einträgen je Queue-Element und logarithmischer Schlüsseländerung.
Kapazitäts-/Quota-Schwellen benachrichtigen nur betroffene Kandidaten. Bei R
Ranges, V Ressourcen und E expliziten zulässigen Range-/Volume-Optionen ist für
diesen Solver O(R+E+V) Speicher und O((R+E) log(R+E)) Scheduling anzustreben;
die Ermittlung der Nutzdaten-/Metadatenkosten wird gesondert ausgewiesen.

#### 5.3.2 Kontinuierliche, budgetierte Placement-Verbesserung

Die PG-Worker erkunden auch ohne neue Konfigurationsänderung regelmäßig bessere
Zuordnungen. Nach Greedy wird noch im selben Planungszyklus dessen gültige
Zuordnung verbessert; erst der anschließend gewählte CURRENT→Ziel-Diff wird
ausgeführt. Die bestehende Belegung anderer PGs bleibt dabei fest. Als nutzbar
gelten nur tatsächlich freier Platz und die eigenen zulässigen Reserven; eine
erhoffte Evakuierung anderer PGs ist keine verfügbare Kapazität.

Ohne geänderte Anforderungen bleibt die Ausgangszuordnung identisch zur alten
Map, einschließlich nicht auf ein einzelnes Volume gepinnter lokaler Cohorts.
Bei geänderter Klasse, Kopienzahl oder Maske erfüllt Greedy zunächst diese
Anforderungen. Fehlende Zuordnungen bleiben ausstehend; die Verbesserung darf
eine unvollständige Ausgangszuordnung nicht als erfüllte Policy deklarieren.

Die Verbesserungssuche besitzt eine Deadline von **höchstens 100 ms** je Zyklus,
einschließlich ihrer eigenen Indizes und Initialisierung. Bei Foreground-I/O darf
sie früher enden. RAM-Aggregation, Greedy und Materialisierung
der Ergebnis-Map sind getrennte Phasen und werden getrennt gemessen. Nach Ablauf
oder Abbruch bleibt der beste bereits übernommene gültige Stand erhalten. Die
Implementierung prüft die Deadline kooperativ an begrenzten Rechenschritten;
Go-Scheduler und GC besitzen keine harte Echtzeitgarantie.

Eine Transformation kann eine Location ersetzen, Primary-/Replica-Rollen
tauschen oder zwei Zuordnungen gemeinsam ändern. Alle Replica-/Node-, Klassen-,
Masken-, Quota-, Garantie- und physischen Admission-Constraints bleiben hart.
Kopierplatz wird konservativ **vor** Freigabe alter Kopien geprüft. Ein gültiger
Endzustand allein genügt nicht als Beweis einer ausführbaren Move-Reihenfolge.
Harte Byte-Summen werden exakt geprüft, auch oberhalb von 2^53 und bei uint64-
Überlauf; nur weiche Bewertungen verwenden Gleitkommazahlen.

Weiche, modular gewichtbare Kriterien sind:

- **Transfer:** geschätzte tatsächlich neu zu kopierende Payloads und Receipts
  relativ zu CURRENT; bereits am Ziel vorhandene Bytes werden angerechnet.
- **Künftige Moves:** unausgewogene physische Belegung und prognostizierter
  Platzmangel innerhalb eines definierten Planungshorizonts. Kopierte Bytes
  werden nicht als dauerhaftes Anwendungswachstum hochgerechnet.
- **Traffic/Last:** zusätzliche Netzwerk-Kopien, gemessene Lese-/Schreiblast
  sowie kapazitätsbezogene Primary-Verteilung. Fehlende Messdaten werden nicht
  als erfundene Hotspots behandelt.

Der aktuelle erste Ansatz verwendet randomisierte lokale Verbesserungen eines
einzigen gültigen Incumbents, einen 30-Sekunden-Horizont und gleich gewichtete
Byte-Äquivalente dieser drei Kriterien. Er hält keine exponentiell wachsende
Suchfront und behauptet keine globale Optimalität. Einzelversuche betreffen
höchstens zwei Zuordnungen und einen begrenzten Ressourcenbereich. Ein
zusätzliches Workspace-Admission-Limit begrenzt die Suchdaten. Die Kandidatenfolge
wechselt zwischen Zyklen, sodass wiederholte Erkundung nicht dieselben wenigen
Alternativen bevorzugt. Ablehnung eines Kandidaten oder Budgetablauf beweist
keine Unlösbarkeit.

Die Map bleibt bucketbezogen. Immutable Bucket-Spannen und Primary-Zähler
verhindern wiederholte globale Map-Scans pro PG-Worker. Die Kostenbewertung liest ausschließlich fortlaufend gepflegte RAM-Aggregate
für Belegung und Range-I/O. Periodische Objekt-, Receipt- oder Replica-Scans
sind auch bei fehlenden/abgelaufenen Messwerten, Platzdruck oder Policy-Änderungen
verboten. Ein Takt und eine Cache-Frist rechtfertigen niemals Storage-I/O.
Fehlende Aggregate bleiben unbekannt. Bekannte Bucket-/Volume-Summen enthalten
Metadaten und Retry-Belege; für Teilranges werden vorläufige Byte-Schätzungen
nach dem auf dem Source-Volume gehaltenen Hashraumanteil gebildet, ohne
Objektstatistiken im RAM vorzuhalten. Solche Schätzungen sind keine exakten
Kindrange-Zähler, erkennen keinen Verteilungsskew und gewähren keine Admission.
Erst ein ausgewählter konkreter Handoff darf die benötigte Inventur durchführen;
Kapazität, Garantien und Quota werden dabei verbindlich erneut geprüft. Klassen-/Garantie-Vorplanung darf Probleme vereinfachen, ersetzt aber
nicht die konkrete Node-/Volume-Prüfung.

Primary-/Replica-Rollen werden kapazitätsgewichtet über die Ranges verteilt.
Bei drei gleich großen Nodes und drei Kopien rotiert die Primary-Rolle über
die Nodes; vorhandene korrekte Replica-Payloads bleiben dabei an ihrem Ort.
Fehlende Kopien oder ein HDD→SSD-Wechsel werden durch denselben Ziel-Map-Diff
umgesetzt. Eine Ersatzkopie wird gesichert, bevor die alte Kopie entfernt wird.
Temporärer physischer Kopierbedarf und zusätzliches endgültiges Bucket-Accounting
sind getrennte Größen: Ein gleich großer Ersatz darf die Bucket-Quota nicht
doppelt verbrauchen, benötigt aber realen Platz auf dem Ziel-Volume.

### 5.4 Sicherheits- und Quota-Regeln

- Server prüft **jede** Request-Autorisierung unabhängig vom Client-SDK.
- Permission-Bits: `read` (GET/GET_RANGE/STAT, SUBSCRIBE/INVALIDATE/UNSUBSCRIBE), `write` (PUT/PUT_RANGE/TRUNC/CAS), `append`, `delete`, optional `manage` nur Admin. APPEND darf mit Append-Recht ein fehlendes Objekt anlegen, ohne allgemeines Überschreibrecht zu vergeben.
- Admin-Befehle erfordern Admin-Rolle; Node-Befehle Cluster-Rolle.
- Volumes rechnen **immer physisch**, einschließlich Index, Journal, Alignment, Arenen, Checkpoints und GC-/Migrationsreserven. Bucket-Quotas können logisch oder physisch geführt werden; §5.5 definiert Admission und Reservierung.
- Credentials und `CLUSTER_TOKEN` sind nie Bestandteil der frei veröffentlichten Placement-Map.
- Bucket-Deletion zunächst tombstonen/sperren, dann sicher und asynchron Daten entfernen; versehentliche sofortige Löschung von Nutzdaten vermeiden.

### 5.5 Quotas, physische Kapazität und Zusicherungen

- **Volume-/RAM-Pool-Admission ist immer physisch.** Benötigt werden neue Payload-/Extent-Bytes, Metadaten/Index, Recordheader, Alignment, Append-Vorreservierung, Checkpoint-/Dedupe-Änderungen und temporärer Copy-on-Write-/Replikations-/GC-Bedarf. Auch bei logisch unveränderter Länge kann ein Overwrite Platz benötigen. Volle Volumes geben **507** zurück, selbst wenn die logische Bucket-Quota noch frei ist.
- Bucket-Accounting ist konfigurierbar: `logical` zählt die logische Objektlänge (ohne Mehrfachzählung der Replikate), `physical` die dem Bucket zurechenbaren physischen Bytes aller erforderlichen Disk-/RAM-Kopien inkl. Index-/Arena-Anteilen. Gemeinsam genutzte Metadaten werden deterministisch anteilig kontiert; freie Betriebsreserve ist keine Bucket-Nutzlast.
- `guaranteed_quota_bytes` G ist ein zugesichertes Kontingent, `absolute_quota_bytes` A dessen harte Nutzungsgrenze; A darf `unlimited` sein. Für endliches A gilt `0 <= G <= A`. Beim Einrichten/Erhöhen wird G physisch unter Beachtung von Klasse, Replica-Faktor und Failure Domains reserviert; ist das nicht möglich, wird die Änderung atomar mit **507** abgelehnt.
- Bei logischem Accounting wird die physische Zusicherung aus Payloadbedarf gemäß Policy plus konfiguriertem geschätztem Metadaten-/Alignment-/Arena-Aufschlag (`metadata_reserve_ppm`) abgeleitet. Mindestobjektzahl-/Tiny-Append-Profile können zusätzliche Reserven erfordern. Eine Schätzung ist keine mathematische Garantie für beliebig ungünstigen Metadatenbedarf: überschreitet der reale Bedarf die Reserve, wird Admission mit 507 abgewiesen und die unzureichende Zusicherung sichtbar gemeldet. Ein vorgegebenes Workloadprofil oder physisches Accounting ermöglicht belastbarere Zusicherungen.
- Ungenutzte **physische** Reserven anderer Buckets bleiben geschützt. HDD-Zusicherungen dürfen unter §7.4 auf SSD gedeckt sein; SSD-Zusicherungen niemals auf HDD. Kapazität wird je geeignetem Volume/Failure Domain geprüft, nicht allein als clusterweite Summe.
- Vor jeder Mutation werden logisches Wachstum und **alle neu benötigten physischen Bytes** reserviert. Ausstehende parallele Reservierungen zählen mit. Kein partieller Erfolg bei 507. Retry/Dedupe verhindert doppelte Kontierung; fehlgeschlagene Operationen geben Reservierungen frei. Überschreibungen müssen durch das physische Redo-/Recovery-Journal gegen teilweise sichtbare oder nach Crash unvollständige Änderungen geschützt sein; eine historische Objektkopie ist dafür nicht vorgeschrieben.
- DELETE/TRUNC reduzieren logische Nutzung nach Commit, physische Nutzung erst nach tatsächlicher sicherer Freigabe. Geschützte G-Reserven werden dadurch nicht zu frei verbrauchbarem Fremdplatz. SSD-Fallback, Migration und GC dürfen sie ebenfalls nicht aufzehren.
- Die verteilte Vergabe trennt **physische Node-/Volume-Kontingente** und bei logischem Accounting zusätzliche **logische Wachstumskontingente pro Bucket/Primary**. Die Summe bereits genutzter und noch ausstehend verfügbarer logischer Kontingente darf A nicht überschreiten. Replikation verbraucht die logische Quota nur einmal, physische Kontingente dagegen auf jeder Kopie. Nodes reservieren lokal innerhalb beider Grenzen; Kontingentübertragung ist eine geordnete Kontrollentscheidung und Migration übergibt Restkontingente ohne doppelte Vergabe. Physische Reserven allein garantieren keine harte logische Obergrenze.

### 5.5.1 Umgesetzter Quota-Pfad

Logische und physische Absolute-Quotas sowie garantierte Kontingente sind umgesetzt.
Die Disk-Replikation zählt logisches Wachstum einmal am Primary und physische
Belegung auf jeder erforderlichen Kopie einschließlich privater Stagingdaten.
Mehrfachreplikation im RAM und Host-/Rack-/Zone-Platzierung bleiben offen; die
Disk-Replikation verteilt erforderliche Kopien auf unterschiedliche Nodes.

- Das ALL-committete System-Manifest enthält zusätzlich zu den übertragbaren
  Absolute-Credits `QuotaReserves: Vec{Bucket,Node,Volume,Backing}`. Die Summe der
  Backing-Beträge entspricht G bzw. `ceil(G*(1+metadata_reserve_ppm/1e6))` bei
  logischen Quotas. Ein Max-Flow über Bucket-/Volume-Kanten berücksichtigt die
  wirksamen bzw. freizugebenden PG-Masken und HDD→SSD/RAM-Klassenregeln. Eine bloße
  clusterweite Freisumme genügt nicht. Nur aktive, allgemein platzierbare Volumes
  dürfen neue Garantien decken; gesonderte Recovery-Volumes sind kein allgemeiner
  Reservepool. Nicht erfüllbare Änderungen liefern vor READY 507.
- Bei normalen Kontrollrunden werden die Quota-Ressourcen auf **ALL** vorbereitet,
  bevor der Koordinator sein unwiderrufliches Request-Ergebnis persistiert.
  Lehnt eine Node mit 507 ab, werden alle bereits ausgestellten READY-Reservierungen
  durch den bestehenden dauerhaften ALL-ABORT-Pfad zurückgenommen.
- Jede Node prüft vor READY die eigenen Volume-IDs, Klassen und freien physischen
  Bytes erneut. Reguläre Datei-Volumes mit Garantiezusagen werden unter Linux
  konservativ vollständig mit `fallocate(KEEP_SIZE)` physisch hinterlegt; ein
  dünnes `ftruncate` ist kein Kapazitätsbeleg. Kann das Dateisystem diese ganze
  Volume-Kapazität nicht decken, scheitert die Zusage mit 507, auch wenn nur G
  selbst kleiner wäre. Vorhandene Nutzdaten und Dateilänge bleiben unverändert.
  Raw-Devices sind bereits provisioniert; RAM und eigene VolumeIO-Backends müssen
  ihren physischen Poolvertrag selbst erfüllen. Hinterlegung ist keine Garantie
  gegen externe Storage-/Thin-Provisioning-Ausfälle außerhalb der Node.
- Vor Veröffentlichung jeder Storage-Transaktion prüft ein Admission-Callback
  den fertigen Allokationsplan. Bei Ablehnung bleiben Payloadsicht, Index,
  Retry-Beleg und Quota-Zähler unverändert. Die Counter liegen pro Bucket, nicht
  pro Objekt, im RAM und werden beim Öffnen einmal aus dem Index rekonstruiert;
  danach werden nur veränderte Objekt-/Request-Keys fortgeschrieben.
- Physisch zählen Objekt-Deskriptoren, tatsächlich allozierte komprimierte Daten,
  Prüfsummen, Erweiterungslisten, gesamte Append-Arenen, Tombstones und erhaltene
  Retry-Records. Gemeinsame Metadaten oberhalb der anfänglichen sechs Volume-
  Metadatenseiten und der lokalen Recovery-Metadaten werden bytegenau nach Anzahl
  der Objekt-/Request-Records verteilt; Rundungsreste gehen in Bucket-ID-Reihenfolge.
  Die Grundseiten, WAL-Scratch und lokale Volume-Verwaltung sind Betriebsaufwand,
  kein mehrfach kontierter Bucket-Inhalt. Null-Lücken belegen keine Payloadbytes.
  Veränderte Shared-Anteile werden für alle betroffenen physischen Quotas geprüft;
  auch Reclaim/GC darf keine fremde harte Quota überschreiten und wartet nötigenfalls
  auf Credits bzw. zusätzlichen Spielraum.
- Nicht autoritative eingehende/ausgehende Migrationskopien bleiben physischer
  Betriebs-/Importbedarf und werden nicht als zusätzliche Pflichtkopie auf A
  kontiert. Beide READYs und COMMIT binden das verschobene physische Kontingent;
  vor Source-/Target-COMMIT werden die resultierenden Budgets nochmals geprüft.
  Physische Machbarkeit wird schon vor dem Source-FENCE beim Bulk-Snapshot-Ende
  geprüft; ein hartes 507 beendet die noch ungefencete Übergabe. OBJ2-Flagbyte 25
  Bit 2 und REQ2-Byte 102 Bit 0 kennzeichnen importierte Kopien/Belege persistent.
  Bis zum expliziten Placement dort werden diese in einem lokalen unpinned Cohort
  weder als Schreib-/Snapshotquelle noch als zusätzliche Pflichtkopie gewählt.
  Layout-/Codec-Mehrbedarf braucht vorhandene freie Credits, keine neue Quota.
- Ein Import darf nur die eigene ungenutzte Garantiereserve in die disjunkte
  In-flight-Reserve überführen. Fremde Garantien bleiben geschützt. Checkpoints
  sowie Neustarts rekonstruieren die Kontingente und Importüberlappung vor I/O.
  CURRENT und vorbereitete Zusagen bleiben bis zur verbindlichen Entscheidung
  geschützt. Ein Drain verschiebt Zusagen über denselben ALL-Kontrollpfad; ein
  Volume mit noch bestehender Zusage wird nicht freigegeben. SHORT/Ausfall allein
  widerruft keine Zusage. Reichen die verbleibenden geeigneten Volumes nicht,
  wartet der Drain bzw. wird eine administrative Neuzuteilung mit 507 abgelehnt.
- Heartbeats enthalten die vorhandenen `BucketStats` mit logischen Bytes,
  zugerechneten physischen Bytes, Objektzahl und physischer Restreserve aus den
  fortgeschriebenen Countern. Keine Payload-/Index-Vollsuche pro 3-s-Update.
  Das Dashboard bietet G sowie logische/physische A an, zeigt die passende
  Belegung und meldet bei logischen Zusagen einen nach dem Profil erkennbaren
  Reservefehlbetrag. Fehlende Peer-Statistik wird nicht als Null ausgegeben.

### 5.6 Kompression und Platzierungsmodus

- Zentrale PG-Option **`compression`**: `raw`, `gzip`, `lz4`, `xz`; Standard `raw`. Das Volumeformat trägt das tatsächlich gewählte Verfahren je Objekt, zusätzlich Block-/Extent-Metadaten zur unabhängigen Dekodierung (§9.8). Die native API liest/schreibt immer logische unkomprimierte Bytes.
- Änderungen des Verfahrens sind Storage-Policy-Änderungen für NEXT. Bei Migration werden Quellbytes dekodiert und gemäß Zielpolicy neu kodiert; `raw` bedeutet dabei gegebenenfalls Dekompression. Erst danach ist die Zielpolicy erfüllt. Reine Re-Kompression darf logischen Inhalt, logische Länge, APPEND-Offsets oder Request-ID-Ergebnisse nicht ändern.
- **`placement_mode=count`** nutzt die konfigurierte Replikationsanzahl. **`placement_mode=everywhere`** bedeutet eine vollständige Kopie auf **jeder durch die PG-Knotenmaske zugelassenen Mitgliedsnode**, einschließlich Nodes ohne bisheriges Bucket-Placement. Offline-Nodes bleiben erforderlich, solange ihre Mitgliedschaft bzw. die wirksame PG-Zuweisung besteht; ein Timeout verkleinert das Set nicht. Auf jeder solchen Node muss ein gemäß PG-Volumemaske geeignetes Volume bereitstehen. Die System-PG umfasst alle Mitglieder. Dies ist die explizite Darstellung von „replication=unendlich“, kein numerischer Überlauf/Sentinel in replicas.
- EVERYWHERE behält einen Primary zur Mutationsordnung; alle Nodes sind lesefähige Replikate. ALL-ACK umfasst alle aktiven erforderlichen Mitglieder. Join baut die neue Kopie vor ihrer verbindlichen Aktivierung auf, Leave entfernt sie erst mit dem Membership-Wechsel. Temporärer Ausfall entfernt sie nicht. Ein Join muss auf jeder neuen Node genügend passenden physischen Disk-/RAM-Platz reservieren oder wird mit 507 abgelehnt.
- EVERYWHERE ist mit HDD, SSD und RAM kombinierbar; CACHE bleibt reserviert für später. Jede Node braucht die passende Speicherklasse (HDD darf SSD nutzen). Das globale physische Accounting zählt alle Kopien; die logische Bucket-Nutzung weiterhin nur einmal. EC und EVERYWHERE werden nicht kombiniert.

### 5.7 System-Bucket und Accountdaten

**Katalog und Bootstrap (zunächst Spezifikation, noch kein Bucket-Management im aktuellen Volume-Auftrag):**

- Im replizierten System-Bucket liegt je Bucket ein eigenes Objekt mit dessen vollständiger Konfiguration mit Storage-Schema und administrativer Revision. Accounts/Userliste liegen in weiteren normalen Systemobjekten; Passwortdaten darin sind gesalzene Verifier.
- Ein separates Bucketlisten-Objekt enthält ausschließlich die **sortierten 256-Bit-Objekthashes** der Bucket-Konfigurationsobjekte, keine eingebetteten Konfigurationen. Die Sortierung ist lexikographisch über die 32 Hashbytes; Duplikate sind ungültig.
- Der System-Bucket und der Einstiegspunkt des Bucketlisten-Objekts benötigen feste, an das Katalogformat gebundene IDs, damit der Katalog ohne bereits geladenen Katalog gefunden werden kann. Beim neuen Cluster zuerst das Konfigurationsobjekt des System-Buckets schreiben, danach die initiale Liste mit dessen Hash veröffentlichen. Neue Bucket-Konfigurationen werden vor dem Eintrag in die Liste persistiert; der Katalogwechsel muss atomar und wiederanlauffähig sein. Die genaue Mehr-Objekt-Recovery wird vor Implementierung des Bucket-Managements präzisiert.
- Beim Wiederanlauf vorhandene Liste und referenzierte Konfigurationen validieren; ein fehlender/beschädigter Katalog eines bestehenden Clusters darf keinen stillen Neu-Bootstrap auslösen. Multinode übernimmt diese Objekte per EVERYWHERE-Replikation vor Aktivierung eines beitretenden Mitglieds.
- Das automatisch angelegte **Admin-Volume ist ein dynamisch wachsendes Datei-Volume**, keine fest begrenzte Systempartition. Es startet standardmäßig bei **1M** und hält unter anderem Accounts und später den Bucketkatalog. Die konfigurierte Größe ist nur eine Anfangsgröße; notwendiges Wachstum erfolgt automatisch, begrenzt durch den tatsächlich verfügbaren physischen Platz. Automatisches Dateiwachstum ist für Blockdevices nicht zulässig.


- Der reservierte System-Bucket trägt das Format **`admin`** (Bucket-Konfigurationsschema 2). Der Wert ist ausschließlich für seine feste System-Bucket-ID zulässig; normale Clients dürfen ihn weder selbst binden noch einen normalen Bucket dadurch zum System-Bucket machen. Bestehende leere Formatangaben werden nach Validierung der ursprünglichen Konfigurationsbytes/Hashes beim Wiederanlauf als `admin` dargestellt; alte bestätigte Manifest-Hashes bleiben gültig, die nächste reguläre System-Metadatenveröffentlichung speichert das explizite Format. Das Dashboard zeigt den System-Bucket als `admin` ohne Bearbeitung oder Dateisystem-Untermenü. Interne Systemobjekt-Zugriffe bleiben normale rohe Objektoperationen.
- Ein reservierter **persistenter System-Bucket** mit stabiler Bucket-ID hält Usernamen, Passwortverifier, zusätzliche Adminaccounts, Rollen und ACL-Objekte als normale STQR-Objekte. Platzierung ist **EVERYWHERE**, Standardstrategie HDD mit erlaubtem SSD-Fallback, Kompression raw. Er wird automatisch angelegt und darf nicht auf RAM/CACHE umgestellt oder von normalen Clients gelesen/verändert werden.
- Der erste Clusterstart erzeugt Cluster-Token und initiales Admin-Passwort und speichert beides im Klartext in der lokalen Config. Der erste Admin erhält zusätzlich einen verifierbasierten Accountdatensatz im System-Bucket; weitere User-/Admin-Passwörter werden ausschließlich als gesalzene Passwortverifier dort abgelegt, keine Klartextkopien dieser Passwörter in Node-Configs.
- Der System-Bucket dient der persistenten Ablage und Crash-Recovery. Beim Start werden der gültige Benutzer-, Bucket-, Peer- und PG-Stand in RAM-Strukturen geladen und validiert. Laufende Authentifizierung, Berechtigungsprüfungen und Verwaltungsabfragen lesen diese Strukturen; sie laden nicht für jede Anfrage oder jeden Wartungstakt die Systemobjekte erneut. Benutzer werden nach Name und ID, S3-Zugangsschlüssel nach Access-Key-ID und Buckets nach Name und ID über Maps indiziert; auch Bucket-Freigaben und Retry-Belege erhalten passende Lookup-Indizes. Enumeration darf die angefragte RAM-Liste durchlaufen, ein einzelner Lookup darf keine vollständige Benutzer-/Bucketliste scannen.
- Änderungen persistieren weiterhin normale Systemobjekte und veröffentlichen danach ein vollständiges unveränderliches RAM-Abbild. Private Admin-Entwürfe und noch nicht aktivierte Cluster-Vorschläge ändern den gültigen RAM-Stand nicht. Ein fehlgeschlagener persistenter Schreibvorgang darf keine neuen Accounts oder Rechte sichtbar machen; erfolgreiche Änderungen widerrufen alte Sessions und Berechtigungen wie zuvor. Kontrollentscheidungen können Inhaltsdigests und die Kennungen ihrer Kontrolltransaktionen referenzieren; sie ersetzen nicht den System-Bucket als autoritative Ablage. Ein gültiges lokales System-Replikat erlaubt Authentifizierung auch bei fehlendem Primary.
- Der Cluster-Token aus der lokalen Config ermöglicht Node-Authentifizierung vor Übernahme der System-Bucket-Kopie; weitere Userauthentifizierung wird erst nach synchronisierter Übernahme freigeschaltet. Jede beitretende Node muss den System-Bucket erhalten. Die Bootstrap-Kopie ist eine ausdrückliche Ausnahme von „neue Nodes erst im nächsten regulären Storage-Placement“; andere EVERYWHERE-Buckets müssen spätestens vor ihrer Aktivierung auf dem neuen Mitglied nachgezogen sein.
- Der Daemon erzeugt dafür automatisch ein eigenes **dynamisch wachsendes Admin-Dateivolume** in `VOLUMES_DIR/admin` und nimmt es sichtbar in Config/Stats auf. `system_volume_bytes` ist ausschließlich eine konfigurierbare Anfangsgröße, keine Obergrenze. Kein zusätzlicher init-/Format-Schritt. Wiederanlauf nutzt dessen bestehenden Header und überschreibt keine beschädigten Accountdaten blind; ein Blockdevice ersetzt dieses automatisch wachsende Datei-Volume nicht.
- Nach Accountänderung werden die geänderten Systemobjekte auf alle erforderlichen Kopien übernommen, bevor der gemeinsame neue Auth-/ACL-Stand aktiv wird. Hashing, Sperren und Credential-Rotation gelten unabhängig davon, dass das lokale Bootstrap-Secret bewusst im Klartext vorliegt.

---

### 5.8 Placement Groups und Volume-Filter

Eine **Placement Group (PG)** bezeichnet in STQR eine zentrale, versionierte Storage-Policy einschließlich Platzierungsmaske (§5.2). Jeder Bucket referenziert genau eine PG. Die Node-Auswahl kann uneingeschränkt (`node_selection=all`) sein oder eine explizite Liste erlaubter Nodes verwenden (`node_selection=list`); eine leere explizite Node-Liste erlaubt keine Node. Pro aufgeführter Node kann die Auswahl ihrer Datenvolumes eingeschränkt werden. Eine uneingeschränkte Maske bedeutet weiterhin eine zentrale PG-Storage-Policy, nicht das Fehlen einer PG. Für den einfachen Start existiert eine Standard-PG mit uneingeschränkter Datenvolume-Auswahl. Die Maske bestimmt zulässige Ziele; die übrigen PG-Einstellungen und die Bucket-Quotas gelten zusätzlich. Die Node-Liste allein verlangt keine Kopie auf jeder aufgeführten Node.

Pro Node-Eintrag besitzt der Volume-Filter einen expliziten Modus und eine Liste stabiler Volume-IDs:

| Modus | Zulässige Volumes der aufgeführten Node |
|---|---|
| **Alle** (`all`, Standard) | Alle ansonsten geeigneten Datenvolumes; keine Listenfilterung. |
| **Blacklist** (`blacklist`) | Alle ansonsten geeigneten Datenvolumes außer den aufgeführten Volumes. |
| **Whitelist** (`whitelist`) | Ausschließlich die aufgeführten, ansonsten geeigneten Datenvolumes. |

Eine leere Blacklist schließt kein Volume aus; eine leere Whitelist erlaubt kein Volume. Neu hinzugefügte Volumes sind bei Alle und Blacklist grundsätzlich zugelassen, bei Whitelist erst nach expliziter Aufnahme. Bei Alle ist die Liste nicht wirksam. Kein Platzmangel oder Offline-Zustand erlaubt ein Ausweichen außerhalb der Maske. Änderungen folgen dem Desired-/Effective- und NEXT-Generationenmodell (§5.3); für Offline-Placement und vorgemerkte Rebuild-Gründe gilt §4.3. Der reservierte System-Bucket behält seine clusterweite EVERYWHERE-Platzierung.

**Systemdaten und Bootstrap:** Auch der System-Bucket referenziert eine PG. Die EVERYWHERE-Policy seiner System-PG bestimmt weiterhin eine Kopie auf jeder erforderlichen Node; die PG wählt dort das konkrete persistente Metadatenvolume per Whitelist stabiler Volume-IDs. Es gibt keine gesonderte Laufzeitregel „Bucket-ID system ⇒ physisches Admin-Volume“. Die lokale Volume-Konfiguration liefert nur den minimalen Bootstrap-Anker zum Lesen der PG- und Systemobjekte. Anschließend gelten die persistierten effektiven Masken. Ein fehlender Node-Eintrag, eine leere Whitelist oder ein widersprüchlicher Bootstrap-/PG-Stand führt zum Anhalten, niemals zum Ausweichen auf ein anderes Volume. Neue Mitglieder benötigen ihren Metadatenvolume-Eintrag vor Aktivierung der Systemkopie. Die clusterweite PG-Aktualisierung folgt denselben Kontroll-/Generationsbarrieren wie andere Platzierungsänderungen.

PG-Beschreibungen werden als normale Systemobjekte mit stabiler Group-ID, Name, Revision und unveränderlichen Storage-Policy-Versionen geführt. Jede Version enthält sämtliche Storage-Einstellungen aus §5.2 einschließlich `node_selection` und `nodes`; ein Node-Eintrag enthält `node_id`, `volume_filter` und `volumes`. Freigegebene Zielversion und die noch wirksamen Vorgängerversionen bleiben parallel adressierbar (§5.3). Der Bucket speichert seine `placement_group`-ID und die getrennten Desired-/Effective-Bezüge. Objektclients benötigen die vollständige PG-Maske nicht; bestehende Objekt-/Policy-Response-Bytes werden nicht still erweitert. Die administrative PG-Editor-/Nachrichtenoberfläche wird gesondert versioniert. Der Volume- und Quota-Auswahlpfad muss die jeweils wirksame PG-Version und dieselbe effektive Maske benutzen.

**Dashboard:** Der Bucket bietet eine PG-Auswahl einschließlich der Standard-PG. Speicherklasse, Kompression, Replikation und Cache-Einstellungen erscheinen dort als aus der PG abgeleitete Werte; geändert werden sie zentral im PG-Editor. Dieser bietet außerdem die Node-Auswahl „Alle / Liste“. Bei „Liste“ erhält jeder Node-Eintrag ein Dropdown **„Alle / Blacklist / Whitelist“**. Nur bei **Blacklist** oder **Whitelist** erscheint die editierbare Volume-Liste mit **Hinzufügen** und **Entfernen**; bei **Alle** ist sie ausgeblendet. Volumes werden mit lesbarer Bezeichnung ausgewählt und über ihre stabile ID gespeichert. Bereits ausgewählte Offline-Volumes bleiben sichtbar und entfernbar; ihre Nichterreichbarkeit ändert den Filter nicht. Dies beschreibt den vorgesehenen PG-Ausbau, nicht bereits implementierte Dashboard-Funktionen.

**Volume hinzufügen und bestehende Filter ergänzen:** Beim Hinzufügen eines Datenvolumes zeigt das Formular zusätzlich die bestehenden PG-/Node-Einträge mit explizitem Blacklist- oder Whitelist-Modus, deren Node das neue Volume gehört. Die Auswahl ist nach PG und Node beschriftet und bietet je Zielliste eine Checkbox. Einträge mit Modus Alle benötigen keine Checkbox; Listen anderer Nodes dürfen keine fremde Volume-ID aufnehmen. Für jede angekreuzte Zielliste wird die stabile ID des neu hinzugefügten Volumes aufgenommen. Die Auswahl ändert den Listenmodus nicht: Aufnahme in eine Whitelist erlaubt das Volume dort, Aufnahme in eine Blacklist schließt es dort aus. Ohne Haken bleibt die jeweilige Liste unverändert; die normalen Regeln für neue Volumes gelten weiter.

Die ausgewählten Listenergänzungen werden vor der erstmaligen Placement-Zuweisung an das neue Volume berücksichtigt. Volume-Anlage und nötige PG-Kontrolländerungen folgen ihren jeweiligen Commitwegen; die Oberfläche darf einen nur teilweise abgeschlossenen Vorgang nicht als vollständig erfolgreich melden. Bereits erfolgreich angelegte Volumes bleiben bei einem Fehler sichtbar; fehlende Listenergänzungen können ohne doppelte Volume-Anlage wiederholt werden. Ist eine erforderliche PG-Änderung noch ausstehend, bleibt das neue Volume bis zu deren Abschluss für neue Placement-Zuweisungen gesperrt.

## 6. Placement-Map: Binärmodell und Ranges

### 6.1 Hashraum und Startgrenzen

Der Hashraum umfasst alle `2^256` Werte von `0` bis einschließlich `2^256-1`. Die Map speichert **nur Range-Startwerte**; ein Eintrag gilt ab `start` bis unmittelbar vor dem nächsten höheren Startwert. Der letzte reicht implizit bis `max256`. **Kein 257-Bit-Endwert ist nötig.**

Lookup pro Bucket: binäre Suche nach dem **größten `start <= hash`**. Server halten jede veröffentlichte Map sortiert und unveränderlich als **zusammenhängenden RAM-Speicherbereich**; Header und Locations werden über Offsets adressiert. Ein neuer Buffer wird vollständig validiert und atomar publiziert, alte Reader halten ihre Referenz bis zum Ende. Clients halten eine **segmentierte partielle Map** nach §6.4.

### 6.2 Gewünschte flache Darstellung und normalisierte Darstellung

Der bevorzugte kompakte Transport lässt mehrere identische Starts zu:

```text
(bucket_id, from, mode/role, node_id [, fragment, policy_id, flags])

bucket A, 0000, PRIMARY,      node-1
bucket A, 0000, REPLICA,      node-2
bucket A, 0000, REPLICA,      node-3
bucket A, 8000, PRIMARY,      node-2
bucket A, 8000, READ_CACHE,   node-4
```

**Semantik:** Ein maximaler Block identischer `(bucket_id, from)` ist eine **Range-Group**. Der erste logische Gruppeneintrag definiert eine einzige, widerspruchsfreie `policy_id` und die `ownership_epoch`; sämtliche Locations besitzen eindeutige Rollen/Fragment-Indizes. Die Rolle `PRIMARY` ist genau einmal je writable Range aktiv. Für EC existiert eine eindeutige Koordinations-/Schreibautorität unabhängig von `DATA_0`.

Für effiziente lokale Zugriffe verwendet die interne unveränderliche Server-RAM-Map zwei Arrays im selben zusammenhängenden Speicherbereich. Das serialisierte Transportformat ist separat in §13.3 definiert und wird beim Laden in diese Darstellung dekodiert:

```text
RangeHeader[]:
    bucket_id, start_hash[32], policy_id, location_offset,
    location_count, ownership_epoch, state, runtime_id
Location[]:
    node_id[16], role, fragment_index, flags
```

Die flache Tripelansicht lässt sich aus diesen Arrays deterministisch rekonstruieren. Dadurch muss `policy_id` nicht in jeder Replica-Location wiederholt werden.

### 6.3 Größenordnung

Bei **1 PB** logischer Daten und **10 GB** je Range entstehen näherungsweise **100.000 Ranges**. Der einfache Basis-Eintrag `(start: 256 bit, node: 128 bit)` benötigt 48 Byte: **4,8 MB** pro Generation, **9,6 MB** bei zwei Generationen. Mit `(from, to, node)` wären es 80 Byte und **8 MB** bzw. **16 MB**. **Nicht 16 GB.** Replikate, Policies, Epochs und Buckets erhöhen die reale Größe; auch dann bleibt die Map für viele Deployments klein. Die genannten Werte sind Dezimalgrößen und lediglich Rohdaten-Schätzungen.

### 6.4 Adaptive partielle Client-Map

- v1 benötigt keinen Map-Agent. Ein Client startet mit leerer Map oder ausschließlich als **UNKNOWN** markierten Dummy-Bereichen und kennt mindestens eine Kontaktadresse. Für einen unbekannten Hash darf er optimistisch eine zufällige bekannte Node ansprechen.
- Bei falscher Zuständigkeit pusht diese Node einen authentifizierten **Map-Ausschnitt** (`MAP_PATCH`) und liefert 301 samt demselben Ausschnitt im Folgeheader. Die doppelte Übermittlung ist idempotent; eine zusätzliche Map-GET-Runde ist nicht nötig. Der Patch umfasst vollständige Range-Gruppen inklusive expliziter Segmentgrenzen, Policy, Locations, Membership-/Placement-Version und Ownership-Epoch.
- Der Client ersetzt nur den abgedeckten Bereich seiner segmentierten Map. Unbekannte Bereiche bleiben unbekannt; die letzte gelernte Range darf **nicht** versehentlich bis max256 gelten. `end_exclusive` ist im Patch optional mit einem separaten `to_end`-Bit für das Hashraumende kodiert. Für Split/Merge enthält der Patch die vollständige Ersatzpartition des angegebenen Intervalls.
- Innerhalb derselben Membership wird jeder überlappende Teilbereich separat zusammengeführt: Die höhere bestätigte `owner_epoch` gewinnt, unabhängig von der Map-Revision eines anderen Scopes. Bei unverändertem Owner, Runtime und Range-Grenzen kann eine höhere `policy_version` die Policy aktualisieren. Gleich alte widersprüchliche Angaben machen nur ihren Schnittbereich UNKNOWN; andere Teile desselben Patches werden weiterhin übernommen. `map_revision` ist ein Aktualitätshinweis bei sonst identischem Eintrag, keine globale Totalordnung disjunkter Rebuilds. Ein alter Gesamt-Snapshot darf weder eine neuere Übergabe zurückrollen noch neue Informationen für andere Bereiche blockieren. Die Client-Map lernt Routen; die serverseitige Autorität benötigt weiterhin validierte Übergabebelege. Eine neuere committed Membership verwirft alte Client-Segmente; Patches älterer Memberships werden ignoriert.
- Server können relevante Patches aktiv an verbundene Clients pushen. Ein explizites `MAP_GET` ist nur eine optionale Vorausladeoptimierung. Patches enthalten keine fremden Bucket-Rechte oder Secrets.

### 6.5 Splitting

- Nur **binäre Halbierung des Hashintervalls**, mathematisch exakt auf Bit-/Präfixgrenze.
- **Split allein verursacht keine Payload-Migration**; beide Tochter-Ranges können zunächst dieselbe Location-Gruppe besitzen.
- Vor und nach Split werden tatsächliche `live_bytes`, `objects`, `read_ops`, `write_ops`, `read_bytes`, `write_bytes` ermittelt.
- Split nach Kapazität oder Last; Größenheuristik z. B. `target=4 GiB`, `split_trigger=8 GiB`, mit Hysterese und Ausnahmen für Hotspots.
- Hashbereich ≠ Datenmenge. Eine Halbierung erzeugt nicht zwingend gleich viele Bytes; die Statistik muss tatsächlich gemessen bzw. aus lokalem Index abgeleitet werden.
- Ein einzelnes Hot-Object kann durch wiederholte Splits isoliert, aber nicht innerhalb desselben Objekts durch Range-Moves lastmäßig verteilt werden; dafür Read-Caches/Chunking.
- Clients sollen Objekte auf ungefähr 1 MiB begrenzen; FS- und BD-Frontends teilen ihre Nutzdaten entsprechend auf. Das begrenzt die kleinste verschiebbare Dateneinheit, nicht automatisch die Größe einer Range. Split-Entscheidungen reagieren auf tatsächlich gemessene Größe **oder** Verkehr; durch wiederholtes Splitten lässt sich ein Problemobjekt von kalten Nachbarn isolieren. Der Split schafft zusätzliche Placement-Optionen, ohne selbst einen Move zu verlangen.

### 6.6 Merging

- Benachbarte Ranges **KÖNNEN** zu einer Range zusammengeführt werden; für einen reinen binären Präfixbaum ist ein Merge zunächst nur bei kompatiblen Geschwister-Ranges möglich. Größere zusammenhängende Leerbereiche werden durch wiederholte Geschwister-Merges aufgebaut.
- **Mindestens benachbarte leere kompatible Bereiche** sollen soweit möglich zusammengeführt werden; ein Bereich ist erst „leer“, wenn keine Live-Daten, noch notwendigen Tombstones, Snapshots oder offenen Migratonszustände übrig sind.
- Merges sind eine **Generationsentscheidung**. Sie dürfen neue Data-Ownership und Kopierarbeit erfordern, wenn die zusammengefassten Ranges verschiedene Nodes haben.
- Für nichtleere Ranges wählt die Planung bevorzugt den Node, der bereits die meisten Bytes der späteren Range hält (**minimaler Umkopieraufwand**), sofern Kapazität, Failure Domains, Policy und I/O-Last es zulassen.
- Ein Merge und Split dürfen als logische Map-Änderungen vorbereitet werden, bevor eine spätere Migration nötig ist; physische Segmente müssen nicht sofort reorganisiert werden.
- Kleine, kühle Geschwister mit identischen Locations/Layout werden bevorzugt ohne Kopierarbeit gemergt. Größen- und Last-Hysterese verhindert Split/Merge-Pendeln; ein gerade isolierter Hotspot darf nicht unmittelbar mit seinen kalten Nachbarn zurückgemergt werden. Diese Granularitätsplanung ist von der anschließenden budgetierten Zuordnungsverbesserung getrennt.

### 6.7 Range-Policy und Locations

| Rolle | Bedeutung | Durable? |
|---|---|---|
| `PRIMARY` | Schreibautorität/Koordinator einer replizierten Range | Ja, wenn auf Persistent Volume |
| `REPLICA` | Vollständige Kopie gemäß wirksamer PG-Strategie | HDD/SSD: persistent; RAM: Prozesslebensdauer mit Replica-Restore |
| `EC_DATA_i` | Kodiertes Datenfragment `i` | Ja, im definierten EC-Profil |
| `EC_PARITY_i` | Paritätsfragment `i` | Ja, im definierten EC-Profil |
| `READ_CACHE` | Zusätzliche ausfallsichere oder flüchtige Lesekopie | **Nein**, zählt nicht als Redundanz |

Replikationsfaktor, EC-Parameter, Basis-Storage-Class, Kompression und Read-Cache-Budget sind **zentrale PG-Policies**; der Bucket referenziert die PG. Die Range-Map beschreibt die **konkreten** Locations, Layout-Versionen und wirksamen PG-ID/-Version-Bezüge. Falls Policies geändert werden, kann NEXT bereits ein neues Layout enthalten, während CURRENT noch maßgeblich ist.

---

## 7. Realtime-Statistiken, Balancer und Hotspots

### 7.1 Ein gemeinsamer Statistik-Snapshot

Generationen-Builder und Dashboard verwenden **dieselbe** Funktion `CollectStats(filter) StatsSnapshot` sowie denselben binären Codec. Kein zweiter Dashboard-Zählerpfad. Einzelne Zähler werden lockarm gesammelt; ein Snapshot trägt eine lokale monotone Sequenz und ein gemeinsames Messfenster, ist aber keine globale atomare Clusteraufnahme. Physische Platzreservierungen werden zusätzlich beim Plan-PREPARE geprüft.

```go
type ID [16]byte
type ObjectID [32]byte
type StatsFilter struct {
    Scope uint8                 // LOCAL=0, CLUSTER=1
    Nodes, Volumes, Buckets []ID // leer = alle erlaubten
    IncludeRanges bool
}
type IOStats struct {
    Ops [6]uint64      // READ, PUT, APPEND, DELETE, TRUNC, CAS: kumulativ seit BootID
    LogicalReadBytes, LogicalWriteBytes uint64
    PhysicalReadBytes, PhysicalWriteBytes uint64
    Errors, InFlight, Queued, Flushes, FlushNS uint64
    LatencyNS [6][3]uint64 // je Op p50,p95,p99 im WindowNS
    LatencySamples [6]uint64
}
type VolumeStats struct {
    ID ID
    Path string
    Class, State uint8
    CapacityPhysical, AllocatedPhysical, ReclaimablePhysical uint64
    PayloadPhysical, MetadataPhysical, ArenaUnusedPhysical uint64
    GuaranteedRemainingPhysical, InFlightReservedPhysical, OperatingReservePhysical uint64
    AdmissionFreePhysical uint64
    Health uint8
    IO IOStats
}
type RangeStats struct {
    Bucket ID
    Start ObjectID
    PrefixBits uint16
    Volume ID
    Role, State, ActualClass uint8
    RuntimeID ID
    OwnerEpoch, ObjectCount, LogicalLiveBytes uint64
    AllocatedPhysical, MetadataPhysical, ArenaUnusedPhysical uint64
    TombstonePhysical, MigrationPinnedPhysical uint64
    CacheBytes, CacheHits, CacheMisses uint64
    SubscriptionCount, HandoffPending uint64
    IO IOStats
}
type BucketStats struct {
    ID ID
    Accounting, Strategy uint8
    LogicalBytes, AttributedPhysical, ObjectCount uint64
    Guaranteed, Absolute uint64
    AbsoluteUnlimited bool
    GuaranteedReservedPhysical, CacheBytes uint64
    IO IOStats
}
type StatsSnapshot struct {
    Schema uint16
    Node, BootID ID
    Sequence, CapturedUnixNS, WindowNS uint64
    MembershipEpoch, Generation, MapRevision uint64
    NodeState uint8
    NeedRebuild bool
    ReasonBits uint64
    Coordinator ID
    Round RoundID
    CPUTimeNS, ResidentBytes, NetReadBytes, NetWriteBytes uint64
    IO IOStats
    Volumes []VolumeStats
    Buckets []BucketStats
    Ranges []RangeStats
}
```

**Zähleinheiten:** Alle Kapazitäten im Volume sind physische Bytes. `AllocatedPhysical` umfasst den ganzen belegten Platz einschließlich reclaimable, Metadata und ungenutzter Arena-Anteile; diese sind Teilmengen, nicht zusätzlich zu addieren. Freie physische Bytes sind `CapacityPhysical-AllocatedPhysical`. `AdmissionFreePhysical=max(0, frei-GuaranteedRemainingPhysical-InFlightReservedPhysical-OperatingReservePhysical)`. Die drei Reserven sind disjunkt; reservierte, aber bereits allozierte Arena-Bytes werden nicht ein zweites Mal abgezogen. Shared-Metadata/GC werden separat im Volume erfasst, auch wenn die Summe zugeordneter Range-Bytes kleiner ist.

Bucket- und Range-LogicalBytes in einem Node-Snapshot zählen lokale Kopien und dürfen beim Clusteraggregieren **nicht über Replikate aufsummiert** werden: logische Nutzung/Objektanzahl pro Range nur vom gültigen Primary übernehmen. Physische Nutzung über alle autoritativen/replizierten HDD-/SSD-/RAM-Locations summieren; Caches getrennt halten. Bei unbekanntem/fehlendem Primary wird der zuletzt bekannte Wert mit `STALE` angezeigt, nicht mit null ersetzt. Der Aggregator leitet STALE aus CapturedUnixNS/BootID und Verbindungszustand ab; STALE ist kein Ausschluss-/Failover-Signal.

### 7.1.1 Binärformat, Push und Fragmentierung

- Wire-Layouts sind **nicht** das Go-Speicherlayout: Felder werden in oben gezeigter Reihenfolge mit §13.2-Primitiven kodiert. `ID=16 Byte`, `ObjectID=32 Byte`; `uint64=LE-u64`, `uint16=LE-u16`, bool/u8 je ein Byte; string=`Text`; Slice=`Vec(T)` mit Anzahl-Varint, feste Arrays ohne Anzahl. RoundID ist in §13.3 definiert. `Schema=1`.
- `STATS_GET(filter)` liefert einmalig einen Snapshot. `STATS_SUBSCRIBE(filter, interval_ms=3000)` legt eine Push-Subscription an; der Daemon pusht sofort und danach im **3-Sekunden-Intervall** `STATS_SNAPSHOT`. Das Dashboard subscribiert einmal und rendert diese Binärdaten; es pollt nicht alle 3 Sekunden per HTTP. `STATS_UNSUBSCRIBE` beendet den Stream.
- Bei `Scope=CLUSTER` richtet der angesprochene Daemon entsprechende Peer-Subscriptions ein, aggregiert anhand Node/BootID/Sequence und leitet Einzelsnapshots samt Stale-Status an sein Dashboard weiter. Mehrere Abnehmer teilen einen Collector; Filtern/ACL erfolgt vor Auslieferung. Entfallende Peer-Snapshots bleiben als veraltet sichtbar, ohne Mitgliedschaftsänderung.
- Für die Wahl sendet jedes Mitglied **nach REBUILD_OFFER selbständig** dieselben Snapshot-Bytes als STATS_FRAGMENT an den bekannten Kandidaten. Zusätzliche Felder binden RoundID, Snapshot-Digest, PartIndex/PartCount und lokale pending Admin-/Volume-Zustände. Das Fragment ersetzt eine explizite Request-Runde; NodeState enthält insbesondere DRAINING/PAUSED.
- Große Snapshots werden nach dem Kodieren in maximal 1-MiB-Teile zerlegt. Digest und SnapshotSequence binden die gesamte Bytefolge. Erst nach allen validierten Teilen zählt das Wahlfragment als vollständig. Dashboard-Snapshot-Fragmente werden ebenfalls vollständig zusammengesetzt, bevor ein neuer Renderstand aktiviert wird.
- Kumulative I/O-Zähler gelten pro BootID. Raten ergeben sich aus Deltas/Zeit; neue BootID, fehlende Samples und Counter-Überlauf erzeugen keinen negativen Durchsatz. Per-Op-Latenzen stammen aus dem Messfenster; ohne Samples zeigt das Dashboard „—“. EWMA/Hysterese/Cooldown begrenzen Last-Rebuilds; Tochterrange-Schätzungen stammen ausschließlich aus RAM-Aggregaten bzw. anteiligen Hash-Breiten; ein Planungs-Tick darf dafür keine Indizes lesen.


### 7.2 Balancing-Ziele

**Bestehendes gültiges Placement ist der Ausgangspunkt, keine gleichmäßige Sollverteilung.** Eine veröffentlichte Map erlaubt, Daten am bisherigen Ort zu behalten. Unterschiede in Hash-Anteilen, absoluten freien Bytes oder prozentualer Belegung allein rechtfertigen keine Migration. Insbesondere dürfen neue Nodes/Volumes und vergrößerte Masken bei ausreichend freiem Platz keine automatische Gleichverteilung bestehender Payloads auslösen. Eine PG-/Policy-Version kann ohne Payload-I/O wirksam werden, wenn alle vorhandenen Locations die neue Vorgabe bereits erfüllen.

Planung erfolgt in dieser Reihenfolge:

1. **Verbindliche Constraints:** erforderliche Kopien, zulässige Speicherklassen/PG-Masken, Failure Domains und Garantiereserven erhalten bzw. herstellen; explizites Drain durchführen. Unerreichbarkeit allein erlaubt keinen Ownerwechsel oder Replica-Abbau.
2. **Notwendigkeit prüfen:** tatsächlichen Platzbedarf eines Writes oder erhebliche relative Knappheit nach §7.2.1 feststellen. Ohne solchen Anlass und ohne zwingende Placement-Änderung bleibt die bestehende Map unverändert. Lastmigration braucht einen eigenen belegten Anlass mit Hysterese.
3. **Vorhandenes verwenden:** Metadaten-/Policy-Aktualisierung und Rollenwechsel vor Payload-Kopien prüfen. Erhaltene gültige Kopien bleiben unverändert; beim Reduzieren der Kopienzahl werden keine Ersatzkopien aufgebaut, wenn ein bereits gültiges Set genügt.
4. **Arbeit minimieren:** unter den notwendigen zulässigen Plänen zuerst die insgesamt zu lesenden, zu schreibenden und zu übertragenden Payload-Bytes minimieren. Lokale Kopien zählen ebenfalls als Arbeit. Erst danach Last-/Tier-Präferenzen und stabile Tie-Breaker berücksichtigen. Nicht unmittelbar betroffene Daten möglichst liegen lassen.
5. **Aufhören:** sobald die Constraints und der erforderliche Spielraum erfüllt sind, keine kosmetische Angleichung fortsetzen. Kleine Veränderungen dürfen keine Hin-und-her-Migration auslösen.

Eine gewichtete Zielfunktion darf diese Notwendigkeitsprüfung nicht ersetzen: eine beliebig kleine Verbesserung der Gleichverteilung darf keine positive Menge Datenbewegung rechtfertigen. Für v1 genügt ein deterministischer Greedy-Plan mit nachvollziehbaren Kosten und Simulation vor Commit. Range-Teilung ist ein Metadatenvorgang und muss nicht mit einer Migration verbunden sein; die Kosten zusätzlicher Map-Einträge werden bei der Auswahl kleiner Entlastungsbereiche mit berücksichtigt.

### 7.2.1 Träges kapazitätsbedingtes Rebalancing

Maßgeblich ist **nutzbarer physischer Spielraum je Volume**, einschließlich Metadaten, Reservierungen und Bucket-/PG-Zulässigkeit. Ein Mittelwert über die ganze Node darf ein fast volles einzelnes Volume nicht verstecken. Geschützte Garantien anderer Buckets, Operating- und Inflight-Reserven sind kein verfügbarer Zielplatz. Nicht austauschbare Klassen und unzulässige Ziele werden nicht in einen gemeinsamen Ausgleichspool gerechnet.

Ein tatsächlicher blockierter Write wird unabhängig von einer weichen Rebalancing-Schwelle behandelt: den notwendigen Spielraum schaffen und bei tatsächlich knappem Volume die laufende Reserve-Erholung nach den folgenden Marken fortführen; bei fehlendem zulässigem Platz 507 statt unerfüllbarer Zusage. Eine Range darf nicht vollständig verschoben werden, bloß weil sie noch auf ein Ziel passt. Kleinere Entlastungsbereiche und vorhandene gültige Kopien sind zu vergleichen.

Für vorbeugende Entlastung werden freie Anteile relativ zur verbleibenden freien Kapazität verglichen. Der Ein-Kopie-Planer verwendet als initiale, noch durch Workloads zu kalibrierende Marken:

- `f_v = admission_free_v / capacity_v`; `f_pool = sum(admission_free) / sum(capacity)` über tatsächlich geeignete aktive Volumes derselben austauschbaren Kapazitätsklasse.
- Start nur bei `admission_free_v < min(max(0.02 * capacity_v, 3 MiB), 0.10 * capacity_v, 0.5 * f_pool * capacity_v)`: regulär 2 % oder mindestens 3 MiB Restreserve; bei winzigen Volumes ist die absolute Untergrenze auf 10 % der Kapazität begrenzt. Nahe leere Volumes lösen auch bei unterschiedlich großen Hash-Anteilen keine Migration aus.
- Ein begonnener Entlastungslauf zielt auf `min(0.50, 0.90 * f_pool)`. Nach Überschreiten der Startmarke läuft er bis zur Zielreserve weiter; erst danach ist für einen neuen Lauf wieder das Unterschreiten der Startmarke erforderlich. Normale Writes sind kein neuer Rebuild-Grund.
- Geglätteter positiver Netto-Allokationszuwachs (EWMA mit 10 Sekunden Zeitkonstante) darf die Zielreserve auf mindestens 30 Sekunden oder vier geglättete Übergabedauern Schreibzuwachs erhöhen, höchstens jedoch auf `min(0.75, 0.90 * f_pool)` der Volume-Kapazität. Reservierungen sind bereits von `admission_free` abgezogen. Ein Neustart darf diese unverbindliche Prognose vergessen; bestätigte Übergaben bleiben journalgeführt.
- Unter den lokalen Quell-Ranges aller geeigneten Buckets wird zuerst die größte tatsächliche Entlastung bis zum fehlenden Reserveziel gewählt, bei gleicher Entlastung die kleinere Kopiermenge. Ein früher Listeneintrag mit wenigen KiB darf keinen verfügbaren MiB-Schritt verdrängen. Innerhalb der Range wird nur so weit geteilt, wie das Reserveziel weiterhin erreicht wird. Zielkapazität, PG und Objekt-/Range-Granularität begrenzen den Move.
- Das Ziel darf durch den Move nicht selbst kritisch werden. Konservative Kapazitätsbilder, laufende Reservationen sowie Hysterese/Cooldown verhindern Gegenbewegungen durch kurzlebige Schwankungen. Ein Restart oder eine kleine Änderung des Messwerts erzeugt keine neue Verpflichtung zu einer exakten Verteilung.

Beispiel: Bei `f_pool=0.40` beginnt vorbeugende Entlastung unter 15 % freiem Platz und zielt ungefähr auf 20 %, nicht auf 40 %. Bei `f_pool=0.08` liegen die entsprechenden relativen Marken bei 4 % und 6 %. Das sind lokale Spielräume, keine Zusage eines durchschnittlich freizuräumenden Byte-Volumens; Rebalancing erzeugt insgesamt keinen freien Speicher und kann durch zusätzliche Metadaten sogar etwas Platz verbrauchen. Die konkreten Faktoren sind durch Füllstands-/Workload-Messungen festzulegen.

**Implementierungsstand:** Der Ein-Kopie-Planer verwendet diese relativen freien Kapazitäten statt kapazitätsgewichteter Hash-Anteile. Ein gesunder Cluster liest für diese Entscheidung keine Objekt-Payload und verteilt auch einen leeren Bucket nicht vorsorglich um. Harte Write-Pressure isoliert das betroffene vorhandene Objekt bzw. einen leeren Bereich für ein neues Objekt, bevor ein Ziel gewählt wird. Auch das wiederholte Kompilieren einer noch nicht ausführbaren Map-Differenz sowie Policy-/Replica-Kostenschätzungen verwenden nur laufend gepflegte physische/logische RAM-Belegungswerte. Physische Aggregate enthalten bereits Retry-/Abbruchhistorie und Tombstones; zusätzliche globale Request-/Replica-Scans zur Kostenschätzung sind verboten. Ohne genaue Tochterrange-Zähler wird nach der lokal gehaltenen Hash-Breite geschätzt; fehlende Aggregate bedeuten unbekannt (503), nicht leer. Codec-Wechsel dürfen konservativ mit logischen Bytes kalkuliert werden. Diese Schätzungen sind keine Admission-Garantie: Der tatsächliche Transfer liest die zu übergebenden Daten einmal für die Kopie, und das Ziel prüft weiterhin reale physische Reserven/Quotas und lehnt fehlenden Platz mit 507 ab. Replica-Reduktion verwendet vorhandene gültige Kopien und Rollenwechsel, bevor sie Ersatz-Payload kopiert. Vorbeugender kapazitätsgetriebener Ausgleich von Mehrfachgruppen ist weiterhin gesondert auszubauen; deren bestehende PG-/Drain-/Replica-Übergaben behalten ihre Sicherheitsregeln.

### 7.3 Read vs. Write

- **Hohe Read-Last** kann zusätzliche Lesekopien/Cache-Replikate, Read-Replica-Selection und Hot-Range-Splits rechtfertigen.
- **Hohe Write-/Append-Last** spricht **gegen** beliebig viele synchrone durable Replikate und nicht automatisch für Cache-Erweiterung. Der Balancer kann die betroffene Range zu einem weniger belasteten Primary verlagern oder große Workloads über unabhängige Ranges verteilen.
- Ein einzelnes Hot-Object bleibt ein einzelner Serialisierungspunkt für atomare Appends; auch beliebig viele Range-Splits ändern diese Grenze nicht.

### 7.4 Node-/Volume-Planung

- Globaler Planer wählt **Nodes** für Range-Gruppen, unter Einbezug physischer Volume-Kapazitäten und Reservierungen. `storage_strategy` wählt die Strategie: **HDD darf auf SSD ausweichen, SSD niemals auf HDD**; RAM ist ein eigener flüchtiger Pool, CACHE reserviert für später. Gibt es für SSD keinen geeigneten physischen Platz, folgt 507.
- Node-interner Volume-Manager wählt das konkrete geeignete Volume aus seinem zugesagten Kontingent unter Beachtung der PG-Maske und ihres Alle-/Blacklist-/Whitelist-Filters (§5.8). HDD-Fallback auf SSD ist nur zulässig, wenn die physischen Garantiereserven aller Buckets erhalten bleiben; insbesondere dürfen SSD-Zusicherungen nicht durch HDD-Fallback verbraucht werden. Die tatsächliche Klasse wird in Stats/Placement gemeldet.
- **RAMCACHE** darf nur `READ_CACHE` enthalten, niemals das autoritative Exemplar; autoritative RAM-Buckets verwenden den getrennten RAM-Pool.
- Ein neuer Node wird nicht automatisch mit bestehenden Daten befüllt: NEXT kann zunächst neue Ranges oder Wachstum zuweisen und echte Migration sparsam planen. Bei gleichmäßig verteilten Objekthashes können bereits belegte Ranges jedoch nicht ohne zusätzliche Indirektion „nur für neue Objekte“ auf neue Nodes geroutet werden.

---

## 8. Volumes, Klassen und Hotplug

### 8.1 Volume-Arten

- **Regular file:** ein mit STQR formatiertes File im normalen Dateisystem.
- **Raw blockdevice:** dieselbe STQR-On-Disk-Struktur direkt auf einem Blockdevice.
- **RAM-Pool:** autoritative prozessgebundene Daten von RAM-Buckets, kein On-Disk-Format.
- **RAMCACHE:** zusätzliche flüchtige Read-Kopie; kein normales persistentes Volume.

Persistente Volume-Klassen sind `hdd` und `ssd`; daneben verwaltet der Daemon flüchtige RAM-Pools. Die **über die PG gewählte Storage-Strategie eines Buckets** ist davon getrennt:

| Strategie | Platzierung und Haltbarkeit | Umfang |
|---|---|---|
| `hdd` | HDD, bei Platzmangel SSD zulässig; ACK disk-durable gemäß Replikationspolicy | v1 |
| `ssd` | Nur SSD; niemals HDD-Fallback, sonst 507 | v1 |
| `ram` | Autoritative Daten in replizierbaren RAM-Pools; keine beliebige Verdrängung, jede Kopie lebt solange ihr Prozess. Lokaler Neustart leert die Kopie, lebende Peers restaurieren sie. | v1 |
| `cache` | Best-effort-Objekte; STQR darf jederzeit Objekte verlieren/verdrängen, auch ohne Neustart. | für spätere Version reserviert |

**RAM ist kein READ_CACHE:** Ein RAM-Bucket hat RAM als autoritativen Basisspeicher, z. B. für Spielezustand oder Anwendungscaches mit prozesslanger Lebensdauer. `READ_CACHE`/RAMCACHE bleibt eine zusätzliche entbehrliche Beschleunigung für andere Buckets und zählt nie zur zugesagten Redundanz. CACHE ist eine eigene Bucket-Semantik, kein Alias für zusätzliche Read-Replikate. In v1 wird die Aktivierung von CACHE mit 501 abgelehnt; es gibt keine stillschweigende Umdeutung zu RAM.

### 8.1.1 RAM-Buckets und Prozesslebensdauer

- Der Daemon besitzt einen konfigurierten `ram_bytes`-Pool neben `ramcache_bytes`. Dieser wird in Statistiken/Admission als RAM-Volume mit ID und tatsächlichen allokierten Speicherbytes einschließlich Index, Arena und Bufferreserven geführt, hat aber keinen persistenten Volumeheader. Ein Neustart baut einen leeren Pool auf; Bucketkonfiguration/ACL/Placement im Kontrolljournal bleiben erhalten.
- **RAM verwendet dieselbe Replikationspolicy wie HDD/SSD.** Bei `replicas>1` werden alle erforderlichen RAM-Kopien vor ACK aktualisiert; Persistenz besteht jeweils nur für deren Prozesslaufzeit. Nach Neustart einer Node ist ihre lokale Kopie leer und wird vor erneuter Aktivierung **von den noch lebenden gültigen RAM-Replikaten rekonstruiert**, einschließlich Versionen, Append-Offsets, Tombstones und Dedupe-Status. Sie darf nicht vor dem Restore leere/veraltete Daten als autoritativ ausliefern. Der ausgefallene Prozess wird weiterhin nicht automatisch aus der Membership entfernt.
- Während der Prozess lebt, gelten dieselben atomaren GET/PUT/Range/APPEND/TRUNC/CAS- und Dedupe-Regeln wie bei persistenten Objekten. Keine automatische Eviction: Bei ausgeschöpftem RAM-/Quota-Budget gibt es 507. Erfolgs-ACK bedeutet Aufnahme in den autoritativen RAM-Zustand, **keinen Disk-Flush oder Wiederanlauf-Durability**. SYNC_BARRIER ordnet RAM-Operationen, macht sie aber nicht persistent.
- Jede RAM-Range trägt eine gemeinsame `runtime_id` ihrer zusammengehörigen Replica-Versionen, **nicht** die BootID eines einzelnen Prozesses. Bei Wiederherstellung aus lebenden Replikaten bleibt diese ID erhalten. Erst wenn alle erforderlichen Mitglieder ihren Zustand gemeldet haben und keine gültige RAM-Kopie mehr vorhanden ist (bzw. nach explizit freigegebenem Verlust), beginnt eine neue leere Runtime per geordneter Kontrollentscheidung. Bei einer Einzelkopie genügt die eigene entsprechende Verlustfeststellung. Nach vollständigem Cluster-Neustart sind alle RAM-Inhalte leer; Bucket-/Placementkonfiguration bleibt erhalten.
- Clientrequests können runtime_id=0 für „noch unbekannt“ senden; nach Lernen müssen sie die Runtime-ID mitführen. Retries aus einer früheren, vollständig verlorenen Runtime geben 410/RUNTIME_RESET samt aktuellem Map-Patch zurück, statt eine alte Mutation erneut auszuführen. Bei 0 und unbekanntem ursprünglichem Outcome besteht keine Garantie über vollständigen RAM-Verlust hinweg. Es gibt keine diskpersistente RAM-Payload-/Dedupe-Kopie; ein noch lebendes Replikat ist die Recovery-Quelle.
- Ein **DRAIN** überträgt lebende RAM-Objekte und Dedupe an das Ziel, bevor der Source endet; die gemeinsame Runtime-ID bleibt erhalten. **SHORT** verliert nur die lokale RAM-Kopie, die nach Wiederkehr aus überlebenden Replikaten restauriert wird. Ein kompletter **CLUSTER**-Neustart verliert alle RAM-Inhalte. Während benötigte Peers fehlen oder Restore läuft, warten betroffene Operationen; erst nach Restore bzw. bestätigtem Runtime-Reset darf die Node wieder autoritativ antworten.
- Guaranteed-/Absolute-Quota verwenden dieselben Regeln, reservieren bei RAM aber physische RAM-Pool-Kapazität einschließlich Metadatenaufschlag. Disk-Platz ist kein Ersatz für RAM-Garantien. Ein HDD-/SSD-Bucket fällt niemals still auf RAM/CACHE zurück und umgekehrt. OOM des Prozesses ist ein Prozessausfall, keine erlaubte Eviction-Strategie für RAM.


### 8.2 Live Hinzufügen/Entfernen

1. `VOLUME_ADD` über Dashboard/HTTP/WebSocket validiert Pfad/Device und Größe. Fehlt ein gültiger STQR-Header, **formatiert der Daemon das ausdrücklich hinzugefügte Ziel automatisch**, legt Header/Index/Segmente an und speichert die Volume-Konfiguration; kein separater Format-Aufruf. Ein gültiger Header wird gemountet bzw. seine Cluster-/Volume-Zugehörigkeit geprüft. Bei einem bereits konfigurierten Volume mit beschädigtem Header erfolgt Recovery/Fehler statt automatischer Neuformatierung beim Neustart. Die Autorisierung zum Hinzufügen gilt für genau den benannten Pfad.
2. Neues persistentes Volume erscheint zunächst als `PENDING`; **erst in der nächsten Placement-Generation** wird es Ziel für neue Range-Placements.
3. `VOLUME_REMOVE` markiert `DRAINING`; **im nächsten Generationsplan** erfolgt die reguläre Entleerung. Ein physischer Defekt muss sofort aus dem I/O-Pfad genommen werden.
4. `UNMOUNT_COMPLETE`/`DETACH_COMPLETE` nur, wenn keine benötigten durable Kopien, laufenden Flushes oder autoritativen Ranges mehr auf dem Volume liegen.
5. Volumes können per Pfad/Dateiname unabhängig von Node-IDs konfiguriert werden. Bei Remount wird die Volume-ID aus dem Header geprüft, um Verwechslungen zu verhindern.

### 8.2.1 Anlegen im Dashboard und Library-Verwaltung

- **Größenwahl:** Der Slider verwendet feste diskrete Stufen `1M, 2M, …, 9M, 10M, 20M, …, 90M, 100M, 200M, …`, entsprechend auch K/G/T/P. K/M/G/T/P stehen für 1024er-Potenzen. Seine Position ist ein Stufenindex; Ziehen verändert niemals die Skala/Obergrenze. Texteingabe und Slider sind in beide Richtungen gebunden, das Größenfeld zeigt kompakte Einheiten. Auch eine gültige individuelle Texteingabe bekommt eine exakte Sliderposition. Minimum bleibt 256K; als letzter Punkt ist die exakte auf Volume-Seitengröße abgerundete Obergrenze erreichbar.
- Bei neuen Datei-Volumes ist die Obergrenze der aktuell für den Benutzer verfügbare Platz auf dem Dateisystem von `VOLUMES_DIR` (`Statfs.Bavail`, wie `df`, keine für root reservierten Blöcke). Bei RAM gilt `MemAvailable`; ein ausdrücklich positiv konfiguriertes RAM-Budget begrenzt zusätzlich den noch nicht vergebenen Anteil. `ram_bytes=0` nutzt automatisch den verfügbaren System-RAM. Der Daemon liefert diese Werte über `VOLUME_CAPACITY_GET` und prüft sie beim Anlegen erneut; Überschreitung gibt 507. Blockdevices nutzen stets die vollständige vorhandene Größe und haben keinen Größenregler. Bestehende Datei-Volumes sind ebenfalls nicht über diesen Regler veränderbar.

- **Kapazitätsänderungen:** Reguläre Dateien und RAM-Volumes können über die explizite Library-Verwaltungsoperation `Volume.Grow(sizeBytes)` wachsen; das Admin-Dateivolume verwendet dies automatisch bei Platzbedarf. Keine implizite Vergrößerung normaler bestehender Dateien beim Hinzufügen und kein Truncate/Grow für Raw-Blockdevices. Nach einer externen Vergrößerung (z. B. eines LVM-LV) liest `VOLUME_RESCAN` die aktuelle Kernel-Kapazität des bereits eingebundenen Devices erneut und übernimmt zusätzlichen Platz durch `Volume.Rescan()` ins Volume-Layout. Das Dashboard bietet für jedes aktive Volume **Vergrößern**. Datei- und RAM-Volumes verwenden die gleichen abgestuften, bidirektional gebundenen Größenregler: Minimum ist die bisherige Größe, Maximum **bisherige Größe + aktuell freier Platz** (Dateisystem bzw. RAM, zusätzlich begrenzt durch ein konfiguriertes RAM-Budget). Die Grenzen werden bei der Durchführung erneut geprüft. Blockdevices haben keinen Regler; sie übernehmen stets die volle aktuelle physische Device-Größe. Nur das Admin-Dateivolume wächst automatisch; normale Volumes wachsen ausschließlich auf ausdrückliche Anforderung. Es gibt keinen Schalter für automatisches Wachstum normaler Dateien. Sie ändert weder die LV-Größe selbst noch die Partitionstabelle; Schrumpfen wird abgewiesen. Neue Backend-Bereiche werden atomar in den Freiraumbaum aufgenommen; bestehende Objekte und Baumseiten werden beim Wachsen nicht vollständig kopiert. Ein größerer Backend-Umfang allein ändert beim Open noch nicht die committed Volume-Kapazität.

- Ein Admin darf im Dashboard jederzeit neue Volumes anlegen, einen **Namen** vergeben und die Größe per Schieberegler oder Eingabe aus Zahl und Einheit wählen, z. B. `50M`/`50m`. Die Umrechnung der UI-Eingabe in Bytes ist Aufgabe der späteren Dashboard-/Server-Schicht; die Volume-Library nimmt ausschließlich Bytegrößen entgegen. Speicherklasse HDD/SSD/RAM ist in der UI einstellbar; bei Blockdevices soll sie soweit möglich über Linux-Geräteinformationen automatisch vorbelegt und vom Admin korrigierbar sein.
- `VOLUMES_DIR` ist das Datenverzeichnis, Standard **`volumes/`** relativ zum Arbeitsverzeichnis. Es wird angelegt und vollständig in `.gitignore` ausgeschlossen. Go-Library-Quellcode liegt deshalb im separaten **`volume/`**-Package, nicht im ignorierten Verzeichnis.
- Datei-Volumes liegen unter `VOLUMES_DIR/<name>`. Zulässig sind einfache Dateinamen ohne Pfadtraversal; keine implizite Dateiendung. Existiert die Datei noch nicht, wird sie in gewünschter Größe angelegt und formatiert. Existierende Dateien werden nicht still vergrößert/verkleinert; gültige Header werden geöffnet, ein ausdrücklich hinzugefügtes unformatiertes Ziel kann gemäß §8.2 formatiert werden.
- Alternativ kann der Admin aus den Blockdevices des Systems auswählen: physische Disks/Partitionen und LVM-/Device-Mapper-Volumes. **Gemountete Devices dürfen nicht geöffnet/formatiert werden**, auch nicht über einen anderen Pfad/Alias. Identität und Mountprüfung erfolgen anhand Major/Minor und `/proc/self/mountinfo`, bei Disks auch für gemountete Partitionen und bei gemounteten abhängigen Device-Mapper-/LVM-Geräten. Das spätere Dashboard stellt die Auswahl bereit. Der Library-Konstruktor prüft für den tatsächlich übergebenen Devicepfad den Mount-/Exklusivzustand; es gibt keine UI oder CLI in der Library.
- Der Library-Struct `Volume` hält Volume-ID, Name, Backend/Klasse, Größe, Zustand, offenen I/O-/Recovery-Stand und physische Statistiken. Eine lokale Verwaltung unterstützt Add/Open, Pending/Active, Draining, Sync und kontrolliertes Close/Detach. Die Cluster-/Dashboard-Schicht entscheidet später über Placement und die sichere Übergabe; die Library nimmt diese nicht vorweg.
- UI-Größeneingabe: Suffixe K/M/G/T und k/m/g/t können ohne Beachtung der Groß-/Kleinschreibung eingegeben werden. Die Umrechnung ist kein Bestandteil der Volume-Library. Der Konstruktor erhält Dateiname, optional benötigte Neuanlagegröße **in Bytes** sowie HDD-/SSD-/RAM-Klasse. Vorhandene formatierte Volumes übernehmen ihre gespeicherten Werte; Raw-Devices behalten ihre physische Größe.

### 8.2.2 Geräte-/Dateiauflistung für die spätere Admin-API

`volume.ListBlockdevices()` liefert typisierte exportierte Structs für alle verwendbaren Gerätepfade (Disks, Partitionen, LVM/Device-Mapper) und ungeclaimte reguläre Dateien in `VOLUMES_DIR`. JSON-Marshalling erfolgt später in der Admin-Schicht; die Library liefert bereits JSON-Tags für `path`, `size_bytes`, `type`, `class`, `class_detected` und optionale `aliases`. Gemountete, als Swap/Loop genutzte oder bereits geclaimte Ziele werden ausgeschlossen. Der Konstruktor prüft den konkreten Pfad erneut; Linux-Blockdevices erhalten zusätzlich einen exklusiven Kernel-Claim. Größen in der Library sind immer Bytes, die Texteingabe bleibt reine UI-Aufgabe.

### 8.2.3 Gerettete Volumes nach dauerhaftem Node-Ausfall

Die Ersatznode behält ihre eigene neue Node-ID. Mehrere laufende Prozesse mit derselben Node-ID sind nicht zulässig. Der Admin bestätigt vor der Übernahme die dauerhafte Stilllegung beziehungsweise Netztrennung der alten Node (externes Fencing). Ein unbekannter Verbindungszustand allein berechtigt niemals zur Übernahme.

1. `NODE_RECOVERY_BEGIN` entfernt die gefencete Node aus der Membership und bewahrt deren bisherige persistente Range-Zuständigkeiten als Recovery-Ursprünge im replizierten Systemzustand. Diese Ranges werden `HOLD` (State 4): Reads und Writes antworten 503, auch LIST liefert keine unvollständige Inventur. Der Vorgang akzeptiert **keinen Datenverlust**. Andere Ranges bleiben nutzbar; eine Ersatznode kann anschließend regulär beitreten. RAM-Inhalte werden durch ausgebaute Platten nicht wiederhergestellt.
2. `VOLUME_RECOVERY_STAGE` öffnet ausschließlich einen bereits formatierten, exklusiv verfügbaren Datenträger desselben Clusters. Es wird weder angelegt noch formatiert noch eine neue Node-ID eingetragen. Die Vormerkung steht nur in der lokalen Node-Konfiguration (`recovery_volumes`); ihr Inhalt ist für Clients unsichtbar. `VOLUME_RECOVERY_RELEASE` gibt eine solche Vormerkung ohne Übernahme frei.
3. Auf jedem Datenvolume liegt ein lokaler, checksummierter Verwaltungsdatensatz: Cluster-/Node-/Volume-ID, Bucket-/Range-Zuständigkeit, Owner-Epoch, Aktiv-/FENCE-Status und vollständige Volume-Gruppe für ungebundene Ranges. Der Header enthält dafür Wurzel und Länge. Änderungen der Volume-Gruppe müssen vor dem nächsten Mutations-ACK auf **allen** beteiligten Volumes persistieren. Ein Source-FENCE entwertet diese Nachweise vor seinem lokalen FENCE-/READY-Beleg. Fehlende, widersprüchliche oder noch gefencete Nachweise ergeben 409; die Implementierung rät keinen Stand einer unterbrochenen Migration.
4. `VOLUME_RECOVERY_COMMIT` prüft die vollständigen Gruppen der ausgewählten Volumes gegen die bewahrte Herkunft, aktuelle Placement-Groups, Speicherklassen und Quotas. Eine fehlende Platte wird niemals als leer angenommen. Alle aktuellen Mitglieder bestätigen den identischen Kontrollentscheid; die Zielnode liefert ihren READY-Nachweis zuerst. Fehlende Teilnehmer führen weiterhin zum Warten. Ein noch unvorbereiteter Übernahmeaufbau kann abgebrochen werden; ein verbindlicher COMMIT wird beim Wiederanlauf vollendet.
5. Die Übernahme ändert die Owner-Epoch und führt die Map über eine persistente Kontrollentscheidung zusammen, ohne eine neue Placement-Generation oder Payload-Kopie abzuwarten. Erst nach COMMIT werden Header-Node-ID und Volume-Nachweise in **einer** lokalen Redo-Transaktion aktualisiert und die lokale Konfiguration gespeichert. Versionsstände, Tombstones und Request-ID-Belege bleiben erhalten. APPLIED folgt erst nach verfügbarer Aktivierung. Nicht übernommene Bereiche bleiben HOLD; frühere LOST-Bereiche bleiben auch nach Rettung LOST, damit unbekannte Abwesenheit weiterhin 410 ergibt.
6. Gerettete Volumes bleiben für fremde, ungebundene Ranges und neue Migrationsziele gesperrt. Nur ihre übernommenen Bereiche verwenden sie; alte fremde Objektkopien dürfen keine neueren Daten überlagern. Bei einem späteren Drain werden diese Bereiche regulär migriert; erst wenn keine aktive Zuständigkeit und kein offener Recovery-Ursprung die Platte benötigt, dürfen verbliebene alte Kopien entfernt werden.

Das Dashboard bietet **Node ersetzen** mit Fencing-Bestätigung sowie **Gerettete Volumes** je erreichbarer Node zum Vormerken, Freigeben und gemeinsamen Übernehmen. Die Bedienung verwendet dieselben binären Admin-Nachrichten, auch über `NODE_ADMIN` zu anderen Nodes. `--connect` bleibt ein Bootstrap-Helfer; alte Node-Konfiguration, Admin-Volume und private Kontrolljournale sind für die normale Rettung eines vollständig nachgewiesenen Datenvolume-Satzes nicht erforderlich. Ein Cluster ohne erhaltenen Systemzustand ist dadurch nicht automatisch rekonstruierbar.

**Nachgewiesen abgesagte Migration:** Ein gespeicherter Source-FENCE darf bei der Rettung genau dann als aufgelöst gelten, wenn das lebende Ziel derselben Plan-/Attempt-ID niemals Target-READY veröffentlicht und unter der gebundenen Recovery-Ausschlussrunde eine dauerhafte Absage gespeichert hat. Nach ALL-Reservierung und Abgleich der Übergaben werden Plan und Ziel-Absagebeleg kanonisch in `VolumeRecoveries[].CancelledMigrations` aufgenommen; jedes betroffene Ziel prüft seinen eigenen Journalbeleg vor READY. Diese Nachweise überleben den Koordinator-Neustart vor READY, werden nach Commit nicht nachträglich geändert und gelten nicht für andere Attempts oder Ranges. Versiegelte/committete Übergaben bleiben beim regulären Wiederaufnahme-/Promotionspfad. Ohne eindeutigen Zielnachweis bleibt es bei 409. Die Volume-Gruppe muss weiterhin vollständig übereinstimmen. HELLO-Capability **1024** kennzeichnet die Erweiterung; Recovery setzt sie bei allen Überlebenden voraus. Enthält der Elternzustand solche Nachweise, wird ein inkompatibler neuer Peer vor Bindung einer Beitrittsrunde zurückgestellt. `FORCE_SCOPES` ergänzt nur für die passende Recovery-Runde ein optionales `Cancellation:Proof`; normale FORCE-Berichte behalten ihr Format.

Volume-Format **3** ergänzt die bestehende Formatfamilie `STQRVOL2` um Verwaltungswurzel/-länge bei Header-Offset 160/168 (je `u64`). Verwaltungsseiten sind 4 KiB groß, tragen Magic `STQRMET1`, Volume-ID, Folgezeiger, Nutzlänge und CRC32C; sie zählen zu physischen Metadaten, niemals zu Client-Objekten oder logischer Bucket-Nutzung. Format-2-Volumes bleiben lesbar und werden bei der nächsten Transaktion auf Format 3 geschrieben. Ohne zuvor erzeugte Herkunftsnachweise ist eine journalunabhängige Rettung nicht möglich. Alte Format-2-Binaries müssen Format 3 ablehnen; kein Downgrade nach dem Upgrade.

### 8.3 Read-only Memory Mapping der Volumes

- Native Linux-Datei- und Raw-Blockdevice-Volumes werden vollständig als **read-only `MAP_SHARED`** in den virtuellen Adressraum eingebunden. Die Seiten bleiben demand-paged: kein `MAP_POPULATE`, kein vollständiges Vorladen des Volumes und kein obligatorisches RAM-Verzeichnis aller Objekte. Punktabfragen und Bereichsläufe des Objekt-/Request-B+-Trees suchen direkt in validierten kodierten Seiten; nur verändernde Algorithmen benötigen eigene dekodierte Knoten. Die bestehenden Metadaten-Caches bleiben begrenzt.
- Der Schreibpfad verwendet weiterhin kontrollierte positionierte Writes, Redo-WAL und `fdatasync`/Flush. Das Mapping wird nicht beschreibbar gemacht und ersetzt keine Persistenzbarriere. Sektor-/Page-Alignment beim Schreiben auf Blockdevices bleibt erhalten. Ein Mapping-Fehler ist kein Anlass, ein gültiges vorhandenes Volume neu zu formatieren.
- Sichtbare private/Staging-, Accepted- und laufende Fence-Seiten haben Vorrang vor dem physischen Mapping. Ein Leser darf während des außerhalb des Metadaten-Mutex arbeitenden Checkpoints keine älteren oder halb überschriebenen Bytes aus dem Mapping übernehmen. Der Fence pinnt seine bereits veröffentlichten RAM-Seiten unveränderlich; Abschluss und Zustandsveröffentlichung erfolgen kurz unter dem Metadaten-Mutex.
- Aktive Methodenaufrufe und explizite Pins auf Lesezustände beziehungsweise Mapping-Bereiche verhindern vorzeitiges Remap/Unmap durch `Grow`, `Rescan`, `Shrink` und `Close`. Ein lediglich geöffnetes, gerade unbenutztes Handle hält keinen Volume-Mutex und schützt keine separat am Backend geliehenen Slices. Vergrößern bildet zuerst die neue physische Kapazität ab; bei Mapping-Fehler bleibt das bisherige Mapping gültig. Internes Verkleinern entfernt das alte Mapping vor dem Truncate. Externes Truncation/Umhängen eines aktiven Backends verletzt die exklusive Eigentümerschaft.
- RAM-Volumes verleihen ihre vorhandenen sparsamen RAM-Seiten direkt. Eigene `VolumeIO`-Provider und nicht unterstützte Plattformen behalten einen begrenzten, ausgerichteten ReadAt-Fallback; dieser wird nicht als kopierfreier Mapping-Zugriff ausgegeben.
- `ReadOps`/`ReadBytes` messen positionierte Backend-Reads; `ViewReadOps`/`ViewReadBytes` erfassen davon getrennt Zugriffe über mmap bzw. RAM-Views. **Keine der Größen misst tatsächliche OS-Pagefaults oder Festplattenzugriffe.** Die bestehenden Wire-Felder `PhysicalReadBytes`/`PhysicalWriteBytes` behalten aus Kompatibilitätsgründen ihren Namen, bedeuten aber **Speicherzugriffsbytes** statt tatsächlicher Datenträger-I/O. Für Volume-/Node-Leseraten werden positionierte `ReadBytes` und getrennte `ViewReadBytes` genau einmal addiert; die Anzeige benennt RAM/mmap, Metadaten und Migration ausdrücklich. Auch ausgehängte Volumes behalten dieselbe Zählweise in der Node-Historie. Backend-Operationszähler bleiben getrennt von Objektoperationen. Die logischen Bucket-/User-Zähler erfassen weiterhin die ausgelieferten Nutzdaten; das Wirelayout bleibt unverändert.

### 8.3.1 Software Contract der Volume-Library

- Ein Volume gehört exklusiv einer Node. Kein paralleles Mounten derselben Datei/des gleichen Devices durch mehrere Nodes/Prozesse oder zwei Instanzen; der Konstruktor nutzt zusätzlich eine exklusive lokale Sperre. Linux-gemountete Blockdevices sind ausgeschlossen. Der Vertrag wird in den Go-Kommentaren direkt am Volume-Typ und den Konstruktoren dokumentiert.
- `volume/Volume.go` stellt `Volume`, Konstruktoren und die lokale Verwaltung bereit. Dateiname, Bytegröße bei nötiger Neuanlage und Speicherklasse genügen. Ein fehlendes oder ausdrücklich geöffnetes unformatiertes Ziel wird automatisch angelegt/formatiert; ein gültiges Format wird geöffnet. Von einer bereits gültigen Volume-Identität erkannte Journal-/Payloadkorruption ist ein Recovery-Fehler, kein Anlass zum stillen Löschen.
- Das Backend ist I/O-bound. Ein einziger prozessweiter Pool aus 1024 auf Cache-Line-Größe aufgefüllten privaten `sync.RWMutex`-Stripes serialisiert Objektzugriffe in Server und Volume-Library. Der Index ist `(last64(objectID) ^ last64(bucketID)) & 1023`; die letzten Wörter werden als Big-Endian-Zahlen interpretiert. Damit bleibt die Zuordnung bei Migration unverändert. Lesen verwendet den gemeinsamen, Ändern den exklusiven Stripe. Kollisionen kosten ausschließlich Wartezeit. Alle Objektpfade einschließlich Replica-Apply, Recompression, Relocation und integriertem S3 verwenden denselben Pool; rekursives Sperren desselben Stripe ist verboten. Mehrschlüsseloperationen deduplizieren ihre Stripes und sperren aufsteigend; ein exklusiver Bedarf gewinnt bei Kollision. Spätere Erweiterungen dürfen ausschließlich per `TryLock` mit Freigabe und Wiederholung bei Konflikt erfolgen.
- `maxram` ist ein clusterweit replizierter **Prozentwert**, kein Bytewert. Standard ist 25 %, zulässig sind höchstens 50 % des physischen RAMs der jeweiligen Node. Das daraus berechnete Arbeitsbudget beträgt mindestens **16 MiB**, ohne die 50-%-Grenze zu überschreiten; eine Node, die dieses Minimum nicht bereitstellen kann, weist die Konfiguration ab. Der gemeinsame RAM-Broker umfasst Payload-/Nachrichtenpuffer, Retained Pages und deren Verwaltungsdaten, Reservierungen und eingebettete Client-Libraries. Pro Verbindung gilt höchstens `min(effektives Node-Budget, 10 % des Node-RAMs)`. Erschöpfung erzeugt Backpressure oder wiederholbare Ressourcenfehler, niemals einen ungeforderten Sync. Schreibzugriffe unter 8 MiB werden nicht mit einem budgetbedingten 413 abgewiesen. Das Dashboard stellt den Prozentwert ein und zeigt zusätzlich das effektive Bytebudget der jeweiligen Node an. Das Manifest-Feld gehört zur Peer-Protokollversion 6. Die ALL-Mitglieder-Validierung verhindert die Veröffentlichung eines Verwaltungsimages, das ein erforderliches Mitglied nicht lesen kann; ältere Nodes werden als veraltet angezeigt. Kompatible Objektoperationen bleiben zulässig.
- Der private Volume-Mutex schützt ausschließlich kurze Metadatenphasen: Allokationsreservierung, Index-/WAL-Verknüpfung und Veröffentlichung des neuen Root-Zustands. Payload-I/O, CRC, Kompression, Netzwerktransfers und Persistenzbarrieren laufen außerhalb dieses Mutex. Sperrreihenfolge ist Objekt-Stripe vor Volume-Mutex, niemals umgekehrt. Unabhängige Objekt-Stripes dürfen ihre Transfers gleichzeitig ausführen. Der Stripe ist kein Ersatz für einen während des gesamten Transfers gehaltenen Volume-Mutex.
- Leser pinnen einen atomar veröffentlichten, unveränderlichen Root-/Superblock-Zustand und durchsuchen ihn ohne Volume-Mutex. Pins sichern die Lebensdauer von Metadaten, Payload-Reservierungen und Mapping; freigegebene Bereiche dürfen erst nach dem letzten nachweisbaren Nutzer wiederverwendet werden. Ein Pin allein ersetzt keine Serialisierung von Objektänderungen. Ein PUT reserviert kurz unter dem Volume-Mutex im dauerhaften Freispeicherbild freie, in der aktuellen Gruppe unberührte Bereiche, schreibt dort ohne Lock und ohne Sync direkt die Payload und veröffentlicht sie anschließend unter Objekt-Stripe plus Volume-Mutex. Nicht veröffentlichte Reservierungen sind nach Abbruch oder Crash wieder frei.
- Das reine Warten auf Replikat-ACKs benötigt weder Objekt-Stripe noch Volume-Mutex. Vor Freigabe des Stripe muss der Transfer seinen unveränderlichen Lesestand beziehungsweise seine Reservierung pinnen. Validierung und Veröffentlichung erfolgen wieder unter dem Objekt-Stripe; die Reihenfolge gleichzeitiger Operationen desselben Objekts muss erhalten bleiben, sodass eine verspätete ältere Fertigstellung keinen neueren Stand überschreibt. Timeout bedeutet nicht „nicht ausgeführt“; Retry-/Dedupe-Belege bleiben maßgeblich. Eine Implementierung darf deshalb nicht bloß den bisherigen Lock entfernen und ACK-Callbacks ungeordnet veröffentlichen.
- Ein direkter GET verleiht mmap-Bereiche an den Socket und hält den gemeinsamen Objekt-Stripe nur für den jeweils zugreifenden Sendeabschnitt. Warten auf Client-Backpressure erfolgt zwischen Abschnitten ohne Stripe und ohne Volume-Mutex. Nach Wiedererwerb wird vor Fortsetzung geprüft, ob das Objekt geändert wurde; andernfalls erfolgt ein wiederholbarer Abbruch statt einer erfolgreich gemeldeten Mischung. Die Sendeschleife berücksichtigt Frame-Overhead und partielle nichtblockierende Writes; `SIOCOUTQ` allein garantiert keinen nichtblockierenden nachfolgenden Write. Passt das Objekt in einen Abschnitt, bleibt seine Ausgabe atomar gegenüber Objektänderungen.
- `Volume.Stat(key)` bleibt eine eigenständige allgemeine Metadatenabfrage. `Volume.Open(write bool)` liefert eine Handle-Berechtigung für einzelne Leseoperationen beziehungsweise erlaubte Mutationen, keinen beim Öffnen fixierten Snapshot und keinen über die gesamte Handle-Lebensdauer gehaltenen Volume-Mutex. Der Aufrufer setzt sofort `defer handle.Close()`; `CopyTo` darf mehrfach aufgerufen werden und schließt das Handle weder bei Erfolg noch bei Fehler/Panic. Ein Write-Handle bietet zusätzlich einzelne atomare Mutationen. Handle und Volume dürfen nicht kopiert werden; Callback-Reentry in Handle/Volume ist verboten.
- Eine Folge wie `Stat` und danach `CopyTo` ist ohne zusätzlichen Objekt-Guard keine atomare gemeinsame Beobachtung. `Volume.PinRead` beziehungsweise `PinReadChecked` liefert dafür eine explizit mit `Close` freizugebende unveränderliche Lesesicht; deren Lebensdauer ist unabhängig vom ursprünglichen Handle. Die Bedingungen, Metadaten und Payload einer solchen Sicht stammen aus demselben veröffentlichten Zustand. Mehrfaches Lesen aus dem Pin darf weder durch spätere Writes noch durch Speicherwiederverwendung gemischt werden.
- Die Library benötigt Go ≥ 1.24. `runtime.AddCleanup` registriert für vergessene Handles die Freigabe über einen getrennten, nicht auf das Handle zurückverweisenden Lease-Zustand. `Close` entfernt das Cleanup und gibt Pins/Reservierungen synchron genau einmal frei; paralleles Close wartet auf laufende Handle-Operationen. `runtime.KeepAlive` verhindert vorzeitige Freigabe während aktiver Operationen. Cleanup ist eine Absicherung, keine zeitliche/absolute Freigabegarantie der Go-Runtime; explizites `defer Close()` gehört zum Software Contract.
- Die Objekt-API ist ausschließlich am Handle angesiedelt; auf `Volume` gibt es keine zweite, automatisch sperrende Variante von GET/PUT/APPEND/TRUNC/CAS oder `CopyTo`. Read- und Write-Handles bieten `Stat`, `Get`, `GetRange`, `ReadAt`, `WithReadView`, `CopyTo`, `Extents`, `Scan`, `OperationStatus` und `ScanRequests`. Nur Write-Handles bieten zusätzlich die Mutationen (einschließlich Reader-Varianten), `Recompress`, `Restore`, `Repair`, `RestoreRequest`, `ForgetRequest` und `SyncThrough`. Ein Read-Handle weist diese mit `ErrReadOnly` ab. `Volume` behält die eigenständige allgemeine `Stat`-Abfrage sowie Volume-Verwaltung, Sync, Checkpoint, Compaction, Scrub und vollständigen Export/Import mit eigener Sperrverwaltung; diese Aufrufe finden außerhalb offener Handle-Sessions statt. `Handle.Close` beendet die Session, `Volume.Close` schließt das Backend.
- `Handle.WithReadView(key, offset, length, callback)` verleiht innerhalb des Callbacks geprüfte, **nur lesbare** Segmente. RAW-Daten referenzieren mmap-/RAM-Seiten; Sparse-Lücken werden als Nullbereiche ohne Payload-Puffer angegeben. Komprimierte Chunks werden bei Bedarf begrenzt dekodiert. Slices dürfen weder verändert noch nach Callback-Ende behalten werden. Der aktive Methodenaufruf verhindert paralleles Handle-Close und vorzeitiges Runtime-Cleanup. Callback-Reentry in Handle/Volume ist verboten. Ein View-Bereich ist nach EOF-Clipping auf `MaxBufferedRead` begrenzt; `CopyTo` streamt auch größere Objekte in begrenzten Views und verlangt keine Ganzobjekt-Allokation. `Get`/`GetRange` liefern weiterhin eigene veränderbare Kopien. Diese Strategie verändert weder Objekt-IDs noch das Volume-Format.
- Index/Metadaten werden für schnellen Zugriff im RAM gecacht. Bei vielen kleinen Objekten wird ein **begrenzter Cache plus On-Volume-Index** verwendet; Lookup/Recovery dürfen keinen unbegrenzten Vollindex oder sämtliche Payloads in RAM verlangen. Der konkrete Library-Stand dokumentiert Cachegrenzen, Disk-Fallback, Checkpoint/Compaction und deren Tests.

### 8.3.2 Verfügbarkeit während der Wiederherstellung

Vor dem HTTP-Start werden Identität, WAL, System-Konfiguration sowie Membership-,
Placement- und Range-Journale einschließlich Source-Fences und Target-Aktivierungen
validiert. Danach stehen Authentifizierung, Dashboard, Konfiguration, Statistiken
und GET auf eindeutig autoritativen Ranges bereits zur Verfügung. Ein fehlender
Aggregat-Checkpoint löst höchstens einen Hintergrundlauf mit begrenzten Caches
unter Read-Locks aus; er verschiebt den Listener nicht hinter einen Objektzensus.
Ein abgeleiteter, exakt an Volume-Checkpoint und Ownership-Prädikat gebundener
Zähler-Cache enthält nur Aggregate pro Bucket, keine Objektverzeichnisse.

Bis Zähler, Import-Reserven und lokale Recovery vollständig rekonstruiert sind,
bedeutet fehlender Verbrauch **unbekannt**, niemals null oder freies Kontingent.
Schreibende Requests und Kapazitäts-/Placement-Änderungen erhalten vor einem
Write-Lock HTTP-/Protokollstatus 503. Migration, Rebalancing und schreibende
Housekeeping-Worker starten erst danach. Die Node meldet vorübergehend den
Laufzeitzustand pausiert mit Reason-Bit 10 (Speicher-Wiederherstellung); daraus
folgt weder ein persistierter Drain noch eine Membership-Änderung. Dashboard und
Leser dürfen nicht hinter einem wartenden Cold-Startup-Writer blockiert werden.

### 8.4 VolumeIO

```go
type VolumeIO interface {
    ReadAt(p []byte, off int64) (int, error)
    WriteAt(p []byte, off int64) (int, error)
    Sync() error
    Size() (int64, error)
    Close() error
}
```

Ein `VolumeManager` führt separat Device-Fähigkeiten, Mindest-Alignment, Cache-/Flush-Fähigkeit, Class, SMART/Health und Lifecycle-Status.

---

## 9. Eigenes On-Disk-Format und Append-Arenen

### 9.1 Grundprinzip

Ein persistentes HDD-/SSD-Volume besitzt **Superblocks/Header, persistente Index-/Checkpoint-Daten und append-orientierte Payload-Segmente**. Kleine Objekte werden nicht als einzelne OS-Dateien angelegt. Der lokale Objektindex ist nach `(bucket_id, object_id)` geordnet; für Migrationen sind geordnete Range-Scans möglich.

```text
+----------------------+  Volume start
| Superblock A         |
| Superblock B         |  alternierende/generationierte Header
+----------------------+
| Checkpoint Directory |
+----------------------+
| Index Snapshots      |  ggf. mehrere Generationen
+----------------------+
| Append Data Segment  |  Objekt-Records, Deletes, Append-Records
| Append Data Segment  |
| ...                  |
+----------------------+
| Reclaimable Segments |  nach Compaction wiederverwendbar
+----------------------+
```

Dies ist die **logische** Struktur; Segmente und Checkpoints müssen nicht zwingend physisch zusammenhängende Bereiche bilden.

### 9.2 Superblock

- Magic `STQR`, Formatversion, Byte-Order, Cluster-ID, 128-Bit-Volume-ID, Node-ID (oder explizite Transfer-/Adoptionskennung), Storage-Class, physische Größe, Alignment, Checkpoint-/Log-Root, monotone Superblock-Generation, Checksummen.
- Redundante Superblocks mit prüfbarer Generation und CRC/Hash zur Crash-Recovery.
- Cluster-/Volume-ID verhindern unabsichtliche Reinitialisierung oder das gleichzeitige Mounten derselben Volume-Identität auf mehreren Nodes.

### 9.3 Record-Formate

```text
RecordHeader:
  record_type {PUT, PUT_RANGE, APPEND, TRUNC, CAS, DELETE, CHECKPOINT, ...}
  bucket_id
  object_hash
  request_id / transaction_id / journal_position
  object_compression / codec_version / layout_version
  extent_kind {DATA, ZERO}
  logical_extent_length / stored_payload_length
  payload_length
  logical_offset / new_logical_length (opcode-spezifisch)
  flags
  header_checksum
Payload:
  bytes
RecordTrailer:
  payload_checksum
  commit/record-validation marker
```

V1 journalisiert `PUT`/`PUT_RANGE`/`TRUNC`/`CAS`/`DELETE` als atomare Änderungen des aktuellen Objektzustands. Ein Record trägt eine Storage-Formatkennung und eine Transaktions-/Journalzuordnung, keine Objektinhaltsversion. Ein logisches Objekt kann beliebig viele Records/Extents umfassen; Record-, Segment- und Frame-Größen begrenzen nicht die logische Objektgröße. Ranged Updates und Truncation aktualisieren den Extent-Index, ohne das gesamte Objekt umzuschreiben. Bei `APPEND` referenziert der Extent-Index die bisherigen Bereiche und die neue Tail-Allokation, damit nicht das gesamte TX-Log neu geschrieben werden muss. Ein beschädigter oder unvollständiger End-Record darf nie als bestätigt gelten.

### 9.4 Indexierung

Der lokale Index bildet `(bucket_id, object_id)` auf Existenz-/Löschzustand, Längen, Kompressions-/Layoutversion, DATA-/ZERO-Extent-Locations, ggf. Append-Arena, Tombstone und Checksumme ab. Bei mehreren physischen Kopien bestimmen autoritatives Placement, Ownership-Epoch und Übergabe-/Commitbelege die gültige Kopie; ein Maximum über Objektinhaltszähler ist kein Auswahlverfahren. Fehlender Indexeintrag und vorhandener Tombstone sind ausdrücklich verschiedene Zustände, nicht durch einen Versionswert 0 zu unterscheiden.

- **Im RAM:** kompakter geordneter Index, optional Cache für sehr heiße Keys.
- **Persistent:** regelmäßige checkpointete Indexseiten plus replaybarer Record-/Metadaten-Log.
- Crash-Recovery lädt den jüngsten gültigen Checkpoint und spielt nur danach persistierte Records ab.
- Für HDD/SSD darf die Speicherung eines bestätigten Objekts nicht davon abhängen, dass der flüchtige In-Memory-Index den Crash überlebt. RAM-Indizes werden aus lebenden Replikaten restauriert bzw. folgen bei Totalverlust dem Runtime-Reset-Vertrag.
- Für sehr viele kleine Objekte müssen Hash-Tabellen vs. B+-Tree/Sorted-Table, Indexgröße, Wiederanlaufzeit, Bloom-Filters und Compaction mittels Benchmarks verglichen werden.

### 9.5 Garbage Collection

- Committete Index-/Extent-Änderungen und Löschungen machen nicht mehr referenzierte Records/Allokationen freigebbar. Es gibt keine Historie von Objektinhaltsversionen.
- Segment-Compaction kopiert nur noch lebende Records, aktualisiert Index atomar und gibt alte Segmente **erst nach durablem Checkpoint/Fencing** frei.
- Laufende Range-Migrationen, offene Leser, Snapshots (wenn später unterstützt) und Append-Ketten pinnen benötigte Records.
- Reserve für GC/Migration ist notwendig; **99 % Nutzdaten-Füllstand ist nicht automatisch sichere 99 % physische Auslastung**.

### 9.6 Persistenzpfad

Dieser Disk-Pfad gilt für HDD/SSD. RAM verwendet atomare speicherinterne Veröffentlichung auf allen erforderlichen Replikaten ohne Disk-Flush; dessen Laufzeit-/Recovery-Vertrag steht in §8.1.1.

1. Die autorisierte Operation über Bucket-/Objekt-ID zuordnen und mit konkurrierenden Änderungen serialisieren; lokale Vergleiche und Änderungen erfolgen unter dem Volume-Write-Lock.
2. Benötigte Änderungen mit Request-/Transaktionskennung im Redo-/Recovery-Journal absichern und vorhandene Datenbereiche in-place aktualisieren; bei Replikation die erforderlichen Prepare-/Commit-Schritte ausführen.
3. Daten und commitrelevante Metadaten dauerhaft flushen.
4. Flüchtigen Index veröffentlichen; durable Recovery-Pfad muss bereits garantiert sein.
5. Erst danach `SUCCESS` antworten.

**Group Commit:** parallele `PUT`/`PUT_RANGE`/`DELETE`/`APPEND`/`TRUNC`/`CAS`-Requests dürfen einen Flush teilen. Jede einzelne Operation erhält ihre Bestätigung erst nach ihrem eigenen dauerhaft wirksamen Commitpunkt. `fdatasync`/`fsync` bzw. Blockdevice-Flush werden nach geprüftem Persistenzmodell eingesetzt.

---

### 9.7 Append-Arenen und Extent-Blockliste

**ENTSCHEIDUNG:** indexierte Extent-Blockliste statt verketteter On-Disk-Liste. Der Objektindex referenziert eine checkpointbare Folge `(logical_start, physical_extent, capacity, used)`; Tail-Append und Range-Lookup benötigen kein Durchlaufen aller vorigen Blöcke.

- Reine PUT-Objekte belegen nur benötigte Daten-/Metadatenextents und erhalten keine vorsorgliche Append-Arena. Beim ersten APPEND (auch nach PUT) wird eine eigene Tail-Arena angelegt.
- v1 startet mit einer physisch reservierten 4-KiB-Arena bzw. mindestens einem Device-Alignment-Block. Wachstum erfolgt durch neue Arena-Extents in Blöcken, verdoppelnd bis 1 MiB; kein O(n)-Kopieren des vorhandenen Objekts. Reservierte unbenutzte Bytes zählen physisch, nicht als logische Länge.
- Viele 10-Byte-Appends mit jeweils Durable-Sync passen in dieselbe Arena. Ein bestätigter Präfix wird bei nachfolgenden Writes nie überschrieben. Daten stehen in noch unbenutzten Slots; ein journalisierter Descriptor publiziert Payload-Länge, Offset, Request-ID, Journalzuordnung und Checksumme erst nach Flush. Falls das Device Writes auf denselben physischen Block nicht ausfallsicher isoliert, wird der betroffene Block copy-on-write oder über ein redo-fähiges physisches Journal aktualisiert. Vorreservierung ersetzt keine Torn-Write-Sicherung.
- Group Commit kann unabhängige Flushes bündeln; ein einzelnes explizit synchronisiertes Append bekommt sein ACK trotzdem erst nach persistenter Nutzlast **und** Descriptor/Dedupe. Sehr kleine synchrone Appends haben dadurch weiterhin Flush-/Journal-Kosten, aber keine neue OS-Datei oder vollständige Objektkopie.
- TRUNC/CAS/Range-PUT aktualisieren dieselbe aktuelle Extent-Sicht atomar; freie Arena-Tails werden nur nach gesichertem Checkpoint zurückgegeben. Nicht zu Ende geschriebene Slots sind nach Crash keine sichtbaren Appends.

### 9.8 Sparse-Bereiche und Kompressionsblöcke

- Die Extent-Blockliste unterscheidet **DATA** und **ZERO**. Ein ZERO-Extent kodiert `(logical_start, logical_length)` ohne Nutzdatenbytes. GET/GET_RANGE erzeugt für diese Bereiche Nullbytes; logische Länge und logische Quota zählen den ganzen Bereich, physische Admission nur Extent-/Indexmetadaten. Gleichbedeutende ZERO-Nachbarn werden zusammengefasst.
- PUT_RANGE über EOF und verlängerndes TRUNC erzeugen ZERO-Lücken, ohne diese physisch mit Nullen auszuschreiben. Ein späterer Teilwrite spaltet den ZERO-Extent in erhaltene NULL-Bereiche und DATA-Extents. Recovery/Migration erhält diese Semantik; große Löcher werden nicht zur Kopie als Nullbyte-Stream materialisiert.
- Der Objekt-Storage-Header enthält `compression` (`raw=0,gzip=1,lz4=2,xz=3`) und eine Layoutversion. DATA-Extents enthalten logischen Offset, unkomprimierte Länge, gespeicherte Länge, Codec-/Formatversion, physische Location und Prüfsumme. ZERO-Extents benötigen keinen Codec-Payload.
- Kompression erfolgt in unabhängig dekodierbaren Blöcken mit zunächst höchstens 1 MiB unkomprimierter Nutzlast pro Codec-Chunk innerhalb einer zusammenhängenden Objektallokation; die Objektgröße bleibt unbeschränkt. Ranged Reads dekodieren nur betroffene Blöcke. Ranged Writes aktualisieren RAW-Seiten an ihrer vorhandenen Adresse mit Redo-Sicherung. Bei komprimierten Daten werden nur betroffene Codec-Blöcke neu kodiert; passen sie in ihren vorhandenen Bereich, werden sie dort ersetzt, andernfalls wird ausschließlich dieser Block neu alloziert. Unberührte Payload-Blöcke bleiben an ihrer Adresse. Ein gzip-/xz-Gesamtstream über das gesamte Objekt wäre dafür ungeeignet und ist nicht das Objektlayout.
- Kleine Appends nutzen kleinere unabhängig kodierte Records innerhalb der vorreservierten Arena. Der gewählte Codec gilt auch dort; Compaction darf Records später zu größeren Blöcken zusammenfassen. Kein Überschreiben bestätigter komprimierter Präfixe. Codecwahl kann den Aufwand pro kleinem Sync-Append verändern, aber nicht den Persistenzvertrag.
- Migration dekodiert DATA-Extents an der Quelle bzw. am Ziel und kodiert sie in das Zielverfahren um. ZERO-Extents bleiben Löcher. Layout-/Codecwechsel ist eine physische Änderung, keine neue logische Mutation. Dedupe-Identität und Nutzdatenprüfungen beziehen sich auf die logischen Operationsbytes, damit Kompression keinen Retry verändert.
- Garantiereserven verwenden vorab keine garantierte Kompressionsquote: konservativ Rohdaten plus Codec-/Block-/Indexaufschläge ansetzen. Reale physische Nutzung misst gespeicherte Bytes inklusive dieser Metadaten. Die Codec-Frame-/Parameterprofile und genaue On-Disk-Kodierung werden vor Format-Freeze festgelegt.

### 9.9 Konkreter Library-Stand: kompaktes Format 2

Das überarbeitete `volume`-Format ist in [docs/volume-format.md](docs/volume-format.md) beschrieben. Es nutzt 4-KiB-B+-Trees für Objekt-/Requestindex und bytegenauen Freiraum, begrenzte Metadaten-/Baumseiten-Caches sowie ein Redo-Journal für Änderungen belegter Seiten. Es werden keine ganzen Indexverzeichnisse pro PUT kopiert. Elternseiten ändern sich nur bei geänderten Separatoren/Unterbaumwerten oder Splits/Merges. Die frühere zweite Bank und pauschale Halbvolume-Reserve entfallen.

Jedes Objekt besitzt ein Darstellungsflag: **CONTIGUOUS** für dicht gepackte PUT-Daten mit einer zusammenhängenden Allokation, **SEGMENTED** für APPEND mit Erweiterungslisten und vorreservierten Arenen. Der erste APPEND übernimmt vorhandene PUT-Daten ohne Kopie als erstes Segment. Ein vollständiges PUT setzt die Darstellung wieder auf CONTIGUOUS. RAW-PUTs werden nicht pauschal in 64-KiB-Extents zerlegt. Größere Objekte beginnen seitenaligned, belegen jedoch nur ihre tatsächlichen Bytes; kleine Objekte nutzen Restbereiche. Leere Objekte belegen ausschließlich Verwaltungsdaten. Jede freie Lücke bleibt erfasst.

PUT_RANGE und Range-CAS ersetzen bestehende RAW-Bereiche direkt mit Redo-Sicherung, statt das Objekt vollständig neu aufzubauen. Komprimierte PUT-Container werden bei Bedarf in einzeln adressierbare Codec-Chunks überführt; unveränderte Payloads bleiben liegen. Nur ein betroffener Chunk mit wachsender kodierter Länge muss umziehen. Große Teilwrites und deren Recovery nutzen begrenzte temporäre Spools für Redo-Bilder; keine historischen Objektkopien für Leser. **Sollvorgabe:** Auch vollständiges PUT nutzt vorhandene passende Allokationen in-place; Wachstum, Kompression und Layoutänderungen dürfen die dafür tatsächlich erforderlichen Bereiche neu allozieren. Der bisherige Neuaufbaupfad für vollständiges PUT ist eine noch zu korrigierende Implementierungsabweichung, keine dauerhafte Spezifikationsvorgabe.

Gemeinsam belegte Seiten werden durch vollständige Redo-Seitenabbilder geschützt. Ein bestätigter Commit-Anchor verpflichtet Recovery zum Fertigstellen; vorher bleibt der alte Baum gültig. Defragmentierung kann überlappende Linksverschiebungen seitenweise mit persistentem Fortschrittszeiger ausführen. Grow/Rescan erweitern den Freiraumbaum. Shrink verkürzt Datei-/RAM-Volumes erst, wenn der gesamte entfernte Bereich frei ist; belegte Metadaten verhindern unsicheres Truncate. Es gibt keine Laufzeit-Kompatibilität zum verworfenen Vorabformat; bestehende Testdaten werden exportiert und neu importiert.

Bucket-/Userverwaltung, Single-Node-Objektzugriff und Dashboard verwenden diese Library. Multinode-Placement, garantierte Bucket-Reservierungen und weitere markierte Clusterfunktionen bleiben Server-Erweiterungen.

---

## 10. Objekt-API und atomisches APPEND für Journale und TX-Logs

### 10.1 Native API (v1)

```go
type ObjectStore interface {
    Get(ctx context.Context, object ObjectID) ([]byte, ObjectInfo, error)
    GetRange(ctx context.Context, object ObjectID, offset, length uint64) ([]byte, ObjectInfo, error)
    Put(ctx context.Context, object ObjectID, data []byte, opt PutOptions) (ObjectInfo, error)
    PutRange(ctx context.Context, object ObjectID, offset uint64, data []byte, opt PutOptions) (ObjectInfo, error)
    Delete(ctx context.Context, object ObjectID, opt DeleteOptions) error
    Append(ctx context.Context, object ObjectID, data []byte, opt AppendOptions) (AppendResult, error)
    Trunc(ctx context.Context, object ObjectID, length uint64, opt TruncOptions) (ObjectInfo, error)
    CAS(ctx context.Context, object ObjectID, offset uint64, expected, replacement []byte, opt CASOptions) (ObjectInfo, error)
    Stat(ctx context.Context, object ObjectID) (ObjectInfo, error)
}
```

Die Verbindung ist bereits im Konstruktor an genau eine Bucket-ID gebunden; einzelne Operationen erhalten keine Bucket-ID und bieten keine Bucket-/Node-/Adminverwaltung. Objekt-IDs werden direkt verwendet, ohne erneutes Hashen. `GET_RANGE`, `PUT_RANGE` und `TRUNC` gehören zur nativen Basis-API. Die dargestellten Byte-Slice-Methoden sind Komfortfunktionen für in den Arbeitsspeicher passende Transfers; vollständige und ranged Reads/Writes benötigen außerdem Streaming-Varianten mit `io.Reader`/`io.Writer`. Objektgröße und Transfergröße dürfen keine vollständige Pufferung des Objekts erzwingen. Endliche Integer-/Adressräume und explizite Frame-/Ressourcenlimits bleiben technische Grenzen, aber es gibt **kein internes festes Objektgrößenlimit**.

**Objektmodell:** Ein natives Objekt ist die aktuelle Bytefolge unter `(bucket_id, object_id)`, einschließlich Länge und Existenz-/Löschzustand. Es besitzt **keine Inhaltsversionsnummer** und keinen allgemeinen Objekt-Änderungszähler. Weder Antworten noch Mutationsbedingungen führen einen solchen Zähler. Storage-/Codec-/Layout- und Protokoll-Formatversionen beschreiben die Kodierung und bleiben erhalten. Membership-/Ownership-Epochen, Placement-/Policy-Stände, Request-/Transaktionskennungen, Durability-CommitMarks und Subscription-Cursor erfüllen ihre jeweils eigenen Aufgaben; sie werden nicht zu Objektinhaltsversionen oder Ersatzbedingungen für PUT/CAS umgedeutet.

**Abgleich mit vorhandenem Code:** Die Objektzähler im bisherigen Implementierungsstand sind eine zu bereinigende Abweichung. Geänderte Wire- und Storage-Feldfolgen müssen ausdrücklich über Protokoll-/Schema-/Formatkennungen unterschieden werden; alte Reader dürfen sie nicht still als ihre bisherige Kodierung lesen. Diese Korrektur allein behauptet keine bereits abgeschlossene Client-/Datenformatmigration.

CAS gehört bereits zur Basis-API (§10.6). SUBSCRIBE/UNSUBSCRIBE sind über die optionale HELLO-Capability `512` verfügbar (§10.7). Listing und sonstige Frontend-Metadatenindizes entstehen ausschließlich aus normalen Objekten in den jeweiligen Client-Libs. Die noch offenen API-Randfälle sind in §20.2 aufgeführt.

### 10.2 APPEND-Semantik – **zwingende Anforderung**

- `APPEND(bucket, key, bytes)` hängt Bytes **atomar und ungeteilt** am Ende genau eines logischen Objekts an. Existiert das Objekt noch nicht, legt APPEND es atomar an; der erste Offset ist 0. Bei einem vorhandenen leeren Objekt ist der erste Offset ebenfalls 0.
- Mehrere parallele Appends an dasselbe Objekt erhalten eine **totale Reihenfolge**; keine Byte-Interleavings, keine verlorenen Appends.
- Der Return-Wert enthält mindestens **Anfangsoffset und neue logische Länge**; Durability-Belege folgen §10.8 und sind keine Objektversion.
- Nach `SUCCESS` sind die angehängten Bytes einschließlich notwendiger Metadaten entsprechend der wirksamen PG-Strategie gesichert: HDD/SSD **dauerhaft**, RAM solange mindestens eine gültige Kopie in einem laufenden Prozess erhalten bleibt. Der Retry-/Runtime-Vertrag gilt gemäß §8.1.1.
- Ein `GET` nach bestätigtem Append von einer gültigen autoritativen oder Replica-Readquelle sieht den gesamten bestätigten Präfix; jeder Read-Cache muss dieselbe Konsistenzgarantie erfüllen oder darf dafür nicht verwendet werden.
- Mutationen einschließlich `APPEND` werden **pro Objekt am Primary atomar und total geordnet** ausgeführt. Replica-Reads sind nicht allgemein linearizierbar: Während einer laufenden Mutation dürfen verschiedene Replikate unterschiedliche lokal committed Inhalte liefern; beim Replikawechsel kann währenddessen auch ein älterer committed Inhalt sichtbar werden. Liveness und lesbare Hot Objects haben Vorrang vor einer global synchronisierten Read-Sicht. Strengere Sichtbarkeit koordinieren Anwendungen bei Bedarf selbst, etwa durch MOSI mit Freigabe des M-Locks erst nach erfolgreichem Storage-Commit; Multi-Object-/TX-Transaktionen bleiben Aufgabe höherer Schichten.
- `APPEND` mit leerem Payload ändert ein vorhandenes Objekt nicht; bei fehlendem Objekt wird ein leeres Objekt angelegt. Es ist kein Ersatz für einen expliziten Sync-Barrier-Befehl.
- Optionales `expected_length` erlaubt bedingte Appends. Länge prüfen und Anhängen erfolgen atomar unter dem exklusiven Objekt-Stripe; Konflikte geben `PRECONDITION_FAILED` zurück. Eine Bedingung auf einen Objektinhaltszähler gibt es nicht.
- Ein einzelner Append hält die Transport-/Request-Ressourcenlimits ein und kann über mehrere Frames gestreamt werden; lange Logs bestehen intern aus mehreren Append-Records bzw. Extents. Es gibt kein internes festes Limit der logischen Objektgröße; die Beispiel-Workloads mit 2–250 KiB und die 1-MiB-Objekte der Frontends begrenzen die native API nicht.

### 10.3 Unknown-Outcome und idempotentes Retry

Eine **Request-ID** ist eine vom Client erzeugte 128-Bit-Kennung für **eine konkrete Operation**. Sie ist weder Objekt-ID noch Verbindungs-ID. Antworten tragen diese ID zur Zuordnung paralleler Requests. Wiederholungen derselben Mutation nach einem Verbindungsfehler benutzen dieselbe ID; eine neue fachliche Operation bekommt eine neue ID.

Beispiel: `APPEND(log, "abc", id=X)` wurde gespeichert, aber das ACK ging verloren. Ein Retry mit X liefert das ursprüngliche Ergebnis/den ursprünglichen Offset statt "abc" ein zweites Mal anzuhängen. Ein weiterer beabsichtigter Append benutzt Y. Das ist der Grund für die Dedupe-Einträge; wie lange sie erhalten bleiben, ist noch offen.

Netzwerkfehler können auftreten, **nachdem ein Append dauerhaft geschrieben wurde, aber bevor dessen Antwort den Client erreicht**. Blindes Wiederholen würde TX-Log-Daten doppelt anfügen.

**Daher obligatorisch:**

```text
request_id = 128-bit client-generated unique id
APPEND(bucket,key,payload, request_id, [expected_length])
```

- Der Owner persistiert deduplizierbare Request-IDs zusammen mit dem Commit bzw. einem langlebigen deduplication-record; ein identisches Retry liefert **denselben Offset und dieselbe ursprüngliche Antwort** zurück, ohne doppelt anzuhängen.
- Dieselbe Request-ID mit anderem Payload/Key wird als Protokollfehler behandelt.
- Dedupe-Fenster/Retention ist **OFFEN**, aber muss für TX-Log-Recovery und Client-Retry ausreichend lang sein. Ein unbegrenztes Dedupe-Verzeichnis benötigt entsprechend geplante GC.
- Clients dürfen `TIMEOUT` nicht mit „fehlgeschlagen und nicht geschrieben“ gleichsetzen; sie müssen anhand der Request-ID wiederholen oder den Status abfragen können.

### 10.4 Vollständige und ranged Operationen, DELETE und TRUNC

- Ein vollständiges `PUT` ersetzt oder erzeugt ein einzelnes logisches Objekt ungeteilt (bisheriger oder neuer Inhalt, niemals ein teilweise sichtbares Payload).
- `GET_RANGE(bucket, key, offset, length)` liest einen Bytebereich eines konsistenten Objektzustands. Die Antwort enthält den tatsächlich gelieferten Bereich, die logische Gesamtlänge und die nicht versionierten Objektmetadaten aus §13.3. Vollständige Reads verwenden Status 200, Bereichsreads 206.
- `PUT_RANGE(bucket, key, offset, bytes)` legt ein fehlendes Objekt an und überschreibt atomar den angegebenen Bytebereich. Die neue Länge ist max(alte Länge, offset+Payloadlänge); vorhandene Bytes außerhalb des Bereichs bleiben erhalten. Lücken bis offset sind logisch Null und werden als ZERO-Extents kodiert. Ranged Writes müssen kleinere Blöcke innerhalb eines größeren Objekts effizient aktualisieren können, ohne einen clientseitigen `GET`-Modify-`PUT`-Zyklus oder vollständiges Umschreiben des Objekts.
- `TRUNC(bucket, key, length)` setzt die logische Objektlänge atomar, **auch beim Vergrößern**. Neue Bereiche lesen sich als Null und werden als ZERO-Extents kodiert. Beim Verkürzen werden Bytes ab dieser Position logisch entfernt und später sicher freigegeben. Verhalten bei fehlendem Objekt siehe §20.2.
- Ein `DELETE` erzeugt einen zur Strategie passenden Tombstone (HDD/SSD persistent, RAM in allen erforderlichen RAM-Kopien), damit alte Kopien/Caches bei Migration/Failover das Objekt nicht wieder sichtbar machen.
- `PUT`, `PUT_RANGE`, `APPEND`, `TRUNC`, `CAS` und `DELETE` werden **gemeinsam pro Bucket-/Objekt-ID serialisiert**. Prüfen und Ändern erfolgen lokal unter dem exklusiven Objekt-Stripe; nur die kurze Metadatenveröffentlichung benötigt zusätzlich den Volume-Mutex. Eine Objektversionsbedingung gibt es nicht. Reads sehen einen konsistenten Zustand; bei parallelen ranged Writes gibt es keine verlorenen Änderungen außerhalb des jeweils geschriebenen Bereichs.
- Alle Mutationen unterliegen demselben Durability-, Request-ID-/Dedupe-, Quota- und Placement-Vertrag. Dedupe muss auch nach Truncation, Löschen und Neuanlegen eindeutig bleiben; der genaue Lebenszyklus ist noch festzulegen (§20.1).

### 10.5 Durability vs. Redundanz

- **Single HDD/SSD:** Erfolg erst nach lokalem durablem Commit. Kein Schutz vor komplettem Device-/Node-Verlust.
- **RAM / SINGLE oder Replica N/ALL:** Erfolg nach atomarer Aufnahme auf allen erforderlichen RAM-Kopien. Neustart verliert nur die lokale Kopie; gültige überlebende Replikate stellen sie wieder her (§8.1.1). Erst Verlust aller Kopien leert die Runtime. Keine vorzeitige Eviction erlaubt.
- **CACHE (später):** Erfolg bedeutet nur best-effort Aufnahme, Verlust/Verdrängung jederzeit möglich; kein Durable-Vertrag.
- **Replica N / ALL:** Erfolg erst nach Commit auf allen erforderlichen Replica-Nodes gemäß Speichermodus; für HDD/SSD ist dieser dauerhaft. Bei fehlender erforderlicher Node warten neue abhängige Commits/Reconnects. Client-Cancellation beendet nur das Warten des Aufrufers; kein stilles Absenken des Replica-Faktors.
- **Mehrheits-ACK-Modi** werden erst implementiert, wenn Term-/Epoch-/Commit-Log-/Recovery-Semantik vollständig korrekt ist.
- **EC:** Erfolg erst nach den zur gewählten Kodierung erforderlichen dauerhaft gesicherten Fragmenten gemäß Policy und Crash-Recovery-Protokoll; kein nur im RAM gepuffertes ACK.

---

### 10.6 CAS für Blöcke und Frontend-Metadaten

`CAS(bucket, object_id, offset, expected, replacement)` vergleicht die erwarteten Bytes und ersetzt **denselben gleich langen Bytebereich atomar und in-place unter dem exklusiven Objekt-Stripe**. Stimmen die Vergleichsbytes nicht, folgt 412 ohne Änderung. Änderungen außerhalb dieses Bereichs erzeugen keinen CAS-Konflikt. Es gibt weder eine Objektversionsbedingung noch einen versteckten Ersatz durch einen Objektzähler. v1 begrenzt einen Range-CAS-Block auf 1 MiB; dies ist ein Operationslimit, kein Objektlimit. RAW-Bereiche bleiben an ihrer vorhandenen Adresse; notwendige Kompressionsblock-Anpassungen folgen §9.8. Crash-Atomizität stellt das Redo-/Recovery-Journal her.

Hinter dem bisherigen Objektende werden die Vergleichsbytes als virtuelle Nullbytes gelesen; auch ein fehlendes oder gelöschtes Objekt gilt dafür als leer. Bei erfolgreichem Range-CAS wächst das Objekt wie bei PUT_RANGE auf max(alte Länge, offset+Payloadlänge), inklusive sparsam kodierter Null-Lücke. Bei ungleichen Vergleichsbytes bleibt das Objekt einschließlich Länge und Existenz unverändert. Ein explizites `ExpectedLength` bleibt eine zusätzliche Vorbedingung; `scope=OBJECT` behält den exakten Längenvergleich. `GET_RANGE` liefert ausschließlich den lesbaren Teil und dessen tatsächliche Byteanzahl; die virtuelle Null-Erweiterung betrifft nur den CAS-Vergleich.

Für eine ausschließlich auf Neuanlage beschränkte Ganzobjekt-CAS (`scope=OBJECT`) kann `Precondition.absent=true` mit Offset 0 verwendet werden; dann MUSS das Objekt fehlen und `expected` ist leer. Für den atomaren Ersatz eines ganzen Metadatenobjekts, einschließlich Längenänderung, gibt es `scope=OBJECT`: `expected` MUSS den **vollständigen bisherigen Inhalt einschließlich dessen Länge** beschreiben. Vergleich und Ersetzung erfolgen unter demselben exklusiven Objekt-Stripe; ein passendes Präfix allein genügt nicht. Für Neuanlage gilt stattdessen `absent=true`. Die erste Metadaten-CAS-Kodierung begrenzt erwartete und neue Bytefolgen jeweils auf 1 MiB. Frontends dürfen größere bedingte Publikationen nicht durch ungeschütztes GET plus PUT nachbilden; deren atomare Streaming-/Intent-Abbildung ist vor Freigabe der bereinigten API festzulegen.

PUT und PUT_RANGE benötigen keine Versionsbedingung. Sie ändern vorhandene passende Datenbereiche in-place unter dem exklusiven Objekt-Stripe; erforderliches Wachstum beziehungsweise Kompressions-/Layoutänderungen rechtfertigen nur die dafür nötigen neuen Allokationen. Physische Recovery-Journale sind keine abrufbare Inhaltshistorie. Notwendige Sicherungen für unmaterialisierte Clone-Partner beziehen sich ausschließlich auf die betroffene Objekt-ID und sind vor deren Überschreibung abzusichern.

Erfolgreiche Änderungen werden durable/dedupliziert wie PUT. CAS gehört zu v1 und ermöglicht optimistische Directory-/Manifest-Änderungen auf mehreren gleichzeitig gemounteten Clients. Ein clientseitiger Read-Modify-Write muss die zuvor gelesenen Bytes tatsächlich per CAS vergleichen; bloßes Halten des Objekt-Stripe während eines nachfolgenden unbedingten PUT schützt den vorherigen GET nicht.

### 10.7 SUBSCRIBE, INVALIDATE und UNSUBSCRIBE (optionale Capability)

- `SUBSCRIBE` ist ein Request mit Bucket/Objekt-ID, optionalem Bytebereich und Resume-Cursor. Zunächst liefert er wie GET/GET_RANGE einen konsistenten Snapshot samt Subscription-ID und zugehörigem Cursor. Nachfolgende `OBJECT_UPDATE`-Pushes liefern unaufgefordert vollständige oder ranged Änderungen, APPEND-Bereiche, TRUNC-Längen und DELETE-Ereignisse, bis UNSUBSCRIBE erfolgt. Rechteprüfung entspricht GET; Änderungen an Berechtigungen beenden betroffene Subscriptions.
- `INVALIDATE` verwendet dieselben Whole-Object-/Range-Parameter und liefert zunächst denselben Snapshot wie SUBSCRIBE. Nach der ersten Änderung signalisiert ein `OBJECT_UPDATE` mit `change=6 INVALIDATED` und ohne Daten die Ungültigkeit des Snapshots; die Subscription endet damit. Bei Verbindungsverlust oder RESYNC_REQUIRED wird der Snapshot ebenfalls verworfen. Ein Client darf nach dem Signal die alten Daten nicht weiter als aktuell verwenden.
- Snapshotaufnahme und Aufnahme ins Update-Journal erfolgen unter derselben lokalen Objektserialisierung; Änderungen zwischen GET und Listener-Registrierung dürfen nicht verloren gehen. Jede Aktualisierung trägt einen monotonen **Subscription-Cursor**, der ausschließlich den Ereignisstrom dieser Subscription ordnet und keine Objektinhaltsversion ist. Ereignisse können nach Reconnect wiederholt eintreffen; Clients deduplizieren. Bei einer Lücke liefern sie keinen vermeintlich aktuellen Zustand, sondern fordern Snapshot/Resume an. Mehrteilige Updates einer Mutation teilen denselben Cursor und werden erst nach vollständigem Empfang atomar auf den Cache angewendet. Bei Resync, Verbindungsverlust oder ungeklärter Journal-Inkarnation wird der Cache verworfen; fehlende Ereignisse dürfen nicht mit einem erfundenen Objektzähler überbrückt werden.
- `UNSUBSCRIBE(subscription_id)` ist idempotent. Als Request bestätigt es die Beendigungsbarriere; bereits davor in die Verbindung geschriebene Updates können noch eintreffen und werden anhand der ID verworfen. FF-Unsubscribe liefert keine Abschlussbestätigung.
- Bei Migration übergibt der Source **nach den Objektdaten** auch Subscription-Deskriptoren, Berechtigungsbezug, letzte bestätigte Cursor und noch benötigte Update-Journalbereiche an das Ziel. Cutover-READY setzt deren Übernahme voraus. Ein TCP-/WebSocket-Socket wird nicht auf den anderen Host verschoben: der Source kann Updates zum bestehenden Client proxyen oder `SUBSCRIPTION_MOVED` mit neuem Owner/Resume-Cursor pushen. Das Ziel hält Replay-Daten bis zur bestätigten Wiederaufnahme bzw. expliziten Beendigung.
- Allein aktive Subscriptions dürfen beim Drain nicht still verloren gehen. Der Source bleibt bis zu gesichertem Handoff/Resume bzw. einem expliziten Resync-Vertrag als Relay vorhanden. Ein Short-Shutdown pausiert Subscriptions; nach Reconnect wird anhand des Cursors fortgesetzt. Journal-Retention/Backpressure sind in §20 noch zu verfeinern.
- Diese Commands werden über HELLO-Capability `512` aktiviert; Nodes ohne das Feature antworten auf Requests mit 501. Das Plan-/Migrationsformat führt den Subscription-Handoff-Zähler bereits mit.
- Implementierter Resync-Vertrag: Replay darf durch einen vollständigen autoritativen Snapshot ersetzt werden. Nach Reconnect/SHORT wird bei mitgegebenem Resume-Cursor ein strikt größerer Snapshot-Cursor geliefert. Ein Range-Fence beendet die betroffenen Source-Subscriptions ausdrücklich mit `RESYNC_REQUIRED`, bevor finale Handoff-READYs erzeugt werden; neue Subscriptions sind im gefencten Bereich gesperrt. Damit bleiben keine aktiven Deskriptoren ohne Übergabe am alten Owner zurück. Andere Ranges bleiben unabhängig abonniert.
- Ressourcenprofil der ersten Implementierung: maximal 2.048 Subscriptions pro Sitzung, 16.384 pro Node; unbestätigte Updates maximal 16 Ereignisse/1 MiB je Subscription und 64 MiB je Node. Push-Replacements sind bis 1 MiB INLINE; größere Änderungen liefern `RESYNC_REQUIRED`. Volle Socket-Queues schließen die Verbindung statt Änderungen still zu verlieren. Der Go-Client puffert Snapshot-Transfers bis 16 MiB und bestätigt vollständig geprüfte Cursor kumulativ. Es wird derzeit kein persistentes Delta-Replay über einen Node-Neustart zugesagt.
- Subscription-Snapshots gelten bis zur beobachteten Änderung/Invalidierung ihrer Verbindung; asynchrone Zustellung macht sie nicht zu linearisierbaren Reads über mehrere Clients. FUSE cacht Metadaten nur mit einer lebenden Subscription, invalidiert Kernel-Inodes bei Änderungen/Resync und nutzt weiterhin keine blinden Metadaten-TTLs. SDK-Registries halten nur schwache Referenzen; explizites Close und Cache-Eviction beenden deterministisch, Go-GC/AddCleanup räumt verwaiste Handles auf.

---

### 10.8 Explizite Durability-Barrieren (Capability 8192)

Native Mutationen behalten standardmäßig ihren bisherigen Durable-ACK. Ein Client
kann nach HELLO-Aushandlung mit `OBJECT_ACCEPTED` ausdrücklich einen schwächeren
ACK anfordern: die vollständige Mutation samt CAS-Vergleichs-/Retry-Zustand ist
sichtbar, aber möglicherweise noch nicht dauerhaft. `CommitMark = boot:ID,
sequence:u64` bezeichnet einen Bucket-Präfix auf genau einer Node-Inkarnation.
`BUCKET_SYNC` bestätigt diesen Präfix erst nach dem Checkpoint aller betroffenen
Volumes gemäß Storage-Strategie. RAM bleibt ausdrücklich flüchtig. Neue Writes
nach dem erfassten Präfix dürfen weiterlaufen; es gibt keine globale Lesesperre.

Receipts werden auch bei Reads und vor Subscription-Updates übertragen. Für
ältere Clients ohne ConnectionSync bleibt die implizite Reihenfolge beim Owner-
und Volume-Wechsel bestehen. Neue Clients benutzen den folgenden expliziten
Vertrag; der Server kennt weiterhin keinerlei FS-/Blockdevice-/S3-Strukturen.

Die erste Implementierung benutzt einen begrenzten Seiten-Overlay und vorhandene
Redo-Checkpoints; ausschließlich im dauerhaften Freispeicherbild freie Seiten
dürfen vorab direkt geschrieben werden. Crash-Recovery stellt den alten oder den
vollständigen neuen Volume-Checkpoint her. Platz-/Budgetgrenzen dürfen auf den
stärkeren ACK zurückfallen. Durability-Modus gehört nicht zum Retry-Fingerprint;
ein identischer Retry darf einen zuvor akzeptierten Erfolg dauerhaft bestätigen.
Marken fremder/neuer Boot-Inkarnationen werden mit 410 abgelehnt; die erste Version
führt keine rebootübergreifende Receipt-Historie. SDKs dürfen unbestätigte Marken
nicht stillschweigend verwerfen.

FUSE/Kernel verwenden Barrieren für `fsync`, `fdatasync`, `msync(MS_SYNC)`,
`O_SYNC`/`O_DSYNC` und Dateisystem-Sync. Normales Close ist keine Pflichtbarriere.
S3 und vorhandene native Clients behalten den Durable-ACK. Die Details und
Implementierungsgrenzen stehen in [docs/durability.md](docs/durability.md).

### 10.9 Nebenläufige Nachrichten und ConnectionSync (Capability 524288)

Jede Nachricht mit Storage-Zugriff wird in einer eigenen Goroutine ausgeführt;
kleine unmittelbar verfügbare RAM-Abfragen dürfen direkt beantwortet werden.
Es gibt keinen Storage-Worker-Pool und keine Verbindungssperre über eine komplette
RPC. Antworten werden über die Request-ID zugeordnet und dürfen beliebig
gegeneinander überholen. Ein einzelner WebSocket-Writer rahmt die Nachrichten;
die begrenzten Empfangs-/Sendepuffer dienen nur der Backpressure. Chunk-Offsets
und Hash-Zustand innerhalb desselben Uploads behalten ihre notwendige Reihenfolge.

Pro Client-Socket sind höchstens 1024 angenommene, noch nicht beendete Nachrichten
mit einem gemeinsamen Body-Budget von höchstens `min(effektivem maxram-Budget,
10 % des Node-RAMs)` erlaubt. `maxram` ist der Prozentwert aus §8.3.1. Ist das Budget erschöpft, liest der
Server nicht weiter (TCP-Backpressure, keine Fehlerantwort, keine Umordnung); jede
terminale Antwort bzw. das Ende eines gestreamten Uploads gibt den Platz frei.
`CONNECTION_SYNC` wartet auf vorherige Arbeit und belegt dieses Budget nicht; mehr
als 256 offene Fences schließen die Verbindung. Upload-Chunks haben ihr eigenes
Frame-Budget. Peer-Sockets sind duplex und davon ausgenommen.

Nach HELLO mit Capability 524288 und 8192 kann `OBJECT_ACCEPTED` als F gesendet
werden: keine Erfolgsantwort je PUT/PUT_RANGE, aber eine korrelierte Fehlerantwort
mit ursprünglicher Opcode/Request-ID einschließlich Redirect bei Misserfolg.
GET und andere Resultatoperationen liefern ihre Daten weiterhin asynchron;
CAS kann seinen Vergleichserfolg als Q abfragen. Fire-and-forget bedeutet somit
keine implizite Durability-Zusage und kein synchrones Warten beim Sender.

`CONNECTION_SYNC` (0x0122, Q, leerer Body) erfasst bereits beim Empfang alle zuvor
angenommenen Operationen dieser Verbindung, auch wenn deren Goroutinen noch nicht
laufen. Danach eingehende Nachrichten verlängern diesen Schnitt nicht. Pro
Verbindung hält eine RAM-Map die tatsächlich berührten lokalen Volumes und deren
Generation; Reads und Subscription-Updates können ebenfalls solche Abhängigkeiten
liefern. Nach Abschluss der erfassten Operationen werden die betroffenen Volumes
parallel bis zu deren Zielgeneration gesynct. Ein anderweitig bereits erfolgter
Checkpoint erfüllt denselben Eintrag ohne erneuten Flush. Nur erledigte Einträge
werden entfernt; neuere Writes bleiben für den nächsten Sync vorgemerkt.

Erst danach folgt die Antwort `boot:ID,receive_cut:u64` mit Status 200. Der Cut
ist flüchtige Verbindungsfortschrittsinformation, keine Objektversion. Fehler
vorangegangener F-Mutationen werden vor der Fence-Antwort gesendet und auch von
jeder sie einschließenden Fence zurückgegeben. Checkpointfehler liefern keinen
Erfolgs-ACK. Ein verlorener Kanal ohne Fence-ACK bleibt für den Client unbestätigt;
Reconnect darf daraus keinen Erfolgsbeweis konstruieren.

Bucket-/Volume-Wechsel löst auf diesem Pfad keinen Flush aus. Verbindungs-Close
und Disconnect lösen ebenfalls **keinen Sync** aus: die Verbindungs-Map wird
verworfen. Ein Client darf Sync vollständig weglassen; Hintergrund-Checkpoints,
Kapazitätsgrenzen oder explizites Volume-/Node-Schließen dürfen unabhängig davon
Daten sichern, ohne eine nicht abgegebene Zusage nachträglich zu ersetzen.

Clients senden über die Placement-Map direkt zum jeweiligen Owner und sammeln
Sync-Antworten selbst von ihren benutzten Owner-Verbindungen ein. ConnectionSync
broadcastet und proxyt nichts. Die bestehende Authentifizierungsbindung einer
Bucket-Verbindung bleibt erhalten; mehrere Buckets teilen keinen veränderlichen
serverseitigen „aktuellen Bucket“. Clientformate müssen echte Abhängigkeiten
selbst ordnen: unabhängige Payload-/Indexwrites parallel, dann Sichtbarkeits-/CAS-Ergebnisse vor abhängigen Requests abwarten.
Physische Persistenz fordert der FS-Client ausschließlich an seinen expliziten
Sync-Grenzen an (§10.10). Überlappende BD-Schreibbereiche
benötigen ihre eigene Reihenfolge; unabhängige Stripes nicht. Der Kernel verwendet
Request-ID-Demultiplexing, ereignisgesteuerten Empfang und Completion-Callbacks
für Folio-/Writeback-/asynchrone kiocb-Pfade, statt den gesamten Kanal bis zur
Antwort zu sperren. Storage bleibt in-place auf stabilen Objekt-IDs; dies ist
weder eine Transaktion noch eine historische Versionierungs-API.

### 10.10 Dateisysteme: Persistenz nur auf ausdrückliche Anforderung

Normales `write`, Verzeichnisoperationen, Open/Close, Metadatenänderungen und
Kernel-Writeback stellen keine Durability-Anforderung. Native FS-Adapter
verwenden Accepted für sämtliche betroffenen Objekte: Payload, Index, Inode,
Directory, Intent/Entscheidung, Retirement und Referenzkoordination. Der
Server interpretiert diese Formate weiterhin nicht. Bei abhängigen CAS-/PUT-
Operationen wird deren Sichtbarkeit bzw. Vergleichsergebnis abgewartet, ohne
hierfür eine ConnectionSync-/BucketSync-Barriere einzuführen. Unabhängige
Operationen dürfen innerhalb eines Bursts parallel laufen.

Erst `fsync`, `fdatasync`, `msync(MS_SYNC)`, `O_SYNC`/`O_DSYNC`, Dateisystem-Sync
oder ein angeforderter Block-FLUSH/FUA wartet auf Persistenz aller vorherigen
Änderungen der beteiligten Owner-Verbindungen. Eine gewöhnliche Flush-on-Close-
Benachrichtigung ist keine solche Anforderung. Ohne diese Grenze gibt es keine
Wiederanlauf-Durability-Zusage. Hintergrund-Checkpoints oder begrenzter
Volume-Puffer dürfen unabhängig davon früher persistieren; der Client erzwingt
keine vorsorglichen Zwischenfences. Explizites Unmount-/Shutdown-Sync und
administrative Operationen behalten ihre eigenen angeforderten Zusagen.

Für Objekt-Referenzen erlaubt Capability `1048576` zusätzlich zur Objekt-Referenz-Capability,
`8192` und `524288` einen optionalen abschließenden `accepted:Bool`-Wert im
bestehenden OBJECT_REFERENCE-Body. Fehlt er, bleibt das bisherige dauerhafte
ACK bestehen. Nur ausgehandelte Clients dürfen ihn senden. `true` bestätigt
sichtbare Referenz-/Claim-Änderungen mit Tag48-Receipt; deren tatsächliches
lokales Volume wird in der Connection-Touch-Map erfasst. Offline-Reset-/Reclaim-
Operationen verwenden weiterhin die dauerhafte Variante. Ein alter Peer darf
die stärkere Zusage behalten; unbekannte optionale Trailer werden ihm nicht
zugesandt. Die bestehenden Objekt-IDs und gespeicherten Formate ändern sich nicht.

S3-PUT und Multipart-ACKs bleiben dauerhaft. Ein FS-Adapter aktiviert Deferred
nur für seine eigenen Aufrufe; ein daneben verwendeter nativer Client oder
S3-Aufruf wird dadurch nicht global umkonfiguriert. Generische native APIs
behalten zur Kompatibilität ihren bisherigen Default.

## 11. Replikation, Erasure Coding und Read-Replicas

### 11.1 Replikation für HDD, SSD und RAM

- Eine Range-Group enthält einen autoritativen `PRIMARY` und `N-1` `REPLICA`-Locations in geeigneten Failure Domains. Die jeweilige Strategie bestimmt Disk-Persistenz oder RAM-Laufzeit; die Replikationsanzahl und der ALL-Abschluss gelten für beide.
- Der Primary sequenziert `PUT`/`PUT_RANGE`/`DELETE`/`APPEND`/`TRUNC`/`CAS` und sendet die geordneten Operationen an Replikate.
- Replikate halten Replikationssequenz und Commitstand gemäß Strategie (Disk geflusht, RAM auf lebenden Replikaten). Bei fehlendem Primary wird gewartet; neue Autorität entsteht nur durch regulären Cutover oder administrativen Forceful Disconnect mit Fencing.
- v1 verwendet verbindlich `ALL`-ACK für alle erforderlichen Kopien; verringerte Verfügbarkeit bei Replikausfall wird dokumentiert.
- Beim Replica-Add wird `COPY -> CATCH_UP -> ACTIVATE` verwendet; alte Replik darf erst nach gesichertem Wechsel entfernt werden.

#### 11.1.1 ALL-Replikation

Der Ablauf gilt für alle v1-Strategien: HDD/SSD flushen Daten und Commitbelege auf Disk, RAM publiziert dieselben Sequenz-/Dedupe-/Commitinformationen auf den erforderlichen lebenden RAM-Kopien ohne Payload-Diskjournal. Bei RAM bedeutet Wiederherstellung den Abgleich mit überlebenden Peers, nicht die Wiedergewinnung aus lokalem Disk-Replay.

1. Primary serialisiert/prüft Precondition/CAS, reserviert physischen Platz und ordnet eine Range-Replikationssequenz zu. `REPLICA_PREPARE` verteilt dieselbe Mutation/Request-ID; große Payloads werden per Transfer gestreamt.
2. Jede erforderliche Replica inklusive Primary flusht Stagingdaten und Recovery-/Dedupe-Information und pusht READY. Prepare hält die erforderlichen Operationsbytes und Redo-/Recovery-Belege vor; es verlangt keine vollständige zweite Objektallokation. Nach Commit werden vorhandene passende Payload-Bereiche unter dem exklusiven Objekt-Stripe in-place geändert; nur Metadatenveröffentlichung hält kurz den Volume-Mutex. Bis dahin bleibt der bisherige committed Inhalt lesbar; Netzwerk-Wartezeiten halten keinen Volume-Lock fest. Unbestätigte vorbereitete Records sind nicht lesbar.
3. Nach ALL-READY schreibt der Primary seine Commitentscheidung und verteilt COMMIT mit den Belegen. Alle Replikate flushen Commitstand und pushen COMMITTED. Ein COMMIT darf nicht nachträglich ABORT werden; ABORT ist nur vor persistenter Commitentscheidung zulässig.
4. Jede Replica veröffentlicht nach lokal wirksamem COMMIT den neuen Objektinhalt atomar, bevor sie COMMITTED meldet. Bis dahin bleiben Reads auf ihrem bisherigen committed Inhalt möglich; PREPARE oder das Warten auf andere Replikate errichtet keine Read-Sperre. Replica-Reads benötigen keine Primary-Validierung oder globale Read-Freigabebarriere und dürfen keinen nur vorbereiteten Stand bedienen. Erst nach ALL-COMMITTED publiziert der Primary den geänderten Index-/Objektzustand und liefert den Q-Erfolg; zu diesem Zeitpunkt muss der bestätigte Inhalt auf allen erforderlichen Replikaten lesbar sein. Eine spätere geordnete Mutation darf sie ersetzen. Bereits laufende Reads dürfen ihren zuvor aufgenommenen konsistenten Snapshot beenden.
5. Publish und Wiederanlauf prüfen die konkrete vorbereitete Request-/Transaktionskennung, ihre Schreibautorität und die Range-Replikationsreihenfolge. Eine fremde oder bereits ersetzte Prepare-Operation darf nicht publizieren. Dafür gibt es keine Previous-/Expected-Inhaltsversionsfelder. Nach Crash werden vorbereitete/committete Sequenzen und Originalantworten abgeglichen. Unbestätigte Operationen dürfen ein unknown Outcome haben; bestätigte niemals verschwinden oder doppelt wirken. Fehlt eine erforderliche Replica, wartet der Abschluss bis Reconnect oder explizitem administrativem Membership-/Policywechsel. Ein solcher Wechsel kann keine verlorenen Bytes rekonstruieren.

#### 11.1.2 Umplatzierung bestehender Disk-Replikatgruppen

Implementiert sind PG-Node-/Volume-Maskenwechsel und explizites Node-/Volume-Draining innerhalb derselben Storage-Strategie. Zulässige Kopien bleiben erhalten. Ein Volume-Wechsel auf derselben Node verwendet COPY/CATCH_UP, Source-Fencing und einen dauerhaften Cutover; anschließend werden nur die nicht mehr benötigten Daten und Retry-Belege des alten Volumes freigegeben. Bereits bestätigte konkrete Volume-Pins bleiben während gemischter wirksamer PG-Versionen lesbar, auch wenn die alte effektive PG-Maske das neue Ziel noch nicht enthält.

Ein Node-Ersatz baut zunächst eine zusätzliche vollständige Kopie auf. Bis zur separaten, online bestätigten Entfernung der alten Kopie kann das erforderliche Set N+1 Kopien enthalten; ALL gilt für dieses gesamte Zwischen-Set. Deshalb werden zusätzlicher physischer Platz und bei begrenzter physischer Quota entsprechende Credits benötigt. Fehlende Kapazität berechtigt nicht zur vorherigen Verringerung der Redundanz.

Soll der Primary wechseln, fencet der lebende bisherige Primary die Range dauerhaft und übergibt die Rolle an eine bereits committed Replica. READY/Commit binden dieselbe Range und erhöhen ihre Owner-Epoch; logische Quota-Credits wechseln genau einmal den Primary, physische Credits bleiben auf den unveränderten Kopien. Bestätigte Versionen und ursprüngliche Retry-Antworten bleiben erhalten. Terminale Fehlantworten werden vor READY ebenfalls vom bisherigen Primary übernommen, auch wenn ein altes Replikat den Prepare ohne eigenen Beleg abgelehnt hatte; ein Primary-Wechsel darf einen früher abgebrochenen Request nicht nachträglich ausführen. Quelle und Ziel können vor/nach der Entscheidung neu starten und dieselbe Übergabe wiederaufnehmen. Eine Offline-Kopie wird weder durch einen Timeout entfernt noch zur neuen Schreibautorität erklärt.

Beim expliziten Austritt einer EVERYWHERE-Node kann deren Kopie nach sicherer Übergabe entfernt werden. Bis zum ALL-bestätigten Membershipwechsel erzwingen Writes weiterhin die bisherige Kopienzahl und warten deshalb; erst die committed kleinere Membership reduziert den Bedarf. Ein bloßer Volume-Drain verändert EVERYWHERE dagegen nicht und benötigt ein anderes zugelassenes Volume derselben Node oder eine explizite Policy-/Membershipänderung.

Die neuen Übergaben benötigen Capability **16384**, Plan-Schema 5 (`replica_promote`) beziehungsweise 6 (`replica_relocate`) und den dauerhaft erhaltenen Replikationsprotokoll-Marker 2 im System-Manifest. Marker 1 bleibt lesbar; Aktivierung von Marker 2 benötigt Unterstützung aller Mitglieder und verhindert anschließend den Beitritt alter Peers auch nach Löschung des letzten replizierten Buckets. Kapazitäts-/lastgetriebenes Rebalancing bestehender Mehrfachgruppen, Storage-Strategiewechsel und FORCE-Reconciliation verlorener Teilnehmer bleiben eigener Ausbau.

### 11.2 Erasure Coding (Roadmap)

- Policy z. B. `EC(k=4,m=2)`; Range-Group ordnet `DATA_i`/`PARITY_i` zu konkreten Nodes/Volumes zu.
- Bei 2–250-KiB-Beispielobjekten kann **per-Objekt-EC** zu viel Fragment-/RPC-Overhead verursachen. Bevorzugt wird eine zu evaluierende **segment-/stripebasierte EC-Schicht**.
- Für kleine synchrone Appends benötigt EC eine besondere Lösung (z. B. repliziertes durable Write-Ahead-Log + spätere EC-Kompaktierung), andernfalls sehr hohe Write-Amplification und aufwendige Teilstripe-Updates.
- Sicherheitsregel: Eine bestätigte Mutation muss auch vor der EC-Konvertierung ausreichend dauerhaft vorliegen. Ein lokales, unrepiziertes Staging-Log erfüllt keine HA-Durability.
- EC-Profilwechsel sind Datenkonvertierungen und werden über NEXT-Generation mit gemischten vorübergehenden Layouts abgewickelt.

### 11.3 Read Caches und Hotspot-Ranges

- Zusätzliche `READ_CACHE`-Locations sind keine Durable Replicas.
- `ramcache` ausschließlich für Reads, nie als Persistenz-ACK oder Recovery-Quelle.
- Hohe Read-Last kann Split, Selective Caching und mehrere Cache-Kopien auslösen. Hohe Write-/Append-Last soll nicht automatisch die Cache-Kopienzahl erhöhen.
- Ein Cache darf nur **nachweislich gültige Inhalte** liefern. Für **unter ihrer Objekt-ID unveränderliche Inhalte** ist dies einfach; für mutable Objekte und TX-Logs sind Invalidation, Lease oder Owner-validierter Read erforderlich.
- **v1:** Mutierbare und appendbare Objekte werden standardmäßig **nicht** aus nicht kohärenten READ_CACHEs bedient; nur explizit unveränderliche Payloads oder serverseitig validierte Cache-Inhalte sind cachefähig.
- Ein einzelnes Hot-Object kann durch Splits in eine sehr kleine Range isoliert werden, seine Reads werden dann durch zusätzliche Caches repliziert; Writes/Appends bleiben am autoritativen Owner sequenziert.

### 11.4 Tiering

- `hdd` oder `ssd`: dauerhafter Basis-Storage je Bucket; HDD darf SSD nutzen, SSD niemals HDD.
- `ram`: autoritativer replizierbarer Laufzeitspeicher ohne Eviction; `cache`: spätere Strategie mit beliebiger Verdrängung.
- `ramcache`: Premium-Read-Replica-Tier, Kapazität via Budget/Quota und Lastregeln.
- HDD-/SSD-basierte Cache-Locations können später optional ergänzt werden; die PG-Storage-Strategien HDD/SSD/RAM und die reservierte CACHE-Strategie bleiben davon getrennt.

---

## 12. Migration, Ownership und sichere Generationenwechsel

### 12.1 Pro Range zulässiger Zustand

```text
STABLE -> PREPARED -> COPYING -> CATCHING_UP -> CUTOVER -> CLEANUP -> STABLE
```

**PREPARED:** NEXT-Map von allen gebundenen Online-Teilnehmern der Rebuild-Runde committed und angewendet. Nicht teilnehmende Nodes behalten unverändertes Placement und ziehen die Map nach Reconnect nach (§4.3/§4.4). Alter Owner ist autoritativ.

**COPYING:** Snapshot der Range auf Ziel kopieren. Source verarbeitet weiter Writes/Appends und führt ein der Strategie entsprechendes Änderungsjournal (HDD/SSD persistent, RAM repliziert im Arbeitsspeicher).

**CATCHING_UP:** Ziel holt Änderungen, Deletes, TRUNC/CAS, Append-Sequenzen und Dedupe-Status vollständig nach; anschließend werden aktive Subscriptions und ihre Replay-Cursor übertragen (§10.7).

**CUTOVER:** Persistentes Selbst-Fencing des alten Owners, Ziel bestätigt synchronisierten Daten-/Dedupe-/Subscription-Stand; Ownership-Epoch-Wechsel mit Zustimmung aller gebundenen Rundenteilnehmer nach §4.3. Eingefrorene Range-Groups erhalten keinen Cutover.

**CLEANUP:** Neue Owner bedienen Requests; alte Daten erst nach gesichertem Cutover und ohne benötigte Referenzen entfernen.

### 12.2 Routing, ACK-Vertrag und Reads/Writes während des Moves

- Der Server prüft bei **jedem** Objektrequest Bucket, native Objekt-ID, zuständige Range, wirksame Placement-Version und Ownership-Epoch. Ein Request außerhalb der eigenen gültigen Zuständigkeit darf nicht allein aufgrund lokal noch vorhandener Bytes erfolgreich beantwortet werden.
- Mutationen laufen bis Cutover über den alten autoritativen Owner und danach über den neuen. **Bei fehlendem/pausiertem Primary dürfen erreichbare gültige Replikate bereits committed Inhalte lesen und ausliefern**; Reads warten nicht allein wegen Primary-Ausfall. Ein RAM-Replikat im Restore und alte gefencete Kopien sind keine gültigen Readquellen. Schreibautorität wird dadurch nicht neu vergeben. Bereits laufende Operationen dürfen kontrolliert auslaufen, müssen aber in den synchronisierten Cutover-Commitstand eingehen. Fencing und Cutover dürfen keine nachträglichen Writes des alten Owners außerhalb dieses Stands zulassen.
- Routet ein Client aufgrund falscher oder veralteter Informationen an den alten oder einen unzuständigen Node, antwortet dieser mit **301/302** und einem variablen Folgeheader mit Bucket/Range, aktueller bekannter Map-Version, Ownership-Epoch sowie zuständiger Node-ID und Kontaktadresse(n). `301` bezeichnet die committed Neuzuordnung; `302` eine vorübergehende Weiterleitung zu einem aktuell zulässigen Ziel. Ein bloß vorbereitetes NEXT-Ziel ist noch kein gültiger autoritativer Owner.
- Routing-Hinweise werden nur an berechtigte Clients ausgegeben. Kann ein Node die aktuelle Zuständigkeit nicht verlässlich ermitteln, antwortet er mit `503`/`STALE_MAP` und bekannten Map-Kontaktstellen, statt einen ungeprüften Owner zu behaupten. Ist die alte Node bereits offline, lädt das SDK nach Verbindungsfehlern die Map über andere bekannte Clusterkontakte neu.
- Bei nicht erreichbarem Primary kann das SDK eine im aktuellen Replica-Set enthaltene erreichbare Kopie für GET/GET_RANGE/STAT wählen. Eine gültige Replica liest auch ohne vorherigen Failure-Timeout; ein Transportfehler gibt ihr aber niemals Schreibrechte. Der Client übernimmt den Routing-Hinweis bzw. aktualisiert die Map und wiederholt Mutationen mit **derselben Request-ID**. Redirects erzeugen keinen mutierenden Effekt. Redirect-Schleifen werden begrenzt und lösen einen Map-Refresh aus.
- **Ein Durable-Erfolgs-ACK (Standard; ein expliziter ACCEPTED-ACK nach §10.8 bestätigt zunächst nur die atomare Übernahme) garantiert die Einhaltung des zum Commit wirksamen Placements und der zugehörigen Policy**, einschließlich gültiger Schreibautorität, erforderlicher Kopien, tatsächlicher Speicherstrategie und Commitstand. HDD/SSD sind durable; RAM ist ausdrücklich an die Lebensdauer seiner Prozesse/Replikate gebunden und CACHE später verlustbehaftet. Eine veraltete Client-Map schwächt diese Zusage nicht. Bei einem Retry bestätigt eine gespeicherte Erfolgsantwort den ursprünglichen Commit; spätere Placement-Übergänge müssen dessen Daten entsprechend dem vereinbarten Disk-/RAM-Lebensdauervertrag erhalten.
- Ein drainender Node darf noch vorhandene Daten ausliefern, solange er für diesen Read weiterhin autorisiert ist und deren Aktualität nachweisen kann: vor Cutover als Owner, danach nur als weiterhin gültige Lesekopie bzw. mit Owner-validiertem Inhalt. Bloße Existenz alter Bytes reicht nach Update/Delete/TRUNC nicht. Andernfalls antwortet er mit Redirect.
- Alte Primaries werden gefenced und dürfen nach Cutover keine neuen Schreib-ACKs für die alte Autorität ausstellen. Für Read-Caches gilt die separate Validierungssemantik. Nach vollständigem Drain erfolgt `GOAWAY` auf allen Client-Verbindungen (§3.3).

### 12.3 Split/Merge mit Replica-Sets

- Logischer Split kann die bisherigen Replica-Locations für beide Kinder übernehmen: **0 Byte Migration**.
- Beim Merge kompatibler Ranges mit identischem Replica-Set: meist nur Map-/Index-Änderung.
- Bei unterschiedlichen Sets: Planner wählt Ziel-Location-Set unter Wahrung der Failure Domains; Byte-Kosten, Kapazität und Read-/Write-Last entscheiden; in NEXT werden Source und Target getrennt modelliert.
- PG-lokale Generationen und der getrennte NULL-Scope können unabhängige Ranges parallel migrieren, mit I/O-Limits und Recovery-Priorität.

### 12.4 Crash-/Failure-Fälle

| Fehler | Erforderliches Verhalten |
|---|---|
| Source-Crash vor Cutover | Warten und nach Wiederanlauf fortsetzen; keine automatische Ablösung, ausschließlich administrativer Verlust-/Fencing-Pfad bei permanentem Ausfall |
| Target-Crash beim Copy | Unvollständige Zielkopie verwerfen oder validiert fortsetzen; Source bleibt Owner |
| Koordinator-Crash | Warten, nach Reconnect Koordinatorrolle/Fragmente/Belege per RESUME_STATE mitteilen und denselben Lauf fortsetzen |
| Client mit alter Map | 301/302 mit gültigem Ziel, andernfalls 503/`STALE_MAP`; Refresh, idempotentes Retry |
| Ausfall unmittelbar beim Cutover | Persistente Fencing-/Decision-Belege entscheiden; auf erforderliche Peers warten, keine Epoch bloß aufgrund eines Timeouts erhöhen |
| Netzpartition | Keine neue Ownership/Membership durch Timeout; unveränderte unabhängige I/O kann weiterlaufen, abhängige Operationen warten; Forceful Disconnect erfordert administrative Verlustfreigabe und externes Fencing |
| Abmeldewunsch während Migration | Intern `DRAINING` vormerken, bei nächster Statistikabfrage melden, Entleerung im nächsten darauf aufbauenden Plan; keine unsichere sofortige Deletion |
| Lost ACK nach APPEND | Request-ID dedupliziert; kein doppeltes Log-Append |
| PG-Policy-Change oder Bucket-PG-Wechsel parallel | NEXT bindet die freigegebene Zielversion; weitere Änderungen bis zur Folgegeneration in Queue |

---

## 13. HTTP, WebSocket und vollständiger v1-Nachrichtenkatalog

### 13.1 HTTP-Einstieg und Authentifizierung

Ein Go-`net/http`-Server im Daemon bedient Dashboard, Administration und das WebSocket-Upgrade unter derselben Adresse. **STQR wird ausschließlich im Rechenzentrums-Intranet ohne TLS betrieben**: HTTP und ws, keine Zertifikats-/CA-Einrichtung. Bibliotheken für HTTP/WebSocket übernehmen HTTP-Parsing und RFC-konformes Upgrade/Framing; STQR implementiert nur seinen Nachrichten-Codec. WebSocket-Subprotokoll: `stqr.v2`.

| HTTP-Pfad | Methode | Bedeutung |
|---|---|---|
| `/` und `/assets/*` | GET | Eingebettetes Dashboard, statische Assets ohne Secrets |
| `/api/session` | POST | HTTP Basic prüfen, geschützte Browser-Session ausstellen |
| `/api/session` | DELETE | Browser-Session beenden |
| `/api/message` | POST | Genau eine binäre STQR-Request-Nachricht; binäre Antwort mit demselben Codec |
| `/api/volumes` | POST | JSON-Komfort-API für VOLUME_ADD, gleicher Handler |
| `/api/volumes/{id}` | DELETE | VOLUME_REMOVE, gleicher Handler |
| `/api/volumes` | GET | Lokaler Stats-Snapshot auf Volumes gefiltert |
| `/api/ws` | GET + Upgrade | Clients, Dashboard und Peers; Basic oder autorisierte Browser-Session |
| `/api/health` | GET | Authentifizierter lokaler Zustand, keine automatische Membership-Wirkung |

`POST /api/volumes` akzeptiert `{name, source, path, class, size_bytes}` plus `Idempotency-Key` (128-Bit-Hex), bildet exakt VOLUME_ADD ab und liefert `{operation_id,state,volume_id,status}`. Weitere Administration läuft vollständig über `/api/message` oder `/api/ws`; ein separates REST-Endpoint pro OpCode ist nicht erforderlich. HTTP-POST-Requests tragen dieselbe Request-ID wie ihre binäre Nachricht. HTTP-Redirects von `/api/message` werden nicht automatisch verfolgt: 301 wird mit binärem Map-Patch ausgewertet, Credentials werden nicht ungeprüft an andere Hosts weitergereicht.

- Client/Admin: HTTP Basic (`username:password`) über Intranet-HTTP. Erster Admin/Cluster-Token werden automatisch im Klartext in der Config erzeugt; weitere User-/Admin-Passwörter als gesalzene Verifier in den Objekten des EVERYWHERE-System-Buckets (§5.7). Rollen/Bucket-ACL werden serverseitig beim Verbindungsaufbau bestimmt. Native Clients übergeben ihre feste Bucket-ID im Upgrade-Header `X-STQR-Bucket`; der Server prüft dort Existenz und Grant und speichert den aktiven Bucket-Pointer sowie die effektiven Rechte in der WebSocket-Verbindung. Admin- und authentifizierte Cluster-Peer-Rolle werden ebenfalls dort gespeichert. Der Datenpfad verwendet diese gebundenen Capabilities ohne erneute User-/Grant-Lookups; ein Bucket-Wechsel innerhalb derselben Verbindung ist unzulässig. Account-/Grant-Änderungen und Session-Ende invalidieren betroffene Verbindungen vor Bestätigung der Kontrolländerung. HTTP-Einzelrequests werden weiterhin jeweils authentifiziert.
- Browser können für WebSocket nicht beliebige Authorization-Header setzen. Das Dashboard authentifiziert daher zuerst `/api/session` per Basic und verwendet danach ein `HttpOnly`, `SameSite=Strict`-Session-Cookie ohne Secure-Flag für den vorgesehenen HTTP-Betrieb. Upgrade/Mutationen prüfen Origin/Host und CSRF-Token; Credentials gehören weder in URLs noch in lokale Map-Patches. Session-Revocation wird auf bestehenden WebSockets durchgesetzt.
- Node-Rolle: HTTP Basic mit reserviertem Username `node-<node-id-als-32-Hexzeichen>` und Cluster-Token als Credential, gebunden an geprüfte Cluster-/Node-ID in NODE_HELLO. Die lokale Cluster-Konfiguration stellt das Cluster-Token bereit; Usernamen im reservierten Node-Namensraum sind für normale Accounts verboten. Langfristig individuelle Node-Credentials sind möglich. Ein Cluster-Token macht einen Node zu einem vertrauenswürdigen Clusterteilnehmer, nicht zu einem Endbenutzer.
- Authentifizierung erfolgt vor dem Upgrade; keine eigene AUTH_CHALLENGE-Sequenz mehr. Nach erfolgreichem Upgrade sind ausschließlich binäre Messages zulässig. Textnachrichten schließen die Verbindung mit einem Protokollfehler.

### 13.2 Primitive und gemeinsamer Envelope

**Byteordnung Little Endian.** `u8/u16/u32/u64` haben feste Breite. `V` ist ein kanonischer unsigned LEB128/uvarint, höchstens 10 Byte mit geprüftem u64-Überlauf; überlange Kodierungen werden abgewiesen. `ID=16 Byte`, `OID/Digest=32 Byte`, `Bool=u8` mit 0/1. `Blob=V(length)+bytes`, `Text=Blob` mit gültigem UTF-8, `Vec(T)=V(count)+T*`, `Opt(T)=Bool+[T]`. Längen/Counts werden vor Allocation gegen das verbleibende Message-/Ressourcenbudget geprüft. Keine impliziten Padding-Bytes.

```text
Message := version:u8=1 kind:u8 opcode:u16 id:ID body:bytes-to-message-end
kind := 0 FIRE_AND_FORGET | 1 REQUEST | 2 RESPONSE | 3 PUSH
ResponseBody := status:V follow_header:Blob result:opcode-specific
follow_header := Vec(TLV)
TLV := tag:V value:Blob
```

Eine **binäre WebSocket-Message ist exakt eine STQR-Message**; kein zusätzlicher TCP-Length-Prefix und kein Vertrauen in WebSocket-Frame-Grenzen. Die WebSocket-Library setzt fragmentierte Frames zur Message zusammen. v1 maximal 16 MiB pro Message, Bulk-Daten in <=1-MiB-Chunks. Kompression im WebSocket-Transport ist standardmäßig aus, um unnötige CPU-/Memory-Kosten und doppelte Kompression zu vermeiden.

- `id` ist bei REQUEST/FF/PUSH eine eindeutige Event-/Operations-ID, bei RESPONSE die ID des beantworteten Requests. Bei mutierenden Objektrequests ist sie zugleich die persistente Dedupe-ID und bleibt bei Redirect/Retry unverändert. Reuse mit anderer OpCode/Objektadresse/Parametern/Payload-Digest ist 400. Eine neue Session darf dieselbe Operation-ID zur Recovery wiederholen.
- **Q** in den Tabellen = Request mit genau einer terminalen Antwort. **F** = Fire-and-forget ohne Erfolgs-RESPONSE (ausgehandelter Fehlerpfad siehe §10.9). **P** = unaufgeforderter Push. `Q/F` darf der Sender wählen; F liefert keine Erfolgs-/Durability-Zusage an den Sender. Insbesondere Objektmutationen benötigen Q, wenn ein ACK verlangt wird. Fehler bei F können optional über EVENT gemeldet werden, sind aber keine verpflichtende Antwort.
- Requests blockieren nicht die Empfangsschleife: SDKs/Dashboard geben Future/Promise zurück und multiplexen anhand ID. Ein lebender Request bekommt eine terminale Antwort; bei Transportabbruch oder Client-Cancellation kann das Outcome unbekannt sein und muss mit derselben ID geklärt werden. Das ist keine automatische fehlgeschlagene Mutation und kein Membership-Timeout.
- Ein bekannter SHORT-/Offline-/Restore-Zustand eines weiterhin erforderlichen Peers erzeugt keinen impliziten Failure-Timeout: abhängige Requests bleiben ausstehend, solange Transport und aufrufender Context das erlauben. Ein freiwilliges Client-Deadline/Disconnect beendet nur diesen Aufruf. 503 darf fehlende sichere Routing-/Autoritätsinformation melden, ersetzt aber weder die Mitgliedschaftsentscheidung noch das vereinbarte Warten bei bekanntem Peer.
- F bedeutet „kein Warten auf Remote-Antwort“, nicht unbeschränkte Speicherbelegung. Senden erfolgt über eine begrenzte Queue; volle Queue gibt lokal `WOULD_BLOCK` zurück. Kritische Kontrollpushes werden journalisiert und nach Reconnect wiederholt. Telemetrie darf zusammengefasst werden.
- P hat keine direkte Antwort. Semantische READY-/APPLIED-/ACK-Pushes sind eigene Nachrichten mit RoundID/Sequenz als Kausalbezug; sie sind nötig, obwohl kein synchroner Request/Response-Call verwendet wird.

**Status und Folgeheader:** 200 vollständige Daten/Erfolg, 201 angelegt, 202 Adminoperation angenommen, 206 Bereich, 301 committed anderer Owner inkl. MapPatch, 302 temporäres gültiges Ziel, 400 ungültig, 401 Auth, 403 ACL, 404 fehlendes Objekt, 409 Kontrollkonflikt, 410 verlorene Range, 412 CAS/Precondition, 416 Bereich, 499 abgebrochener Stream, 501 spätere/nicht unterstützte Funktion, 503 derzeit nicht ausführbar, 507 physischer Platz/Quota fehlt. Numerische Werte als V, weil sie nicht in u8 passen. Tags: `1=ObjectInfo`, `2=MapPatch`, `3=Text Fehler`, `4=u64 RetryAfterMS` (Hinweis, kein Failure-Timeout), `5=ID OperationID`, `6=Vec(NodeAddress)`, `7=RangeResult`, `8=ID SubscriptionID`, `48=CommitMark` (Capability 8192, noch nicht bestätigter Bucket-Präfix). Unbekannte optionale TLVs werden übersprungen. Erfolgsantworten können Map-Patches als Optimierung tragen. Bei HDD/SSD ist runtime_id Null, bei RAM aus §8.1.1 abgeleitet. Policy.storage_strategy kann CACHE nur mit späterer Capability enthalten. RAM unterstützt SINGLE und REPLICATION wie HDD/SSD; ERASURE bleibt für alle Strategien ein späteres Feature.

### 13.3 Gemeinsame binäre Strukturen

Notation `a:T,b:U` bedeutet Verkettung in genau dieser Reihenfolge. Die unten referenzierten Strukturen sind vollständig rekursiv definiert; Restbytes in einem ausgehandelten Body sind Fehler. Eine Schemaerweiterung benötigt Versions-/Capability-Aushandlung. Go-In-Memory-Layouts sind kein Wireformat.

```text
RoundID = membership:u64,generation:u64,initiator:ID,attempt:u64
Address = node:ID,url:Text
ObjectRef = bucket:ID,object:OID,map_revision:u64,owner_epoch:u64,runtime_id:ID
ObjectInfo = length:u64,payload_digest:Opt(Digest),flags:u32,runtime_id:ID,
             compression:u8,layout_version:u16
ByteCompare = offset:u64,bytes:Blob
Precondition = expected_length:Opt(u64),absent:Bool,compare:Opt(ByteCompare)
ReadCondition = expected_length:Opt(u64),offset:u64,bytes:Blob
RangeResult = offset:u64,length:u64,total_length:u64
Transfer = mode:u8,total_length:u64,digest:Digest,inline:Blob
  # mode 0 INLINE: inline enthält alle Bytes; mode 1 STREAM: inline leer,
  # CHUNK/TRANSFER_END folgen mit operation_id = ID der Ursprungsmessage
NodeAddress = node:ID,addresses:Vec(Text)
Location = node:ID,volume:ID,role:u8,actual_class:u8,fragment_index:u16,flags:u32
RangeEntry = start:OID,prefix_bits:u16,policy_version:u64,owner_epoch:u64,
             state:u8,runtime_id:ID,locations:Vec(Location)
MapPatch = membership:u64,generation:u64,revision:u64,bucket:ID,
           begin:OID,to_end:Bool,end_exclusive:OID,entries:Vec(RangeEntry),
           addresses:Vec(NodeAddress),policies:Vec(Policy)
  # end_exclusive nur relevant wenn !to_end; entries partitionieren [begin,end)
MapImage = revision:u64,buckets:Vec(BucketMap)
BucketMap = bucket:ID,entries:Vec(RangeEntry)
Policy = bucket:ID,version:u64,name:Text,state:u8,storage_strategy:u8,compression:u8,placement_mode:u8,
         redundancy:u8,replicas:u16,ec_k:u16,ec_m:u16,cache_enabled:Bool,
         cache_copies:u16,cache_budget:u64,accounting:u8,guaranteed:u64,
         unlimited:Bool,absolute:u64,metadata_reserve_ppm:u32
Grant = bucket:ID,user:ID,permissions:u32
User = id:ID,name:Text,role:u8,disabled:Bool
Member = id:ID,addresses:Vec(Text),state:u8,tags:Vec(Tag)
Tag = name:Text,value:Text
Membership = epoch:u64,cluster:ID,members:Vec(Member),excluded:Vec(ID)
StatsFilter = scope:u8,nodes:Vec(ID),volumes:Vec(ID),buckets:Vec(ID),include_ranges:Bool
StatsPart = source:ID,boot:ID,snapshot_seq:u64,part_index:u32,part_count:u32,
            digest:Digest,data:Blob
Decision = membership:u64,sequence:u64,previous:Digest,digest:Digest
Proof = node:ID,record_sequence:u64,digest:Digest
Certificate = Vec(Proof)
Reservation = node:ID,volume:ID,bucket:ID,physical_bytes:u64,purpose:u8
LogicalCredit = bucket:ID,primary:ID,credit_epoch:u64,available_growth:u64
Plan = round:RoundID,base_revision:u64,digest:Digest,next:MapImage,
       policies:Vec(Policy),membership:Opt(Membership),reservations:Vec(Reservation),
       logical_credits:Vec(LogicalCredit)
RangeRef = bucket:ID,start:OID,prefix_bits:u16
Cutover = round:RoundID,range:RangeRef,old_epoch:u64,new_epoch:u64,
          source:ID,target:ID,last_sequence:u64,dedupe_digest:Digest,
          subscription_digest:Digest,plan_digest:Digest
ControlChange = decision:Decision,kind:u8,payload:Blob
  # kind 0 ADMIN: payload=AdminChange; kind 1 LOGICAL_CREDITS: payload=CreditChange
AdminChange = admin_opcode:u16,admin_body:Blob
  # admin_body folgt dem Schema des angegebenen C-Admin-Commands;
  # bei USER_CREATE/USER_SET_PASSWORD enthält das Textfeld einen PHC-Verifier,
  # bei TOKEN_ROTATE enthält Blob den Cluster-Token für die Klartext-Node-Configs
CreditChange = bucket:ID,credit_epoch:u64,assignments:Vec(LogicalCredit),
               source_release_proofs:Certificate
Mutation = operation_id:ID,object:ObjectRef,kind:u8,offset:u64,
           new_length:u64,precondition:Precondition,cas_scope:u8,compare:Blob,payload:Transfer
  # kind 1 PUT,2 PUT_RANGE,3 APPEND,4 TRUNC,5 DELETE,6 CAS;
  # compare bei Nicht-CAS leer, cas_scope=0; payload ist Ersatz-/Appendinhalt
AdminAck = operation_id:ID,state:u8,entity:Opt(ID)
SubscriptionDescriptor = subscription:ID,client_session:ID,object:ObjectRef,
                         ranged:Bool,offset:u64,length:u64,cursor:u64,
                         principal:ID,control_revision:u64
```

Enums: NodeState `0 ACTIVE,1 DRAINING,2 PAUSED,3 STOPPING,4 JOINING,5 EXCLUDED`; VolumeState `0 PENDING,1 ACTIVE,2 DRAINING,3 DETACHED,4 FAILED`; Class `0 HDD,1 SSD,2 RAM,3 RAMCACHE`; StorageStrategy `0 HDD,1 SSD,2 RAM,3 CACHE`; Role `0 PRIMARY,1 REPLICA,2 READ_CACHE,3 EC_DATA,4 EC_PARITY`; RangeState `0 STABLE,1 PREPARED,2 COPYING,3 CATCHING_UP,4 FENCED,5 LOST`; Compression `0 RAW,1 GZIP,2 LZ4,3 XZ`; PlacementMode `0 COUNT,1 EVERYWHERE`; Accounting `0 LOGICAL,1 PHYSICAL`; Redundancy `0 SINGLE,1 REPLICATION,2 ERASURE`; UserRole `0 USER,1 ADMIN,2 NODE`; Health `0 OK,1 WARN,2 ERROR`; Scope `0 LOCAL,1 CLUSTER`; AdminAck-State `0 REQUESTED,1 RUNNING,2 FULFILLED,3 FAILED`; ReasonBits `bit0 JOIN,1 DRAIN,2 VOLUME_ADD,3 VOLUME_REMOVE,4 LOAD,5 CAPACITY,6 POLICY,7 FORCE_DISCONNECT,8 ADMIN_TRIGGER,9 GLOBAL_CONTROL`; Purpose `0 GUARANTEE,1 INFLIGHT,2 MIGRATION,3 OPERATING`; Bucket-State `0 ACTIVE,1 LOCKED,2 DELETING`; RebuildPhase `0 IDLE,1 ELECTING,2 COLLECTING,3 SEALED,4 PREPARED,5 MIGRATING,6 FINALIZING`; shutdown `0 DRAIN,1 SHORT,2 CLUSTER`. Permissions Bits ab 0: READ, WRITE, APPEND, DELETE, ADMIN_READ. Keine native LIST-Berechtigung. `Grant` kann nur Admin vergeben; eine Rolle ergibt sich niemals aus einem vom Client behaupteten Enum.

Statistik-Layouts sind exakt §7.1; insbesondere die verschachtelten IOStats-Felder und festen Arrays sind Teil des binären Schemas. `StatsPart.data` ist eine Partition der vollständig serialisierten StatsSnapshot-Bytefolge, kein JSON. Location.volume darf Null sein, wenn die Node das konkrete Volume innerhalb ihrer reservierten Kontingente lokal wählt; tatsächliche Volume-Zuordnung erscheint im StatsSnapshot. Bei expliziter Reservierung/Pinning muss die ID übereinstimmen.

CreditChange wird mit den vorhandenen CONTROL_PREPARE/READY/COMMIT/APPLIED-Nachrichten übermittelt. Alte Kontingentinhaber stoppen neue Reservationsvergaben für die betroffenen Credits, schließen bereits reservierte Mutationen ab und belegen ihren freigegebenen Rest vor der Umverteilung. Erst die neue credit_epoch aktiviert die assignments; alte Credits dürfen danach nicht weiter verbraucht werden. Die Kontrollentscheidung prüft verbleibende Bucket-Nutzung plus alle neuen logischen Wachstumskontingente gegen A; ein geänderter Plan benutzt denselben Übergabevertrag. Dadurch kann kein Kontingent zeitgleich bei altem und neuem Primary gültig sein.

ObjectInfo.payload_digest darf fehlen, wenn kein vollständiger Digest ohne Gesamtobjekt-Scan verfügbar ist; Transfer-/Recordchecksummen bleiben zwingend. Ein 10-Byte-Append darf für einen vollständigen Objektdigest keinen O(n)-Scan auslösen.

Round-/Snapshot-Digests sind SHA-256 über kanonische Bytes, ohne ihr eigenes Digest-Feld; bei Plan/Decision werden die übrigen Felder in Tabellenreihenfolge gehasht. Certificates sind nach Node-ID sortiert und enthalten genau einen Proof jedes erforderlichen Mitglieds. Das Modell schützt vor Crash/Netzfehlern, nicht vor bösartigen authentifizierten Cluster-Nodes; Proofs sind validierte Journalbelege aus gegenseitig authentifizierten Verbindungen, keine erfundene byzantinische Signaturgarantie.

### 13.4 Gemeinsame Session-/Streaming-/Statistiknachrichten

Alle `=>`-Layouts beschreiben `result` einer erfolgreichen RESPONSE. Ohne `=>` und bei Q ist `result` leer; Status/Folgeheader tragen den Abschluss. Fehler-RESPONSEs haben leeres result. F/P haben nie ein RESPONSE-Layout.

| Code | Name / Senderrolle / Modus | Body und erfolgreiche Antwort |
|---|---|---|
| 0x0001 | HELLO / alle / Q | `min_version:u16,max_version:u16,capabilities:u64,client_name:Text` => `version:u16,capabilities:u64,node:ID,cluster:ID,membership:u64,map_revision:u64` |
| 0x0002 | PING / alle / Q/F | `nonce:u64` => `nonce:u64` |
| 0x0003 | GOAWAY / Server / P | `reason:u8,operation:ID,addresses:Vec(NodeAddress),membership:u64,map_revision:u64` |
| 0x0004 | EVENT / Server / P | `cause:ID,status:V,message:Text` |
| 0x0005 | TRANSFER_CHUNK / Besitzer des Transfers / F/P | `operation:ID,part_index:u64,offset:u64,data:Blob` |
| 0x0006 | TRANSFER_END / Besitzer des Transfers / F/P | `operation:ID,total_length:u64,digest:Digest` |
| 0x0007 | CANCEL / alle / F | `operation:ID` |
| 0x0008 | STATS_GET / Admin,Node / Q | `filter:StatsFilter` => `snapshot:StatsSnapshot` oder gestreamt als StatsPart-Pushes, result dann `subscription:ID,snapshot_count:u32` |
| 0x0009 | STATS_SUBSCRIBE / Admin,Node / Q/F | `subscription:ID,filter:StatsFilter,interval_ms:u32` => `subscription:ID` |
| 0x000a | STATS_UNSUBSCRIBE / Admin,Node / Q/F | `subscription:ID` |
| 0x000b | STATS_SNAPSHOT / Server / P | `subscription:ID,part:StatsPart` |
| 0x000c | MAP_PATCH / Server / P | `patch:MapPatch` |
| 0x000d | TRANSFER_BEGIN / Server / P | `operation:ID,total_length:u64,digest:Digest,info:Opt(ObjectInfo),range:Opt(RangeResult)` |

REBUILD_CONFLICT/REBUILD_ABORT sind reservierte vorläufige Nachrichten. Ihre Notwendigkeit, Reason-Codes und genaue Race-Semantik werden erst nach §4.2-Stresstests entschieden; keine feste Grant-/ABORT-Implementierung aus diesem Katalog ableiten. Nach verbindlicher Koordinatorbindung wird ein abgelehnter Plan vom selben Koordinator korrigiert; COPY/Progress-Kennungen binden immer denselben Range-/Round-Stand.

GOAWAY-Reason `0 DRAINED,1 SHORT_SHUTDOWN,2 CLUSTER_SHUTDOWN,3 EXCLUDED,4 PROTOCOL_ERROR`. HELLO ist Versionsaushandlung nach HTTP-Auth, kein zusätzlicher Login. HTTP `/api/message` unterstützt Q mit INLINE-Bodies; umfangreiches Streaming und Push erfordern WebSocket. STATS_GET-Antwortvariante wird mit Capability und Folgeheader-Tag `9=u8 encoding` (`0 INLINE,1 PARTS`) eindeutig markiert; PARTS werden unter ID des Requests vor der terminalen RESPONSE gesendet. Ein Snapshot-Count umfasst die angefragten erreichbaren Nodes, fehlende Nodes werden als Stale-Kontaktstatus im EVENT gemeldet.

### 13.5 Client-Objektnachrichten

Normale Clients bekommen ausschließlich Objektzugriff und die dafür nötigen Routing-/Bucketinformationen. Kein Cluster-Stats oder Volume-/Userzugriff über die native Bucket-Verbindung. Der integrierte S3-HTTP-Endpunkt bildet seinen Key-Namespace separat auf normale Bucket-Objekte ab.

| Code | Name / Modus | Body und erfolgreiche Antwort |
|---|---|---|
| 0x0100 | GET / Q | `object:ObjectRef,condition:Opt(ReadCondition)` => `info:ObjectInfo,data:Transfer` |
| 0x0101 | GET_RANGE / Q | `object:ObjectRef,offset:u64,length:u64,condition:Opt(ReadCondition)` => `info:ObjectInfo,range:RangeResult,data:Transfer` |
| 0x0102 | PUT / Q/F | `object:ObjectRef,pre:Precondition,data:Transfer` => `info:ObjectInfo` |
| 0x0103 | PUT_RANGE / Q/F | `object:ObjectRef,offset:u64,pre:Precondition,data:Transfer` => `info:ObjectInfo,range:RangeResult` |
| 0x0104 | APPEND / Q/F | `object:ObjectRef,pre:Precondition,data:Transfer` => `info:ObjectInfo,start_offset:u64` |
| 0x0105 | TRUNC / Q/F | `object:ObjectRef,length:u64,pre:Precondition` => `info:ObjectInfo` |
| 0x0106 | DELETE / Q/F | `object:ObjectRef,pre:Precondition` |
| 0x0107 | STAT / Q | `object:ObjectRef` => `info:ObjectInfo` |
| 0x0108 | CAS / Q/F | `object:ObjectRef,scope:u8,offset:u64,pre:Precondition,expected:Blob,replacement:Blob` => `info:ObjectInfo` |
| 0x0109 | OP_STATUS / Q | `operation:ID,object:ObjectRef` => `state:u8,original_opcode:u16,original_response:Blob` |
| 0x010a | SYNC_BARRIER / Q | `object:ObjectRef` => leer nach Bestätigung der zuvor angenommenen Mutationen dieses Objekts auf dieser Verbindung; sitzungsübergreifende Belege über §10.8 |
| 0x010b | MAP_GET / Q | `bucket:ID,hash:OID` => `patch:MapPatch` |
| 0x010c | BUCKET_INFO / Q | `name:Text` => `policy:Policy,permissions:u32` |
| 0x0110 | SUBSCRIBE / Q, Capability 512 | `object:ObjectRef,subscription:ID,ranged:Bool,offset:u64,length:u64,resume:Opt(u64)` => `subscription:ID,cursor:u64,info:ObjectInfo,data:Transfer` |
| 0x0111 | UNSUBSCRIBE / Q/F, Capability 512 | `subscription:ID` |
| 0x0112 | OBJECT_UPDATE / P vom Server, Capability 512 | `subscription:ID,cursor:u64,part:u32,parts:u32,change:u8,offset:u64,new_length:u64,data:Transfer` |
| 0x0113 | SUBSCRIPTION_MOVED / P vom Server, Capability 512 | `subscription:ID,cursor:u64,patch:MapPatch` |
| 0x0114 | SUBSCRIPTION_ACK / F, Capability 512 | `subscription:ID,through_cursor:u64` |
| 0x0115 | BUCKET_MAINTENANCE / Q, Single-Node | `object:ObjectRef` (OID=0, nur Bucket relevant) => leer; exklusive Wartung an die Bucket-WebSocket-Sitzung binden |
| 0x0116 | BUCKET_SCAN / Q, Single-Node | `object:ObjectRef` (OID=0), `after:Opt(OID),limit:u32` (1..1000) => `count:u32,(id:OID,info:ObjectInfo)*,next:Opt(OID)`; nur in eigener Wartungssitzung |
| 0x0117 | BUCKET_OBJECT_LIST / Q | `object:ObjectRef` (OID=0), `after:Opt(OID),limit:u32` (1..1000) => `count:u32,(id:OID,info:ObjectInfo)*,next:Opt(OID)`; normale READ-Inventur ohne Wartungssperre, aktuelle Sicht in OID-Reihenfolge, keine Namen-/Prefix-Sortierung |
| 0x0118 | OBJECT_ACCEPTED / Q; zusätzlich F mit Capability 524288, Capability 8192 | `object:ObjectRef,opcode:u16,remaining_native_body` => ursprüngliches Mutationsresultat; Tag 48 trägt den CommitMark; nur vollständige INLINE-Mutationen |
| 0x0122 | CONNECTION_SYNC / Q, Capability 524288 | leer => `boot:ID,receive_cut:u64`; siehe §10.9 |
| 0x0119 | BUCKET_SYNC / Q, Capability 8192 | `bucket:ID,mark:CommitMark` => bestätigter `CommitMark`; alter Boot => 410 |
| 0x011a | DURABILITY_NOTICE / P, Capability 8192 | `mark:CommitMark`; vor einem Subscription-Update mit akzeptiertem Zustand |
| 0x011b | BUCKET_STATFS / Q | `bucket:ID` => `used:u64,total:u64,free:u64,available:u64,quota:u64,quota_limited:Bool`; authentifizierter Bucket-Grant genügt; ohne Quota verfügbarer nutzbarer Cluster-Platz, mit Quota zusätzlich begrenzt; siehe `docs/space.md` |
| 0x011c | BUCKET_OBJECT_LEASE / Q | `ObjectRef,readonly:Bool` => `mode:u8=1,token:ID`; allgemeine exklusive Objekt-Lease über ALL-Mitglieder. READ sowie bei RW WRITE zum Erwerb; jede Objektoperation behält ihren regulären Grant, DELETE erfordert immer DELETE. RO verbietet alle Mutationen. Der alte Name BUCKET_BLOCK_MAINTENANCE bleibt als SDK-Alias erhalten. Der Server interpretiert keine FS-/Disk-/Stripe-Formate. Ursprüngliche Sitzung bleibt gebunden, geroutete Hilfssockets führen den Grant im Header X-STQR-Maintenance mit. Allgemeine Objekt-Leases erlauben interne Range-Migrationen; private Clear-/Clone-Inventuren halten die Platzierung fest. Bei Platzmangel wird gezielte Kapazitätsmigration geweckt; 503 lässt den Client mit gleicher Request-ID warten. 507 erst bei fehlendem geeignetem Cluster-Platz. |
| 0x011d | BUCKET_MAINTENANCE_END / Q | `ObjectRef` => leer; nur ursprüngliche Owner-Sitzung; ALL-Freigabe vor ACK |
| 0x0123 | INVALIDATE / Q | `object:ObjectRef,subscription:ID,ranged:Bool,offset:u64,length:u64,resume:Opt(u64)` => einmalig `subscription:ID,cursor:u64,info:ObjectInfo,data:Transfer`; danach genau eine payloadfreie `OBJECT_UPDATE(change=6 INVALIDATED)` bei der nächsten Objektänderung und Beendigung der Subscription |

CAS-Scope `0 RANGE,1 OBJECT`; OP_STATUS-State `0 UNKNOWN,1 PENDING,2 COMMITTED,3 FAILED,4 EXPIRED`. UNKNOWN/EXPIRED ist keine Zusicherung „nie ausgeführt“. ObjectUpdate-Change `0 REPLACE,1 RANGE_WRITE,2 APPEND,3 TRUNC,4 DELETE,5 RESYNC_REQUIRED,6 INVALIDATED`. SUBSCRIBE/INVALIDATE/UNSUBSCRIBE/ACK benötigen HELLO-Capability `512`; ohne Unterstützung gilt Q => 501 und F wird nicht gesendet. Die initiale SUBSCRIBE- oder INVALIDATE-Antwort belegt keinen Update-Journalplatz und benötigt daher kein zusätzliches ACK. Während des Snapshot-Aufbaus bereits gepufferte SUBSCRIBE-Updates und spätere SUBSCRIBE-Pushes werden über ihren Cursor bestätigt; das terminale INVALIDATED benötigt kein ACK. Die erste SUBSCRIBE-Implementierung publiziert vollständige Replacement-Snapshots, DELETE oder explizites RESYNC_REQUIRED; unvollständige oder unbekannte Teilupdate-Sätze invalidieren den Client-Snapshot.

**Streaming-Regel:** PUT/PUT_RANGE/APPEND mit mode=STREAM eröffnen unter ihrer ID einen begrenzten Staging-Transfer. CHUNKs tragen explizite Offsets; END validiert Gesamtlänge/Digest. Erst dann darf eine Mutation sichtbar werden und Q seinen terminalen Erfolg bekommen. Bei Abbruch werden uncommittete Extents freigegeben. Für GET/SUBSCRIBE-Snapshots kann der Server CHUNK/END-Pushes unter der Request-ID senden und im terminalen result Transfer(mode=STREAM) referenzieren; Clientpufferung ist begrenzt/spoolbar. Nicht vorbereitete CHUNKs werden abgewiesen; der Server kündigt Downstream-Streams vor dem ersten Chunk durch TRANSFER_BEGIN an. Das ist keine zweite RESPONSE und kein Commit-ACK. Bei späteren OBJECT_UPDATE-Streams ist operation die ID des zugehörigen Pushes; dessen Cursor-/Teilmetadaten werden vor den Chunks gesendet. Kleinere Requests anderer IDs dürfen dazwischenliegen. Flow Control erfolgt über Queue-/Staging-Budgets und WebSocket/TCP-Backpressure.

### 13.6 Node-/Wahl-/Plan-/Replikationsnachrichten

Nur authentifizierte NODE-Rolle, gebunden an Membership-Epoch. In der Tabelle bedeutet `P` dauerhafte/periodische Zustandsübermittlung ohne korrelierte RESPONSE. Auf Q/F-Varianten können menschliche Diagnosetools warten, normale Peerabläufe nutzen überwiegend Pushes.

| Code | Name / Modus | Body und erfolgreiche Antwort |
|---|---|---|
| 0x1000 | NODE_HELLO / Q | `cluster:ID,node:ID,membership:u64,addresses:Vec(Text),boot:ID` => `membership:Membership,control_sequence:u64,generation:u64,map_revision:u64` |
| 0x1001 | JOIN / Q | `member:Member,cluster:ID` => `membership:Membership` (erst nach committed Aufnahme) |
| 0x1002 | RESUME_STATE / P | `node:ID,control:ControlWire,proofs:Vec(Proof)` |
| 0x1003 | REBUILD_NEEDED / F | `membership:u64,generation:u64,reasons:u64,state_sequence:u64` |
| 0x1004 | REBUILD_OFFER / P | `round:RoundID,candidate:ID,reasons:u64` |
| 0x1005 | REBUILD_CONFLICT / P | `round:RoundID,holder:RoundID,preferred:ID` |
| 0x1006 | REBUILD_ABORT / P | `round:RoundID,reason:u8,preferred:ID` |
| 0x1007 | STATS_FRAGMENT / P | `round:RoundID,part:StatsPart,control_sequence:u64,pending_changes:Vec(ID)` |
| 0x1008 | REBUILD_SEALED / P | `round:RoundID,certificate:Certificate` |
| 0x1009 | PLAN_PREPARE / P | `plan:Plan,decision:Decision` (groß via ControlTransfer) |
| 0x100a | PLAN_READY / P | `round:RoundID,decision:Decision,status:V,proof:Proof` |
| 0x100b | PLAN_COMMIT / P | `round:RoundID,decision:Decision,certificate:Certificate` |
| 0x100c | PLAN_APPLIED / P | `round:RoundID,decision:Decision,proof:Proof` |
| 0x100d | COPY_BEGIN / Q/F | `round:RoundID,range:RangeRef,source:ID,target:ID,snapshot_seq:u64,transfer:ID` |
| 0x100e | COPY_RECORD / P | `transfer:ID,record_sequence:u64,record:Blob` |
| 0x100f | COPY_END / P | `transfer:ID,last_sequence:u64,records_digest:Digest` |
| 0x1010 | APPLY_LOG / P | `round:RoundID,range:RangeRef,first_sequence:u64,records:Vec(Blob)` |
| 0x1011 | RANGE_PROGRESS / P | `round:RoundID,range:RangeRef,copied_physical:u64,durable_sequence:u64,remaining_physical:u64,handoff_pending:u64` |
| 0x1012 | SOURCE_FENCE / Q/F | `cutover:Cutover` => `last_sequence:u64,fence_proof:Proof` |
| 0x1013 | CUTOVER_PREPARE / P | `cutover:Cutover,source_proof:Proof,target_proof:Proof,decision:Decision` |
| 0x1014 | CUTOVER_READY / P | `cutover:Cutover,decision:Decision,status:V,proof:Proof` |
| 0x1015 | CUTOVER_COMMIT / P | `cutover:Cutover,decision:Decision,certificate:Certificate` |
| 0x1016 | CUTOVER_APPLIED / P | `cutover:Cutover,decision:Decision,proof:Proof` |
| 0x1017 | CLEANUP / Q/F | `round:RoundID,range:RangeRef,through_epoch:u64` |
| 0x1018 | FINALIZE_PREPARE / P | `round:RoundID,decision:Decision,needrebuild:Bool` |
| 0x1019 | FINALIZE_READY / P | `round:RoundID,decision:Decision,proof:Proof` |
| 0x101a | FINALIZE_COMMIT / P | `round:RoundID,decision:Decision,certificate:Certificate` |
| 0x101b | FINALIZE_APPLIED / P | `round:RoundID,decision:Decision,proof:Proof` |
| 0x101c | REPLICA_PREPARE / Q | `header:Blob(ReplicaMutationHeaderV1)` => `already_prepared:u8`; reserviert einen begrenzten Payload-Transfer oder bestätigt denselben persistierten Request |
| 0x101d | REPLICA_READY / Q | `header:Blob(ReplicaMutationHeaderV1)` => leer nach vollständiger Prüfung und dauerhaftem unsichtbarem Prepare; Primär-Fingerprint und Originalergebnis müssen exakt stimmen |
| 0x101e | REPLICA_COMMIT / Q | `header:Blob(ReplicaMutationHeaderV1)` => leer erst nach dauerhafter Entscheidung und lokaler atomarer Veröffentlichung; ausschließlich gebundener Primary |
| 0x101f | REPLICA_COMMITTED / Q | `header:Blob(ReplicaMutationHeaderV1)` => `state:u8`; persistierter Zustand des identischen gebundenen Requests, kein neuer Commit |
| 0x1020 | REPLICA_ABORT / Q | `header:Blob(ReplicaMutationHeaderV1)` => leer; nur vor Commit, behält Abort-Beleg gegen verspätetes Prepare |
| 0x1021 | CONTROL_PREPARE / P | `change:ControlChange` |
| 0x1022 | CONTROL_READY / P | `decision:Decision,status:V,proof:Proof` |
| 0x1023 | CONTROL_COMMIT / P | `decision:Decision,certificate:Certificate` |
| 0x1024 | CONTROL_APPLIED / P | `decision:Decision,proof:Proof` |
| 0x1025 | NODE_STATE / P | `node:ID,state:u8,state_sequence:u64,operation:ID` |
| 0x1026 | SHUTDOWN_PREPARE / P | `shutdown:ID,mode:u8,membership:u64` |
| 0x1027 | SHUTDOWN_READY / P | `shutdown:ID,node:ID,control_sequence:u64,proof:Proof` |
| 0x1028 | SHUTDOWN_STOP / P | `shutdown:ID,certificate:Certificate` |
| 0x1029 | SUBSCRIPTIONS_HANDOFF / P, später | `round:RoundID,range:RangeRef,last_object_sequence:u64,descriptors:Vec(SubscriptionDescriptor),events:Vec(Blob),digest:Digest` |
| 0x102a | SUBSCRIPTIONS_READY / P, später | `round:RoundID,range:RangeRef,digest:Digest,proof:Proof` |
| 0x102b | CONTROL_TRANSFER_BEGIN / F | `operation:ID,opcode:u16,length:u64,digest:Digest` |
| 0x102c | CONTROL_TRANSFER_END / F | `operation:ID,digest:Digest` |
| 0x102d | MEMBERSHIP_PREPARE / P | `decision:Decision,next:Membership,forceful:Bool,accept_data_loss:Bool,external_fencing_confirmed:Bool` |
| 0x102e | MEMBERSHIP_READY / P | `decision:Decision,status:V,proof:Proof` |
| 0x102f | MEMBERSHIP_COMMIT / P | `decision:Decision,certificate:Certificate` |
| 0x1030 | MEMBERSHIP_APPLIED / P | `decision:Decision,proof:Proof` |
| 0x1031 | RAM_RESTORE / Q/F | `range:RangeRef,runtime_id:ID,target:ID,transfer:ID` => `runtime_id:ID,last_sequence:u64` |
| 0x1032 | RUNTIME_RESET_PREPARE / P | `decision:Decision,range:RangeRef,previous_runtime:ID,new_runtime:ID,empty_proofs:Certificate` |
| 0x1033 | RUNTIME_RESET_READY / P | `decision:Decision,proof:Proof` |
| 0x1034 | RUNTIME_RESET_COMMIT / P | `decision:Decision,certificate:Certificate` |
| 0x1035 | RUNTIME_RESET_APPLIED / P | `decision:Decision,proof:Proof` |
| 0x1036 | PEER_ADMIN_REQUEST / Q | `actor:ID,username:Text,operation:ID,opcode:u16,body:Blob` => vollständiger innerer RESPONSE-Body (`status:V,follow_headers:Blob,result`); nur nach NODE_HELLO, Ziel prüft den aktuellen Admin-Account selbst |
| 0x1037 | PEER_VERIFY_ADMIN / Q | `actor:ID,username:Text` => `actor:ID,username:Text`; Gegenrichtung derselben gebundenen Peer-Verbindung, Abgleich mit aktuellem autoritativem Accountstand, keine Rollenbehauptung und kein Membership-/Commit-Beleg |
| 0x1038 | PEER_DIRECTORY / F, Q für Diagnose | `cluster:ID,sender:ID,nodes:Vec(NodeAddress)`; nur geprüfte Peer-Identität, Absender-ID muss dem gebundenen Peer entsprechen; persistiert/vereinigt Kontaktinformationen und verteilt Änderungen weiter, keine Membership- oder Placement-Autorität |
| 0x1040 | GLOBAL_RESERVE / Q | `claim:GlobalClaim` => leer; dauerhafte Reservierung des globalen Membership-/Admin-Slots |
| 0x1041 | GLOBAL_PREPARE / Q | `proposal:GlobalProposal` => `proof:Proof`; vollständiger, gehashter und geflushter Systemobjektgraph ist Voraussetzung für READY |
| 0x1042 | GLOBAL_COMMIT / Q | `schema:u16=1,decision:Decision,ready:Blob(Certificate)` => `proof:Proof`; exakt ein READY jedes gebundenen Teilnehmers |
| 0x1043 | GLOBAL_APPLY / Q | `schema:u16=1,decision:Decision` => `proof:Proof`; erst nach dauerhaftem COMMIT, Veröffentlichung des System-Heads und Installation der Laufzeitsicht |
| 0x1044 | GLOBAL_RELEASE / Q | `schema:u16=1,decision:Decision,applied:Blob(Certificate)` => `proof:Proof`; genau ALL-APPLIED, wiederholbar auch nach Freigabe |
| 0x1045 | GLOBAL_ABORT / Q | `claim:GlobalClaim` => `proof:Proof`; persistierte Absage einer nicht committed Runde, auch ohne vorherige Reservierung |
| 0x1046 | GLOBAL_NODE_INFO / Q | `schema:u16=1` => `schema:u16=1,node:ID,metadata_volume:ID,class:u8,current:Blob(NodeHelloAck),head:Digest,system_image:Digest` |
| 0x1047 | GLOBAL_SYSTEM_CHUNK / Q | `schema:u16=1,object:Digest,offset:u64,total:u64,data:Blob,final:Bool` => `next_offset:u64`; höchstens 1 MiB Daten, finaler Inhalt gegen Objekt-Digest geprüft |
| 0x1048 | FROZEN_BUCKET_USAGE / Q | `claim:Blob(GlobalClaim),bucket:ID` => `logical_live_bytes:u64`; nur für die im eigenen dauerhaft reservierten Slot eingefrorenen Buckets, gebundener Absender muss Initiator sein |
| 0x1049 | PURGE_DELETED_BUCKET / Q | `claim:Blob(GlobalClaim),bucket:ID,description_revision:u64` => leer nach Entfernung aller lokalen Objekt-/Retry-Einträge; nur bereits committed DELETE-Intents, Mutationslock zwischen begrenzten Seiten freigeben |
| 0x104a | VOLUNTARY_LEAVE / Q | `node:ID` => leer erst nach ALL-RELEASED und dauerhaft abgeschlossenem Koordinatorauftrag; der gebundene Absender muss selbst ausscheiden |
| 0x104b | APPLY_BUCKET_CODEC / Q | `claim:Blob(GlobalClaim),bucket:ID,description_revision:u64,compression:u8` => leer nach atomaren physischen Umschreibungen aller eigenen Live-Objekte; logische Inhalte und Retry-Ergebnisse bleiben unverändert |
| 0x104c | CLUSTER_STOP_CERT / Q | `schema:u16=1,decision:Decision,applied:Blob(Certificate)` => leer nach dauerhafter Übernahme des STOP; alle Mitglieder müssen im Zertifikat vertreten sein und der eigene APPLIED-Beleg muss exakt übereinstimmen |
| 0x104d | BUCKET_OWNER_INVENTORY / Q | `schema:u16=1,bucket:ID,user:ID,username:Text,required_permission:u32,owner_map_digest:Digest,after:Opt(OID),limit:u32` => `records:Vec(oid:OID,length:u64,compression:u8),more:Bool,[next:OID]`; höchstens 1000 Records, aktuelle Account-/ACL-Prüfung, nur lokale autoritative Objekte, System-Bucket ausgeschlossen |
| 0x104e | VERIFY_FRONTEND_OPERATION / Q | `operation:ID,binding_digest:Digest` => leer bei tatsächlich aktivem, bereits authentifiziertem Frontend-Auftrag; Ursprungsnode prüft Context, Bucket und ursprüngliche Berechtigung erneut |
| 0x1050 | RANGE_RESERVE / Q | `plan:RangeHandoffPlan` => leer; dauerhafte Reservierung der vollständigen bisherigen Parent-Range und physischer Zielkapazität |
| 0x1051 | RANGE_SNAPSHOT_BEGIN / Q | `schema:u16=1,plan:Digest,final:Bool` => leer |
| 0x1052 | RANGE_OBJECT_BEGIN / Q | `schema:u16,plan:Digest,transfer:ID,record:RangeObjectRecord,[base_digest:Digest]` => leer; Schema 1 vollständige logische Extents, Schema 2 In-place-Delta einer Shadow-Kopie mit `base_digest`, Schema 3 unverändert kodierte Chunks |
| 0x1053 | RANGE_OBJECT_CHUNK / Q | Schema 1: `schema:u16=1,plan:Digest,transfer:ID,offset:u64,data:Blob`; Schema 2 für kodierte Chunks: `schema:u16=2,plan:Digest,transfer:ID,offset:u64,length:u64,skip:u64,decoded_length:u32,codec:u8,raw_crc:u32,encoded_crc:u32,data:Blob` => leer; höchstens 1 MiB Daten, Sparse-Lücken ausgelassen |
| 0x1054 | RANGE_OBJECT_END / Q | `schema:u16=1,plan:Digest,transfer:ID,digest:Digest` => leer; kanonische Version vor Import-Memo dauerhaft schreiben |
| 0x1055 | RANGE_REQUEST_RECORDS / Q | `schema:u16=1,plan:Digest,records:Vec(RangeRequestRecord)` => leer; maximal 64 Records |
| 0x1056 | RANGE_SNAPSHOT_END / Q | `schema:u16=1,plan:Digest,digest:Digest` => `digest:Digest` für Bulk bzw. `proof:Proof` für finalen READY-Stand |
| 0x1057 | RANGE_COMMIT / Q | `commit:RangeHandoffCommit` => `proof:Proof`; bindet exakt beide READY-Belege |
| 0x1058 | RANGE_DONE / Q | `schema:u16=1,plan:Digest` => `proof:Proof`; Ziel erst nach Source-Cleanup, Source beendet nach Zielbeleg |
| 0x1059 | RANGE_OBSERVE / Q/F | `plan:Blob(RangeHandoffPlan),commit:Blob(RangeHandoffCommit)` => leer bei Q; nicht beteiligte Nodes vereinigen committed Map-Ausschnitte |
| 0x105a | RANGE_ARCHIVE / Q | `offset:u64` => `next_offset:u64,done:Bool,records:Vec(Blob(plan:Blob,commit:Blob))`; maximal 24 Records bzw. 1 MiB |
| 0x105b | RANGE_OBJECT_PROBE / Q | `schema:u16=1,plan:Digest,record:RangeObjectRecord` => `present:Bool,[digest:Digest]`; bei `present=false` optional `base_digest:Digest,page_size:u32=4096,count:u32,hashes:Digest[]` für eine passende dichte Raw-Shadow-Kopie bis 64 MiB; Memo und die tatsächlichen Basisbytes prüfen |
| 0x105c | RANGE_ABORT / Q | `plan:RangeHandoffPlan` => leer; vor FENCE/READY/COMMIT auf beiden Teilnehmern dauerhaft absagen, auch ohne vorheriges RESERVE; verspätete RESERVE derselben Runden-ID bleiben abgewiesen |
| 0x105d | RANGE_RAM_STATE / Q | `schema:u16=1,plan:Digest` => `schema:u16=2,holding_boot:ID,source_boot:ID,live_ready:Bool,committed:Bool,digest:Digest,ready_proof:Opt(Proof),logical_used:u64`; READY ist nur im haltenden RAM-Prozess live |
| 0x105e | RANGE_RAM_LOST_OFFER / Q | `plan:Blob(RangeHandoffPlan),old_source_boot:ID,new_source_boot:ID` => leer; schließt einen nicht committed RAM-Offer nach bestätigtem Prozesswechsel und ohne überlebenden versiegelten Zielstand |
| 0x105f | RANGE_RAM_LOST_COMMIT / Q | `commit:Blob(RangeHandoffCommit),old_source_boot:ID,new_source_boot:ID` => `proof:Proof`; übernimmt ausschließlich die historische Commit-Entscheidung bei Verlust beider alten RAM-Kopien und hält die verlorene Runtime unlesbar |


| 0x1060 | QUOTA_CHECKPOINT / Q | `schema:u16=1,claim:Blob(GlobalClaim),buckets:Vec(bucket:ID,measure_usage:Bool)` => JSON `QuotaNodeSnapshot` (siehe unten); nur unter exakt eigenem ALL-Slot, Nutzungszählung nur unter Bucket-Fence oder für einen noch nicht angelegten Bucket |
| 0x1061 | QUOTA_REQUEST / Q | `schema:u16=1,transfer:ID,bucket:ID,quota_epoch:ID,needed:u64` => `granted:Bool,[grant:Blob(QuotaGrant)]`; Spender bucht freie Credits vor der Antwort dauerhaft aus |
| 0x1062 | QUOTA_GRANT / Q | `grant:QuotaGrant` => `received:Proof`; Empfänger schreibt die Gutschrift vor der Antwort dauerhaft, Wiederholung bleibt idempotent |
| 0x1063 | QUOTA_ACK / Q | `schema:u16=1,transfer:ID,received:Proof` => leer; nur der gebundene Empfänger bestätigt den Transfer |
| 0x1064 | BUCKET_OWNER_USAGE / Q | `schema:u16,bucket:ID,user:ID,username:Text,owner_map_digest:Digest` => `used:u64`; Schema 1 für delegierte aktuelle Admins, Schema 2 nur zwischen aktuellen Cluster-Mitgliedern für interne Kapazitäts-/Reservierungsaggregation (`user=0,username=""`); pro Owner inkrementell gepflegte Live-Bytes; Map-Abweichung oder notwendiger unerreichbarer Owner liefert 503 statt Teilmessung |
| 0x1065 | FORCE_ADMIN_REQUEST / Q | `schema:u16=1,user:ID,username:Text,operation:ID,body:Blob(FORCE_DISCONNECT)` => `status:u16,result:Blob`; Empfänger prüft aktuellen Admin selbst und koordiniert nur als niedrigste verbleibende Node-ID |
| 0x1066 | FORCE_RANGE_ENVELOPE / Q | `schema:u16=1,claim:Blob(GlobalClaim),opcode:u16,body:Blob` => Antwort des inneren Range-Kommandos; ausschließlich unter exakt eigenem FORCE-Slot und mit gebundenem Peer, nur Snapshot-/Probe-/State-/Commit-Recovery |
| 0x1067 | FORCE_RANGE_RECOVERY / Q | `schema:u16=1,claim:Blob(GlobalClaim),action:u8,payload`; `0:offset:u64` => JSON `{Next,Done,Reports}` (max. 24 Teilnehmerstände); `1:plan:Blob(RangeHandoffPlan)` bricht unbestätigtes Angebot ab; `2:plan:Blob` beendet einen durch Ausschluss unvollendbaren committed Teilnehmerclaim; `3:plan:Blob` vervollständigt einen bestehenden Source-COMMIT am überlebenden Ziel; `4:plan:Blob` sichert einen versiegelten Zielstand zur Übernahme durch den FORCE-Systemgraph; Aktionen 1..4 => leer |
| 0x1068 | FORCE_CONTROL_STATE / Q | `schema:u16=1` => JSON `{Schema,Node,Current,Slot,Committed}`; COMMIT samt Proposal, ALL-READY und eigenem durable COMMIT-Proof; nur gebundene Kontrollteilnehmer |
| 0x1069 | FORCE_CONSTRUCTION / Q | `claim:Blob(GlobalClaim)` => leer nach dauerhafter Konstruktionsbarriere; nur Initiator des exakt reservierten FORCE-Slots |
| 0x1070 | FORCE_ADOPT_COMMIT / Q | `schema:u16,user:ID,username:Text,request:Blob(FORCE_DISCONNECT-Body),proposal:Blob(GlobalProposal),ready:Blob(Certificate),witness:Proof` => `applied:Proof`; übernimmt ausschließlich eine bereits verbindliche, lokal vorbereitete Elternentscheidung |
| 0x1072 | QUOTA_PHYSICAL / Q | `JSON(GlobalClaim)` => `JSON{Node,Volumes:[{ID,Class,Free,Active,Usage:[{Bucket,Logical,Physical,Objects}]}]}`; ausschließlich für den eigenen identischen ALL-Slot, Kandidaten für physische Zusagen |
| 0x1073 | QUOTA_PREVIEW / Q | `bucket:ID` => `JSON{volume_id:remaining_own_physical,...}`; nur authentisierte Cluster-Mitglieder, administrative Vorschau, kein Admission-Beleg |
| 0x1074 | REPLICA_MUTATION_CHUNK / Q | `header:Blob(ReplicaMutationHeaderV1),offset:u64,data:Blob` => leer; strikt fortlaufend, höchstens 1 MiB je Chunk |
| 0x1075 | REPLICA_TOPOLOGY_READY / Q | `schema:u16=1,plan:Digest` => `proof:Proof`; bei Plan-Schema 5 zusätzlich `logical_used:u64`; dauerhafte Bereitschaft für Replica-Remove oder Primary-Rollenübergabe ohne offenen Datencommit, an den reservierten Plan gebunden |
| 0x1076 | REPLICA_TOPOLOGY_CLEANUP / Q | `schema:u16=1,plan:Digest` => leer; entfernt nach verbindlichem Replica-Remove oder Volume-Wechsel nur die auf dem alten Volume tatsächlich nicht mehr erforderlichen Objekt-/Retry-Kopien, vor Target-DONE |
| 0x1077 | REPLICA_ABORT_HISTORY / Q, Capability 16384 | `schema:u16=1,plan:Digest,count:V,(RequestRecord,binding_epoch:u64,binding_sequence:u64,set_hash:Digest,status:u16,previous_length:u64)*`; höchstens 64 Records, nur terminale Abbrüche der reservierten Range vom bisherigen Primary an das Ziel; dauerhafte Übernahme vor READY, keine Payload-/COMMIT-Übernahme |
| 0x1071 | VOLUME_RECOVERY_READY / Q | `claim:Blob(ControlClaim),image:Digest` => `ready:Proof`; ausschließlich vom im Claim gebundenen Teilnehmer an das Übernahmeziel, nur für die identische lokal persistierte READY-Entscheidung |



Die zusätzlichen Q-Übergabepfade beschreiben den konkreten Single-Primary-Prototyp.
Sie setzen NODE_HELLO voraus und ersetzen die gesondert geplanten P-Varianten
nicht stillschweigend. Der Plan-Digest ist SHA-256 seiner Binärdarstellung.


Die PG-Administration verwendet eigene Nachrichten; die bestehende Objektclient-
Policy wird dadurch nicht stillschweigend erweitert:

**Umstellung auf zentrale PG-Storage-Policies (§5.2):** Die folgende Tabelle mit
`schema=1` sowie das bisherige flache `Policy`-Layout dokumentieren den bisherigen
Stand. Für das Zielmodell sind PG-Beschreibungen und SET-Nachrichten ausdrücklich
zu versionieren: Sie übertragen die vollständige PG-Storage-Policy einschließlich
Node-Auswahl und binden unveränderliche PG-Versionen. Bucket-Anlage und PG-Wechsel
müssen eine konkrete PG-ID referenzieren; ein bisheriges `group=null` wird beim
Upgrade auf eine explizite Standard-PG abgebildet. Vorhandene abweichende
Bucket-Storage-Verträge werden in entsprechende PGs überführt und dabei erhalten.
`BUCKET_SET_POLICY` darf im Zielmodell keine Storage-Overrides mehr erzeugen.
Clientseitig aus der PG aufgelöste effektive Storage-Werte sind reine Projektionen,
keine zweite Konfigurationsquelle. Die versionierte Range-/Map-Repräsentation muss
PG-ID und wirksame PG-Version auch bei teilweise umgestellten Buckets eindeutig
binden. Bestehende Frames dürfen weder still umgedeutet noch erweitert werden.

| Opcode | Nachricht | Body / Antwort |
|---|---|---|
| 0x2030 | PLACEMENT_GROUP_LIST / Q | `schema:u16=1,after_group_id:Text,limit:u32` => `Text(JSON{groups,next})`, maximal 1000 Gruppen |
| 0x2031 | PLACEMENT_GROUP_SET / Q | `schema:u16=1,group:ID,expected_revision:u64,name:Text,nodes:Blob(JSON PlacementNode[])` => vorhandenes Admin-ACK; Revision 0 legt an; geänderte benutzte Maske erhält zunächst Desired-Status (202) |
| 0x2032 | PLACEMENT_GROUP_DELETE / Q | `schema:u16=1,group:ID,expected_revision:u64` => Admin-ACK; referenzierte/gerade umgestellte Gruppen liefern 409 |
| 0x2033 | BUCKET_SET_PLACEMENT_GROUP / Q | `schema:u16=1,bucket:ID,expected_policy_version:u64,group:Opt(ID)` => Admin-ACK; Änderung läuft über Desired-Policy |

**Implementierter zentraler PG-Pfad:** Der PG-Katalog verwendet `schema=2`. Jede
Effective-/Desired-Version enthält `version`, `node_selection`, `nodes`, optionale
`failure_domains` und `storage` mit Klasse, Kompression, Platzierungsmodus,
Redundanz/ACK und Read-Cache-Einstellungen. Die bisherigen flachen Policy-Bytes
bleiben als abgeleitete Projektion unverändert; serverseitige Bucket-/Range-Bezüge
binden sie an die wirksame PG-Version. System-Images prüfen die Übereinstimmung.
Alte flache Admin-Anfragen wählen eine zentrale Kompatibilitäts-PG für ihren
Storage-Vertrag; sie ändern keine gemeinsame PG und erzeugen keine Overrides.

| Opcode | Aktueller zusätzlicher Pfad | Body / Antwort |
|---|---|---|
| 0x2031 | PLACEMENT_GROUP_SET / Q, Schema 2 | `schema:u16=2,group:ID,expected_revision:u64,name:Text,settings:Blob(JSON PlacementMask)` => Admin-ACK; die Versionsnummer der neuen PG-Version vergibt der Server |
| 0x2033 | BUCKET_SET_PLACEMENT_GROUP / Q, Schema 2 | `schema:u16=2,bucket:ID,expected_policy_version:u64,group:Opt(ID),limits:BucketLimitsWire` => Admin-ACK; fehlende PG bedeutet Standard-PG |
| 0x2034 | BUCKET_CREATE_IN_GROUP / Q | `schema:u16=1,bucket:ID,name:Text,group:ID,limits:BucketLimitsWire` => Admin-ACK |
| 0x2035 | BUCKET_GROUP_CAPACITY / Q | `schema:u16=1,group:ID,bucket:ID,strategy:u8,profile:u8,overhead:u32`; Schema 2 ergänzt `accounting:u8` am Ende => Kontingentvorschau unter der Ziel-PG-Maske; Klasse aus der PG, Null-Bucket-ID für Neuanlage |
| 0x2036 | VOLUME_ADD_WITH_GROUPS / Q, node-lokal | bisheriger VOLUME_ADD-Body, danach `schema:u16=1,groups:Vec(ID)` => Admin-ACK; persistente Placement-Sperre bis zur Aufnahme in die gewählten Listen |
| 0x2037 | VOLUME_PLACEMENT_RELEASE / Q, node-lokal | `volume:ID` => Admin-ACK nach Prüfung der Listenergänzungen; unvollständige Blacklist-Änderungen liefern 409 |
| 0x2038 | USER_LIST_PAGE / Q | `schema:u16=1,after_name:Text,limit:u32,query:Text,ids:Vec(ID)` => `Text(JSON{users,next,total,all_total,node,boot,captured_ns})`; pro User ID, Name, numerische Rolle, Disabled-Zustand und kumulative logische `read_bytes`/`write_bytes` als Dezimalstrings, keine Verifier |
| 0x2039 | BUCKET_LIST_PAGE / Q | gleicher Request wie USER_LIST_PAGE => `Text(JSON{buckets,next,total,all_total,active,locked})`; keine internen Retry-Belege |

`BucketLimitsWire = accounting:u8,guaranteed:u64,unlimited:Bool,absolute:u64,metadata_reserve_ppm:u32`.
PG-Listen- und Löschoperationen behalten Schema 1; PG-Listeneinträge ergänzen die abgeleiteten Zähler `bucket_count` und `pending_buckets`. Beim Volume-Hinzufügen werden
angehakte Listen im vorhandenen globalen PG-Commitweg ergänzt. Die lokale Sperre
überlebt Neustarts; Volumes werden als PENDING gemeldet und erst nach sicherer
Freigabe reguläre Placement-Ziele. Eine committed Desired-Whitelist darf das neue
Volume bereits für Migration verwenden, während ihre alte Version es weiter
ausschließt; eine Blacklist muss das Volume bereits effektiv ausschließen.
Die Administration zeigt für unterbrochene Vorgänge „PG-Listen fortsetzen“.

Bestehende Ranges behalten ihre effektive PG-Version, bis ihre Daten sicher
übergeben bzw. gemäß Zielpolicy umgestellt wurden. Freigegebene Zielversionen
werden pro Range wirksam; erst nach allen betroffenen Bucket-Übergängen gilt die
PG-Änderung insgesamt als erfüllt (§5.3). Die System-PG wird ausschließlich durch die
Membership gepflegt. Lokale Node-Admin-Wrapper dürfen diese globalen Nachrichten
nicht ausführen; NODE_SHUTDOWN erlaubt dort nur DRAIN/SHORT (0/1), kein CLUSTER (2).

Der konkrete globale Kontrollpfad verwendet zusätzlich Kind `3=CLUSTER_SHUTDOWN`.
Sein unveränderlicher System-Manifest bindet Shutdown-ID, Initiator, Membership-Epoch
und Kontrollsequenz. PREPARE hält neue Objektmutationen an und flusht alle lokalen
Volumes vor READY. Der Slot erhält diese Sperre über Abstürze; nach Veröffentlichung
erhält sie der committed Manifest bis zum tatsächlichen Prozessneustart. STOP wird
erst nach ALL-APPLIED/ALL-RELEASE verteilt. Eine Node ohne STOP bleibt angehalten;
das gespeicherte Zertifikat wird nach Reconnect nachgeliefert. Der lokale STOP-Marker
kennzeichnet beim nächsten Prozessstart die erfüllte Shutdown-ID. Alte Zertifikate
dürfen diesen neuen Prozess nicht erneut beenden. Membership und Placement ändern
sich dabei nicht. Eine Zustell-Deadline für STOP kann nur die Nachlieferung verzögern,
niemals eine fehlende READY-Bestätigung ersetzen.

```text
RangeHandoffPlan = schema:u16=2,before:Blob(MapPatch),after:Blob(MapPatch),
                   source:ID,target:ID,volume:ID,moving_start:OID,
                   moving_prefix:u16,compression:u8,physical_reserve:u64,attempt:ID
# Plan-Schema 3 ergänzt replica_add:Bool=true; Schema 4 replica_remove:Bool=true.
# Beide verändern die ganze Parent-Range und erhalten deren Primary-Location.
# Schema 5 ergänzt replica_promote:Bool=true (nur Rollenwechsel).
# Schema 6 ergänzt replica_relocate:Bool=true (ein Volume auf derselben Node).
# Schema 3..6 sind exklusiv; 5/6 benötigen Capability 16384 und Protokoll-Marker 2.
RangeHandoffCommit = schema:u16=2,plan:Digest,snapshot:Digest,
                     source_ready:Proof,target_ready:Proof,logical_used:u64
# Schema 3 ergänzt quota_used:u64 für physische Absolute-Credits.
RangeObjectRecord = bucket:ID,object:OID,length:u64,
                    compression:u8,deleted:Bool
RangeRequestRecord = request:ID,record:RangeObjectRecord,
                     fingerprint:Digest,offset:u64
ReplicaMutationHeaderV1 = JSON{Schema:1,Volume:ID,Request:RequestRecord,
                              Binding:{Epoch:u64,Sequence:u64,SetHash:Digest},
                              Opcode:u8,Offset:u64,Length:u64,
                              Expected:Base64,Options:MutationOptions}
# RequestRecord bindet ID, Key{Bucket,Object}, Fingerprint und Result{Info,Offset}.
# Opcode: 1 PUT, 2 PUT_RANGE, 3 APPEND, 4 TRUNC, 5 DELETE, 6 CAS.
# Zustände: 1 PREPARED, 2 DECIDED, 3 PUBLISHED, 4 ABORTED.
```

`attempt` ist eine vor der ersten Reservierung erzeugte, von Retries unverändert
übernommene Runden-ID. Nach bestätigter Absage darf derselbe Parent mit einer
neuen Runden-ID erneut geplant werden. Plan-Schema 1 ohne `attempt` wird nur für
ältere Journalbelege dekodiert. Ein vor FENCE abgelehntes Ziel darf keinen
unauflösbaren aktiven Source-Slot zurücklassen. Ungeclaimte Kopierfragmente
abgebrochener Angebote werden seitenweise aufgeräumt; aktuelle lokale Eigentümer
und neue aktive Übergaben haben dabei Vorrang vor der Bereinigung.

Globale Quota-/Policy-Änderungen verwenden Claim-Schema 2: Hinter `required`
folgt `frozen_buckets:Vec(ID)` (1..64, kanonisch sortiert und eindeutig).
Diese Liste ist Bestandteil des Entscheidungsdigests und des Kontrolljournals.
RESERVE wartet unter dem lokalen Mutationslock laufende Writes ab; danach dürfen
nur diese Buckets bis RELEASE/ABORT keine neuen Writes bestätigen. Reads und
andere Buckets bleiben zugänglich. Quota-Verkleinerungen summieren unter dieser
ALL-Barriere frische autoritative Nutzung aller Teilnehmer; eine lokal leere
Admin-Node darf daher keine zu kleine globale Quota bestätigen. Claim-Schema 1
bleibt die Darstellung ohne Bucket-Fence.

Recovery verwendet ebenfalls Kontrollkind `4`, mit Claim-Schema `6`: Auf die
bestehenden Ausschlussfelder folgen `expected_membership:u64`,
`already_retired:Vec(ID)` und `mode:u8`. Mode 1 bereitet eine gefencete Node-Rettung
vor (`accept_data_loss=false`); Mode 2 übernimmt Volumes und ergänzt
`target:ID,origins:Vec(Digest),volumes:Vec(ID)` (jeweils kanonisch sortiert).
Mode 2 hat eine leere Ausschlussliste und erhält die Membership-Epoch; Mode 1
entfernt die benannten Nodes und erhöht sie. Alle Überlebenden beziehungsweise
aktuellen Mitglieder sind erforderlich. Die Systemmanifest-Erweiterung
`VolumeRecoveries` bindet je Ursprung die ursprüngliche Map-Patch, den HOLD-/
Übernahmebereich und die vollständige übernommene Volume-Gruppe. FORCE_ADOPT_COMMIT
Schema 2 ergänzt unmittelbar nach `schema:u16` ein `recover_only:Bool`; Schema 1
bleibt unverändert. Bereits verbindliche Volume-Übernahmen zählen ebenfalls als
wiederaufzunehmende Elternentscheidungen.

Der ausdrückliche FORCE-Pfad verwendet Kind `4` und Claim-Schema `3`.
Nach `required` folgen `frozen_buckets:Vec(ID)` (auch leer), dann
`operation:ID,administrator:ID,username:Text,accept_data_loss:Bool,external_fencing_confirmed:Bool,nodes:Vec(ID)`.
Die Ausschlussliste ist nichtleer, eindeutig und nach Node-ID sortiert; beide
Freigaben müssen wahr sein. Alle verbleibenden Mitglieder sind erforderlich.
Der Entscheidungsdigest bindet diese Felder einschließlich des administrativen
Auftrags. Ein FORCE-Slot sperrt neue lokale Objektmutationen und normale
Range-Übergänge. Aufräumarbeiten prüfen diese Sperre unmittelbar vor jeder
physischen Löschung unter demselben Mutationslock erneut.

Unter ALL-Survivor-Reservierung werden unterbrochene Übergaben abgeglichen:
Unbestätigte Angebote mit lebender Quelle können dauerhaft abgesagt werden,
auch nach READY; das Ziel wird zuerst geschlossen. Existierende COMMITs werden
niemals zurückgenommen. Überleben beide Teilnehmer, wird der bestehende COMMIT
am Ziel vervollständigt, bevor Quota-Wasserstände erfasst werden. Ist ein
committed Ziel ausgeschlossen, ist seine obsolete Quellkopie kein Ersatz für
möglicherweise neuere Ziel-Writes. Ein überlebender versiegelter Zielstand einer
ausgeschlossenen Quelle wird privat festgehalten und erst durch den neuen
Systemgraph autoritativ. Unversiegelte Fragmente begründen keine Autorität.

Vor Änderungen an Range-Daten wird unter ALL-Survivor-Reservierung zusätzlich
auf jeder verbleibenden Node die dauerhafte Konstruktionsbarriere 0x1069 gesetzt.
Eine davor abgebrochene Ausschlussrunde stellt den vorherigen Kontrollslot und
Koordinatorauftrag wieder her; nach Beginn der Konstruktion wird dieselbe Runde
wiederaufgenommen, statt vorbereitete Übernahmen stillschweigend zu verwerfen.

Claim-Schema `4` erweitert Schema 3 am Ende um `expected_membership:u64`:
Dies ist die ursprünglich vom Administrator beobachtete Epoch. Wird vorher ein
bereits verbindlicher Membership-COMMIT rekonstruiert, bleibt die ursprüngliche
Anfrage einschließlich Operations-ID daran gebunden. Schema `5` ergänzt danach
`already_retired:Vec(ID)` für Opfer, deren normales kooperatives Ausscheiden durch
einen bekannten vorangegangenen COMMIT bereits entschieden war. Diese Liste
benötigt einen lokal vorhandenen Membership-Beleg und darf keine beliebigen
historischen oder bereits ausgeschlossenen IDs einschleusen. Schema-3-Digests
bleiben unverändert.

0x1068 sammelt tatsächliche globale COMMIT-Belege einschließlich des exakten
ALL-READY-Zertifikats; READY allein wird niemals als COMMIT ausgegeben. Über
0x1070 übernehmen überlebende Teilnehmer dieselbe bereits verbindliche
Entscheidung vor der neuen Ausschlussrunde. Das umfasst Administration,
Cluster-Shutdown, Beitritt, kooperativen Austritt und einen früheren FORCE-COMMIT.
Ein nur auf dem gebundenen Beitrittskandidaten vorhandener COMMIT wird ebenfalls
berücksichtigt. Ein bereits durch den Eltern-COMMIT entzogener Adminzugriff bleibt
entzogen. Überlagerte angewendete Elternentscheidungen werden als dauerhafte
Vorfahren archiviert; frühere Operations-IDs bleiben nach weiterem FORCE und
Neustart beantwortbar. Dies ersetzt keine fehlenden Belege ausgeschlossener Nodes.

Noch nicht vollständig umgesetzt ist die Ablösung einer **uncommitted** früheren
FORCE-Konstruktion sowie eines gebundenen, noch uncommitted Beitritts. Diese Fälle
blockieren bzw. antworten 409; private versiegelte Daten dürfen nicht zur bloßen
Fortsetzung der Administration verworfen werden.


Für diese Neuzuordnung ergänzt QUOTA_CHECKPOINT Schema `2` nach dem Claim um
`planned_system_image:Digest`. Die Messung benutzt genau diesen vorab übertragenen
Kandidaten, ohne ihn zu veröffentlichen. Neu als LOST markierte Ranges zählen
keine zu löschenden alten Kopien; übernommene versiegelte Zielobjekte zählen mit.
FORCE erzeugt neue Quota-Epochen aus dieser Belegung. Unbestätigte Transfers alter
Epochen bleiben historische Debits; sie werden weder erstattet noch erneut
anwendbar und blockieren keine spätere Administration. Bereits reparierte
LOST-Ranges werden durch verspätete historische PREPAREs nicht erneut bereinigt.



Der konkrete logische bzw. physische Quota-Pfad verteilt eine endliche Absolute-Quota als
Schreibbudgets auf die Nodes. Die Summe aller Budgets entspricht der Bucket-Grenze.
Eine Node bestätigt Wachstum ausschließlich aus ihrem eigenen Budget; bereits
vorhandenes Budget benötigt keinen erreichbaren zentralen Koordinator. Bei Mangel
sammelt ein unabhängiger Worker freie Credits anderer Mitglieder ein. Kleine
APPENDs erhalten nach Möglichkeit wiederverwendbare Budgets von mindestens 64 KiB.
Sind alle befragten Mitglieder erreichbar und keine ausreichenden Credits frei,
folgt 507. Eine unerreichbare erforderliche Credit-Quelle wird nicht durch einen
Timeout für verloren erklärt; der Schreibzugriff wartet mit 503/Retry.

Ein Credit-Transfer hat kein automatisches Rückbuchungsdatum: erst DEBIT beim
Spender flushen, dann RECEIVE beim Empfänger flushen, dann ACK beim Spender.
Verlorene Antworten werden durch erneutes Senden desselben Grants geheilt.
Dauerhafte Transfers stehen im lokalen `quota.stqr`-Journal. Ein globaler
Checkpoint darf erst beginnen, wenn alle ausgegebenen Grants bestätigt und alle
Range-Übergaben abgeschlossen sind. Der System-Manifest enthält je endlichem
Bucket eine `quota_epoch:ID`, die Grenze und je Node `bytes`, `grants` und `ranges`:
Die letzten beiden Felder sind Journal-Sequenz-Watermarks. Historische Transfers
werden nach dem Checkpoint nicht erneut verrechnet. Änderungen der Grenze erzeugen
eine neue Quota-Epoch; auch A→B→A darf keine alten Grants wieder gültig machen.
Quota-Verkleinerungen verwenden die bestehende ALL-Bucket-Fence.

`RangeHandoffCommit.logical_used` zählt die Live-Objektlängen des versiegelten
Snapshots; Tombstones und Retry-Records zählen nicht. Quelle und Ziel berechnen
diesen Wert selbst und binden ihn in ihre READY-Journale. Die Quelle gibt dieses
Budget erst mit ihrem COMMIT ab; das Ziel erhält es erst mit seinem COMMIT. Bei
Migration innerhalb derselben Node bleibt das Gesamtbudget unverändert.
Commit-Schema 1 wird für alte Belege mit `logical_used=0` dekodiert; logische
Übergaben schreiben Schema 2. Physische Quotas verwenden Schema 3 mit zusätzlichem
`quota_used:u64`, dem exakt auf die Zielnode übertragenen Absolute-Kontingent.
Die Source-READY wird vor dem finalen Target-READY dauerhaft gespeichert, damit
ein Retry denselben Betrag behält. Das Objektclient-Policy-/Map-Format bleibt gleich.

```text
QuotaGrant = schema:u16=1,transfer:ID,bucket:ID,quota_epoch:ID,
             source:ID,target:ID,bytes:u64,debit:Proof
QuotaNodeSnapshot (JSON) = {"Node":ID,"Grants":u64,"Ranges":u64,
  "Buckets":[{"Bucket":ID,"Allowance":u64,"Used":u64,"Physical":u64?},...]}
```

QUOTA_CHECKPOINT Schema 3 enthält nach dem Claim immer `planned_system_image:Digest`
(Null, wenn kein Recovery-Kandidat vorliegt), danach
`Vec(bucket:ID,measure_usage:Bool,measure_physical:Bool)`.
`Physical` erscheint in der JSON-Antwort nur für eine angeforderte physische Messung.
Schema 1/2 bleiben für bestehende logische Quotas unverändert.
RANGE_SNAPSHOT_END Schema 2 ergänzt nach dem Snapshot-Digest `quota_used:u64`;
Schema 1 bleibt ohne dieses Feld. RANGE_STATE Schema 3 ergänzt nach dem logischen
Messwert ebenfalls `quota_used:u64`, einschließlich Recovery versiegelter RAM-Ziele.
Die Capability `PHYSICAL_QUOTAS=2048` schützt diese Erweiterungen und die Zusagen
im System-Manifest: erst nach Unterstützung aller betroffenen Nodes aktivieren;
ein älterer Kandidat wird bei vorhandenen Quota-Features nicht verbindlich aufgenommen.

Die Aktivierung wird im System-Manifest monoton als `QuotaProtocol=1` bewahrt,
auch nachdem der letzte solche Bucket entfernt wurde: alte physische Scope-Belege
können weiterhin im Recovery-/Archivgraph vorkommen. Ein Downgrade ohne diese
Capability darf sie nicht nachträglich als logische Credits deuten.

Die lokale logische Belegung wird pro Bucket als einzelner Zähler gecacht und
mit erfolgreichen Storage-Commits fortgeschrieben. Retry-Ergebnisse verändern ihn
nicht erneut. Ein neues Placement bzw. ein Neustart erzwingt eine frische Zählung.
Der administrative Messpfad liest diese Werte mit gebundenem Owner-Map-Digest;
er ist kein Credit-/Aufnahmebeleg. Warme Messungen laufen ohne Objektindex-Scan.

Auf Volume-Ebene gibt `GuaranteedAllowance` ein begrenztes physisches Budget aus
der eigenen Bucket-Reserve frei. Es ist unabhängig von `InFlightAllowance` und darf
keine fremde Bucket-Reserve verbrauchen. Der Verbrauch wird innerhalb des physischen
Commits anhand des Netto-Wachstums verrechnet; ein Retry belastet ihn nicht erneut.
Das alte `UseGuaranteed` erlaubt dem vertrauenswürdigen Besitzer den Zugriff auf die
gesamte Volume-Reserve und eignet sich deshalb nicht für geteilte Bucket-Garantien.
Die persistenten `QuotaReserves` und die transaktionalen Admission-Callbacks aus
§5.5.1 setzen die Verteilung/Wiederherstellung um; ein Budget-Argument allein ist
weiterhin kein Beleg.

Die physische Aufnahme kann unabhängig davon 507 melden. Absolute-Credits werden
in der jeweiligen Accounting-Einheit geführt; die Garantie-Zusagen sind davon
unabhängige, im System-Manifest gebundene physische Reservierungen (§5.5.1).

Der Snapshot-Digest bindet in Übertragungsreihenfolge je Objekt
`u8=0,RangeObjectRecord,Objektdigest` und je Retry `u8=1,RangeRequestRecord`.
Der Objektdigest bindet `RangeObjectRecord` sowie je vorhandenem Payload-Chunk
`offset:u64,Blob(data)`. Leere/Sparse-Objekte benötigen keine Null-Payload-Chunks.
Bei einer committed Desired-Policy darf nur die bewegte Child-Range auf deren
Policy-Version voranschreiten; unveränderte Geschwister behalten ihre bisherige
Version. Reads wählen anhand dieser Range-Version die passende effektive bzw.
Desired-Klasse und PG. Der globale Abschluss darf erst erfolgen, wenn sämtliche
Ranges die gewünschte Version erreicht haben und die Scope-Übergaben beendet
sind. Bereits passende lokale Ziele werden bevorzugt; eigene kanonische Daten
werden niemals zur Umkodierung gelöscht, sondern atomar mit ihrer eigenen
Import-Allowance umgeschrieben. Kompressionsänderungen ohne Placement-Änderung
benötigen keine Datenwanderung; alle Teilnehmer bestätigen die physischen
Umschreibungen vor Veröffentlichung der neuen Policy.

Import-Memos liegen im privaten lokalen Index; sie ersetzen keine READY- oder
COMMIT-Belege. Nach DONE werden sie seitenweise entfernt. Der Kontrolllog wächst
nicht um einen dauerhaft aufzubewahrenden JSON-Eintrag für jedes kopierte Objekt.

Physische Import-Reserven werden vor dem Zugriff durch Clients aus dem
persistierten Plan und den Zielindizes rekonstruiert. Sie sind getrennt von
garantierten Bucket-Reserven; ein Import darf nur seine eigene physische
Allowance konsumieren. Source-Cleanup entfernt die durch den Übergabebeleg identifizierte physische Kopie,
ohne eine logische DELETE-Mutation zu erfinden. Native RAM-Schreibrequests binden
die erste Range-Runtime vor dem Senden; nach Totalverlust der einzigen RAM-Kopie
bestätigt ein lokaler Scope erst die neue leere Runtime. Eine vorhandene Replica
darf dadurch niemals durch einen leeren Ersatz unterschlagen werden.



Diese Q-Nachrichten bilden den explizit bestätigten Teilnehmerpfad für **globale** Membership-/Admin-Entscheidungen. Sie ersetzen keinen Range-Scope und legen dessen späteren Race-/Wahlalgorithmus nicht fest. Sie sind nur nach NODE_HELLO zulässig; der gebundene Absender muss der Initiator der referenzierten Runde sein. Ein noch nicht aktivierter dauerhafter Controller antwortet 503. Unvollständiger oder widersprüchlicher Zustand erzeugt keine Erfolgsantwort. P-Nachrichten des Katalogs bleiben die gesonderten Push-Varianten; Q und P werden nicht stillschweigend als identische Feldfolgen interpretiert.

```text
GlobalBaseMembership = membership:Membership,control_sequence:u64=0,
                       generation:u64=1,map_revision:u64=0
GlobalClaim = schema:u16=1,membership:Blob(GlobalBaseMembership),
              sequence:u64,head:Digest,generation:u64,map_revision:u64,
              system_image:Digest,round:RoundID,required:Vec(ID)
GlobalProposal = schema:u16=1,claim:Blob(GlobalClaim),kind:u16,
                 system_image:Digest,has_next_membership:Bool,
                 [next_membership:Blob(GlobalBaseMembership)]
```

`kind=1` ändert Membership, `kind=2` globale Administration. `required` ist streng nach Node-ID sortiert, duplikatfrei, höchstens 10.000 Einträge. Bei Membership-Änderung ist die Vereinigung aus bisherigen und neuen Mitgliedern erforderlich; bei Administration die unveränderte vollständige Membership. `next_membership` ist genau bei `kind=1` vorhanden. Die eingebettete Membership verwendet den vorhandenen NODE_HELLO-Antwortcodec mit den oben festen drei Zusatzwerten; die tatsächlichen Ausgangszähler stehen separat im Claim. Ein System-Image ist ein normales SHA-256-adressiertes Manifestobjekt des EVERYWHERE-System-Buckets mit Referenzen auf Account-/PG-/Bucketobjekte und Map-Checkpoints. Die Veröffentlichung seines Heads erfolgt atomar erst nach ALL-COMMIT; reine Übertragung seiner Kinder ändert noch keine Authentifizierung oder Placement-Autorität. Die Aktivierung im Daemon benötigt zusätzlich Bootstrap, Wiederaufnahme und Installation dieser Sicht.

Für diesen globalen Teilnehmerpfad wird `Decision.digest` als SHA-256 über `Text("STQR control decision v1"), membership:u64, sequence:u64, previous:Digest, kind:u16, payload:Blob` berechnet. `payload` ist die kanonische Folge `Blob(GlobalBaseMembership), RoundID, generation:u64, map_revision:u64, system_image:Digest, required:Vec(ID), proposed_system_image:Digest, has_next_membership:Bool, [Blob(GlobalBaseMembership)]`. Damit sind Ausgangs-Membership, Initiator/Versuch, Ausgangs-Checkpoint, Teilnehmermenge, Objektgraph und Ziel-Membership unabhängig von der zustellenden Verbindung gebunden. Leere Go-Slices und nil-Slices sind auf dem Wire dieselbe leere Vec und dürfen nach Reconnect keine unterschiedlichen Zusagen ergeben.

```text
ControlWire = membership:u64,generation:u64,round:RoundID,coordinator:ID,
              phase:u8,needrebuild:Bool,snapshot_digest:Digest,
              plan_digest:Digest,decision_sequence:u64
```

RAM_RESTORE nutzt COPY_RECORD/APPLY_LOG unter derselben transfer-ID für Daten/Tombstones/Dedupe und endet mit COPY_END; beim Q-Abschluss ist die wiederhergestellte Kopie vollständig validiert, aber eine neue Ownership darf nur nach den allgemeinen Regeln aktiviert werden. Ein Runtime-Reset benötigt Verlust-/Leerbelege aller bisherigen erforderlichen RAM-Replikate bzw. die ausdrücklich freigegebene Ausschlussentscheidung; neue Map-Revision und Runtime-ID werden vor Wiederaufnahme gemeinsam veröffentlicht.

ControlTransfer transportiert einen großen bereits definierten Body unter reservierter ID via TRANSFER_CHUNK; END validiert Länge/Digest und dispatcht den ursprünglichen Opcode genau einmal. Zulässig nur für NODE-Pushes. COPY_RECORD/APPLY_LOG transportieren **logische** Records gemäß folgendem kanonischen Schema, unabhängig von physischen Disk-Offsets oder RAM-Zeigern:

```text
CopyRecord = schema:u16=1,kind:u8,range_sequence:u64,object:OID,
             logical_length:u64,logical_offset:u64,extent_length:u64,
             last_part:Bool,payload:Blob,dedupe:Opt(DedupeRecord)
DedupeRecord = operation:ID,request_digest:Digest,opcode:u16,status:V,
               result:Blob,append_offset:u64
```

Kind `0 OBJECT_EXTENT,1 TOMBSTONE,2 DEDUPE_ONLY,3 ARENA_DESCRIPTOR,4 ZERO_EXTENT`. ZERO_EXTENT enthält nur logischen Offset und extent_length, Payload ist leer; damit wird bei Migration kein riesiger Nullbereich übertragen. Bei OBJECT_EXTENT ist extent_length gleich der unkomprimierten Payloadlänge. OBJECT_EXTENT-Payload besteht aus unkomprimierten logischen Bytes und wird am Ziel gemäß Zielpolicy komprimiert; physische Codec-Bytes werden nicht als Anwendungsdaten missverstanden. Extent-Payload umfasst maximal 1 MiB und ist an logical_offset einzufügen; last_part beendet den vollständig übertragenen Objektzustand dieses Snapshot-Transfers. TOMBSTONE hat leeren Payload; DEDUPE_ONLY enthält einen DedupeRecord ohne Payload. ARENA_DESCRIPTOR benutzt logical_offset für den Tail-Anfang und Payload=`capacity:u64,used:u64`; die Zielnode allokiert eigenen physischen Platz. Result im DedupeRecord ist das originale erfolgreiche/fehlgeschlagene opcode-spezifische RESPONSE-result aus §13, kein roher In-Memory-Puffer. COPY_END prüft den Digest der geordneten Recordfolge und den letzten vollständigen Range-Stand; Teilobjekte werden nicht publiziert. APPLY_LOG nutzt dieselbe Form für neue Extents/Tombstones/Dedupe, geordnet nach range_sequence; ein neuer logischer Längenstand ersetzt die vorige Extent-Sicht erst beim letzten Teil derselben durch `range_sequence` zugeordneten Mutation. Der Transport benötigt dadurch keinen fertig festgelegten physischen On-Disk-Recordcodec. Für späteres Subscription-Replay sind `events` kanonisch kodierte OBJECT_UPDATE-Bodies. Fehlende Unterstützung wird vor dem Plan als Capability-Konflikt erkannt.

### 13.7 Vollständige Administration

ADMIN oder ausdrücklich ADMIN_READ für reine Leseoperationen. `C` bedeutet globale CONTROL_CHANGE; `L` lokal im angesprochenen Daemon persistent; `G` löst einen Generationsgrund aus. Annahme einer lang laufenden Operation antwortet 202 + AdminAck und später EVENT/Stats-Status; ein 202 ist kein abgeschlossener Drain/Policywechsel. Q liefert immer auch Ablehnungen wie 403/507; F hat keinen Rückkanalvertrag.

| Code | Name / Modus / Wirkung | Body und erfolgreiche Antwort |
|---|---|---|
| 0x2000 | ADMIN_GET / Q | `section:u8` => `image:AdminImage` |
| 0x2001 | VOLUME_ADD / Q/F / L,G | `name:Text,source:u8,path:Text,class:u8,size_bytes:u64` => `ack:AdminAck` |
| 0x2002 | VOLUME_REMOVE / Q/F / L,G | `volume:ID` => `ack:AdminAck` |
| 0x2003 | BUCKET_CREATE / Q/F / C,G | `policy:Policy` => `ack:AdminAck` |
| 0x2004 | BUCKET_SET_POLICY / Q/F / C,G | `policy:Policy,expected_policy_version:u64` => `ack:AdminAck` |
| 0x2005 | BUCKET_SET_QUOTA / Q/F / C | `bucket:ID,accounting:u8,guaranteed:u64,unlimited:Bool,absolute:u64,metadata_reserve_ppm:u32,expected_policy_version:u64` => `ack:AdminAck` |
| 0x2006 | BUCKET_RENAME / Q/F / C | `bucket:ID,name:Text` => `ack:AdminAck` |
| 0x2007 | BUCKET_LOCK / Q/F / C | `bucket:ID,locked:Bool` => `ack:AdminAck` |
| 0x2008 | BUCKET_DELETE / Q/F / C,G | `bucket:ID,[delete_orphan_users:Bool]` => `ack:AdminAck` |
| 0x2009 | BUCKET_GRANT / Q/F / C | `grant:Grant` => `ack:AdminAck` |
| 0x200a | BUCKET_REVOKE / Q/F / C | `bucket:ID,user:ID` => `ack:AdminAck` |
| 0x200b | USER_CREATE / Q/F / C | `user:User,password:Text` => `ack:AdminAck` |
| 0x200c | USER_UPDATE / Q/F / C | `user:User` => `ack:AdminAck` |
| 0x200d | USER_SET_PASSWORD / Q/F / C | `user:ID,password:Text` => `ack:AdminAck` |
| 0x200e | USER_DELETE / Q/F / C | `user:ID,[delete_exclusive_buckets:Bool]` => `ack:AdminAck` |
| 0x200f | CLUSTER_TOKEN_ROTATE / Q/F / C | `version:u64,new_token:Blob` => `ack:AdminAck` |
| 0x2010 | NODE_DRAIN / Q/F / L,G | `node:ID` => `ack:AdminAck` |
| 0x2011 | NODE_SHUTDOWN / Q/F / L | `node:ID,mode:u8` => `ack:AdminAck` |
| 0x2012 | CLUSTER_SHUTDOWN / Q/F / C | `mode:u8=2` => `ack:AdminAck` |
| 0x2013 | FORCE_DISCONNECT / Q/F / C,G | `nodes:Vec(ID),accept_data_loss:Bool,external_fencing_confirmed:Bool,expected_membership:u64` => `ack:AdminAck` |
| 0x2014 | NODE_RECOVERY_BEGIN / Q / C,G | `nodes:Vec(ID),accept_data_loss:Bool=false,external_fencing_confirmed:Bool=true,expected_membership:u64` => `ack:AdminAck`; erhält Datenbereiche als HOLD (§8.2.3) |
| 0x2015 | VOLUME_RECOVERY_STAGE / Q / L | `name:Text,path:Text` => `Text(JSON{volume_id,state})`, Status 201; vorhandenen Datenträger vormerken, niemals formatieren |
| 0x2016 | VOLUME_RECOVERY_COMMIT / Q / C,G | `expected_membership:u64,volumes:Vec(ID)` => `ack:AdminAck`; Volume-IDs nichtleer, eindeutig und aufsteigend, höchstens 10000; vollständige passende Herkunftsgruppen übernehmen |
| 0x2017 | VOLUME_RECOVERY_RELEASE / Q / L | `volume:ID` => `Text(JSON{released:Bool})`; nur vorgemerkte, noch nicht aktivierte Volumes freigeben |
| 0x2014 | NODE_SET_TAGS / Q/F / C,G | `node:ID,tags:Vec(Tag)` => `ack:AdminAck` |
| 0x2015 | PEER_CONNECT / Q/F / L | `url:Text` => `ack:AdminAck` |
| 0x2016 | REBUILD_TRIGGER / Q/F / G | `reasons:u64` => `ack:AdminAck` |
| 0x2017 | SCRUB_START / Q/F / L | `volume:ID` => `ack:AdminAck` |
| 0x2018 | AUDIT_GET / Q | `after_sequence:u64,limit:u32` => `entries:Vec(AuditEntry)` |
| 0x2019 | ADMIN_OPERATION_STATUS / Q | `operation:ID` => `ack:AdminAck,status:V,detail:Text` |
| 0x201a | NODE_CONFIG_GET / Q / L | leer => `config_json:Text` (versionierte lokale Feldansicht ohne Secrets, aktiver Listener/Volumes-Pfad und restart_required) |
| 0x201b | NODE_CONFIG_SET / Q / L | `field_patch_json:Text` (typisiertes JSON-Objekt einzelner erlaubter Felder) => `config_json:Text`; Validierung/atomare Config-Persistenz; Identitäten/verwaltete Volume-Liste nicht überschreibbar |
| 0x201c | VOLUME_CANDIDATES / Q / L | leer => `candidates_json:Text` (JSON der Library-Structs aus §8.2.2) |
| 0x201d | VOLUME_RESCAN / Q/F / L,G | `volume:ID` => `ack:AdminAck`; vorhandenes Backend neu auf Kapazität prüfen und zusätzlich nutzbaren Platz übernehmen, kein Resize des Devices selbst |
| 0x201f | VOLUME_GROW_INFO / Q / L | `volume:ID` => `kind:u8,current:u64,available:u64,maximum:u64`; kind 0 Datei, 1 Blockdevice, 2 RAM; Größen in Bytes; Datei/RAM maximal current+available (auf Seiten abgerundet, int64-Grenze), Blockdevice volle physische Größe |
| 0x2020 | VOLUME_GROW / Q / L,G | `volume:ID,size_bytes:u64` => `ack:AdminAck`; Datei/RAM explizite, auf 4096 Bytes ausgerichtete Zielgröße, Blockdevice size_bytes=0 übernimmt volle physische Größe; die konkret aufgelöste Device-Zielgröße wird vor der Layoutänderung im bestehenden Operationsbeleg gespeichert; niemals schrumpfen, bei Platzmangel 507 |
| 0x2021 | USER_LIST / Q | leer => `users:Vec(User)`; nach Benutzername sortiert, ausschließlich öffentliche Accountfelder, keine Passwortverifier |
| 0x2022 | BUCKET_LIST / Q | `after_name:Text,limit:u32` (1..1000) => `page_json:Text` mit `{buckets:[BucketDescription...],next:Text}`; leeres after_name startet, leeres next beendet die Liste; nur Admin, User-Freigaben als Unterarray je Bucket, keine internen Retry-Belege; Listenansicht ergänzt bei endlicher logischer Quota `used_bytes:u64` als Live-Belegung (bei Lesefehlern stattdessen `usage_error:Text`, niemals eine vorgetäuschte Nullbelegung) |
| 0x2023 | BUCKET_QUOTA_CAPACITY / Q | `bucket:ID,strategy:u8,object_size_profile:u8,previous_overhead_ppm:u32` => `used:u64,available_physical:u64,reserved_other_physical:u64,maximum:u64,nodes:u32,overhead_ppm:u32,profiles:Vec(key:u8,label:Text,typical_bytes:u64,overhead_ppm:u32)`; ID null = neuer Bucket; Profil 255 bewahrt eine bestehende Pauschale, sonst wird sie aus dem Format berechnet |
| 0x2028 | BUCKET_CLEAR / Q, Admin | `bucket:ID` => `objects:u64`; offline, Single-Node-Maintenance; persistente Replay-Sperre |
| 0x2029 | BUCKET_CLONE / Q, Admin | `source:ID,target:ID` => `objects:u64`; frischer physisch leerer Zielbucket; veröffentlicht objektweises COW ohne initiale Payload-Kopie, `objects=0` bezeichnet synchron kopierte Objekte; Grants bleiben getrennt |
| 0x202a | BUCKET_MAINTENANCE_STATUS / Q, Admin | leer => leer nach rein lesendem Capability-/Erreichbarkeits-Preflight aller Mitglieder; vor jeder Bucket-Allokation |
| 0x202b | BUCKET_LEASE_STATUS / Q, Admin | `bucket:ID` => `Text(JSON{active,bucket,epoch,sequence,owner_node,username,resumable,releasing})`; lokale Lease-Sicht, ohne privaten Token; kein System-Bucket |
| 0x202c | BUCKET_LEASE_REVOKE / Q, Admin | `bucket:ID,expected_epoch:u64,expected_sequence:u64` => leer erst nach dauerhafter Freigabe auf allen beteiligten Nodes; Anfrage an den gemeldeten Owner-Node, abweichende Lease 409, nicht erreichbare Beteiligte bleiben gefencet |
| 0x201e | VOLUME_CAPACITY_GET / Q / L | leer => `filesystem_available:u64,ram_available:u64,ram_limit:u64`; Available-Wert für das aktive Volume-Verzeichnis, verfügbarer System-RAM und wirksame RAM-Grenze nach optionalem Budget |
| 0x2024 | NODE_ADMIN_REQUEST / Q/F / L | `target:ID,opcode:u16,body:Blob` => Status/Folgeheader/result des inneren Befehls; Operations-ID bleibt die ID des äußeren Requests; kein beliebiges URL-Ziel |
| 0x2025 | USER_S3_KEY_LIST / Q | `user_id:ID` => `access_key_ids:Vec(Text)`; nur IDs, keine Secrets |
| 0x2026 | USER_S3_KEY_SET / Q | `user_id:ID, access_key:Text, secret_key:Text` => ACK; anlegen/rotieren, eindeutige ID, idempotente Operation-ID |
| 0x2027 | USER_S3_KEY_DELETE / Q | `user_id:ID, access_key:Text` => ACK; idempotent widerrufen |
| 0x2041 | USER_QUOTA_GET / Q | `user:ID` => `quota:i64` (Zweierkomplement, little-endian); 0 gesperrt, -1 unbegrenzt, sonst gemeinsames Präfix-Budget in logischen Bytes |
| 0x2042 | USER_QUOTA_SET / Q / C | `user:ID,quota:i64` => `ack:AdminAck`; stabile Request-ID; Aktivierung nur bei kompatiblen Mitgliedern |
| 0x2043 | BUCKET_TRANSFER_START / Q / L | `schema:u16=1,source:ID,endpoint:Text,username:Text,password:Text,destination:Text,create:Bool` => 202 + `Text(JSON TransferStatus)`; geheimnisfreier Vorgangsbeleg, Zugangsdaten nur im RAM |
| 0x2044 | BUCKET_TRANSFER_STATUS / Q / L | `job:ID` => `Text(JSON TransferStatus)`; lokaler Koordinator, auch aus wiederhergestelltem Beleg |
| 0x2045 | BUCKET_TRANSFER_CANCEL / Q / L | `job:ID` => `Text(JSON TransferStatus)`; asynchroner Abbruch, Teilziel bleibt erkennbar |

`NODE_ADMIN_REQUEST` erlaubt ausschließlich Volume-Anlegen/-Entfernen/-Rescan/
-Vergrößern, Volume-Kandidaten/Kapazität/Wachstumsgrenzen, lokale Config-Ansicht/
Feldänderungen, Operationsstatus und die explizit freigegebenen lokalen
Verwaltungsbefehle. Für browserseitige Frontends sind zusätzlich natives GET,
STAT, CAS und BUCKET_OBJECT_LIST erlaubt: Bucket-Autorisierung, Lease-Ausschluss,
Routing und Volume-Locks gelten unverändert; keine Auswertung von FS- oder
Blockdevice-Payloads im Server. Rekursive Weiterleitung sowie globale Bucket-
und Benutzermutationen sind ausgeschlossen. Nur die Ziel-Node speichert ihre
Volume-Konfiguration und lokalen Operationsbelege. Der interne Peer-Aufruf
unterscheidet Transporterfolg (äußere Antwort) und den vollständigen inneren
Admin-Response-Body; der Dashboard-Proxy reicht dessen Status unverändert durch,
insbesondere 201, 202 und Fehler. Das Ziel ermittelt die Rolle aus seinem
System-Bucket, niemals aus einer mitgesendeten Rollenbehauptung.

NODE_HELLO_ACK darf nach den bisherigen Feldern genau eine nichtleere `holding_boot:ID`
als optionalen Transportzusatz enthalten. Globale Membership-/Digest-Codecs
lassen diesen Zusatz weg. Er bindet auch rückwärts laufende Peer-Aufträge an
den authentifizierten Prozess; ein bloßer Statistikwert ersetzt die Bindung nicht.
Die Capabilities `8` (globaler Kontrollpfad), `16` (Range-Übergaben), `32`
(retiring Node), `64` (FORCE-Range-Recovery) und `128` (globale FORCE-Kontroll-Recovery) ergänzen die folgenden Bits.
Delegierte FORCE-Administration erhält einen eigenen begrenzten Dispatch-Worker,
damit die normale Peer-Queue erforderliche Rückfragen weiter beantworten kann.

HELLO-Capabilities: Bit 0 (`1`) bezeichnet Peer-Identitätsbindung/Telemetrie;
Bit 1 (`2`) bezeichnet gezielte Node-Administration. Bit 2 (`4`) kennzeichnet einen noch nicht aufgenommenen Beitrittsknoten. Dieser liefert in HELLO und NODE_HELLO_ACK Membership-Epoch/Generation/Map-Revision 0 und eine leere Mitgliederliste; Cluster-ID und Transportidentität bleiben vorhanden. NODE_HELLO darf deshalb für die reine Vorbeitritts-Identitätsbindung membership=0 tragen. Das bestätigt keine Aufnahme oder Objekt-Autorität. Diese Bits behaupten weder
Membership-Aufnahme noch funktionierendes Rebuild/Placement. Die spätere
Membership-Steuerung muss die Peer-Verbindung vor Freigabe dieser Abläufe
an den committed Kontrollstand binden.

Der erste Single-Node-Dashboard-Stand verwendet bereits diese Nachrichten, VOLUME_ADD/REMOVE und STATS_SUBSCRIBE/SNAPSHOT/UNSUBSCRIBE über binäre `stqr.v2`-WebSockets. Quelle bei VOLUME_ADD: `0 FILE,1 BLOCKDEVICE,2 RAM`. Empfang, Dispatch und Senden haben getrennte begrenzte Queues; Antworten werden korreliert, Telemetrie darf nur als vollständiger neuer Snapshot einen älteren ersetzen. Der CLI-Einstieg sammelt `--config`, `--port`, `--listen`, `--connect`, `--name`, `--advertise`, `--data-dir`, `--volumes-dir`, `--ram-bytes`, `--ramcache-bytes`, `--system-volume-bytes` und `--allow-subnet`. Standardport 7419, Standardzugriff nur IPv4-/IPv6-Loopback, erweiterbar auf explizite CIDRs. Listener/Verzeichnisse/RAM-Budget benötigen nach Config-Änderung einen Neustart; Name/Advertise/Subnetze gelten unmittelbar. Bekannte authentifizierte Kontakte verbinden sich automatisch und tauschen Statistik-Pushes sowie das persistente Peer-Verzeichnis aus. Ein neuer vorbereiteter Beitrittsknoten bleibt als JOINING sichtbar und für normale Authentifizierung/Objektzugriffe gesperrt, bis Systemkopie und Membership committed aktiviert sind. Die automatische Kontaktaufnahme allein ist kein fertiger Storage-Join; fehlende Clusteridentität/-Credentials erzeugen keinen neuen Ersatzcluster.


```text
AdminImage = membership:Membership,control:ControlWire,policies:Vec(Policy),
             users:Vec(User),grants:Vec(Grant),addresses:Vec(NodeAddress)
AuditEntry = sequence:u64,unix_ns:u64,actor:ID,opcode:u16,operation:ID,
             target:Text,before_digest:Digest,after_digest:Digest,status:V
```

VOLUME_ADD-Source `0 FILE,1 BLOCKDEVICE`; UI-Textgrößen werden vor dem Aufruf zu size_bytes konvertiert.

Das Dashboard bietet die Menüpunkte **Volumes, Buckets, User, Einstellungen**. Volumes, Buckets und User zeigen jeweils einen Badge mit ihrer Anzahl; Bucket-/User-Zähler werden bereits bei Anmeldung geladen und nach lokalen Änderungen aktualisiert. Die Benutzerliste zeigt Rolle/Zustand und pro Zeile Passwortänderung und Löschen. Der Löschdialog bietet den standardmäßig aktivierten Haken **„Buckets löschen, die nur diesem User gehören“**. Der Server bestimmt beim Commit die Buckets mit mindestens einer wirksamen Freigabe für diesen User und keiner wirksamen Freigabe für eine andere Identität; impliziter Adminzugriff zählt nicht als Freigabe, deaktivierte andere User zählen weiterhin. System-Buckets und Buckets ohne passende Freigabe bleiben erhalten. Bei deaktiviertem Haken bleiben alle Buckets erhalten. USER_DELETE erweitert den bisherigen ID-Body um ein optionales Bool; fehlt es bei alten Clients, werden keine Buckets gelöscht. Accountlöschung und Bucket-Löschvormerkungen werden gemeinsam per ALL-Adminentscheid veröffentlicht, physische Bereinigung folgt dem bestehenden wiederaufnehmbaren Bucket-/COW-Pfad. Das eigene Konto ist vom Löschen ausgeschlossen, sowohl im Dashboard als auch bei direktem USER_DELETE. Der letzte Listeneintrag öffnet „User anlegen“ mit Benutzername und Passwort; neue Konten erhalten standardmäßig Rolle USER, optional über den Haken „Administrator“ Rolle ADMIN. In der Rollen-Spalte ist die Rolle unmittelbar per Dropdown änderbar; die Änderung verwendet USER_UPDATE (0x200c). Der angemeldete User darf sich weder selbst löschen noch die eigene Rolle ändern oder das eigene Konto deaktivieren. Das eigene Rollen-Dropdown ist sichtbar, aber deaktiviert; dieselbe Regel gilt serverseitig, unabhängig von der Zahl weiterer Administratoren. Rollenänderungen entziehen bestehende Sessions und Verbindungscapabilities des betroffenen Users; die eigene Rolle ist nicht änderbar. Eine Dashboard-Anmeldung mit korrektem Passwort, aber Rolle USER, zeigt den fehlenden Administratorzugriff ausdrücklich an. Der optionale Haken „Gleichnamigen Bucket anlegen“ öffnet nach erfolgreichem USER_CREATE das mit Name und Benutzer-ID vorbelegte Bucket-Formular. Die Bestätigung erzeugt den Bucket und gibt dem ausgewählten User Lesen/Schreiben/Anhängen/Löschen frei. Schlägt die Freigabe nach erfolgreicher Anlage fehl, bleibt dieser Teilzustand sichtbar; ein erneuter Versuch wiederholt nur die fehlende Freigabe mit derselben Request-ID. Abbrechen löscht einen bereits angelegten Bucket nicht. Die UI-Beschriftung des Hakens enthält nur „Gleichnamigen Bucket anlegen“.

**Große Bucket-/User-Listen:** Das Dashboard nutzt API-Pagination mit exklusivem Namenscursor und im UI ausschließlich **Endless Scroll**. Initial werden 50 Einträge geladen; weitere Seiten werden beim Annähern an das Listenende angehängt, ohne bestehende Zeilen neu aufzubauen. Es gibt keine Seitennummern oder Vor-/Zurück-Seitenknöpfe. Verdeckte Ansichten laden keine Folgeseiten vorab. Suche erfolgt serverseitig und findet auch noch nicht geladene Einträge. Die APIs 0x2038/0x2039 begrenzen Seiten auf 1–1000 Einträge und optionale ID-Filter auf 1000 eindeutige IDs; ein leerer Folgecursor beendet die Liste. `total` zählt Treffer, `all_total` alle nicht gelöschten Einträge und speist die globalen Zähler. User-Passwortverifier und Bucket-Retry-Belege werden nicht ausgeliefert. User-Durchsatz wird aus den node-/bootgebundenen Bytezählern je Mitglied berechnet; nur die lesende USER_LIST_PAGE darf dafür durch NODE_ADMIN delegiert werden. Normale Benutzer erhalten dadurch keine Dashboard- oder Verwaltungsrechte. Bestehende Listen-Opcodes behalten ihr bisheriges Layout. PG-Übersichten beziehen Bucket-Zähler direkt aus der PG-API; Benutzer-Auswahlfelder nutzen begrenzte Suchseiten und gezielte ID-Abfragen. Laufende Belegungsaktualisierung betrifft nur sichtbare Bucket-Zeilen. Anlegen bleibt über einen Knopf im jeweiligen Seitenkopf erreichbar. Fehler beim Nachladen erhalten vorhandene Zeilen und bieten einen erneuten Versuch mit demselben Cursor.

Die Bucket-Ansicht zeigt PG, daraus abgeleitete Speicherklasse/Kompression, absolutes Kontingent, Freigaben und Zustand. Storage-Einstellungen werden gemäß §5.2/§5.8 ausschließlich im zentralen PG-Editor geändert; Buckets referenzieren eine PG und zeigen deren abgeleitete Einstellungen. Sie bietet Anlegen, Policy-/Kontingentänderung, Umbenennen, Sperren/Entsperren, Löschen sowie Freigaben je User mit einzelnen READ/WRITE/APPEND/DELETE-Rechten. Der System-Bucket ist schreibgeschützt in der Administration. Reine Kontingentänderungen verwenden BUCKET_SET_QUOTA ohne Datenmigration; laufende Umstellungen/Löschungen werden bis zum Abschluss aktualisiert. Der PG-Editor bietet für HDD/SSD eine wählbare Kopienzahl oder EVERYWHERE innerhalb der PG-Node-Auswahl mit ALL-Abschluss. Die Kopienzahl bleibt bei anderen Policy-Änderungen erhalten; EVERYWHERE verwendet replicas=0. Fehlende erforderliche Kopien blockieren Writes. RAM ist im Editor auf eine Kopie im Count-Modus begrenzt. Garantierte Reservierungen und begrenzte physische Kontingente sind ebenfalls implementiert. JavaScript erhält bei Listen und Policyänderungen alle u64-Werte exakt; Kontingente dürfen auch null oder kleiner als die Volume-Mindestgröße sein.

Benutzernamen: 1–128 UTF-8-Bytes, keine Leer-/Steuerzeichen oder Doppelpunkte; Präfix `node-` bleibt Node-Authentifizierung vorbehalten. Passwörter: 1–72 UTF-8-Bytes (bcrypt-Grenze), im Admin-Volume nur als bcrypt-Verifier. USER_CREATE nimmt eine nichtleere, vom Sender erzeugte User-ID und UserRole USER/ADMIN an. Benutzername und ID müssen eindeutig sein (409). Nach Passwortwechsel/Löschen werden bestehende Sessions ungültig und offene Verbindungen bei der nächsten Nachricht/Prüfung abgewiesen; beim eigenen Passwortwechsel fordert das Dashboard eine neue Anmeldung. Lokale Accountmutation und Wiederholungsbeleg werden als ein atomares Systemobjekt gespeichert; wiederholte identische Request-IDs erzeugen keine weiteren Konten oder Passwortwechsel. Belege enthalten keine Klartextpasswörter; Request-Digests sind mit dem Cluster-Secret authentifiziert. Eine künftige Cluster-Token-Rotation muss die Gültigkeit vorhandener Belege berücksichtigen. Multinode-Accountänderungen verwenden den globalen ALL-Member-Control-Commit und benötigen deshalb auch derzeit offline befindliche Mitglieder.

ADMIN_GET-Section `0 ALL,1 MEMBERSHIP,2 POLICIES,3 USERS,4 GRANTS,5 GENERATION`; nicht gewählte Listen sind leer, Control/Membership-Kopf bleibt enthalten. Lokale Volume-Konfigurationen/Livezustände kommen über STATS_GET. Große AdminImages/Auditseiten werden mit limitierter Seitengröße angefragt; maximale Auditlimit 1000. User-/Admin-Passwörter werden über den Intranet-Auth-Kanal angenommen und für die Systemobjekte in Passwortverifier transformiert; der Cluster-Token und das automatisch erzeugte initiale Admin-Passwort sind die bewusst im Klartext konfigurierten Ausnahmen. Keine Passwortwerte im Audit-Log. Automatisch generierte Entity-IDs müssen beim Dedupe-Retry dieselben bleiben.

### 13.8 Dashboard-JavaScript und Codec-Prüfung

Das Dashboard baut dieselben binären Buffer mit `Uint8Array`/`DataView` auf. Jede Admin-, Stats- und benötigte Objektnachricht erhält einen benannten JS-Wrapper, z. B. `addVolume(path,class,size)`, `removeVolume(id)`, `setBucketPolicy(policy)`, `subscribeStats(filter,3000)`, `shutdownNode(id,mode)`. Wrapper geben bei Q Promises und bei F nur lokalen Queue-Erfolg zurück. `BigInt` für u64; keine stillen Präzisionsverluste durch JS-Number oberhalb 2^53. Ein zentraler Dispatcher verarbeitet RESPONSE, MAP_PATCH, STATS_SNAPSHOT und EVENT.

Ein tabellarisches, maschinenlesbares Codec-Schema und Golden Vectors müssen vor Implementierungs-Freeze die hier angegebenen OpCodes/Feldfolgen für Go/JS/C/Rust identisch abbilden. V1 akzeptiert **nur** die aufgelisteten Befehle; Race-bezogene reservierte Kommandos werden erst nach Stresstests/Algorithmusentwurf aktiviert; keine impliziten `USER_*`-/`VOLUME_*`-Wildcard-Kommandos. Unbekannte REQUEST-OpCodes erhalten 501, unbekannte PUSHes werden nur nach ausgehandelter optionaler Capability übersprungen. Kein Reflection-Marshalling interner Go-Structs als Wireformat.


### 13.9 ENet als späterer alternativer Transport

**Vorgeplant für eine spätere Version:** [codecat/go-enet](https://github.com/codecat/go-enet) als ENet-/UDP-Adapter für native Clients und Node-to-Node-Verbindungen. HTTP, administrative API und Browser-Dashboard bleiben vorhanden; ENet wird zusätzlich per Capability ausgehandelt. Die Library bindet ENet über cgo ein und benötigt die entsprechende C-Toolchain/ENet-Abhängigkeit. Sie wird optional gebaut; v1 und reine WebSocket-Deployments erhalten dadurch keine Pflichtabhängigkeit.

Der gemeinsame Objekt-/Admin-/Cluster-Codec bleibt transportneutral. Ein Transport liefert vollständige STQR-Messages an denselben Dispatcher; bei ENet entspricht eine rekonstruierte ENet-Nutzlast einer STQR-Message mit Transportumschlag, bei WebSocket weiterhin eine Binärmessage einer v1-STQR-Message. ENet-Datagramme können intern fragmentiert sein; Datagramm-/MTU-Grenzen sind keine Anwendungsnachrichtengrenzen.

#### 13.9.1 Drei Zustellungsklassen

Zustellungsklasse und **Q/F/P** sind unabhängige Achsen: Zuverlässiges F wartet weiterhin auf keine Anwendungsantwort; zuverlässiger Transportempfang ist kein Commit-/Durability-ACK. Jeder Q-Request und seine terminale RESPONSE benötigen zuverlässige Übertragung. Die Klasse ist für eine Nachricht nur zulässig, wenn ihr OpCode-/Datenvertrag dazu passt.

| Klasse | Semantik | Typische Zuordnung |
|---|---|---|
| `RELIABLE_ORDERED` (0) | Zuverlässig, geordnet innerhalb eines expliziten logischen Streams; keine zusätzliche Ordnung zwischen unabhängigen Streams | APPEND-Folgen eines Clients/Objekts, geordnete Replikationslogs, Kontrollentscheidungen, Subscription-Updates |
| `RELIABLE_UNORDERED` (1) | Zuverlässig, keine zugesicherte Zustellreihenfolge gegenüber anderen unabhängigen Nachrichten; Zuordnung über Request-/Transfer-ID | GET und Antworten, voneinander unabhängige PUTs, Migration-Chunks mit Offset/PartIndex |
| `UNRELIABLE_LATEST` (2) | Best-effort ohne Nachlieferung alter Stände; pro Zustandsstrom zählt nur die höchste gültige Sequenz | Dashboard-Metriken, periodische Zustandsanzeigen und spätere Heartbeat-Telemetrie |

- APPEND-Streams werden nach Session, Bucket und Objekt unterschieden; mehrere Clients erhalten weiterhin die totale Objektordnung vom Owner. Eine Reihenfolge zwischen getrennten Client-Streams wird nicht durch ENet erfunden. PUT/PUT_RANGE/CAS dürfen nur dann als unabhängig versendet werden, wenn keine vom Client gewünschte Abhängigkeit zu vorherigen Operationen besteht; andernfalls derselbe geordnete Stream bzw. explizite Precondition.
- Migration-Chunks dürfen umgeordnet eintreffen. COPY_END/TRANSFER_END ist eine **Vollständigkeitsbarriere**: Trifft sie zuerst ein, wartet der Empfänger auf alle referenzierten Teile und prüft Länge/Digest, statt vorzeitig zu committen. Gleiches gilt für gestreamte unabhängige PUTs; Chunk-Übertragung und atomare Objektveröffentlichung bleiben getrennt.
- Nur ersetzbare Telemetrie darf UNRELIABLE_LATEST nutzen. **STATS_FRAGMENT für die Koordinatorbildung**, REBUILD_NEEDED, Membership-/Plan-/Cutover-Belege, Objektmutationen und Subscription-Deltas bleiben zuverlässig. Ein ähnliches Stats-Payload macht einen verbindlichen Planungsbeleg nicht zu verlierbarer Metrik.
- Ein Heartbeat-Verlust oder ein ENet-Transport-Timeout löst keinen automatischen Membership-Ausschluss, Rebuild oder Ownership-Wechsel aus. STQR wartet/reconnectet gemäß §3.5; der Transport darf eine Verbindung verlieren, die Clusteridentität bleibt bestehen.

#### 13.9.2 Abbildung auf ENet

ENet liefert zuverlässige, **pro Channel geordnete** Pakete; getrennte Channels sequenzieren unabhängig. Die Go-Bindings weisen ausdrücklich darauf hin, dass `PacketFlagUnsequenced` nicht mit zuverlässigen Paketen unterstützt wird. **RELIABLE_UNORDERED ist daher eine STQR-Zustellungsklasse, kein behaupteter nativer ENet-Flag-Modus.** [ENet-Channel-Modell](https://github.com/lsalzman/enet/blob/master/docs/design.dox), [go-enet-Paketflags](https://github.com/codecat/go-enet/blob/master/packet.go).

- RELIABLE_ORDERED verwendet zuverlässig gesendete Pakete mit stabiler Stream-/Channel-Zuordnung und expliziter Streamsequenz. Channel-Wiederverwendung oder Reconnect darf keine alte Streamsequenz als neue ausgeben.
- RELIABLE_UNORDERED wird zunächst über einen **begrenzten Pool unabhängiger zuverlässiger Channels** geplant. Requests/Chunks tragen eigene IDs/Offsets und dürfen auf verschiedenen Channels unabhängig abgeschlossen werden. Innerhalb eines gemeinsam genutzten Channels kann weiterhin Head-of-Line-Blocking auftreten; es wird keine unbegrenzte Channelzahl oder vollständige Isolation jedes Requests versprochen. Ob eine spätere strengere Realisierung zusätzliche STQR-ACK-/Retransmit-Logik benötigt, ist vor Implementierung anhand Last-/Loss-Tests zu entscheiden.
- UNRELIABLE_LATEST verwendet einen von zuverlässigem Bulkverkehr getrennten Telemetriepfad und eigene Sequenzierung pro Zustandsstrom. Der Sender fasst noch nicht versandte Stände zusammen; der Empfänger verwirft veraltete/duplizierte Sequenzen. Neue BootID/Session markiert einen neuen Sequenzraum. Ein verlorener letzter Stand kann bis zur nächsten Meldung fehlen; „latest“ garantiert keine Zustellung.
- Mehrteilige Statistik-Snapshots werden nur **vollständig validiert** publiziert. Neuere Snapshots dürfen unvollständige ältere ersetzen, aber niemals zu Mischständen kombiniert werden. Letzter vollständiger Stand bleibt gegebenenfalls als STALE sichtbar. Fragmentierungsflags/-grenzen müssen gewährleisten, dass ein zu großes Telemetriepaket nicht unbeabsichtigt in eine zuverlässige Sendung umgewandelt wird.
- WebSocket erfüllt RELIABLE_ORDERED innerhalb seiner Verbindung. RELIABLE_UNORDERED behält dort die asynchrone ID-basierte Anwendungssemantik, aber das TCP-Head-of-Line-Blocking bleibt. UNRELIABLE_LATEST lässt sich vor dem Senden zusammenfassen und beim Empfangen filtern; bereits gesendete TCP-Bytes sind dadurch nicht unzuverlässig oder verwerfbar. Diese Transportunterschiede werden beim Capability-Handshake offengelegt.

#### 13.9.3 Transportumschlag, Authentifizierung und Wiederaufnahme

Für ENet wird ein **separat versionierter Transportumschlag** vorgesehen; der v1-Envelope aus §13.2 wird nicht still erweitert:

```text
DeliveryEnvelope (spätere Transportversion):
  transport_version:u8
  session_id:ID
  delivery_class:u8
  logical_stream:ID
  stream_sequence:u64
  message:Blob             # vollständige STQR-Message einschließlich ihrer Request-ID
```

Diese Feldfolge ist die Vorplanung, noch kein aktiviertes v1-Wireformat. Stream-IDs sind sitzungsgebunden, unabhängig von der begrenzten ENet-Channel-ID; Sequenzen werden pro Richtung/Stream vergeben. ENet-Session-Bootstrap wird an die bestehende Intranet-HTTP-Authentifizierung gebunden, sodass dieselben Rollen und Bucket-Rechte gelten. Kein zusätzliches Zertifikats-/TLS-Modell. Session-/Tokenbindung und Replay-/Reconnect-Regeln für UDP bleiben vor ENet-Freigabe zu spezifizieren.

Ein Transport-ACK bestätigt Empfang, niemals durable Speicherung. Nach Reconnect/Transportwechsel laufen unbekannte Mutationen mit derselben STQR-Operations-ID weiter; ENet-Sequenzen ersetzen weder Dedupe noch das Kontrolljournal. Ordered-Streams benötigen vor Freigabe einer neuen Session eine definierte Wiederaufnahme-/Abbruchbarriere, damit alte und neue Verbindungen keine gegensätzlichen Reihenfolgen erzeugen. Subscription-Handoff bleibt auf der Objekt-/Cursor-Ebene aus §10.7.


---

## 14. Clientbibliotheken und Frontends: alles sind Objekte

### 14.1 Gemeinsame Semantik

**Stabile Objektidentität statt impliziter Datenhistorie:** Ein normaler Write darf nicht allein wegen der Änderung eine neue Objekt-ID für denselben logischen Datenblock erzeugen. Native Objekt-IDs, Blockdevice-Stripes, Filesystem-Datenblöcke und vorhandene Index-/Verzeichnisseiten behalten ihre Identität bei Überschreiben, APPEND und unveränderter Zuordnung. Range-PUT/CAS/TRUNC aktualisieren die betroffenen Bereiche; Range-Migration und Replikation ändern Locations, nicht die Objekt-ID. Numerische Objektversionen für CAS, Reihenfolge, Dedupe und Fencing bleiben ausdrücklich nötig, bedeuten aber keine Aufbewahrung alter Payload-Versionen.

Neue IDs sind für tatsächlich neue Objekte/Blöcke, neue Indexseiten bei einem echten Split sowie einmaliges Overlay-Copy-up zulässig. Nach Copy-up bleiben die eigenen Upper-Blöcke stabil. Unveränderte Daten und Indexseiten werden bei Teilwrites nicht neu angelegt oder neu adressiert. Beim Verkleinern/Entfernen werden nicht mehr benötigte Blöcke sicher freigegeben. Ein späteres explizites Snapshot-/Clone-Feature benötigt einen eigenen Vertrag; gewöhnlicher Storage-I/O erzeugt keine solche Historie.

Crashsicherheit darf zeitlich begrenztes Redo-/Recovery-Staging benötigen. Dessen Identität ist von der dauerhaft sichtbaren Blockidentität getrennt; der Abschluss muss die sichere Freigabe vorbereiten. Stabile IDs werden nicht durch ungesicherte In-place-Updates erkauft: CAS-Konflikte, Multi-Mount-Zugriffe, verlorene Antworten, Truncation und Wiederanlauf müssen weiterhin ohne verlorene Änderungen funktionieren. Erforderliche Synchronisation bleibt in den Frontends bzw. in ihren normalen Metadatenobjekten, nicht in einer zweiten Storage-Datenbank-API.

**Gemeinsamer Formatvertrag für Kernel, FUSE und Windows:** FUSE und Windows verwenden denselben Go-Filesystem-Kern; der Kernel implementiert denselben Vertrag unabhängig in C. Neue Inodes verwenden `STFS v7`: v5-Metadaten, `mutable:Bool,digest:Bytes32,hasLowerAnchor:Bool,[lowerOwner:OID,lowerDigest:Bytes32]`. Das Mutable-Flag kennzeichnet stabile, in-place beschriebene Blöcke; der Digest sichert Namespace-Bodies, Cache-Keys ergeben sich aus den tatsächlichen Metadatenbytes. Keines dieser Felder ist ein Inhaltszähler. Bekannte frühere Layouts werden nur gelesen und beim Schreiben umgestellt. NBD-Stripes behalten ihre stabilen IDs.

Stabile Adressen entstehen durch SHA-256 über die exakte Bytefolge `"STQR mutable filesystem block v1\0" || inode:OID || kind:u8 || level:u8 || slot:u64LE`. `kind=0` adressiert eigene Datenblöcke (reguläre Dateien in 1-MiB-Einheiten, Directory-/Overlay-Bodies in 4-KiB-Seiten), `kind=1` Indexseiten je Baumebene und Ordinal, `kind=2` feinkörnige 4-KiB-Overlay-Copy-up-Blöcke. Unveränderte Seiten bleiben ohne Mutation; Teilwrites verwenden Range-PUT. Eine neue Inode-ID bei echter Dateianlage ist weiterhin korrekt.

Mutable Updates verwenden den vorhandenen recoverbaren Inode-Marker `STFL v1` und `STFT v3`. Nach jedem Member-Feld `after:Blob` folgt `writes:Vec(oid:OID,absent:Bool,full:Bool,remove:Bool,offset:u64,data:Blob,before:Blob)`. Pro Member ist eine Block-ID höchstens einmal zulässig. `full` ersetzt den Inhalt, ansonsten gilt Range-PUT; `remove` enthält keine Daten. Absent, Bytes und Operations-ID bleiben bei jeder Wiederholung identisch. Die Operations-ID sind die ersten 16 SHA-256-Bytes von `"STQR filesystem REDO request v1\0" || transaction:OID || write_ordinal:u64LE`, über alle Member fortlaufend gezählt. Metadaten werden vor Änderungen gesperrt; nach der Commit-Entscheidung werden die Redo-Änderungen dauerhaft angewendet, erst danach die Inode-Heads freigegeben. Ein anderer Mount kann den Vorgang fertigstellen. Leser prüfen ihren Inode-/Intent-Stand nach dem Lesen erneut; Read-only-Mounts können einen noch markierten Stand aus Before/After plus Redo materialisieren.

Bis 64 KiB bleibt das Intent inline; größere temporäre Redo-Bodies verwenden `STFJ || version:u16LE=1 || state:u8 || total_bytes:u32LE || chunk_count:u32LE || chunks:OID[]`, mit höchstens 1 MiB je Chunk und insgesamt höchstens 128 MiB je Intent. Nach Freigabe aller Marker wird der Entscheidungs-Head auf `STFD || version:u16LE=1 || state:u8` verkleinert und die externen Payload-Chunks werden entfernt. Kleine abgeschlossene Entscheidungsobjekte können offline durch fsck eingesammelt werden. Sie sind keine Dateiversionen. TRUNC gibt entfernte Blöcke frei und entfernt den abgeschnittenen Schwanz auch physisch, damit späteres Wachstum keine alten Bytes zurückbringt. Alle beteiligten Mount-Implementierungen müssen diesen Formatvertrag verstehen.


Der native Store kennt ausschließlich Buckets und 256-Bit-Objekte samt vollständigen/ranged Reads/Writes, APPEND, TRUNC und CAS. FUSE-, S3- und Blockdevice-Libs **kodieren ihre Metadaten in geeigneten normalen Objekten** und verwenden dafür dieselben GET/PUT/CAS-Operationen wie für Nutzdaten. Keine gesonderte MDS-, Namensindex- oder Manifest-Operation im nativen Storage-Protokoll. Der im Cluster-Server integrierte S3-HTTP-Adapter verwendet dieselben normalen Objektoperationen für seine Metadaten.

Die Clients besitzen eine segmentierte adaptive Map und lernen über 301/Map-Patches (§6.4). Ein bekannter beliebiger Kontakt genügt; keine vollständige Map oder Agent-Installation zum Start nötig. Langlebige Clients können relevante Patches vorladen. Zustands-/Servernamenauflösung ist Protokollhilfe, keine privilegierte fachliche Metadatenengine.

### 14.2 Go-SDK

```go
conn, err := client.Dial(ctx, "http://192.0.2.10:7419",
    "app-user", credential, bucketID)
// Fehlerbehandlung ausgelassen; bucketID ist eine bekannte 128-Bit-ID.
defer conn.Close()
info, err := conn.Put(ctx, objectID, payload, client.PutOptions{})
app, err := conn.Append(ctx, logObjectID, logRecord,
    client.AppendOptions{RequestID: client.NewRequestID()})
```

**URL, Username, Passwort und Bucket-Selektor (Name oder ID) sind Pflichtparameter des Konstruktors.** Beim authentifizierten Öffnen wird der Selektor einmalig an die feste Bucket-ID gebunden. Die erzeugte Verbindung kann ausschließlich Objekte innerhalb dieses einen Buckets lesen/schreiben: `Get`, `GetRange`, `Put`, `PutRange`, `Append`, `Trunc`, `Delete`, `Stat`, `CAS` und deren nötige `io.Reader`-/`io.Writer`-Varianten. `Close` beendet sie. `CheckFilesystem(ctx)` ist der zusätzliche Offline-Wartungseinstieg für einen dedizierten Dateisystem-Bucket und erfordert READ+DELETE; die dafür verwendete separate Verbindung bleibt bis `Close` exklusiv. Keine globale Multi-Bucket-Verbindung, kein `Bucket(name)`-/`BucketByID`-Umschalten, keine zweite `GetObject(bucket, ...)`-API und keine Admin-/Statistikfunktionen am öffentlichen Verbindungsobjekt. Eine andere Bucket-ID erfordert eine andere Verbindung. Der FUSE-/S3-/Blockdevice-Layer erhält eine bereits gebundene Objektschnittstelle und speichert eigene Metadaten in diesem Bucket. Benutzerzugangsdaten erlauben keine Administration.

Native 256-Bit-Objekt-IDs werden unverändert übertragen. Eine fachliche Namens-/Key-Abbildung ist Aufgabe des Frontends, keine zusätzliche Server-Namespace- oder SDK-Bucketauflösung. Routing/partielle Maps, Verbindungswiederverwendung, korrelierte Requests, endliche Sende-/Empfangsbudgets, Streaming und Request-ID-Retry bleiben interne Protokollaufgaben. Ein Peer-Ausfall löst keine Membership-Änderung aus; nur der aufrufende Context beendet wartende Aufrufe. Nach unbekanntem Mutationsergebnis wird dieselbe Request-ID weiterverwendet. Ein Redirect darf Zugangsdaten nicht ungeprüft an beliebige HTTP-Ziele weiterreichen.

Der Go-Client und Daemon implementieren HELLO, Objekt-Dispatcher, Bucketverwaltung, Chunk-/Digest-geprüfte Transfers, Reconnect/Retry, partielle Multinode-Map-Patches sowie Ownership-/Runtime-Lernen. Reads können bei nicht verfügbarem Primary auf eine gültige bestehende Replica geroutet werden; Schreibautorität entsteht dadurch nicht. C-/Kernel-Clients folgen noch keinen Multinode-Redirects.

### 14.3 C-/Rust-Anbindung und Blockdevice-Library

- C erhält eine versionierte Handle-ABI mit expliziten Ownership-/Bufferregeln; Rust native Wrapper/async-Anbindung. Ob C auf Go-c-shared oder einen eigenen Codec setzt, bleibt eine Implementierungsentscheidung.
- Die Blockdevice-Library liegt im Go-Package `qemu-plugin-nbd` und nutzt die native Clientbibliothek. Implementiert sind `ReadAt`, `WriteAt`, `Sync`, `Trim`, wachsendes `Resize`, benannte Geräte und Standard-NBD für QEMU; eine C-ABI bleibt Ausbau.
- `Resize` vergrößert die virtuelle Byte-Größe per vollständigem Descriptor-CAS und bestätigt erst nach Sync. Generation, Stripe-Adressen und bestehende Daten bleiben unverändert; der neue Bereich bleibt sparse und liest sich als Null. Größen sind positive Vielfache von 512 bis `2^63-1`; Verkleinern ist nicht erlaubt. Ein Retry derselben Größe flusht erneut. Der CLI-Aufruf verwendet entweder eine eigene Block-Lease bei gestopptem Exporter oder den privaten Unix-Steuersocket des laufenden Exporters unter dessen bestehender Lease. Bestehende NBD-Verbindungen behalten ihre ausgehandelte Größe; nach Reconnect wird die neue Größe geliefert. Automatische Kapazitätsbenachrichtigungen an laufende NBD-Clients und die Vergrößerung von Gastpartitionen/-dateisystemen bleiben Ausbau.
- Gerät = genau ein binäres Metadatenobjekt plus systematisch adressierte **1-MiB-Datenobjekte**, ohne Segmentliste. Kleinere 512-B-/4-KiB-Blöcke verwenden GET_RANGE/PUT_RANGE; Grenzübertritte werden aufgeteilt. Ein 1-MiB-Objekt ist keine Mindest-I/O-Größe.
- Das Metadatenobjekt wird über CAS angelegt. Verteilte partielle Updates erhalten die native Atomizität pro Objektoperation; mehrteilige Writes über mehrere Objekte sind keine native Multi-Object-Transaktion. `FLUSH` reicht bis zum Durable-ACK aller zuvor bestätigungspflichtigen Mutationen; `TRIM` und Vergrößerung müssen Null-Leseverhalten und physische Freigabe korrekt umsetzen.

### 14.4 FUSE auf mehreren Hosts

- Dasselbe Dateisystem soll **gleichzeitig auf mehreren Nodes/Hosts mountbar** sein, etwa für CDN-/Webserver-Replikation. Es gibt keine v1-Single-Writer-Einschränkung und keinen globalen Single-Writer-Lock.
- Inhalte und FS-Metadaten werden in unabhängig adressierten Blöcken von **höchstens 1 MiB je STQR-Objekt** kodiert; größere Verzeichnisse/Metadatenstrukturen werden durch die Client-Lib auf mehrere Blöcke aufgeteilt. Für Dateiinhalte gilt dieselbe Grenze; Teilzugriffe sind ranged, größere Dateien werden gesplittet. Der letzte Chunk kann kürzer sein. Dateigröße, Inodes, Verzeichnisse, Namen, Rechte und Linkcounts sind vom Client kodierte normale Metadatenobjekte.
- Parallele Änderungen an einem Directory-/Inodeobjekt verwenden CAS mit den vollständig gelesenen Vergleichsbytes und Konflikt-Retry. Direktes GET-Modify-PUT ohne Precondition ist für solche Metadaten unzulässig.
- Übergangsweise räumt `stqr-fuse --fsck` unerreichbare Objekte eines ausschließlich als Dateisystem verwendeten Buckets auf und beendet sich ohne Mount. Alle Mounts müssen geschlossen sein. BUCKET_MAINTENANCE erfordert READ+DELETE, verweigert bei weiteren Bucket-Sockets und sperrt neue Verbindungen, fremde HTTP-Objektzugriffe, Referenzen erzeugende Writes und Bucket-Konfigurationsänderungen. Die eigene Sitzung darf lesen, scannen, CAS zur Intent-Recovery ausführen (mit WRITE-Grant) und löschen. Ihre Freigabe folgt auf das Ende der Requests beim Disconnect; nach Verbindungsverlust kein automatischer Reconnect mit altem Markierungsstand. BUCKET_SCAN führt Kopien vor Tombstone-Filterung zusammen; sein exklusiver Hash-Cursor berücksichtigt auch Tombstones, weshalb eine Seite leer sein und trotzdem einen Folgecursor haben kann. Keine neue Anwendungsschema-/Namensindex-API im Storage.
- Fsck führt zunächst Root-erreichbare Namespace-Intents zu Ende und nimmt erst danach den Objektbestand auf. Anschließend validiert es den gesamten Root-erreichbaren Graphen einschließlich Verzeichnissen, Indexen, Payloads, geteilten Segmenten und Sparse-Spannen. Bei fehlenden/beschädigten Referenzen wird vor dem Löschen abgebrochen. Danach löscht es unreferenzierte Objekte unter der durchgehend gehaltenen exklusiven Bucket-Wartungssitzung. Zwischen Inventur, Mark und Sweep dürfen keine konkurrierenden Mutationen eintreten; eine Objektversionsbedingung ersetzt diese Sperre nicht. Unterbrochene Sweeps sind durch einen neuen vollständigen Lauf fortsetzbar. Native Tombstones/Dedupe-Receipts bleiben erhalten; entfernte Nutzlastbytes bedeuten keine Verkleinerung der Volume-Datei.
- Ansatz für spätere Online-Freigabe, noch nicht implementiert: allgemeine objektbezogene `Open`-/`Close`-Handles plus aufgeschobener Löschwunsch (`DeleteWhenUnused`). Weitere Leser dürfen ein vorgemerktes Objekt benutzen; beim Übergang auf null Handles müssen Nullprüfung und Löschung atomar gegen neue Opens erfolgen. Der Storage kennt keine Dateisystemstruktur. Der Client bestimmt, welche Inode-/Index-/Datenobjekte ihre letzten persistenten Referenzen verloren haben. Normaler Read benötigt keine persistenten Kommunikationswrites. Crash-/Disconnect-Semantik und Replikation der RAM-Handles sind vor Freigabe festzulegen; fsck bleibt als Bereinigung nach Ausfällen verfügbar.
- Operationen über mehrere Metadatenobjekte, etwa Rename zwischen Verzeichnissen, benötigen **clientseitige Intent-/Commit-Objekte** mit idempotenter Hilfe/Wiederaufnahme, die ebenfalls über GET/PUT/CAS gespeichert werden. CAS allein verspricht keine Multi-Object-Atomicität; die genaue FS-Sichtbarkeits-/Recovery-Semantik muss vor Freigabe solcher Operationen feststehen. Im Go-Frontend verwenden Rmdir sowie Rename mit Ersetzen/Verzeichniswechsel dauerhaft entschiedene Multi-Inode-CAS-Intents: Teilnehmer in OID-Reihenfolge markieren, gemeinsame COMMIT-/ABORT-Entscheidung persistieren, Marker durch die gewählten Inodebilder ersetzen. Andere Zugriffe helfen unterbrochene Operationen zu Ende; reine Leser ohne WRITE dürfen das alte committed Bild bei PENDING bzw. das neue bei COMMITTED lesen. Entfernte Verzeichnisse erhalten einen persistierten Removed-Zustand gegen Creates über alte Handles. Verzeichnis-Moves prüfen und schützen den Zielvorfahrenpfad gegen Zyklen. Live-Inodes bleiben v1, entfernte Verzeichnisse verwenden v2; Marker/Intents setzen ein gemeinsames Upgrade aller Mounts voraus.
- `fsync` bestätigt erst nach nativer Persistenz. TRUNC verkürzt den letzten Chunk und entfernt überzählige Chunks über einen publizierten Metadatenstand. **Bis SUBSCRIBE implementiert ist, sind für Tests alte/stale Client- und Kernel-Caches ausdrücklich ausreichend**; die Testversion verspricht deshalb keine sofortige Sichtbarkeit zwischen Mounts. Mit SUBSCRIBE muss der Client konsistent arbeiten: Snapshot/Updates, Cursor-/Verbindungsprüfung, Invalidierung und Resync müssen veraltete Cacheantworten verhindern. Die atomaren Storage-/CAS-Regeln gelten bereits davor. POSIX-Locks, mmap-Schreibkohärenz und alle POSIX-Randfälle sind gesondert zu spezifizieren, nicht durch „Mehrhost-Mount“ automatisch zugesichert.

#### Native Readonly-/Overlay-Mounts

`stqr-fuse --readonly-bucket ID` mountet ausschließlich lesend; `--bucket ID` mountet ein normales RW-Dateisystem. Beide Optionen zusammen verwenden den ersten Bucket als Lower und den zweiten als privaten Upper. Separate `--readonly-uri`, `--readonly-username` und `--readonly-password` erlauben eine entfernte gemeinsame Basis und einen lokalen Upper; ohne Overrides gelten URI/Credentials der RW-Verbindung. Jeder Bucket erhält eine eigene vollständig authentifizierte Client-Verbindung. Readonly setzt zusätzlich Kernel-`ro` und unterbindet clientseitig alle Mutationen einschließlich Intent-Hilfe; reine Reads benötigen keine persistierten Kommunikationswrites. `--allow-other` ermöglicht bei entsprechender Host-FUSE-Konfiguration weitere lokale UIDs, ohne Unix-Dateirechte aufzuheben.

Upper verwenden einen eigenen Root-Marker `STOR` v1 mit Lower-Bucket-ID und einer segmentierten `STOM`-Manifeststruktur. Als Overlay formatierte Buckets sind ohne passende Basis nicht mountbar. Das kanonische Manifest enthält sparse Directory-Records (Dir-OID, Lower-Dir-OID, Opaque-/Metadaten-Flags, Inodeattribute, sortierte Namenseinträge). OID=0 im Namenseintrag ist eine Löschvormerkung. Neue/neu angelegte Verzeichnisse sind opaque und lassen zuvor verdeckte Lower-Inhalte nicht wieder erscheinen. Ein Root-CAS veröffentlicht Änderungen mehrerer Overlay-Verzeichnisse atomar; normale Dateiänderungen verwenden weiterhin unabhängige Inode-CAS. Der derzeitige Sparse-Manifest-Editor materialisiert maximal 64 MiB und schreibt das Manifest bei Namespaceänderungen neu; dies ist auf kleine lokale Konfigurations-/Upload-Overlays ausgelegt.

Metadaten-Copy-up speichert nur eigene Attribute und konkrete Inhaltsreferenzen, keine erwartete Lower-Inhaltsversion. Teiländerungen bestehen aus eigenen Datenobjekten und Referenzen auf unveränderte Lower-Daten-/Indexobjekte, jeweils mit Bucket-/Objekt-ID, Offset und Länge. Solche Inhaltsobjekte bleiben unter ihrer ID unverändert; neue Inhalte erhalten neue Objekt-IDs. Ein bereits materialisiertes Upper darf unveränderte Bereiche nicht bei jedem Read erneut über einen veränderlichen Lower-Inode auflösen und dadurch alte/neue Inhalte vermischen. Fehlerhafte oder fehlende Referenzen führen zum Fehler statt zu stiller Ersatzauflösung. Unveränderte Lower-Dateien ohne Upper-Kopie bleiben durchgereicht. Storage-Formatkennungen von STFS/STIX bleiben bestehen; die bisherigen Lower-Inhaltszähler in STFS v3 und STIX v2 sind Implementierungsaltstand und müssen mit ausdrücklich neuer Formatkennung beziehungsweise einer überprüften Konvertierung entfernt werden. Attributfelder wie atime/ctime bleiben erhalten. Schutz und Freigabe von Basisobjekten, insbesondere bei offline liegenden Upper-Buckets, benötigen einen eigenen Referenz-/Wartungsvertrag; eine gelöschte Versionsprüfung ersetzt diesen nicht.

`--whitelist=conf.json,fop-files/` erlaubt ausschließlich die Datei relativ zur Mount-Wurzel sowie den ganzen angegebenen Verzeichnisbaum. Existierende Lower-Verzeichnisse werden auch ohne abschließenden Slash erkannt. Keine Globs, absoluten Pfade oder Punkt-/Parent-Komponenten; neue Verzeichnisregeln benötigen einen Slash. Die kanonische Liste wird im Upper persistiert: Weglassen übernimmt die gespeicherte Liste, eine abweichende explizite Liste wird abgewiesen. Beide Seiten von Rename/Exchange sowie tatsächliche Schreib-/Metadaten-/Löschoperationen prüfen die Liste. Atomare Save-Dateien müssen ebenfalls in einem erlaubten Bereich liegen. Die Frontend-Whitelist ist keine Isolation gegen direkte SDK-Operationen mit RW-Bucket-Credentials und keine Prozess-Sandbox.

`--fsck` mit beiden Bucket-Optionen sperrt exklusiv nur den Upper, prüft dessen sichtbaren Graphen und alle verwendeten Lower-Inhaltsreferenzen, entfernt unerreichbare Overlay-Directory-Records und sammelt unreferenzierte Upper-Objekte. Es löscht niemals Lower-Objekte. Die geöffnete reine Lower-Verbindung verhindert gleichzeitig eine Lower-Bereinigung während dieser Prüfung. Fehlerhafte/veraltete Basisreferenzen brechen vor dem Sweep ab. Automatische Online-Speicherfreigabe bleibt ausstehend. Nach abgeschlossener Lower-Wartung entfernt Upper-fsck redundante Whiteouts, deren Name im aktuellen Lower-Verzeichnis fehlt, sowie Whiteouts in opaque Verzeichnissen. Bereits im Lower vorhandene Namen bleiben maskiert; nach Entfernung eines redundanten Whiteouts wird ein später neu angelegter Lower-Name wieder sichtbar. Währenddessen keine parallelen Lower-Writes, da die Upper-Wartungssitzung den Lower nicht einfriert. Unerreichbar gewordene, aber nicht als entfernt markierte Upper-Verzeichnisrecords werden bei Lower-Verzeichniswechseln als ESTALE gemeldet und mit ihren lokalen Daten erhalten. Vollständiges Rebase und das Erfassen offline gespeicherter Upper-Abhängigkeiten durch Lower-fsck sind weiterhin offen; diese Fälle dürfen nicht als automatische Reparatur versprochen werden. Readonly-Opens erlauben mmap für PHP; PHP-`LOCK_EX` funktioniert innerhalb desselben Mounts über lokale Kernel-Locks, ohne ein verteiltes Lock-Versprechen. `touch` kann atime/mtime ausdrücklich setzen; normale Reads persistieren atime nicht.

### 14.5 Direkt integrierter S3-HTTP-Endpunkt

- S3 ist ein integrierter Zugriffspfad des Cluster-Servers und wird unter `/s3/` im vorhandenen HTTP-Server eingebunden. Es gibt keinen separaten Gateway-Prozess und keinen zusätzlichen Listener. Anwendungen können `http://localhost:7419/s3` direkt verwenden; Apache/nginx können denselben Pfad an einem TLS-Endpunkt veröffentlichen. Proxies müssen den signierten Host, Pfad und Query unverändert weiterreichen. Die vorhandene Listen-/Subnetzkonfiguration gilt auch für S3.
- Die fachliche Library im Package `client` bildet den S3-Namespace auf normale STQR-Objekte ab. Der HTTP-Adapter im Package `server` übernimmt Routing, SigV4 und die vorhandenen Bucket-Grants. Der native Volume-Layer benötigt keine S3-Sonderoperationen.
- Der anfängliche, an FOP orientierte Umfang ist **PUT/GET/HEAD/DELETE, Range-GET und LIST v1/v2 einschließlich Prefix, Delimiter und Pagination**. PUT unterstützt Streams, private/public-read ACL, Content-Type, ETag, Änderungszeit und benutzerdefinierte Metadaten. Der erweiterte Umfang ergänzt Multipart (Initiate/UploadPart/ListParts/ListMultipartUploads/Complete/Abort), CopyObject/UploadPartCopy, DeleteObjects und ListBuckets/GetBucketLocation/GetBucketVersioning. Versionierung, allgemeine Bucket-Policies, nichtleere Tags, allgemeine Lifecycle-Policies, SSE und SigV4A werden nicht angeboten.
- Standard-Objekt-ACLs: `x-amz-acl: private|public-read` bei PUT/CopyObject/Multipart-Initiierung; `GET/PUT ?acl` liest/ändert ACLs als S3-XML beziehungsweise per Canned-ACL-Header. WRITE deckt WRITE_ACP ab, READ deckt READ_ACP ab; der Bucket-Identifier ist der kanonische Owner-Identifier. Andere Grants werden abgewiesen. Nur `public-read` erlaubt anonymes GET/HEAD einschließlich Range/ETag, niemals LIST, Mutationen oder ACL-Inspektion. Fehlgeschlagene mitgesendete Signaturen fallen nicht auf anonymen Zugriff zurück. Das Public-Read-Flag ist Bit 1 im STS3-Flagsfeld bei Offset 8 und wird per Vier-Byte-Range-CAS auf die gelesenen Flagbytes unter dem Volume-Lock geändert, ohne Payload/ETag/mtime zu ändern. Anonyme Reads prüfen das Flag und lesen den zugehörigen Payload unter demselben konsistenten Read-Handle. STMU speichert die initiale ACL in Flags bei Offset 6 (u16, Bit 0), damit Complete/Recovery sie erhalten. Private Objekte behalten ihre Kodierung; alle Reader sind vor der Nutzung neuer Flags zu aktualisieren.
- Jeder S3-Key besitzt genau ein deterministisch adressiertes natives Objekt: `SHA256("stqr:s3:meta:v1:" || NUL || UTF8(key))`. Binärheader, variable Metadaten und Payload liegen gemeinsam darin. PUT staged und prüft den Inhalt vorab und veröffentlicht alles atomar unter der nativen Objektserialisierung. S3-Bedingungen wie If-Match beziehen sich auf die tatsächlichen Metadaten-/ETag-Bytes und müssen mit der Veröffentlichung atomar geprüft werden; ein nativer Inhaltsversionszähler wird nicht verwendet. Die Abbildung großer bedingter Publikationen ist eine vor Freigabe zu schließende Implementierungslücke (§10.6). Überschreiben und DELETE geben alte Payload-Allokationen in der Volume-Transaktion frei; es gibt keine abgetrennten Payload-Objekte oder auf eine spätere S3-GC verschobene Speicherfreigabe.
- Objektformat **STS3 v2/v3**, Little Endian, feste Feldbreiten ohne Padding: Magic bei Offset 0 (4 Byte), Version=2 für normale Objekte beziehungsweise 3 für Multipart-ETags bei 4 (u16), reserviert=0 in v2 beziehungsweise Multipart-Partanzahl in v3 bei 6 (u16), Statusflags bei 8 (u32), eigene native OID bei 12 (32 Byte), Payload-Länge bei 44 (u64), mtime in Unix-Nanosekunden bei 52 (u64), MD5-ETag bei 60 (16 Byte), variable Metadatenlänge bei 76 (u32). Der feste Header ist 80 Byte groß. Es folgen Key und sortierte Header-/Metadatenpaare mit Text-/Varint-Codec, anschließend die Payload. Header und variable Metadaten sind gemeinsam höchstens 64 KiB groß. Feste Felder sind direkt adressierbar; C/Rust beachten Byteordnung/unaligned Zugriffe. Range-CAS kann feste Felder ändern. DELETE ist eine native atomare Löschung samt Speicherfreigabe, keine verbleibende Löschflagge mit Payload.
- LIST verwendet die native, nur mit READ erlaubte Objektinventur BUCKET_OBJECT_LIST (0x0117) und wertet die S3-Header/Keys der lebenden Objekte im Frontend aus. Es gibt keinen getrennten dauerhaft wachsenden Namensindex und keine Index-Einträge verwaister Uploads. Die Inventur ist nach nativer OID paginiert; Key-/Prefix-Sortierung erfolgt im S3-Layer. Ein effizienterer lexikographischer Index ist eine spätere Optimierung, keine Voraussetzung für Speicherfreigabe.
- Multipart verwendet **STMU v1**: ein natives Upload-Objekt mit 32-Byte-Binärheader (Magic, Version, State:u32 bei Offset 8, Metadatenlänge:u32 bei 12, Updated:u64 bei 16, Created:u64 bei 24), höchstens 4 MiB variable Metadaten und kompakt angehängten Parts. Part-Ersetzen gibt den alten Inhalt atomar frei. Complete persistiert Auswahl und Zielpublikations-Intent samt stabiler Request-ID/Zeit, bevor es das Ziel schreibt. Zustandswechsel vergleichen die tatsächlichen Intent-/Statusbytes per CAS; Wiederaufnahme nutzt dieselbe Request-ID. Recovery muss einen späteren fremden Zielinhalt durch atomare Inhalts-/Publikationsbedingungen schützen, nicht durch eine Objektversionsnummer. Eine bereits bestätigte Publikation wird über ihren Dedupe-Beleg erkannt. Nach Complete werden Parts freigegeben; ein kleiner Retry-Beleg lebt eine Stunde. Abort löscht den offenen Upload samt Parts. Fehlgeschlagene Validierung oder Kapazitätsmangel öffnet den Upload per Vier-Byte-Range-CAS wieder zum Retry/Abort. Ein Startup-/Minuten-Worker prüft Eigentümerrechte erneut, beendet gültige Intents, verwirft Parts widerrufener Eigentümer und entfernt Uploads nach 24 Stunden ohne committed Fortschritt sowie abgelaufene Belege. Bis 10000 Parts, 5 MiB Minimum außer letztem Part, 5 GiB Maximum pro Part. Aktuell werden Upload-Daten bei Änderungen kompakt neu geschrieben und lokal gestaged; ein effizienterer Multipart-Datenpfad bleibt Optimierung, keine Voraussetzung für vollständige Speicherfreigabe.
- S3-Access-Keys werden als Unterarray im bestehenden User persistiert, nicht in einem zweiten User-/Credential-Katalog. IDs sind clusterweit eindeutig; ein User hat höchstens 32 Keys. Signing-Secrets werden mit AES-GCM unter einem aus dem Cluster-Token abgeleiteten Schlüssel versiegelt und an User-ID/Access-Key-ID gebunden. Admin-Listen und Retry-Antworten enthalten keine Secrets. Ein Cluster-Token-Wechsel benötigt eine Neuversiegelung beziehungsweise Neuerstellung der Keys. Sperren/Löschen eines Users und Entziehen eines Bucket-Grants gelten auch für S3. GET/HEAD/LIST erfordern READ, PUT WRITE, DELETE DELETE; interne Metadatenzugriffe erweitern nicht die externen Rechte.
- Der HTTP-Adapter prüft AWS SigV4 für Header- und Query-Signaturen; FOP verwendet Pfad-URLs und die Region `eu-west-1`. Die Region ist Teil des Signing-Scopes und kein Placement-Schalter. Der Endpunkt ist für TLS-Terminierung am Proxy oder den lokalen HTTP-Zugriff vorgesehen. SigV4 unterstützt signierte Chunks mit/ohne Trailer sowie STREAMING-UNSIGNED-PAYLOAD-TRAILER. Chunk-/Trailer-Signaturen, dekodierte Länge und CRC32/CRC32C/CRC64NVME/SHA1/SHA256-Prüfsummen werden vor Veröffentlichung geprüft. Uploads werden vor Veröffentlichung in sofort unbenannte lokale Dateien gestaged; Abbruch, Fehler oder Prozessende geben deren Speicher frei. Für GET werden Berechtigungsflag, Metadaten und Payload unter demselben Volume-Read-Handle aufgenommen und der Bereich in eine sofort unbenannte Snapshot-Datei kopiert (der direkte S3-Pfad hat nicht die 1-GiB-Staginggrenze des nativen WebSocket-GET). Der Volume-Lock wird vor Netzwerk-Backpressure freigegeben. Ein zuvor separat gelesener HEAD darf die gemeinsame Flag-/Header-/Payload-Aufnahme nicht ersetzen; laufende Downloads behalten ihre lokale Kopie, während native Löschung den Storage bereits freigeben darf.
- Mehrere Serverinstanzen können denselben Namespace über native CAS verwalten, sobald die jeweiligen nativen Objektpfade das gemeinsame Placement bedienen. Die HTTP-Integration selbst implementiert keine zusätzliche Replikation, keine verteilten Locks und keine Subscription-Kohärenz. LIST bietet Pagination über den jeweils gelesenen Stand, keinen transaktionalen Snapshot mehrerer HTTP-Anfragen.

### 14.6 Native Frontends als verbindlicher Umfang

FUSE, S3 und Blockdevice werden direkt auf STQR-Objekten implementiert und für dessen ranged I/O, CAS, Sparse-Extents, Kompression und spätere Subscriptions optimiert. Es wird keine Fremd-Storage-Drop-in-Schicht und keine spätere entsprechende Kompatibilitäts-Roadmap geführt.

---

## 15. Admin-Dashboard und operative Bedienung

### 15.1 Aufbau

- Das Dashboard ist im HTTP-Daemon eingebettet und verwendet nach Basic-Login den gemeinsamen binären WebSocket-Codec (§13). Kein separater Webadapter oder Dashboard-Daemon. Administrative API und Dashboard rufen dieselben Handler auf.
- Login als `ADMIN` erforderlich für Änderungen; nur berechtigte Accounts dürfen Statistiken sehen.

### 15.2 Hauptansicht: Nodes und Volumes als Baumtabelle

Beispiel:

| Node / Volume | Class | Storage gebraucht | Frei | Read IOPS | Write IOPS | Read MB/s | Write MB/s | P99 Read | P99 Write | Status |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| ▾ Node-A | — | 1.2 TB | 0.8 TB | 42k | 11k | 850 | 210 | 3 ms | 9 ms | healthy |
| ↳ nvme0n1 | SSD | 700 GB | 300 GB | 37k | 10k | 720 | 190 | 2 ms | 7 ms | active |
| ↳ disk.img | HDD | 500 GB | 500 GB | 5k | 1k | 130 | 20 | 8 ms | 18 ms | active |
| ↳ RAM cache | RAMCACHE | 20 GB | 44 GB | 12k | 0 | 120 | 0 | 0.2 ms | — | active |

**Echtzeit-Ticker:** Einmaliges STATS_SUBSCRIBE, danach sofortige und alle **3 Sekunden** gepushte Snapshots desselben Collectors wie für den Generationen-Builder (§7.1). Delta-Zähler ergeben IOPS/Throughput, physische Belegung wird nicht mit logischer Bucket-Nutzung verwechselt. Veraltete/offline Daten bleiben markiert sichtbar. Kein externer Zeitreihendienst für den Datenpfad nötig.

### 15.3 Admin-Menüs

- **Nodes:** Mitgliedschaft, Join-/Leave-Status, Fencing-/Quorum-Health, Failure Domains, Version.
- **Volumes:** Baumstruktur, Online-/Draining-/Unmounted-Zustand, Class, Mount-Pfad, Kapazität, SMART/IO-Fehler, Add/Remove.
- **Storage-Volume vergrößern:** im bestehenden Node-/Volume-Baum, mit Node und Backend-Pfad, Einheiteneingabe, diskretem Slider, Schnellschritten, Vorher-/Nachher-Vorschau und erneut abrufbaren Kapazitätsgrenzen. Datei/RAM wachsen höchstens auf bisherige Kapazität plus verfügbaren Platz; 4-KiB-Ausrichtung wird in UI und API geprüft. Physische Storage-Devices übernehmen ausschließlich ihre volle extern vergrößerte Kapazität. Ein laufender Auftrag bindet Node, Volume, Zielgröße und Operations-ID; Bedienelemente und Schließen sind bis zur Antwort gesperrt. Eine verlorene Antwort kann mit derselben ID erneut geprüft werden. Keine Verwaltung virtueller Disks oder ihrer Frontend-Metadaten im Objektserver.
- **Buckets:** anlegen, löschen, konfigurieren; clientseitigen Formatstring als eigene Tabellenspalte anzeigen, bei ungesetztem Format `-`; keine Interpretation oder Verwaltung von Bucket-Inhalten; Replikationszahl, EC-Profil, Basis-Storage-Class, Read-Replica-/RAMCACHE-Budget, Quotas, Zugriffsrechte; `CURRENT` vs. `DESIRED`/`NEXT` anzeigen.
- **Bucket-Statistiken:** logische/physische Bytes, Objektzahl, Reads, Writes, Appends, Top Hot-Ranges, Cache Hit Rate, Durable-Copies, EC-Overhead, Policy-Erfüllung.
- **Generationen:** CURRENT/NEXT, Rebuild-Gründe, gewählter Koordinator, Plan-Kosten, bytes moved/remaining, Migrationsstatus je Range, ETA nur als geschätzte Metrik, Quorum-Fortschritt.
- **User:** Admin/User, Bucket-Freigaben, Credential- und Token-Rotation, Audit-Log.
- **Alarme:** nearfull, full, lost quorum, degraded replicas, EC below threshold, stale owners, failed migrations, unsafe hardware flush, hot I/O.

### 15.4 Administrative Bedienung

Dashboard-JS-Wrapper erzeugen binäre Nachrichten nach §13.7. Skripte verwenden HTTP Basic plus `/api/message` oder die JSON-Volume-Komfort-API. Ein Volume wird in **einem** Add-Aufruf validiert, gegebenenfalls formatiert, gemountet und konfiguriert. Neue Nodes starten ohne init-/join-CLI-Unterbefehle über die Daemon-Konfiguration bzw. `--connect`. Es gibt kein separates Administrations-CLI und keinen lokalen Map-Agent.

---

## 16. Security- und Betriebskonzept

### 16.1 Rollen und Secrets

- `CLUSTER_TOKEN`: berechtigt zur **Node-Rolle** und Node-to-Node-Funktionen, nicht zu normalen User-Sessions über einen alternativen unauthentifizierten Pfad.
- HTTP Basic Auth bzw. daraus erzeugte Browser-Session: Client- oder Admin-Rolle; **Rolle und Rechte werden auf dem Server ermittelt**, nicht vom Client behauptet.
- Bucket-Freigaben werden auch auf Storage-Nodes geprüft; SDK-Checks alleine reichen nicht.
- Credentials: initialer Admin und Cluster-Token im Klartext in lokaler Config, weitere User-/Admin-Verifier in EVERYWHERE-Systemobjekten (§5.7).
- Token-Rotation: neue/alte Cluster-Token-Version in einer kontrollierten Übergangsphase; kompromittierter Token ist ein Incident, der Node-Impersonation ermöglichen kann.
- Admin-Aktionen werden mit Actor, Timestamp, alter/neuer Policy, Generation und Outcome auditiert.

Der interne S3-Frontend-Zugriff verwendet bei mehreren Nodes dieselbe native
Objektverbindung und ihre Streaming-/Routing-Funktionen. Das reservierte
Basic-Auth-Namensprofil `node-frontend-` kodiert Base64url von
`schema:u16=1,issuer:ID,cluster:ID,bucket:ID,user:ID,original_permission:u32,account_revision:Digest,operation:ID`;
der Cluster-Token authentifiziert dabei ausschließlich den Node-Dienst.
Die Account-Revision ist SHA-256 der vollständigen kanonischen Account-JSON-Struktur.
Vor einem WebSocket-Upgrade prüft das Ziel die aktuelle Membership, den genauen
Bucket-Header, Account/ACL und über `VERIFY_FRONTEND_OPERATION` den lebenden Auftrag
beim Issuer. Ein Cluster-Token samt bekannten Account-IDs allein erzeugt somit keine
User-Session. Das Profil gilt nur für `GET /api/ws`, niemals für Dashboard, Cookies
oder administrative HTTP-Aufrufe. Die Verbindung bleibt objekt- und bucketgebunden;
interne Metadaten-Reads/CAS behalten die ursprünglich authentifizierte
HTTP-Berechtigung. Auftrag und Verbindungen enden mit dem HTTP-Context; pro Node
sind höchstens 256 solche aktiven Aufträge registriert. Account-/ACL-Widerruf und
Membership-Ausschluss invalidieren bestehende Verbindungen. Vor freiwilligem
Membership-Austritt beendet der Issuer erst seine laufenden Frontend-Aufträge.

### 16.2 Isolation

- Bucket-spezifische Namespaces, Quotas, Backpressure und I/O-Scheduling verhindern, dass ein Kunde unbegrenzt den gesamten Cluster blockiert.
- Objekt-Checksummen und optional AEAD-Verschlüsselung-at-Rest; wenn vorgesehen, Schlüsselmanagement getrennt vom Volume-Datenformat.
- Der Admin kann Bucket-Policies verwalten, ohne die direkten Client-I/O-Pfade zu verändern.
- Zentrale Storage-Einstellungen werden im PG-Editor verwaltet; Bucket-Ansichten zeigen die abgeleiteten Werte, PG-Zuordnung und den Umstellungsfortschritt. Eine Änderung muss alle referenzierenden Buckets erfassen.

### 16.3 Hardware-/Datenfehler

- Checksummen pro Record/Segment; Scrubbing zur Erkennung stiller Korruption.
- Replikate/EC-Fragmente zum Reparieren verwenden; keine Reparatur aus unvalidierten Read-Caches.
- Volume-Format und Recovery-Werkzeuge sind unabhängig von der Distribution verfügbar.
- Disk full, Journal full, GC-Stall und failed flush müssen explizite Fehler liefern und dürfen nicht als `SUCCESS` interpretiert werden.

---

## 17. Go-Projektstruktur und Entwicklungsregeln

Aktueller Implementierungsauftrag: Volume-Library plus Single-Node-Daemon, integriertes Admin-Dashboard und Tests; kein separates Admin-CLI. Der Gesamtaufbau sieht ein Daemon-Binary `stqr` im Root und **maximal drei Library-Packages**: `volume`, `server`, `client`. Der FUSE-Client ist ein separates Binary `stqr-fuse` unter `cmd/stqr-fuse`; er erhält URI, Username, Passwort, Bucket-ID und Mountpunkt als Parameter und verwendet die Client-Library. Der Linux-Adapter verwendet `go-fuse` für das FUSE-Kernelinterface. Keine `pkg/`-/`internal/`-Hierarchie mit einem Package pro Einzelkomponente, kein separates Admin-CLI/Agent/Dashboard-Binary.

```text
stqr/
  go.mod
  main.go                  # Daemon, --connect, Configstart
  cmd/stqr-fuse/           # separates FUSE-Client-Binary; URI, Credentials, Bucket, Mountpunkt
  volume/                  # Go-Library; nicht das Datenverzeichnis volumes/
    volume.go              # Datei/Raw-IO, Lifecycle und physische Admission
    format.go              # Superblock, Record-/Extent-Codierung, Checksums
    index.go               # Index, Checkpoint und Replay
    arena.go               # Append-Arenen und Blockliste
    gc.go                  # Compaction und Freigabe
    *_test.go
  client/
    client.go              # öffentliche Objekt-API, Routing, Futures/Retry
    protocol.go            # gemeinsamer öffentlicher Codec und Wire-Datentypen
    transport.go           # transportneutrale Zustellung; WebSocket v1, ENet später optional
    stats.go               # Statistik-DTOs/Codec, keine Servermessung
    map.go                 # segmentierte Client-Map
    blockdevice.go         # Image-/Chunk-/Manifest-Library
    filesystem.go          # CAS-basierte FS-Metadaten, FUSE-Anbindung
    s3.go                  # binäre S3-Envelope-/Inventur-Library; HTTP-Adapter im server
    *_test.go
  server/
    server.go              # HTTP/Basic, gemeinsamer Message-Dispatcher
    transport.go           # WebSocket, später optional ENet im selben Package
    config.go              # lokale Node-/Volume-/Peer-Konfiguration
    cluster.go             # Membership, Kontrolljournal, Koordinatorwahl
    planner.go             # Statistikaufnahme, physischer Zielplan
    migration.go           # Copy/Catch-up/Fencing/Cutover
    replica.go             # ALL-Replica-Commit und Recovery
    objects.go             # API-/Volume-Adapter, Serialisierung/Dedupe
    stats.go               # Collector und Dashboard-/Peer-Subscriptions
    dashboard.go           # eingebettete Assets, Sessions
    dashboard/             # HTML/JS/CSS, kein Go-Unterpackage
    *_test.go
  bindings/                # C-/Rust-Quellen, keine weiteren Go-Library-Packages
  testdata/                # Golden Vectors, Wire-/Recovery-Fixtures
  docs/                    # zusätzliche Format-/Betriebsdokumente bei Bedarf
```

Importgraph: Root -> server/client; server -> client/volume; client und volume -> Standardbibliothek bzw. externe Libraries. `client` ist unabhängig von server/volume. `volume` kennt keine HTTP-/Cluster-Datentypen; server adaptiert lokale Storage-Requests. Gemeinsam benötigte öffentliche Wire-Typen liegen in client, ohne dort Serverlogik einzuziehen. Tests im jeweiligen Package bzw. server-Integrationstests, keine Importzyklen.

Die FUSE-/S3-/Blockdevice-Dateien sind fachliche Libraries im Package client. Optionale schwere Plattformadapter können per Build Tags aktiviert werden; neue Modul-/Packagegrenzen nur bei tatsächlich nachgewiesenem Bedarf und innerhalb der drei Library-Packages. Dashboard-JS benutzt denselben dokumentierten Codec, keine Go-Imports.

`context.Context` begrenzt einzelne Aufrufe, nicht automatisch Membership-Lebensdauer. Buffer-/Queue-/Staging-Budgets sind endlich. Persistente und Wire-Strukturen sind versioniert, deterministisch serialisiert und unabhängig vom Go-Speicherlayout. Strukturierte Logs enthalten keine Secrets.

---

## 18. Tests und formale Invarianten

### 18.1 Unverzichtbare Invarianten

1. Jede gültige Objektadresse gehört in jeder committed Map **genau einer** logischen Range je Bucket.
2. Ranges sind vollständig, lückenlos, monoton nach `start` sortiert und beginnen bei `0`.
3. Jede writable Range hat **höchstens eine gültige Schreibautorität** für ihre Ownership-Epoch; eine neue Epoch wird erst nach persistentem Source-Fencing oder administrativ bestätigtem externem Fencing aktiviert.
4. Ein als erfolgreich bestätigter HDD-/SSD-Write/Append bleibt nach Crash im bestätigten Durability-Modell rekonstruierbar. RAM- und spätere CACHE-Buckets folgen ausdrücklich ihrem flüchtigen Vertrag (§8.1).
5. Zwei parallele Appends auf ein Objekt werden **als Ganzes** in einer eindeutigen Reihenfolge sichtbar; keine Interleavings.
6. Ein wiederholter mutierender Request mit derselben Request-ID hat **höchstens einen logischen Effekt**.
7. Ein überholter Objektinhalt oder Löschzustand darf nach Cutover/Failover nicht wieder autoritativ werden. Maßgeblich sind Ownership-/Fencing-Belege und die geordnete Übergabe der Mutationen, nicht die höchste Objektversionsnummer.
8. READ_CACHE zählt niemals als durable Kopie.
9. Keine unautorisierte Bucket- oder Node-Operation wird akzeptiert.
10. Ein bestätigter Plan-/Ownership-Wechsel ist nach Koordinator-Crash und Quorum-Recovery eindeutig rekonstruierbar.

### 18.2 Unit-Tests

| Modul | Fälle |
|---|---|
| Hash | Golden Vectors über Go/C/Rust, Empty-/Binary-Keys, Bucket-Trennung, direkte 256-Bit-IDs |
| Ranges | Start 0, MaxHash, Off-by-one, Split von Minimalranges, Merge, Sortierung, Lücken/Überlappungen |
| Maps | Encode/Decode, Checksum, RAM-Buffer-/Segment-Lifetime, beschädigte Maps, Concurrent Refresh |
| Planner | Byte-/IO-Balancing, Mehrheitsregel bei Merge, Hysterese, Hot Range, Failure Domains |
| Volume | Datei vs. Blockdevice-Mock, Header-Corruption, Alignment, Sync, Hotplug-State |
| Object | Vollständiges/ranged Put/Get, Delete, Trunc, APPEND-Neuanlage, konkurrierende Teilwrites, checksum, tombstones, große Objekte aus vielen Records und massive kleine Objekte |
| Quota | Guaranteed-/Absolute-Grenzen, 507 bei nicht erfüllbarer Erhöhung, Schutz fremder Reserven, paralleles Wachstum, Retry/Refund, Klassen-/Replikationsbedarf |
| Append | parallele Appends, Offset/Sequence, Request-ID-Retry, Zero-Length, MaxSize, Retry nach Timeout |
| Replica | ALL-ACK, Replica-Failures, in-order replay, exact durable commit, degraded states |
| Auth | Node-Token-Prüfung, HTTP-Basic-/Session-Auth, Replay, RBAC, Bucket-Zugriff, Admin-only |
| Protocol | Status-Varints inkl. 301/401/507, variable Folgeheader, Teilframes, Mehrfachframes, Fuzzing, Backpressure, Stream-Abbruch, Redirect-Ziele und GOAWAY beim Drain |
| Frontends | S3-Key-Handling/Listing/Range-CAS, FUSE-1-MiB-Grenzen/fsync/truncate, Blockdevice-Library mit Sub-MiB-Zugriffen über Objektgrenzen, NBD-FLUSH/TRIM, Go-SDK-Retries |

### 18.3 Property-Based-/Fuzz-Tests

- Zufällige Buckets und Objekt-Hashes, zufällige Split-/Merge-Folgen; immer exakt ein Range-Lookup.
- Zufällige `PUT/PUT_RANGE/APPEND/TRUNC/DELETE/GET/GET_RANGE`-Operationen mit Referenzmodell, einschließlich konkurrierender Änderungen am selben Objekt.
- Zufällige Map-Änderungen während Clients mit alten Generationen Requests senden.
- Protocol-Fuzzing für alle Frame-/Handshake-Parser und persistente Record-Decoder.
- Interleavings von Replikations-ACKs, Request-Retries und Fencing.

### 18.4 Crash- und Fault-Injection

Mit künstlich kleinen Volumes (z. B. **4, 8, 16, 32 und 64 MiB**) und deterministischen Zufallsseeds:

- Crash nach jedem kritischen Persistenzschritt (Record geschrieben, Flush begonnen, Flush beendet, Index/Checkpoint, Response vor/nach Send).
- Node-Crash mitten im `APPEND`, beim Kopieren, während Catchup und unmittelbar vor/nach Cutover.
- Quelle/Ziel/Koordinator getrennt killen und neu starten.
- Packet loss, delayed/duplicated/reordered requests (auf Anwendungsprotokollebene simuliert), TCP-Disconnects, Halbverbindungen, Netzwerkpartitionen.
- Volume full, nahezu full, plötzlicher Unmount, I/O-Fehler, Bitflips, beschädigter Superblock, Checkpoint-Rollback.
- Token-Rotation und Berechtigungsentzug während laufender Sessions.
- Gleichzeitige Bucket-Policy-Änderung, Join, Leave und Hotspot-Rebuild-Gründe.

**Erfolgsbedingung:** Nach Recovery kein bestätigter HDD-/SSD-Write/Append verloren, keine Doppel-Appends, keine doppelte Primary-Autorität; Fehlermeldung bei unerfüllbarer Durability statt stillschweigender Abschwächung.

### 18.5 Last- und Stresstests (kleine Volumes)

- Objekte 2 B, 2 KiB, 4 KiB, 16 KiB, 64 KiB, 200 KiB, 250 KiB, 256 KiB, 1 MiB sowie größere native Objekte über mehrere Records/Segmente, gemischt; hohe Objektzahl auf kleinen Test-Volumes durch kurze Churn-Zyklen.
- Viele kleine parallele Appends auf **dasselbe** Log sowie viele unabhängige Logs; verifizierter sequentieller Byte-Präfix.
- 1→2→3→N Nodes, jeweils mit MiB-Volumes; Verteilung/Replikation unter Last.
- 95–99 % Füllstand, GCs und Rebalancing, neue leere Ziel-Volumes, kritische Backfill-Situation.
- Träges Placement: fast leere/ausreichend freie Volumes, neue leere Nodes und erweiterte PG-Masken verursachen keine kosmetische Payload-Migration; relative Freiplatzschwelle, Hysterese, belegte Entlastungswirkung und reale Kapazitätserweiterung prüfen. Bestehende gültige Replikate und Owner werden erhalten, wenn ein Rollen-/Policy-Wechsel genügt.
- Stabile Frontend-IDs: dieselben bereits allokierten logischen Datenblöcke und unveränderten Indexseiten behalten bei wiederholtem Überschreiben/APPEND ihre IDs. Truncate/Re-Grow, konkurrierende Clients, Rename, Overlay-Copy-up sowie Crash/Retry prüfen; temporäre Journale getrennt von dauerhafter Payload zählen. Pro Test Volume-Read/Write-Bytes, Netzwerkbytes, zurückbleibende alte Payloads und Map-Änderungen erfassen; gleiche Belegung allein beweist keine I/O-Minimierung.
- Hot-Range durch 90 % Reads auf einem Schlüssel; Split-Isolation und Cache-Replikation; separate hohe Write-/Append-Last.
- Tausende kleine Buckets, viele leere Ranges, aggressive Merge-Folgen.
- Tausende Kunden-Buckets mit gemeinsam referenzierten PGs: eine zentrale Änderung an Kompression/Replikation erfasst alle zugeordneten Buckets, erhält individuelle Quotas und ACLs und erzeugt keine Bucket-Overrides. Gemischte wirksame PG-Versionen während einer Umstellung einschließlich Offline-Bereichen, Reconnect, neu angelegten Buckets und PG-Wechseln prüfen; das gemeinsame Cache-Budget darf nicht je Bucket vervielfacht werden.
- Map mit simulierten Hunderttausenden Ranges (ohne große Datenvolumes) für Memory-/Lookup-Benchmark.
- Benchmark-Metriken: IOPS, Durchsatz, P50/P95/P99, CPU/Operation, System Calls, Copy Bytes, Flush/Commit-Latenz, Write Amplification, Map-Größe, Recovery-Zeit.

### 18.5.1 Zusätzliche Protokoll-/Betriebsabnahmen

- Wahl-Races: erst Mess-/Stresstestharness mit gleichzeitigen Auslösern, verzögerten/überkreuzten Fragmenten und Reconnects; Konflikte, Konvergenzzeit und Overhead messen. Erst anschließend den Race-Algorithmus entwerfen und dessen Eindeutigkeit/Crash-Sicherheit prüfen, keinen Grant-/ABORT-Algorithmus vorwegnehmen.
- Keine neue Generation ohne Grund; mehrere Gründe in needrebuild bündeln, bei ausführbaren Gründen direkt nach Finalize nächsten Lauf starten; Rebuild mit 0 Payloadbytes bei rein logischem Split/Merge.
- Online-Rebuild bei über mehrere Tage fehlenden Nodes: unabhängige Online-Ranges umverteilen und Generation abschließen; Offline-Range-Groups einschließlich Grenzen, Locations, Rollen und Epochs unverändert lassen. Offline-Volumes ebenfalls einfrieren. Aufgeschobene Gründe über Neustarts erhalten, ohne wirkungslose Folgeläufe; nach Reconnect/Abgleich in einer neuen Generation umsetzen. Während eines gebundenen Laufs ausfallende Teilnehmer müssen dessen Abschluss blockieren; wiederkehrende Nichtteilnehmer dürfen erst eine Folgerunde erweitern.
- Gemeinsame Stats-Codec-Golden-Vectors Go/JS, 3-Sekunden-Push ohne Polling, mehrteilige Snapshots, BootID-Wechsel und Replika-Accounting ohne logische Doppelzählung.
- Leere/UNKNOWN-Client-Map, zufälliger Erstkontakt, 301 mit Patch/Push, Grenzbereiche/Split/Merge/alte Patches und segmentierte Aktualisierung ohne falsche Range-Erweiterung.
- Basic-Auth-/Cookie-/Origin-Prüfung, HTTP und WebSocket mit identischen Adminhandlern, Q exakt eine terminale Antwort, F ohne Erfolgs-RESPONSE und mit dem ausgehandelten Fehlerpfad, begrenzte Queues und Stream-Abbruch ohne partiellen Commit.
- HDD-Fallback nur auf freien SSD-Platz ohne fremde Garantiereserven; SSD auf HDD => 507; Index-/Arena-/COW-Overhead kann trotz logischer Quota 507 auslösen.
- Automatischer leere-Config-/Standalone-Start, --connect wartet bei Unerreichbarkeit, ein Add-Aufruf formatiert nur das angegebene neue Ziel; beschädigtes vorhandenes Volume wird beim Neustart nicht gelöscht.
- DRAIN/SHORT/CLUSTER-Shutdown, laufende Flushes und verlorene STOP-Pushes; Forceful Disconnect nur nach bestätigtem externem Fencing, LOST statt fälschlichem NOT_FOUND.
- 10-Byte-Sync-Appends in vorreservierten Arenen, tatsächliche physische Bytes und Write-Amplification; Crash beim selben physischen Tail-Block darf keine früher bestätigten Bytes zerstören.
- RAM: PUT/APPEND/CAS, 507 statt Eviction, lokale Kopie nach Neustart leer und aus lebenden Replikaten vor Aktivierung restauriert, Totalverlust setzt Runtime zurück, alte Runtime-Retries => 410, DRAIN erhält Zustand, SHORT mit Replica-Restore und kompletter CLUSTER-Neustart mit leeren RAM-Daten; CACHE-Aktivierung v1 => 501.
- Replica-Reads: Primary offline/SHORT, erreichbare gültige Replikate liefern committed Daten ohne Primary-Warteblockade; keine vorbereiteten Records/Restore-Zwischenstände. Writes ändern dabei nicht ihren ALL-/Ownership-Vertrag.
- Objektvertrag: GET/STAT/Mutationsantworten und Preconditions enthalten keine Inhaltsversionsnummer. Range-CAS auf zwei disjunkten Bereichen darf nicht wegen der anderen Änderung scheitern. PUT/PUT_RANGE/Range-CAS müssen vorhandene passende RAW-Allokationen in-place wiederverwenden; Crash-Replay, Redo, Codecs und Replica-Prepare dürfen diese Vorgabe nicht durch pauschale Objektkopien umgehen.
- Sparse/Codecs: PUT_RANGE erzeugt fehlende Objekte/Null-Lücken, TRUNC vergrößert ohne physische Nullfüllung; riesige ZERO-Extents bei kleinen Volumes, teilweise Überschreibung, Crash-Replay und Migration. raw/gzip/lz4/xz mit ranged I/O, kleinen Appends und Codecwechsel, ohne Änderung des logischen Inhalts oder der APPEND-Offsets.
- EVERYWHERE/System: Join/Leave/SHORT, vollständige Systemobjektkopie je Mitglied, automatische Config-Credentials/System-Volume, Hashablage weiterer Accounts und Authentifizierung aus erreichbaren System-Replikaten. Ungeeigneter physischer Platz bei Join => 507.
- S3/FUSE: LIST/Prefix/Pagination und Range-GET im ersten S3-Umfang; Multipart mit Recovery/Cleanup; Testphase darf stale Caches haben, Einführung von SUBSCRIBE benötigt danach konsistente Cache-/Update-Verarbeitung.
- Später ENet: Paketverlust/Duplikation/Reordering, isolierte Ordered-Streams, unabhängige Request-IDs, verspätete END-Nachrichten, Latest-Snapshot-Verwerfung ohne Mischstände, Channel-Erschöpfung, Reconnect mit gleichen Operations-IDs und keinerlei automatischer Membership-Ausschluss durch Transport-Timeout.
- Später: Snapshot+SUBSCRIBE ohne Registrierungslücke, cursorbasiertes Replay, Range-Updates/TRUNC/DELETE und Übernahme aktiver Subscriptions bei Cutover/Drain.

### 18.6 Langzeit- und Verifikationstests

- Kontinuierlicher Chaos-Test über viele Generationen mit Seed-Reproduktion.
- Migration großer Range-Anzahl bei intermittierenden Schreiblastspitzen.
- Rolling Upgrade/Format-Version-Mismatch.
- Verbindliche Git-Checkpoints: Vor jeder Änderung persistenter Formate (insbesondere Systemstrukturen, Volumes, Filesystem und Blockdevices) MUSS der vorherige kompatible Stand als Release oder Checkpoint getaggt und der Tag veröffentlicht werden. Bestehende Tags bleiben unverändert.
- Die Format-CI MUSS jeden Git-Tag auschecken, dessen Server und Frontends bauen, damit persistente Testdaten einschließlich FS, Blockdevices und S3 erzeugen und den alten Prozess beenden. Anschließend startet ausschließlich die getestete neue Version auf denselben Dateien und prüft alle erzeugten Daten anhand unabhängig erfasster Inhalte und Metadaten auf Korrektheit und Konsistenz. Ein weiterer Neustart prüft die Persistenz des eingelesenen beziehungsweise migrierten Stands. Fehlende Producer, leere Testmengen und übersprungene Tags dürfen keinen erfolgreichen Check ergeben; ältere Tags benötigen gegebenenfalls explizite Adapter.
- Reguläre Operations-, Recovery- und Clustertests laufen zusätzlich. CI-Cluster verwenden mehrere Prozesse beziehungsweise Serverinstanzen auf localhost mit getrennten Ports. Aktivierte Jobs und der Formatprüfer sind in `docs/ci.md` beschrieben.
- Scrub und Rebuild nach gezielten Datenfehlern.
- Konsistenzmodell mit History-Checker prüfen: totale Mutationsordnung pro Objekt, atomare lokale Read-Snapshots und Sichtbarkeit bestätigter Writes auf allen erforderlichen Replikaten für danach beginnende Reads. Während laufender Mutationen sind unterschiedliche committed Replica-Inhalte und ein Wechsel auf einen älteren committed Stand beim Replikawechsel zulässig. Verzögerte PREPARE-/COMMIT-Zustellung darf Reads des letzten lokal committed Stands nicht bis zum Write-Abschluss blockieren.

---

## 19. Implementierungsphasen und Abnahmekriterien

### Phase 0 – Spezifikations-Freeze

- Vollständiges Wire-Format, On-Disk-Versionierung, API- und Durability-Vertrag.
- Messharness für Koordinator-Races planen; finaler Race-Algorithmus erst nach Stresstests. Unabhängig davon administrative Membershipwechsel, Ownership-Fencing und APPEND-Retry-Window spezifizieren.
- Golden-Testvektoren für Hash, Binärprotocol und Map.

### Phase 1 – Lokaler STQR-Node

- Ein Node; Regular-File-Volumes und RAM-Buckets; Superblocks, Segment-Records, Index/Checkpoint/Replay; `PUT/GET/PUT_RANGE/GET_RANGE/DELETE/APPEND/TRUNC/CAS` einschließlich HTTP-/WebSocket-Transport und Streaming, Request-ID und Group Commit sowie Guaranteed-/Absolute-Quota.
- Bucket-Admin, Basic-/Session-/User-RBAC mit automatischer Config und EVERYWHERE-Systemobjekten, integriertes Dashboard/API, gemeinsamer Stats-Collector und Go-SDK; Sparse-Extents, raw/gzip/lz4/xz und adaptive Single-Node Map.
- **Abnahme:** Crash nach jedem simulierten I/O-Schritt ohne Verlust bestätigter HDD-/SSD-Objekte/Appends; RAM lokal nach Neustart leer, Replica-Restore vor Aktivierung; nach Verlust aller Prozesse leer und während Laufzeit ohne Eviction.

### Phase 2 – Range-Engine und Hotplug

- Hash-Ranges, Split/Merge, replizierte Map noch ohne automatische Migration; zusammenhängende Server-Map, segmentierte adaptive Client-Map; Volumes live add/drain; Realtime-Statistiken.
- **Abnahme:** Splits/Merges ohne Bytes zu bewegen; korrekter direkter Client-Lookup; 95–99-%-Szenarien im kleinen Testaufbau.

### Phase 3 – Multi-Node-Cluster und Generationen

- Cluster-Join per `CLUSTER_TOKEN` + Seed-URI, Konsensmetadata, Wahl des temporären Plan-Koordinators, PREPARE/COPY/CATCHUP/CUTOVER, Stale-Map-Retry.
- **Abnahme:** Sicherer Move bei parallelen Appends/CAS und Crashes; Stresstestmessung konkurrierender Kandidaten vor Entwurf des Race-Algorithmus, Koordinator-Reconnect statt Neuwahl, needrebuild-Folgelauf und Drain erst im erstellten Plan.

### Phase 4 – Durable Replication und Balancing

- Replica N/ALL und EVERYWHERE für Disk/RAM, Failure Domains, erlaubte Replica-Reads, Recovery nach Ausfall, capacity-/load-aware Planner, hot-range isolation, Policies per Bucket über NEXT.
- **Abnahme:** Keine falschen Erfolgs-ACKs; Warten bei Ausfall, gefenceter administrativer Disconnect; null bzw. minimale Migrationsbytes bei erfüllten Constraints.

### Phase 5 – Frontends, Dashboard, Performance

- C/Rust-SDK, FUSE mit 1-MiB-Chunks, Blockdevice-Library mit 1-MiB-Objekten und kleineren ranged Transfers, integrierter S3-HTTP-Endpunkt, Admin-Dashboard mit Echtzeit-Node-/Volume-Tabelle und Bucket-Verwaltung; NBD auf derselben Library nach Bedarf, spätere QEMU-Anbindung vorbereitet.
- **Abnahme:** Multi-Mount-FUSE mit CAS-Konflikten und zunächst erlaubten Testcaches; S3 inkl. LIST/Range-GET und Blockdevice-Semantik, End-to-End-Tests mit gemeinsamen Objektoperationen.

### Phase 6 – Erweiterungen

- Optionaler ENet-Transport mit drei Zustellungsklassen (§13.9), SUBSCRIBE/UNSUBSCRIBE mit Migrations-Handoff, optionale CACHE-Strategie, dynamische RAM-Read-Caches, Cache-Kohärenz, Erasure Coding, segmentbasierte EC, Quorum-ACK-Varianten, SSD-/NVMe-spezifische Fast Paths.

---

## 20. Noch offene Detailverträge und spätere Features

Hier stehen nur noch nicht entschiedene Details. Bereits geklärt sind: Intranet-HTTP ohne TLS; automatisch erzeugte Klartext-Bootstrap-Credentials in der Config; User-/Admin-Verifier in EVERYWHERE-Systemobjekten; Replica-Reads bei fehlendem Primary; PUT_RANGE mit Neuanlage/Null-Lücken; verlängerndes TRUNC; Sparse-Extents; vier Kompressionsverfahren; LIST und Multipart; Testcaches bis SUBSCRIBE, danach Konsistenz; ausschließlich native Frontends.

### 20.1 Persistenz, Recovery und Koordinator-Races

- Zuerst reproduzierbare Stresstests/Messungen konkurrierender Koordinatorangebote und Statistikeinsendungen; **erst danach** Race-Algorithmus und vorläufige Wahl-/Konfliktnachrichten finalisieren. Keine exklusive Grant-/ABORT-Lösung ist vorgegeben. Danach Eindeutigkeit, Bindung, Crash-/Reconnect-Verhalten und Membership-Übergänge verifizieren.
- Exakte On-Disk-Record-/Index-/Checkpoint-Kodierung, Prüfsummen, Segmentgrößen, Sparse-Extent-Index, Block-COW-/Redo für Append-Arenen und Codecprofile (`raw/gzip/lz4/xz`) einschließlich Metadaten-/Speicheraufschlägen.
- Recovery unbestätigter Replica-Tails präzisieren: Reads bleiben ohne Primary und ohne Warten auf laufende Mutationen auf dem letzten lokal committed Stand möglich (§11.1.1); nur vorbereitete Änderungen sind unsichtbar, verbindliche COMMITs werden nicht zurückgenommen. Unterschiedliche Replica-Sichten während eines laufenden Writes sind erlaubt. Ein Transportfehler allein beweist keinen Prozessausfall; ALL-Write-/Fencing-Regeln bleiben erhalten.
- Dedupe-Retention, explizite Clientfreigabe und Verhalten nach Ablauf, DELETE/Neuanlage/TRUNC. Request-IDs und ihr Zweck sind §10.3 erläutert. RAM hält Dedupe in lebenden Replikaten; nach Verlust aller Kopien gilt der Runtime-Reset-Vertrag.

### 20.2 API-Randfälle und Ressourcen

- GET_RANGE genau am/hinter EOF: leerer Erfolg oder 416? Null-Längen und Integerüberläufe; TRUNC bei fehlendem Objekt. PUT_RANGE-Neuanlage, Nullfüllung und TRUNC-Vergrößerung sind entschieden.
- Weitere Messungen zu Queue-/Staging-/In-flight-Budgets und Kontingentgrößen. Logische/physische Absolute-Credits, persistente Volume-Garantien und konservative Objektgrößenprofile sind einschließlich Disk-Replikation umgesetzt (§5.5.1); Host-/Rack-/Zone-Failure-Domains und weitere Belastungsabnahmen bleiben offen.
- Exakte Hash-Domain-/Key-Längenkodierung und Golden Vectors Go/JS/C/Rust. Native 256-Bit-IDs gelten definitionsgemäß als eindeutig.

### 20.3 Protokoll und Betrieb

- Maschinelles Codec-Schema/Golden Vectors für die entschiedenen Nachrichten; Race-bezogene Einträge erst nach Messphase festschreiben. Physischer On-Disk-Codec bleibt unabhängig vom logischen CopyRecord-Transport.
- Konkrete System-Bucket-Objektschlüssel/-Schemas für Account-/ACL-Verifier, System-Volume-Startgröße, Credential-Rotation und Browser-Session-Recovery; keine Zertifikats-/CA-Einrichtung.
- Rolling Upgrades, Capability-Negotiation und Formatmigration, insbesondere für Kompressions-/Layoutwechsel; Features nur bei Unterstützung aller betroffenen Peers aktivieren.

### 20.4 Frontends und spätere Features

- Multi-Mount-FUSE: CAS-/Intent-Protokolle für Rename/Link/Unlink über mehrere Metadatenobjekte und Recovery. Alte Testcaches sind bis SUBSCRIBE erlaubt; bei dessen Einführung müssen Cache-/Kernel-Sichtbarkeit konsistent umgesetzt werden.
- S3: binäre Objektformate mit Metadaten-/Payload-Envelope und native Inventur für LIST sowie Prefix/Pagination. LIST und Range-GET gehören zum ersten integrierten Umfang; Multipart einschließlich Recovery/Cleanup sowie Copy, Sammellöschen und Bucket-Discovery sind implementierter Umfang. Blockdevice: NBD-Frontend mit Flush/FUA und Standard-QEMU-Anbindung ist implementiert; Trim, wachsendes Resize und verteilte Exklusion durch ALL-Member-Bucket-Leases sind implementiert; automatische Live-Kapazitätsbenachrichtigungen bleiben Ausbau.
- SUBSCRIBE/UNSUBSCRIBE: Journal-Retention, Resync für langsame Leser, Relay-/Reconnect-Handoff und Ende durch Rechteentzug. Snapshot-/Registrierungsbarriere und Übergabe bei Migration stehen bereits fest.
- CACHE-Strategie: Verdrängungs-/Miss-Verhalten und Klassenwahl; bis dahin reserviert und Aktivierung mit 501 ablehnen. RAM-Replikation und Replica-Restore gehören zu v1.
- ENet: Channel-Pool, optionale cgo-Builds, HTTP-Authentifizierung zur Sessionbindung, Transportversion und Ordered-Stream-Reconnect-Barrieren; RELIABLE_UNORDERED ist kein nativer ENet-Modus (§13.9). Keine TLS-/Zertifikatsabhängigkeit hinzufügen.
- EC und mutable Read-Cache-Kohärenz: Stripe-/Segmentlayout, Append-Vorstufe und Fragmentrecovery. Zusätzliche READ_CACHEs bleiben von normalen gültigen RAM-/Disk-Replikaten getrennt.

### 20.5 Noch abzustimmende Vertragsfragen

1. **Sichere Bindung der Online-Teilnehmer:** Der Rebuild darf Offline-Placement nicht verändern und benötigt nur die in §4.3 gebundenen Online-Teilnehmer. Noch zu entwerfen und zu verifizieren sind deren eindeutige Bindung bei asymmetrischer Erreichbarkeit/Netzwerkpartitionen, der Ausschluss konkurrierender aktivierter Generationen und die geordnete Nachführung ausgelassener Nodes. Bloße Erreichbarkeit beweist weder eine sichere Teilnehmermenge noch das Ende einer bereits gebundenen Runde. Globale Membership-/Admin-Commits behalten die ALL-Member-Regel aus §4.5.
2. **Dedupe-Freigabe:** Sollen Clients abgeschlossene Operationen ausdrücklich freigeben oder gilt eine dokumentierte Retention? Wie wird ein Retry nach Ablauf beantwortet, ohne still erneut zu mutieren?
3. **Verbleibende Objektrandfälle:** GET_RANGE am/hinter EOF und TRUNC eines fehlenden Objekts; die bereits entschieden Range-/Null-/Vergrößerungsregeln bleiben unverändert.

---

## 21. Alleinstellungsmerkmale und Produktpositionierung

STQR ist ein **Single-Node-First, Range-Partitioned Distributed Object Store** für Binärobjekte unterschiedlicher Größe mit direktem Client-Routing. Es soll keine Datenbank und kein vollständiger POSIX-Dateisystemkern sein. Die nachfolgenden Alleinstellungsmerkmale sind **angestrebte Kombinationen von Fähigkeiten**, keine Behauptung, dass jeder Baustein allein neu oder unübertroffen wäre.

### 21.1 Differenzierungsmerkmale

1. **Vom lokalen Volume zum Cluster ohne API-Wechsel:** Ein einzelner Node mit einer regulären Volume-Datei ist vollständig betriebsfähig. Weitere gleichberechtigte Nodes treten über Cluster-Token und Peeradresse bei; Platzierung und Redundanz können anschließend generationsweise ausgebaut werden. Die Verfügbarkeit bei Ausfällen richtet sich weiterhin nach tatsächlich vorhandenen Replikaten und Quorum.
2. **Explizite, extrem kompakte Hash-Range-Map:** Der 256-Bit-Hash dient nur der stabilen logischen Adressierung. Die tatsächliche Position ist durch veränderbare, sortierte Range-Starts und Locations festgelegt. Neue Hardware erzwingt nicht automatisch eine CRUSH-artige Neuzuordnung aller betroffenen Ranges.
3. **Split/Merge unabhängig vom Kopieren:** Eine Range kann zunächst rein logisch halbiert oder mit einer kompatiblen Nachbarrange vereinigt werden; erst ein davon unabhängiger Placement-Entscheid verursacht Datenbewegungen. Das erlaubt kontrolliertes, priorisiertes und möglichst spätes Rebalancing.
4. **Eine Placement-Abstraktion für mehrere Ziele:** Tatsächliche Bytes, Read-/Write-/Append-IOPS, Auslastung, Volume-Klasse, Redundanz und Hotspot-Isolation fließen in dieselbe Planner-Schnittstelle ein. Ein getrennter Request-Router kann Reads zusätzlich auf gültige Replikate/Caches verteilen.
5. **Zentrale Storage-Verträge für viele Buckets:** PGs definieren HDD-/SSD-/RAM-Basisspeicher, Replikations-/EC-Strategien, Kompression, Cache-Einstellungen und Platzierung für alle zugeordneten Buckets. Quotas und Benutzerzugriff bleiben individuell pro Bucket. Storage-Änderungen werden über **NEXT-Placement-Generationen** umgesetzt; `desired` und `effective` bleiben pro betroffenem Bereich unterscheidbar.
6. **Zielgerichteter kleiner Objektkern:** Ein eigenes, append-orientiertes Volumenformat mit Hash-Index und Segmentspeicherung soll für viele 2–250-KiB-Beispielobjekte weniger Dateisystem- und Metadatenoverhead erzeugen als eine Datei pro Objekt. Die tatsächlichen Vorteile sind zu benchmarken.
7. **Durable atomisches APPEND als native Storage-Operation:** Pro Objekt serialisiertes Append, stabiler Offset, Flush vor ACK sowie persistente Retry-Deduplizierung sind Kernfunktionen für Journale und Logs; dafür braucht STQR keine verteilte Multi-Object-Transaktionsengine.
8. **Direkt nutzbare allgemeine Clients:** Ein natives Binärprotokoll und Go-/C-/Rust-SDKs dienen beliebigen Anwendungen. FUSE und NBD/Blockdevice sind eigenständige Frontends; S3 ist direkt im HTTP-Server der Nodes integriert.
9. **Ein Transport, rollenbasierte Fähigkeiten:** Dasselbe kompakte Protokoll wird von Clients, Nodes und Administratoren verwendet; die initiale Authentifizierung und die vergebene Rolle begrenzen jeweils die erlaubten Operationen.

### 21.2 Was ausdrücklich kein Alleinstellungsmerkmal ist

Range-Splitting, explizite Placement-Tabellen, auf Messwerten basierende Verteilung, Replica-Caching oder append-orientierte Object Stores existieren bereits in anderen Projekten. ScyllaDB-Tablets, FoundationDB-Data-Distribution, Ceph-PG-Upmap und SeaweedFS-Volumes sind wichtige Referenzen. **STQR differenziert sich durch sein zugeschnittenes Gesamtprofil**, nicht durch einen Anspruch auf Erfindung dieser Einzelverfahren. Eine behauptete Überlegenheit gegenüber diesen Systemen ist vor belastbaren Tests unzulässig.

---

## 22. Stärken und erwartete Betriebsqualitäten

| Stärke | Ursache im Design | Messbares Abnahmekriterium |
|---|---|---|
| Geringe Einstiegshürde | Single Node, Datei-Volume, identische APIs | Funktionierender Start und Crash-Recovery ohne drei Server |
| Präzises Kapazitätsbalancing | Größenstatistiken pro teilbarer Range | Maximaler Volume-/Node-Füllstand, Migrationsbytes, verbleibender Headroom |
| Planbare Datenmigration | CURRENT/NEXT, Hintergrundkopie, Catch-up, Cutover | P99-Clientlatenz während Rebalance, Durchsatz, Unterbrechungszeit |
| Kleine Client-Metadaten | Sortierte Range-Starts, segmentierte adaptive Client-Maps und Map-Pushes | Map-Größe je PB / je Bucket und Lookup-P99 |
| Keine zentrale Datenweiterleitung | Client routet direkt anhand der Map | Zusätzliche Hops und Bytes je `GET`/`PUT` |
| Flexible Storage- und Kostenstufen | zentrale PG-Policies und HDD/SSD/RAMCACHE-Klassen | Erfüllung von Tier-/Quota-Vorgaben, Kosten/GB, Cache-Hit-Rate |
| Sehr kleine Objekte effizient verwalten | Segmentbasiertes Format und lokaler Hash-Index | CPU/op, Write-Amplification, physische Bytes/Nutzbyte |
| Zuverlässige Logs | Atomisches, idempotent wiederholbares APPEND | Crash-/Retry-Test ohne Doppel-Append, Verlust oder Offset-Überlappung |
| Ausbaubare Zugriffspfade | Native SDKs, integriertes S3 und weitere Frontends | End-to-End-Interoperabilität über Go/C/Rust, S3, FUSE, NBD |

**Einordnung:** Diese Stärken sind Designziele und teilweise strukturell plausibel. Ihre quantitative Wirkung muss unter identischer Hardware, Durability-Policy, Replikationsstufe, Objektgrößenverteilung und Last mit Alternativen verglichen werden.

---

## 23. Schwächen, Grenzen, Risiken und Vergleich mit Alternativen

STQR reduziert einige spezifische Zielkonflikte anderer Systeme, **beseitigt aber nicht die fundamentalen Kosten verteilter Speicherung**. In einem frühen Projektstadium dürften vor allem Betriebsreife, Testabdeckung und Ökosystem deutlich schwächer sein als bei Ceph.

### 23.1 Konkrete Trade-offs

| Aspekt | Möglicher STQR-Vorteil | Verbleibende Schwäche / Risiko | Gegenmaßnahme |
|---|---|---|---|
| Gegenüber Ceph | Kleinere, größenbewusste Migrationseinheiten; Single-Node-First | Ceph hat ausgereifte Recovery-, Scrubbing-, Security- und Betriebswerkzeuge sowie RBD/CephFS-Integration | Differenzierte Benchmarks, Recovery-Tests, eigene Frontend-Integration |
| Gegenüber ScyllaDB/FoundationDB | Kein darunterliegender Datenbankstack für reine Objekt-Payloads nötig | Deren verteilte Koordination, Split/Merge und Crash-Tests sind viel länger erprobt | Protokolle und Teststrategien studieren, nicht ungeprüft nachbauen |
| Gegenüber SeaweedFS | Explizite adaptive Hash-Ranges und gemeinsame Placement-Policies | SeaweedFS besitzt reife Blob-/Volume-Engine und Frontends | Metadaten- und Small-Object-Overhead messen |
| Gegenüber lokalem Dateisystem | Clusterweite Platzierung und Redundanz | Netzwerk, Auth, Index, Replikation, Konsens und Compaction erzeugen zusätzliche Kosten | Native Single-Node-Fast-Paths, Group Commit, Profiling |
| Globale Range-Map | Direktes Routing ohne zentralen Lookup | Sehr viele Buckets, Hot-Range-Splits und Replica-Locations können Maps aufblähen | Kompression, Teilmaps, Versionierung, Map-Größenlimits |
| Lazy Migration | Geringere Lastspitzen | Quell-/Zielstände, Deletes, Tombstones und abgebrochene Moves sind komplex | Eindeutige Write-Authority, Fencing, persistenter Cutover |
| Replikation | Hohe Availability bei ausreichenden Failure Domains | Zusätzliche Schreibbytes, Netzwerktraffic und ACK-Latenz | Klar getrennte Durability-Policies, Placement nach Failure Domain |
| Erasure Coding | Bessere Kapazitätseffizienz bei geeignetem Workload | Kleine Objekte, Update/Append und Recovery können teuer sein | Zunächst Replikation, EC später segment-/stripebasiert evaluieren |
| RAM-Read-Replicas | Entlastung leselastiger Hotspots | Kohärenz bei mutablen Objekten; keinerlei Durability durch RAMCACHE | Subscriptions mit Cursor-/Verbindungsprüfung, Invalidierung/Leases, immutable Cache zuerst |
| Eigene Volume-Engine | Potenziell kleinerer Overhead pro Objekt | GC, Fragmentierung, stille Korruption, Index-Recovery und Wear sind neu zu lösen | Checksums, Scrub, Fault Injection, Format-Versionierung |
| Gemeinsames HTTP-/WebSocket-Protokoll | Weniger parallele Protokollstacks | Auth-Fehler können sowohl Control als auch Data Plane gefährden | Rollenbindung, Intranet-Zugriff, Rate Limits, getrennte Rechte und Tests |
| Go-Implementierung | Hohe Entwicklungs- und Wartbarkeit | Garbage Collection, Buffer-Kopien und `mmap`-/Zero-Copy-Integration können P99 beeinflussen | Pooling, Streaming, CPU-/Heap-Profile, isolierte Fast Paths |

### 23.2 Physikalische und konsistenzbedingte Grenzen

- **99 % Füllstand:** Kleine Ranges ermöglichen präzisere Moves, garantieren aber weder Platz auf dem Ziel noch ausreichend Platz für weitere Writes, Replikataufbau oder einen Host-Ausfall. Sicherheitsreserve und `full`-/`nearfull`-Regeln bleiben notwendig.
- **Zwei Generationen sind keine Transaktion:** Für garantierte linearisierbare Objektoperationen braucht es weiterhin Fencing, persistente Entscheidung über Ownership, Änderungsübernahme, Idempotenz und Crash-Recovery.
- **ALL-Barrieren und Warten:** Ein einzelner persistenter Node ist nicht host-ausfallsicher. Bereits vor einer Rebuild-Runde fehlende Nodes blockieren unabhängiges Online-Rebalancing nicht; ihr Placement bleibt eingefroren. Fehlende erforderliche Replikate blockieren betroffene Writes, fehlende Mitglieder globale Membership-/Admin-Entscheidungen und nach Bindung ausfallende Rundenteilnehmer den laufenden Rebuild. Warten bis Reconnect oder administrativem Forceful Disconnect bleibt in diesen Fällen eine bewusste Verfügbarkeitsgrenze.
- **Hot Objects:** Splitting isoliert ein heißes Objekt, verteilt aber dessen Writes nicht. Read-Cache-Skalierung funktioniert nur mit einer korrekten Subscription-/Invalidierungsstrategie.
- **S3/POSIX/Block:** `LIST` braucht eine Namenssicht (derzeit Inventur der S3-Envelopes); FUSE braucht Dateisystemmetadaten und Semantik; NBD braucht Flush/Discard/partielle Writes. Diese Gateways sind nicht bloß ein Protokoll-Wrapper.
- **Crash-Durability:** Der Standard-/Durable-ACK und ein erfolgreicher SYNC dürfen nur nach persistenter Daten- und Recovery-Information erfolgen; der explizite ACCEPTED-ACK (§10.8) ist eine schwächere Zusage; SSD-/HDD-Controller müssen Flush/FUA korrekt unterstützen. Group Commit kann Flush-Aufwand zusammenfassen, aber nicht umgehen.
- **Sichtbarkeit und Schreibbestätigung:** Vollständige Objekt-/Metadatenänderungen werden kurz unter dem Volume-Lock veröffentlicht und sind danach bereits lesbar. Die physische Schreibbarriere läuft ohne Volume-Lock; der Durable-ACK wartet auf diese Barriere. Weitere begrenzte Writes dürfen währenddessen einen späteren sichtbaren Schreibstand veröffentlichen. Eine ältere Fence bestätigt nur ihren eigenen erfassten Stand. Der Buffer ist begrenzt; bei erschöpftem Arbeitsraum gilt Backpressure. Physische Löschungen werden im Hintergrund in begrenzten Batches zusammengefasst; ihre Fortschrittsbestätigung wartet außerhalb des Volume-Locks auf das dauerhafte Checkpoint.

### 23.3 Vergleich – ohne unbewiesene Überlegenheit

| Kriterium | STQR-Zielbild | Ceph | ScyllaDB / FoundationDB | SeaweedFS |
|---|---|---|---|---|
| Primärzweck | Schlanker Object Store | Allgemeiner verteilter Storage | Verteilte Datenbanken | Datei-/Blob-/Object-Storage |
| Start mit einem Node | Designkern | Technisch möglich, HA typischerweise ≥3 Hosts | Je nach Modus möglich, produktive Topologie anders | Möglich |
| Explizit adaptive Ranges | Ja | PGs plus Upmap, anderer Granularitätsansatz | Ja, Tablets/Key-Ranges | Volumes statt Hash-Ranges |
| Platzierung nach echten Bytes | Geplant | Teilweise via externe/ergänzende Mechanismen | Vorhanden | Volumenbasierte Mechanismen |
| Clientseitig direktes Routing | Geplant | Ja, native Ceph-Clients | Teils / abhängig vom Request-Pfad | Ja, je nach API-Pfad |
| Kleine Objekte | Beispiel-Workload 2–250 KiB, kein Größenlimit | Allgemeiner Object Store | Datenbankorientiert | Blob-orientierte Engine |
| Native VM-/Dateisystem-Integration | FUSE und NBD-Frontend; exklusive NBD-Exports mit ALL-Member-Leases | Reif: RBD/CephFS | Nicht primärer Zweck | Verschiedene Frontends |
| Produktionsreife | Erst zu entwickeln | Hoch | Hoch | Etabliert |

Diese Tabelle bewertet **Ausrichtung und Architektur**, nicht aktuelle Benchmark-Sieger oder zugesicherte Eigenschaften einer noch nicht implementierten Version.

---

## 24. Einsatzzwecke und Eignung

### 24.1 Primäre Zielgruppen

1. **Datenbanken und Suchsysteme mit ausgelagerten Payloads:** Kleine bis mittelgroße unveränderliche oder überschreibbare Binärwerte; die Anwendung verwaltet eigene fachliche Metadaten und Transaktionen.
2. **Transaktionslogs, Journale und Event-Persistenz:** `APPEND` mit garantiertem Durable-ACK, monotoner Position und idempotenten Retries. STQR stellt keine eigene Stream-Processing-Engine oder Consumer-Offsets bereit.
3. **Object Storage für Anwendungssysteme und SaaS:** Mandanten- beziehungsweise Bucket-Trennung, individuelle Speicherklasse, Quotas, Rechte und S3-Zugriff über den integrierten HTTP-Endpunkt.
4. **Skalierender Storage für kleine Deployments:** Anfang mit einem Server oder einer lokalen Datei; später Clusterbeitritt, zusätzliche Volumes und generationsweises Rebalancing ohne API-Wechsel.
5. **Hotspot-lastige Read-Workloads:** Häufig abgefragte Binärobjekte, Vorberechnungen, Artefakte oder Mediensegmente; Hot-Range-Isolation und zusätzliche gültige Read-Caches sind besonders nützlich.

### 24.2 Weitere vorgesehene Einsätze

| Einsatz | Frontend | Eignung / Bedingung |
|---|---|---|
| Online-Spiele, flüchtiger Shared State | Native RAM-Buckets | Replikation schützt bei Einzelprozess-Neustart; Verlust aller RAM-Prozesse leert die Daten |
| Anwendungscaches mit Laufzeitbindung | Native RAM-Buckets, später CACHE | RAM verdrängt nicht; CACHE darf später jederzeit evicten |
| Backup-Artefakte und kleine Blob-Archive | Native SDK / S3 | Gut bei vielen mittelgroßen Objekten; EC für kalte Daten erst nach Implementierung und Benchmarks |
| CI-Artefakte und Build-Caches | Native SDK / S3 | Gute Kandidaten für immutable Objekte und Read-Cache-Verteilung |
| Dateizugriff auf Object Storage | FUSE | Zunächst begrenzte POSIX-Semantik; keine unbelegte Mehrhost-POSIX-Garantie |
| VM-Images und allgemeine Blockgeräte | Blockdevice-Library, NBD, später direkter QEMU-Treiber | Nur mit korrekter Chunk-Atomizität, Flush/FUA, Trim, Snapshots nach Bedarf |
| HPC-/Analyse-Payloads | Native SDK | Geeignet, wenn Zugriffsmuster objektorientiert und nicht primär POSIX-lastig sind |
| Kalter kapazitätsorientierter Storage | HDD / später EC | Effizienzpotenzial, aber Recovery-Dauer und Platzreserve sorgfältig planen |
| Lesebeschleunigung als bezahltes Service-Tier | RAMCACHE-Read-Replicas | Nur mit kohärenter Read-Semantik; RAMCACHE zählt niemals als durable Replica |

### 24.3 Vorerst ungeeignete oder nachrangige Einsätze

- Vollständiger Ersatz für CephFS mit verteiltem POSIX-Locking und gleicher Semantik ab v1.
- Anwendungen, die automatischen Failover nach einem Failure-Timeout oder Verfügbarkeit trotz fehlender erforderlicher ALL-Mitglieder erwarten.
- Schreibintensive Hotspots auf **einem** einzelnen mutable Objekt, die sich ohne anwendungsseitiges Sharding parallelisieren sollen.
- Systeme, die allgemeine ACID-Transaktionen über mehrere Objekte erwarten.
- Unbegrenztes S3-Feature-Set oder sofortige vollständige POSIX-Kompatibilität.
- Einsatz unter kritischer produktiver Last vor überprüfter Crash-, Recovery-, Security- und Upgrade-Reife.

### 24.4 Benchmarks zur Bestätigung des Produktnutzens

STQR SOLL reproduzierbar gegen Ceph und eine geeignete lokale beziehungsweise volumenbasierte Object-Store-Baseline getestet werden. Die Tests müssen mindestens 2/4/16/64/200/250-KiB- und 1-MiB-Objekte sowie größere native Objekte, Read/Write/Append/CAS, synchronisierte persistente ACKs, 1×/2×/3×-Replikation, hohe physische Füllstände, Node-Ausfall mit Warten/Reconnect, administrativen Disconnect, Rebalance und Hotspot-Reads abdecken. RAM wird separat mit seinem flüchtigen Replica-/Restore-Vertrag gemessen. Zu protokollieren sind IOPS, Durchsatz, P50/P95/P99, CPU/op, RAM/Objekt, physische Bytes/Nutzbyte, Recovery-Zeit und Bytes pro Migrationsentscheidung. **Erst anhand dieser Werte dürfen quantitative Stärke- oder Kostenversprechen gemacht werden.**

---

## 25. Besondere Architekturentscheidungen – Kurzfassung

| Thema | STQR-Entscheidung |
|---|---|
| Sprache | Go |
| Start | Daemon startet/erzeugt Config und System-Bucket automatisch; keine init-/Format-CLI |
| Transport/Auth | Intranet HTTP/ws ohne TLS; Basic Auth, initiale Klartext-Credentials in Config |
| System-Bucket | persistent EVERYWHERE; Account-/Admin-Verifier und ACL als normale Objekte |
| Platzierungsmodus | count oder everywhere: vollständiger Bucket auf jeder aktiven Mitgliedsnode |
| Kompression | raw/gzip/lz4/xz zentral pro PG; tatsächlicher Codec je Objekt, Migration konvertiert ins Zielverfahren |
| Sparse | ZERO-Extents für große Null-Lücken, logische Bytes ohne entsprechende Datenallokation |
| Nodes | gleichberechtigt, Cluster-Token + bekannte HTTP-Peers bzw. --connect |
| Generationen | maximal CURRENT/NEXT im Bulk-Balancing; nur Online-Teilnehmer umverteilen, Offline-Placement einfrieren; zurückgestellte Gründe nach Wiederkehr in neuer Generation umsetzen |
| Koordinator | Push-Wahl/Bindung als Ziel; konkrete Race-Behandlung erst nach Stresstestmessung entwerfen |
| Objektaddressierung | `SHA-256(bucket-id, object-key)` |
| Range-Spezifikation | inklusiver Start; nächster Start ist implizite Grenze |
| Split/Merge | binär splitten, kompatible Nachbarranges zusammenführen, möglichst ohne Kopieren |
| Balancer | wirkliche Bytes sowie Read-/Write-/Append-Last pro Range |
| Placement | flache mehrfach gleiche `from`-Werte gruppieren Locations; normierte Map für Sicherheit |
| Volumes | Datei/Blockdevice HDD/SSD, separater autoritativer RAM-Pool und RAMCACHE nur Read |
| PG-Storage-Strategien | HDD (SSD-Fallback), SSD und replizierbares RAM in v1; CACHE mit beliebiger Eviction für später reserviert |
| Persistenz | atomare Einzelobjektoperationen inkl. ranged PUT, TRUNC und CAS; ACK gemäß Disk-/RAM-Vertrag auf dem wirksamen Placement |
| Objektgröße | intern kein festes Limit; kleine Payloads sind Beispiel-Workloads |
| Frontend-Chunks | FUSE und Blockdevice-Library: 1 MiB pro Datenobjekt, kleinere ranged Transfers |
| Quotas | Guaranteed-Kapazität reserviert, Absolute als harte Grenze oder unlimited; Ablehnung mit 507 |
| Antworten | HTTP-Statuszahlen als uvarint, variabler Folgeheader; 301/302 mit Routing-Ziel |
| APPEND | linearisiert pro Objekt, Offset/Request-ID-Dedupe gemäß Disk-/RAM-Vertrag; Extent-Arenen für kleine Appends |
| Replica/EC | zentrale PG-Policy ohne Bucket-Overrides, konkrete Locations in Range-Map |
| PG-Storage-Policy-Change | zentrale Desired-PG-Version für alle zugeordneten Buckets; Umsetzung pro Range in **NEXT-Generationen**, Offline-Bereiche warten; ACL und Quota bleiben beim Bucket |
| Zugriff | Admin verwaltet Buckets; User bekommt Objektzugriff pro Bucket; Frontend-Metadaten sind normale Objekte |
| Protokoll | HTTP/Basic, WebSocket-Upgrade, eine Binärmessage je Message; Q/F/P, gemeinsame Admin-/Peer-/Objektlayouts |
| Clients | native Go/C/Rust, Multi-Mount-FUSE mit CAS, S3 inkl. LIST/Range-GET und Blockdevice-Lib |
| FUSE-Testcaches | stale bis SUBSCRIBE erlaubt, mit SUBSCRIBE konsistent |
| Replica-Reads | bei fehlendem Primary erlaubt; kein automatischer Schreib-Ownerwechsel |
| Prozessmodell | ein Daemon mit Dashboard/API, maximal volume/server/client als Library-Packages |
| Ausfall/Shutdown | kein automatischer Ausschluss; DRAIN, SHORT, CLUSTER und administrativer FORCE_DISCONNECT |
| Späterer Transport | Optional ENet; RELIABLE_ORDERED, RELIABLE_UNORDERED, UNRELIABLE_LATEST; gleicher STQR-Codec |
| Spätere Objektstreams | SUBSCRIBE/UNSUBSCRIBE samt geordneten ranged Updates und Migrations-Handoff |
| Dashboard | Baumtabelle Nodes→Volumes, Echtzeit Read-/Write-/Storage-Ticker, Bucket-Admin |
| Teststrategie | alle Zustandsübergänge, Crash-/Stresstests mit MiB-Volumes |

---

## 26. Schlussbild

STQR verbindet eine **sehr kleine, veröffentlichte und versionierte Range-Placement-Map** mit einem schlanken lokalen Object-Store-Format. Buckets definieren isolierte Namensräume, Quotas und Rechte und referenzieren zentrale PG-Storage-Policies. Replikation, EC und zusätzliche Read-Caches werden durch **mehrere Locations je Range-Start** ausgedrückt; der Planner verschiebt Ranges, statt die Welt durch einen reinen Hash-Neuverteilungsalgorithmus automatisch neu zu platzieren.

Die drei wichtigsten technischen Verträge sind:

1. **Durable Object/APPEND:** Für HDD/SSD bedeutet `SUCCESS` synchronisierte, wiederauffindbare Bytes; RAM/CACHE folgen ihrem ausdrücklich flüchtigen Vertrag; `APPEND` ist pro Objekt atomar, geordnet und bei Retries dedupliziert.
2. **Single Ownership:** Kein Generationenwechsel erzeugt zwei gleichzeitig schreibberechtigte Primaries; veraltete Client-Maps sind sicher behandelbar.
3. **Separierte Policy und Placement:** Bucket-Konfiguration wird über die nächste Placement-Generation umgesetzt, ohne dass Clients eine andere Objekt-ID oder ein anderes API verwenden müssen.

Diese Verträge haben Vorrang vor einer einzelnen Performanceoptimierung. Damit ist STQR als **Single-Node-First, Range-Partitioned Distributed Object Store** vollständig genug umrissen, um die Detailprotokolle und einen implementierbaren Go-Prototyp daraus abzuleiten.

Die Bucket-Kontingentwahl verwendet dieselben dekadisch gestuften, bidirektionalen Größenregler wie Volumes und einen „Maximum“-Knopf. Grundlage ist freier nutzbarer Platz der passenden Datenvolumes über die verfügbaren Node-Kapazitätsbilder, abzüglich ungenutzter Garantien anderer Buckets; der Admin-Speicher bleibt ausgeschlossen. Beim absoluten Kontingent eines vorhandenen Buckets kommt seine bereits genutzte logische Größe hinzu. Die Umrechnung in planbare logische Bytes berücksichtigt das gewählte Profil „Typische Objektgröße“, darunter „1M (Blockdevices)“. Ein Prozentfeld wird nicht angezeigt. Der aktuelle Collector liefert die einzelne lokale Node; Peer-Aggregation verwendet später dieselben Kapazitätsbilder ohne erfundene Remote-Werte.

### Networkboot- und QEMU-Frontend

`networkboot/` enthält den separaten Boot-Gateway; `qemu-plugin-nbd/` enthält die Blockdevice-Library, den NBD-Exporter und den Linux-NBD-Connector. QEMU nutzt Standard-NBD ohne Neukompilierung. Ein Bucket enthält beliebig viele benannte Geräte: genau ein binäres Metadatenobjekt je Gerät (stabile Geräte-ID, Größe, Name, Hersteller/Modell/Seriennummer) und systematisch adressierte 1-MiB-Stripes, ohne Segmentliste. Kleinere I/Os verwenden direkt GET_RANGE/PUT_RANGE ohne vollständiges Read-Modify-Write; fehlende Stripes liefern Nullen. Kein zusätzlicher Client-Datencache. Format und Adressberechnung stehen in `qemu-plugin-nbd/README.md`. Exklusive NBD-Exports, GC und Clear verwenden persistente ALL-Member-Leases. Clone veröffentlicht seine Verbindungen unter den bestehenden ALL-Member-Schreibsperren für die beiden Buckets und benötigt keine Offline-Schaltung aktiver Clients. Die Admin-Volume-Journale speichern Membership-Epoch, Sequenz-Hochwassermarke und pro Grant einen frischen Server-Token. Nicht resumierbare Leases werden nach Owner-Socket-Verlust bzw. Owner-Neustart geordnet freigegeben. Resumierbare Leases bleiben für eine authentifizierte Wiederaufnahme gefencet; eine bloße Netzunterbrechung oder Inaktivität entsperrt sie nicht. Nach Prüfung des alten Exporters kann ein Administrator die genau bezeichnete Lease mit BUCKET_LEASE_REVOKE über ihren Owner-Node freigeben. Geroutete Objekt-I/Os bleiben direkt.

Der native Bootpfad lädt Kernel und Initramfs per HTTP und mountet das STFS-Rootfs über kstqr mit einem privaten STOR/STOM-Upper je Boot-Sitzung. Das veröffentlichte Rootfs, seine Boot-Artefakte und das Manifest liegen gemeinsam im vom Administrator benannten Image-Bucket (z. B. `ubuntu`); das Manifest verweist auf diesen Bucket selbst. Nur zur Ersteinrichtung wird ein separater Blockdevice-Bucket `[name]-bd` benutzt; nach erfolgreichem Import, explizitem Sync und Veröffentlichung wird ausschließlich dieser temporäre Installations-Bucket gelöscht. Fehlgeschlagene Installationen behalten dessen Identität für die Fortsetzung. Es gibt keinen zusätzlichen permanenten `bootroot-…`-Bucket.

Der Edit-Helper mountet `[name]` direkt schreibbar als natives Dateisystem; ein Installations-Blockdevice wird dafür nicht benötigt. `edit-image neu --copy-from=ubuntu` legt einen noch nicht vorhandenen Ziel-Bucket über den transitiven serverseitigen Copy-before-write-Mechanismus an und bindet dessen Boot-Manifest an die neue Bucket-ID. PXE nutzt `[name]` als Lower und `[name]-uuid` als privaten Upper.

Persistierte private Sitzungsmarker ermöglichen die automatische Bereinigung verwaister Upper und temporärer Benutzer nach Gateway-Neustart; vor Löschung eines Uppers beweist eine clusterweite exklusive Maintenance-Zulassung, dass keine aktive Storage-Verbindung besteht. Ein Gateway-Verlust allein ist kein Inaktivitätsbeweis. Edit-Sitzungen entfernen ausschließlich ihren temporären Benutzer, niemals das Image; solange andere Clients dieses Image noch geöffnet haben, bleibt auch dieser Benutzer bis zu einem späteren erfolgreichen Inaktivitätsnachweis erhalten. PAM aktiviert separat persönliche `username_home`-Buckets. Details, Metadatenvertrag und aktuelle Grenzen stehen in `networkboot/README.md`.

### Umsetzung des unversionierten Objektvertrags

Das geänderte Objekt-Wireformat wird ausschließlich als `stqr.v2` mit HELLO-Version 2 verwendet. v1-Clients werden abgewiesen, statt ihre bisherigen Felder neu zu interpretieren. Authentifizierte Cluster-Peers dürfen den unveränderten v1-HELLO/NODE_HELLO-/Diagnosepfad weiter benutzen. Ein fehlendes Semantikprofil gilt als eingefrorenes Legacy-Profil; geänderte oder unbekannte Operations-Bodies werden vor Ausführung mit 426 abgewehrt, auch bei Weiterleitung und privaten Frontends. Die Nachrichtenhülle behält ihre eigene Formatkennung. Native Objektantworten enthalten keine Inhaltszähler.

Optionale Byte-Prädikate vergleichen höchstens 1 MiB unter demselben Volume-Handle wie die anschließende Mutation beziehungsweise der Read. `Precondition.compare` schützt etwa einen kleinen S3-Metadatenkopf bei einem großen PUT, ohne den gesamten Payload vergleichen zu müssen. `ReadCondition` prüft Metadatenkopf und Länge vor der Übertragung unter gehaltenem Read-Lock; es fordert keinen historischen Inhalt an. Die Byte-Prädikate und Längenbedingungen gehören zum Retry-Fingerprint.

Neue Go-/Kernel-Dateisystemeinträge verwenden STFS v7 und STFT v3 gemäß gemeinsamem Formatvertrag oben. STIX v3 bezeichnet Lower-Datenobjekte durch ein Bool. Ein Overlay-Lower muss unverändert lesbar bleiben; eine weiterhin beschreibbare Quelle benötigt dafür einen eigenen COW-Bucket. Neue Copy-ups prüfen einen Lower-Datenfingerprint und melden bei Vertragsverletzung ESTALE. Frühere Lower-Inode-Verweise sind reine Decoder-Kompatibilität und müssen vor neuem Schreiben konvertiert werden; der Kernel benötigt für solche Overlays eine geprüfte Konvertierung oder Neuerstellung.

### Objektweises Bucket-COW

`BUCKET_CLONE` veröffentlicht reziproke `clone_peers`-Einträge mit Peer-Bucket-ID, einer frischen Verbindungs-ID und einer Richtung im Admin-Katalog: Das Ziel trägt `parent` zur Quelle, die Quelle `child` zum Ziel. Diese gerichtete Vererbung verwendet Bucket-Katalogschema 3. Bestehende Einträge ohne Richtung behalten ihre bisherigen symmetrischen Regeln; sie werden nicht stillschweigend umgedeutet. Ein Ziel muss physisch unbenutzt sein, einschließlich Tombstones. Normale Clients dürfen verbunden bleiben. ALL-Member-Bucket-Fences lassen vorherige Mutationen auslaufen und die Quelle wird vor Veröffentlichung synchronisiert. Es wird kein eingefrorener Gesamtbestand und keine Objektversion angelegt; die Operation durchläuft keine Quellobjekte. Eine konsistente laufende VM-/Datenbankkopie benötigt zusätzlich die passenden Anwendungs-Flush-/Freeze-Schritte.

Auflösung und Materialisierung erfolgen ausschließlich pro Objekt-ID:

1. Eigene physische Records haben Vorrang, einschließlich expliziter Tombstones. Nur eine noch nie materialisierte ID fällt rekursiv zu Eltern durch; Kind-Beziehungen werden nicht als Lesequelle benutzt. Alte ungerichtete Verbindungen bleiben in beiden Richtungen lesbar.
2. Nach einer Eltern-Auflösung wird der eigene Record erneut geprüft. Ein zwischenzeitlich angelegtes eigenes Präimage hat Vorrang vor späteren Eltern-Inhalten. Fehlende oder inkompatible benötigte Node-/Graph-Metadaten sind keine Objekt-Abwesenheit.
3. Vor PUT, PUT_RANGE, APPEND, TRUNC, DELETE oder CAS wird die eigene bisherige logische Sicht bei Bedarf materialisiert. Anschließend werden Präimages nur für abhängige Kinder gesichert; für alte ungerichtete Verbindungen gelten weiterhin alle direkten Partner als abhängig. Erst danach folgt die normale Mutation unter dem Volume-Lock. Vorhandene Records werden niemals durch eine verspätete Materialisierung überschrieben.
4. Ein neuer Eintrag im Kind erzeugt keinen Abwesenheitsmarker und keinen Write im Eltern-Bucket. Änderungen einer Quelle müssen dagegen auch Abwesenheit für ihre abhängigen Kinder erhalten. Das vollständige reziproke Verbindungsnetz bleibt für Lebensdauer, Löschung und Aushängen verfügbar; Publikations-Digests enthalten auch die Richtungen.
5. Normale akzeptierte Writes in einer Kopie ohne abhängige Kinder verlangen keinen physischen Sync. Die eigene Materialisierung wird vom späteren expliziten Client-Sync mit erfasst. Die bisherige Sicherungsbarriere für unabhängige Kind-/Peer-Owner vor einer Quellenänderung bleibt erhalten: Ein vorhandener, aber noch nicht persistierter Record ist kein Durabilitätsnachweis, insbesondere nach einem fehlgeschlagenen CAS.
6. Die Verbindungsidentität wird vor dem eigentlichen Write unter der serverseitigen Mutationssperre erneut geprüft. Sie ist Kontrollzustand für den Clone-Graphen, kein Inhaltszähler eines Objekts.

Vor Veröffentlichung gerichteter Verbindungen müssen alle aufgenommenen Mitglieder die dazugehörige Control-/COW-Semantik unterstützen. Ein unbekanntes oder älteres Mitglied wird dafür weder ausgeschlossen noch gedraint; die administrative Aktivierung wird mit 426 abgewiesen. Control- und COW-Nachrichten werden auch auf der tatsächlichen Peer-Verbindung geprüft. Ein für Objektzugriffe benötigter inkompatibler Owner wird gegenüber Storage-Clients mit einem vorübergehenden 503 behandelt, während Diagnose und unveränderte Basisoperationen weiter nutzbar bleiben. Alte Decoder akzeptieren Katalogschema 3 nicht als Schema 1/2.

Private COW-Nachrichten sind nur auf authentifizierten, durch NODE_HELLO gebundenen und aufgenommenen Node-Verbindungen zugelassen. Quell-/Peer-Grants eines Endbenutzers werden nicht benötigt und nie an diesen delegiert. `0x1090 COW_CAPTURE` öffnet einen physischen Read-Snapshot; `0x1091 COW_READ` liest begrenzte Bereiche, `0x1092 COW_CLOSE` gibt ihn frei, `0x1093 COW_MATERIALIZE` installiert nur den allerersten eigenen Record, `0x1094 COW_INVENTORY` liefert physische Objekt-IDs und `0x1095 COW_SYNC` synchronisiert lokale Backing-Volumes. Die Nachrichten nutzen den kanonischen Binärcodec und bounded Transfers. Read-Snapshots sind kurzlebiger Transferzustand mit Close/Expiry, keine historische Objekt-API. Sparse Transfers tragen nur belegte Extents; ihre physische Transferlänge ist unabhängig von der logischen Objektgröße. RAM-Payload wird dabei nicht in Disk-Staging ausgelagert. Replizierte Materialisierungen verwenden denselben dauerhaften ALL-Prepare-/Commit-Pfad wie normale Mutationen.

Inventur, logische Belegung und Quotas beziehen geerbte Objekte ein; physischer Platz zählt tatsächlich materialisierte Allokationen. Subscriptions können geerbte Objekte ohne Speicheränderung abonnieren: Nach dem logischen Snapshot wird unter der Mutationssperre geprüft, dass noch kein eigener Record existiert, und der Listener registriert. Eine erste Materialisierung ändert keine logischen Bytes und benötigt kein Änderungsereignis; ein anschließender tatsächlicher Write veröffentlicht den nächsten Subscription-Cursor.

Gleiche Storage-Policies dürfen dauerhaft COW-verbunden bleiben. Unterschiedliche Platzierungs-/Replikations-/Codec-Policies, spätere Policy-Wechsel und Löschungen lösen eine seitenweise Hintergrundmaterialisierung aus. Fortschritt ist wiederholbar; Neustarts dürfen die Inventur erneut beginnen. Vor physischem Löschen müssen alle verbleibenden Nachbar-Sichten unabhängig erhalten sein. Anschließend entfernt ein ALL-Katalogentscheid die Verbindungen unter Bucket-Fences. Die normale Policy-/Generation-Finalisierung und physische Löschung folgen erst danach. Ein gelöschter Bucket ist für Clients bereits ab seinem Löschentscheid unerreichbar.

Die privaten COW-Bodies sind im v2-Codec wie folgt aufgebaut. `ObjectID` hat 32 Bytes, `ID` 16 Bytes; `CowInfo` besteht aus `length:u64, compression:u8, deleted:Bool`. `extents` ist eine gezählte Folge von `offset:u64,length:u64`, geordnet, überschneidungsfrei und innerhalb der logischen Länge.

| Opcode | Request-Body | Erfolgs-Body |
|---|---|---|
| COW_CAPTURE | `bucket:ID,object:ObjectID,metadataOnly:Bool,allowRequiredReplica:Bool,[ranges:Vec(offset:u64,length:u64)]` | `found:Bool`; bei Fund zusätzlich `transfer:ID,info:CowInfo,extents:Vec` |
| COW_READ | `transfer:ID,offset:u64,length:u64` | `data:Blob`, höchstens 1 MiB |
| COW_CLOSE | `transfer:ID` | leer |
| COW_MATERIALIZE | `bucket:ID,object:ObjectID,graphProof:Bytes32,lease:ID,sourceBucket:ID,sourceNode:ID,sourceTransfer:ID,info:CowInfo,extents:Vec` | leer; vorhandene eigene Records bleiben unverändert |
| COW_INVENTORY | `bucket:ID,after:ObjectID,hasAfter:Bool,limit:u32` | `more:Bool,objects:Vec<ObjectID>`; Limit 1 bis 1000 |
| COW_SYNC | `bucket:ID,reserved:Bytes32` | leer; reservierte Bytes sind null |

Metadatenproben liefern eine Null-Transfer-ID ohne Extents und reservieren keinen Payload-Snapshot. Nur der öffentliche Readpfad darf eine vorhandene erforderliche Replica als Quelle wählen; die Sicherung vor Mutationen bleibt beim wirksamen Primary. `graphProof` bezeichnet die veröffentlichten Verbindungen, keine Inhaltsversion. Eine implizite Abwesenheit darf nur als expliziter Tombstone mit leerer Quelle materialisiert werden. GET_RANGE sichert höchstens die angefragten Bytes und den optionalen Bytevergleich (maximal zwei Bereiche); ein Write sichert stets die vollständige Präimage. Der optionale Range-Zusatz von COW_CAPTURE wird durch Opcode-Semantik 2 ausgehandelt. Die Auflösung ist rekursiv über Ketten und Verzweigungen, mit besuchten Buckets gegen Zyklen. Materialisierung direkter Nachbarn bewahrt deren gesamte transitiv abhängige Sicht; beim Entfernen eines Zwischen-Buckets bleiben die unterschiedlichen Nachbar-Sichten erhalten. Logische Quotas zählen geerbte Bytes genau einmal; die Clone-Veröffentlichung prüft endliche Zielquotas vorab. Ein verbundenes COW-Teilnetz ist auf 4096 Buckets begrenzt; weitere Clones werden vor der Veröffentlichung abgewiesen.

Die Implementierung schreibt native Volumes im Format 5 und akzeptiert die bekannten Formate 2/3/4/5. Veraltete Inhaltszähler werden beim Lesen ignoriert; bekannte alte Request-Receipts bleiben für Wiederholungen gültig. Beim nächsten Schreiben wird der Header auf Format 5 umgestellt, sodass inkompatible ältere Binaries nicht weiterschreiben. Unbekannte Formate werden ohne Neuformatierung abgewiesen. Der Upgrade-Vertrag wird für alle Git-Format-Checkpoints mit echten Datensätzen und zwei Wiederanläufen geprüft; Downgrades bleiben unzulässig.


### Clientformat-Grenze und Hintergrundarbeit

FUSE, kstqr und WinFsp interpretieren das gemeinsame Dateisystemformat ausschließlich
im Client. QEMU/NBD interpretiert seine Geräte-Metadaten und systematisch benannten
1-MiB-Stripes ebenfalls im Client. Der Server bietet Buckets und undurchsichtige
Objekte mit GET, PUT, PUT_RANGE, APPEND, TRUNC, DELETE und byteweisem CAS unter dem
jeweiligen Objekt-Stripe; PUT/Range-PUT/CAS ändern bestehende Objekte in-place und besitzen keine
Objektversionsnummern. Das integrierte S3-Frontend verwendet dieselben Objektmethoden.
Allgemeine exklusive Objekt-Leases sind unabhängig vom Nutzdatenformat. Für TRIM
wählt allein der NBD-Client DELETE oder bei WRITE-only das Leeren des Stripe-Payloads.

Priorität 1 gilt direkt bedienbaren Benutzer-Reads/Writes einschließlich ihrer
benötigten Replica-I/Os und synchronem Copy-before-write verbundener COW-Buckets.
Der WebSocket empfängt unabhängig von der Ausführung; Objektrequests werden in
parallelen, ressourcenbegrenzten Goroutinen ausgeführt. Die Objekt-/Volume-Locks
sichern ihre Atomizität. Upload-Header und Datenframes behalten ihre Reihenfolge.
Auf eine fehlende Node oder eine Migration wartende Requests
zählen nicht als ausführbares lokales I/O und dürfen ihre eigene Abhängigkeit nicht
blockieren. Priorität 2 gilt Pflichtmigrationen der aktuellen Rebuild-Map.
Priorität 3 gilt fortsetzbarer Hintergrundarbeit wie Node-/Volume-Drain,
physischer Bucket-Bereinigung und anderen Langläufern. Bereits verbindlich
übernommene Ownership-/Replica-Pflichten werden auch bei einem ursprünglich optionalen
Auftrag sicher beendet; eine Pause darf keine Schreibautorität verlieren. Ein atomarer Speicherschritt
wird fertiggestellt; vor dem nächsten begrenzten Schritt wird die Priorität erneut
geprüft. Auf entfernte Peers wartende RPCs halten keine lokale I/O-Priorität fest.
Die Maintenance-Goroutine gibt nach begrenzten Aktionen kooperativ mit
`runtime.Gosched()` ab und bremst bei laufendem Client-I/O, ohne unter Dauerlast
endlos zu verhungern. Ist die Pflicht-Diff-Queue leer und vollständig bestätigt,
kann die Node ihre Bereitschaft zum Generationsabschluss melden.

Ein Client, der beispielsweise wegen eines vollen Ziel-Volumes blockiert,
darf eine bereits in CURRENT/NEXT vorgesehene, seine Abhängigkeit lösende
Migration vorziehen (Work Stealing/Priority Inheritance). Er erfindet dabei
keine andere Platzierung. Vor dem Helfen gibt er seine Objekt-/Range-/Volume-Locks
frei und zählt nicht mehr als ausführbares lokales Client-I/O. Läuft derselbe
Move schon, teilen Worker und Helfer dessen Ausführung; der Helfer hebt dessen
Priorität an. Nach Erwerb der Ausführungssperre und innerhalb der Storage-Locks
wird erneut geprüft, ob die Änderung bereits erledigt wurde. Daten werden weder
doppelt kopiert noch zweimal freigegeben; die vorhandenen dauerhaften
Handoff-Belege bleiben die Autorität.

Die bestätigte Löschvormerkung macht den Bucket sofort unerreichbar und wird in
nachfolgende Generationen übernommen. Physische Bereinigung ist kein Abschlusskriterium
der ankündigenden Generation. Jede Node arbeitet in kleinen Idle-Portionen weiter,
überspringt belegte Sperren und meldet ihren lokalen Abschluss. Erst danach kann eine
kurze spätere Kontrollentscheidung die verbleibenden Verwaltungsreste abschließen.

Sind alle Pflichtbestandteile der Runde erfüllt und bestätigen deren Teilnehmer
die Abschlussbereitschaft, werden optionale Langläufer an sicheren begrenzten
Schrittgrenzen angehalten. Ihr Auftrag und Fortschritt werden persistent in die
Folgerunde übernommen; ihr Gesamtabschluss ist kein Abschlusskriterium der laufenden
Generation. Insbesondere bedeutet ein Node-Drain nicht, dass alle Daten in einer
einzigen Runde evakuiert werden müssen. Die endgültige Membership-Entfernung benötigt
weiterhin die sichere Übergabe sämtlicher erforderlicher Daten.

**Implementierungslücke:** Der Audit [Rebuild and I/O priority audit](docs/rebuild-priority-audit.md)
dokumentiert noch fehlende durchgängige I/O-Zulassung, die gesonderte Drain-Klasse
und die gemeinsame Unterbrechungs-/Fortsetzungsphase optionaler Arbeiten. Die
bestehende seitenweise Bucket-Bereinigung erfüllt bereits die Entkopplung vom
Generationsabschluss; daraus folgt noch keine vollständige Erfüllung dieses Vertrags.

Derzeit zeigt das Storage-Dashboard die opaque Formatkennung an und bietet keine formatspezifische Verwaltung. Für eine spätere Version sind optionale clientseitige Format-Hooks mit Vorschau, Verwaltung und Copy-and-paste-Kommandos vorgesehen (siehe „Spätere Erweiterung: Format-Hooks im Dashboard“). Der Storage-Datenpfad bleibt formatunabhängig.


### Bedienbare Löschvorgänge im Dashboard

Das Bestätigen einer User- oder Bucket-Löschung schließt den Dialog unmittelbar.
Die betroffene Zeile zeigt **„Löschung ausstehend“**, bis die replizierte
Metadatenänderung bestätigt wurde. Weitere Löschungen können bestätigt werden;
der Browser sendet sie über eine gemeinsame serielle Löschqueue, unabhängig von
Listenabfragen und Navigation. Der WebSocket-Dispatcher lässt globale
Verwaltungsänderungen über sein vorhandenes begrenztes Worker-Budget laufen,
sodass sie nicht die Verarbeitung nachfolgender unabhängiger Anfragen blockieren.
Der globale Controller serialisiert die Metadaten-Commits weiterhin. Fehler
bleiben pro Zeile sichtbar, Wiederholungen behalten dieselbe Operations-ID und
dieselben Optionen. Ein ausstehender Vorgang wird nicht als erfolgreich angezeigt.

Beim Bucket-Löschen ist die Option **„User löschen, wenn dies sein letzter Bucket
ist“** standardmäßig aktiviert. Kandidaten sind Nicht-Admins mit wirksamer Freigabe
in dessen ACL. Ein anderer aktiver oder gesperrter Bucket mit wirksamer Freigabe
schützt den Account; bereits zur Löschung vorgemerkte Buckets tun dies nicht.
Administratoren und Accounts außerhalb der betroffenen ACL bleiben erhalten.
Die Bucket-Löschvormerkung und die Entfernung der verwaisten Accounts werden
atomar durch denselben ALL-Adminentscheid veröffentlicht. Physische Bereinigung
bleibt nachgelagert. Bei ausgeschalteter Option oder fehlendem optionalem Bool
(ältere Clients) werden keine Accounts mitgelöscht. Die Operation nutzt manuell
vergebene Opcode-Semantikrevision 3; Revision 2 bleibt empfangsseitig lesbar.


### Bucket-Verbindungen per Name und kopierbare Kennungen

Beim authentifizierten HTTP/WebSocket-Upgrade akzeptiert `X-STQR-Bucket` sowohl
Bucket-Namen als auch die bisherige 32-stellige Hex-ID. Gültige Hex-IDs haben
Vorrang; `name:NAME` erzwingt eine wörtliche Namensauflösung. Erfolgreiche
Bucket-Verbindungen erhalten die kanonische Hex-ID im gleichnamigen Antwortheader.
ACL-, Format-, System-Bucket- und Lease-Prüfungen gelten unverändert. Die Node
fixiert die aufgelöste ID vor einer eventuell wartenden Formatbindung. Danach
werden ausschließlich diese ID und die Placement-Map benutzt, auch bei Reconnect
und Owner-Wechsel; Umbenennen oder Wiederverwenden eines Namens darf laufende
Verbindungen nicht auf einen anderen Bucket umlenken.

Go- und native Client-Libraries bieten dafür einen zusätzlichen Konstruktor mit
Name/ID-Selektor, während ID-basierte Aufrufe kompatibel bleiben. FUSE, Kernel-Mount
(einschließlich Lower-Bucket und Blockdevices), Windows und NBD-Werkzeuge können
Namen verwenden. FUSE dokumentiert GNU-Langoptionen mit `--` und bietet
`--password-file=PFAD` alternativ zu Passwortargument oder Standardinput an.
Im Dashboard sind Bucket-IDs markierbar und ausdrücklich kopierbar; das Kopieren
muss auch ohne Clipboard-API bei normalem Intranet-HTTP funktionieren.

### Spätere Erweiterung: Format-Hooks im Dashboard

Geplant ist eine optionale Registry von Dashboard-Hooks je opaque Formatkennung.
Sie kann pro Bucket ein formatspezifisches Menü ergänzen, beispielsweise
Blockdevices verwalten, Filesystem-Dateien ansehen oder S3-Inhalte auflisten.
Zusätzlich sollen passende Copy-and-paste-Kommandos zum Mounten sowie zum Starten
einer VM mit einem BD als Festplatte angeboten werden. Diese Adapter benutzen
die jeweiligen Client-Formate und die autorisierten normalen Objektoperationen;
Volume-Format, Placement und der Storage-Server interpretieren deren interne
Strukturen weiterhin nicht. Unbekannte Formate behalten die allgemeine
Bucket-Ansicht. Diese Hooks und Format-Menüs sind hier nur vorgeplant und noch
nicht Bestandteil dieses Bedienbarkeits-PRs.


## 27. Benutzerkontingente, Objekttransfer und Formatwerkzeuge

Benutzer dürfen ohne Administratorrolle neue Buckets unter ihrem eigenen
kanonischen Präfix `benutzername-…` anlegen. Die Anzahl ist nicht begrenzt.
Ein administrativ eingestelltes gemeinsames Byte-Kontingent gilt für diese
serverseitig dem Ersteller zugeordneten Buckets: `0` erlaubt keine neuen
Präfix-Buckets, `-1` bedeutet unbegrenzt. Normale ACL-Freigaben auf andere
Buckets bleiben davon unabhängig. Die Zuordnung zur Benutzer-ID wird bei der
Erstellung festgehalten und darf nicht durch Umbenennen oder alte
Metadaten-Encoder verloren gehen. Das Budget wird logisch gerechnet;
Replikate verbrauchen es nicht mehrfach, COW-geerbte Inhalte zählen zur
jeweiligen logischen Bucket-Sicht. Physischer Platzmangel ergibt weiterhin 507.

Normale Benutzer dürfen außerdem den bestehenden `BUCKET_CLONE`-Befehl nutzen:
Die Quelle muss für sie lesbar sein, das frische leere Ziel ihrer unveränderlichen
Ersteller-ID gehören und weiterhin ihr aktuelles Namenspräfix tragen. Sie
benötigen Schreibrecht am Ziel und ein von null verschiedenes Benutzerkontingent.
Die geerbten logischen Bytes zählen gemeinsam mit den übrigen Präfix-Buckets;
bei Überschreitung wird vor Veröffentlichung der COW-Verknüpfungen abgelehnt.
Quell-ACLs werden nicht kopiert und Quell-Schreibrechte nicht erweitert. Die
Prüfungen erfolgen auch am empfangenden Koordinator und erneut vor Veröffentlichung.
Eine bestehende Kopie bleibt nach späterem Entzug der Quell-Leserechte erhalten.
Bucket-gebundene Objektverbindungen bleiben auf Objektoperationen beschränkt.

Das Dashboard bietet die Kontingent-Einstellung mit derselben exponentiellen
Größenwahl wie bei Volumes/Buckets: beidseitig gebundener Schieberegler und
K/M/G/T/P-Eingabe, Untergrenze 0, verfügbarer physischer Platz als Obergrenze
sowie separate Checkbox für unbegrenzt. Benutzerrechte und Budget dürfen
nicht allein in der Oberfläche geprüft werden.

Das Dashboard kann einen Objekttransfer anhand von Ziel-URI, Benutzername,
Passwort und Ziel-Bucket starten. Die Quell-Nodes binden dafür die normale
Client-Library ein und übertragen ihre Objekte unmittelbar an die anhand der
Ziel-Placement-Map zuständigen Nodes. Eine explizite administrative Inventur
liest die beteiligten Volumes parallel und seitenweise; sie ist kein periodischer
Rebalancing- oder Statistikscan. COW-Vererbung, Tombstones und Replikate müssen
zu einer vollständigen logischen Sicht ohne doppelte Objekte zusammengeführt
werden. Die Koordination führt keine Formatinterpretation durch und muss keine
Nutzdaten aller Nodes durch einen zentralen Server schleusen.

Die erste Transfer-Version verlangt ausgehängte Quelle und ein leeres,
ausgehängtes Ziel; bestehende exklusive Objekt-Leases schützen den Vorgang.
Schreibgeschützte Quellen erlauben einen ausschließlich lesenden Lease.
Objekt-IDs und Inhalte bleiben erhalten. Bis zum Abschluss werden nur
angenommene Schreibvorgänge gezählt. Erst nach den expliziten abschließenden
Syncs aller beteiligten Ziel-Verbindungen und bestätigter Lease-Freigabe darf
Erfolg gemeldet werden; kein expliziter Sync pro Objekt. Fehler oder Abbruch
können einen unvollständigen Ziel-Bucket hinterlassen und dürfen keinen Erfolg
vortäuschen. Geheime Zugangsdaten bleiben im RAM; dauerhafte, geheimnisfreie
Vorgangs-Receipts verhindern unkontrollierte Wiederholungen nach einem Neustart.
Die binären Nachrichten und Grenzen sind in `docs/bucket-transfer.md` beschrieben.

Formatkonvertierungen bleiben Client-Aufgabe. Das FUSE-Werkzeug bietet neben
Mounts auch Tar-Import/-Export für Dateisysteme und Raw-Import/-Export für
Blockdevices. Inkrementeller Tar-Import vergleicht Typ, Größe und Zeitstempel,
behält neuere Zieldateien und löscht keine im Archiv fehlenden Namen. Es handelt
sich um einen Metadaten-Schnellvergleich, nicht um einen Inhalts-Hashvergleich.
Bestehende passende Inode-/Payload-IDs bleiben beim Aktualisieren stabil.
Sync wird nur auf ausdrücklichen Wunsch, gebündelt am Ende, angefordert.

FUSE, Windows-Client und Kernel-Dateisystem initialisieren einen beschreibbaren
Bucket automatisch, wenn sein Root-Objekt tatsächlich fehlt. Ein vorhandener,
leerer oder beschädigter Root sowie Zugriffs-/Netzwerkfehler erlauben keine
Neuformatierung. Konkurrierende Initialisierungen verwenden CAS-if-absent;
Verlierer lesen den veröffentlichten Root erneut. Read-only-Zugriffe initialisieren
niemals. Ein destruktives `--init` ist kein Bestandteil dieses Vertrags.


### Flaches Log-Dateisystem `fs-log` (Ticket #220)

Linux-FUSE und der Kernel-Treiber unterstützen das explizit gewählte Format
`fs-log`; `fs` bleibt Standard. Es gibt ausschließlich Dateien, ein Objekt je
Datei, ohne Root-Objekt, zusätzliche Metadaten oder Header. Dateinamen bestehen
aus höchstens 32 Bytes; die Objekt-ID enthält den Namen, rechts mit Nullbytes
aufgefüllt. Die Kodierung bleibt bei Bucket-Umbenennung und COW unverändert.
Dateimodi und Eigentümer werden nicht gespeichert.

Append-only erlaubt Verzeichnisauflistung, Objektlängen und Öffnen, auch mit
O_RDWR; unerlaubte Lesezugriffe werden abgewiesen. O_TRUNC ist nur bei leerer
Datei erlaubt und muss atomar gegen konkurrierendes APPEND geprüft werden.
Schreibzugriffe dürfen ausschließlich am Ende erfolgen und werden auf APPEND
abgebildet, bei positionierten Writes mit erwarteter Länge gleich Offset.
O_APPEND verwendet das atomare Objektende. GET und überschreibende Operationen
bleiben durch die generischen serverseitigen Bucket-Rechte geschützt. Sync
erfolgt ausschließlich auf ausdrückliche Anforderung. Die Server kennen keine
Dateisystemstruktur. Details und Linux-Aufrufe stehen in `docs/fs-log.md`.
