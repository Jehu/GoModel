---
title: Klartext-Debugmitschnitt fuer GoModel - Plan
type: feat
date: 2026-12-11
artifact_contract: ce-unified-plan/v1
artifact_readiness: implementation-ready
product_contract_source: ce-plan-bootstrap
execution: code
---

# Klartext-Debugmitschnitt fuer GoModel - Plan

## Goal Capsule

- **Objective:** Der Betreiber kann Client-Anfrage, an den Provider-Transport übergebene Payload, gelesene Providerantwort und ausgegebene Clientantwort vergleichen. Eine vom PII-Guardrail verworfene Antwort bleibt untersuchbar.
- **Means:** Klartext-Dateirecorder an vier Payload-Grenzen, siehe KTD1–KTD4.
- **Authority:** R1–R7 bestimmen das Verhalten. Keine Änderung an PII-Regeln oder Routing.
- **Execution:** Nur lokale Implementierung und synthetische Abnahme. Commit, Push, PR und Kundenrollout benötigen einen separaten Auftrag.

## Product Contract

### Summary

Ein optionales Zielverzeichnis schaltet den Dateimitschnitt für den authentifizierten Text-Chatpfad ein. Kein zusätzlicher Dienst und keine Verwaltungsoberfläche.

### Problem Frame

Das heutige Request-Log rekonstruiert ausgewählte Streaming-Felder. Die vor dem Guardrail empfangene Rohantwort fehlt, wenn sie anschließend verworfen wird. Damit fehlt der Beleg für das auslösende PII-Token.

### Requirements

**Inhalt**

- R1. Erster Umfang ist externes, erfolgreich authentifiziertes `POST /v1/chat/completions` über den gemeinsamen HTTP-Client, gestreamt und nicht gestreamt. No-Auth-Betrieb und interne Plugin-/Guardrail-Modellaufrufe werden nicht aufgezeichnet.
- R2. Vier Dateien trennen Clientbody vor Promptänderungen, Providerbody nach Adapter/Serialisierung, Providerantwort vor Parser/Guardrails und erfolgreich geschriebene Clientbytes. Gateway-Retries, Failover und zugelassene Redirects werden gemäß KTD3 getrennt zugeordnet.
- R3. Rohes SSE einschließlich Reasoning, Toolargumenten, unbekannten Feldern und Fehlerereignissen bleibt erhalten. Bereits gelesene Providerbytes bleiben auch bei einem späteren Guardrail-Block gespeichert.

**Betrieb**

- R4. Neue Einstellung `LOGGING_DEBUG_DUMP_DIR`: nicht gesetzt/leer = aus, Zielverzeichnis gesetzt = an. Umschalten erfordert Neustart; der Schalter ist unabhängig vom normalen Request-Logging.
- R5. Klartext im Betreiberverzeichnis, Verzeichnisse `0700`, Dateien `0600`. Keine Header, Cookies, Schlüssel, Salt oder ungefilterten Transportfehlertexte als Metadaten; Bodies bleiben unverändert und können sensible Inhalte enthalten.
- R6. Dumpfehler werden ohne Payload im bestehenden Fehlerlog gemeldet und verändern keinen Inferenz-Erfolg oder -Fehler. Fehlende, fehlerhafte und abgebrochene Mitschnitte gelten nicht als vollständig.
- R7. Keine Verschlüsselung, neue Abhängigkeit, Datenbankänderung, UI, Admin-API, automatische Abschaltung oder Löschung. Bedienung und Aufräumen erfolgen durch den Betreiber.

### Key Decisions

- **Klartext statt zusätzlicher Verschlüsselung und Zugriffsverwaltung.** (session-settled: user-directed — chosen over encrypted debug sessions: ausschließlich vom Betreiber administrierte VPS, minimaler Debug-Mechanismus.) Governs R5, R7.

### Scope Boundaries

- Anwendungspayload am Gateway, keine TLS-Pakete, keine Empfangsbestätigung des externen Modells und keine Sicht auf dessen interne Weiterleitung.
- Unsichtbare Wiederholungen innerhalb von Go `net/http.Transport` erhalten keinen eigenen physischen Versuchseintrag; siehe KTD3. Dies korrigiert die zu breite Zusage „jeder HTTP-Versuch“ des ersten Entwurfs.
- Nach Abbruch oder bestehendem Leselimit werden keine zusätzlichen Providerbytes eingelesen. Begrenzte Fehlerbodies sind Teilmitschnitte, kein vollständiges Rawarchiv.
- Kein PII-/Promptfix und kein Tracing für weitere API-Dialekte, MCP, Audio, Bilder oder WebSockets.
- Ausschalten löscht keine Dateien und schaltet das bisherige Body-Logging nicht um.

---

## Planning Contract

### Baseline and Sources

Basis: `fork/current` bei `fa9b118f68f7571fc865d69bd4337ddbaa357ad1`. Deployment-Commit `afc5b19bb4f810af667e95235fa29944a9e9c68a` wurde verglichen. Daraus folgt keine Freigabe für ein Sammelupgrade.

- `config/logging.go`, `config/config_test.go`, `internal/app/init_server.go`: Konfiguration und Weitergabe.
- `internal/server/http.go`: `ServeHTTP`, `Start`, `StartWithListener` sowie Auth-/Dekomprimierungsreihenfolge.
- `internal/server/response_cost.go`, `internal/server/error_support.go`: späte Kostenänderungen und zentrale Fehlerantworten.
- `internal/server/request_snapshot.go`, `internal/streaming/drain_source.go`: Bodyersetzung ohne sofortiges Close und weiterlaufende Reads.
- `internal/llmclient/client_request.go`, `internal/llmclient/client_do.go`, `internal/httpclient/attempt_timeouts.go`: serialisierte Requests, Retries und unveränderte Client-/Timeoutregeln.
- `internal/requestlog/stream_observer.go`, `internal/requestlog/constants.go`, `internal/requestlog/logger.go`: kein geeigneter vollständiger Rohdatenrecorder.

### Key Technical Decisions

- KTD1. **Ein konkreter Recorder in `internal/debugdump`.** Direkte Dateischreibzugriffe, keine neue Queue oder Speicherabstraktion. Dateifehler stoppen die betroffene Aufzeichnung, nicht die Inferenz (R6). Serverseitig erzeugte Ordnernamen statt Client-IDs; bestehende Request-ID nur in Meta (R5).
- KTD2. **Eingang und Ausgang haben getrennte Anschlussstellen.** Der äußere HTTP-Wrapper um Echo trägt nur den requestlokalen Recorder und beobachtet Clientwrites. Dateien werden erst nach nachgewiesener Authentifizierung aktiviert; der Eingangsbody wird nach Dekomprimierung und vor `RequestBodyCapture` kopiert. Abschluss erfolgt nach Rückkehr von `echo.ServeHTTP`, also nach Kosten-Finalisierung, Recover und zentralem Fehlerhandler. Keine manuelle zweite Fehlerbehandlung. Derselbe Wrapper gilt für `Server.ServeHTTP` und die echten Startpfade über `BeforeServeFunc`; bestehende Start-/Quiesce-Hooks bleiben erhalten. Setzt R1–R3 um.
- KTD3. **Transport-Beobachtung ohne eigene Netzwerkschicht.** Für externe Aufrufe mit aktiviertem Recorder den bestehenden HTTP-Client kopieren und den vorhandenen Transport delegierend ergänzen. Ein nummerierter Eintrag entspricht einem sichtbaren `RoundTrip`; so werden Gateway-Retries, Failover und tatsächlich zugelassene Redirects erfasst. Interne Wiederholungen des delegierten Go-Transports werden nicht einzeln gezählt. Den serialisierten JSON-Requestbody über einen unabhängigen Reader der vorhandenen Payload speichern, ohne den Originalreader oder `GetBody`-Replay zu verbrauchen oder zu verändern; keine neue Serialisierung aus Modelltypen. `GetBody` allein eröffnet keinen Versuchseintrag. Der Responsebody wird beim bestehenden Lesen vor jedem Parser kopiert. Kontext-Origin prüfen, damit interne Modellaufrufe ausgeschlossen bleiben. Timeout-, Redirect-, TLS-/Proxy- und Poolingverhalten nicht ändern. Setzt R1–R3 um.
- KTD4. **Recorder besitzt seine Dateien.** Abschluss ist idempotent und gegen laufende Reads geschützt; er hängt nicht nur an `Body.Close`. Der Abschluss schließt die Dumpdateien auch bei Readerersetzung und frühem Ende. Späte Reads können keinen abgeschlossenen vollständigen Status mehr erzeugen. EOF, Close ohne EOF und Dateifehler bleiben in Meta unterscheidbar. Normale Leselimits und Abbruchregeln gelten weiter (R6).

### Data Flow and Files

```mermaid
flowchart LR
  C[Client] --> I[Eingangskopie vor PII]
  I --> P[Bestehende Promptverarbeitung]
  P --> Q[Transport und Provider]
  Q --> A[Antwortkopie vor Parser]
  A --> G[Bestehende Guardrails und Kosten]
  G --> O[Aeusserer Ausgangsmitschnitt]
  O --> C
```

Die Kopien sind seitliche Beobachter, keine neuen Verarbeitungsstufen. Pro Request: `client-request.body`, `upstream-01-request.body`, `upstream-01-response.body`, `client-response.body`, `meta.json`; weitere sichtbare Transportaufrufe erhalten weitere Paare. Früher Fehler oder Cache-Hit kann ohne Upstream-Paar enden.

Meta enthält nur Request-ID, Endpoint, Provider-/Modellzuordnung, Status/Content-Type, Bytezahlen und Abschluss-/Fehlerzustand je Body. Startzustand ist unvollständig; fehlendes oder ungültiges Meta ebenfalls. Kein SSE-Analyseparser. Am Clientausgang nur tatsächlich erfolgreich geschriebene Bytes erfassen, nicht gepufferte oder nur versuchte Writes.

**Risiko:** Direkte Dateischreibarbeit kann die Diagnoseanfrage verlangsamen. Klartext, Plattenverbrauch und manuelle Löschung bleiben Betreiberverantwortung. Keine Garantie gegen Datenverlust bei Prozess-/Hostabsturz.

---

## Implementation Units

### U1. Recorder und Schalter

- **Goal / Requirements:** R4–R7, KTD1 und KTD4.
- **Dependencies:** Keine.
- **Files:** Neu: `internal/debugdump/dump.go`, `internal/debugdump/dump_test.go`. Ändern: `config/logging.go`, `config/config_test.go`.
- **Approach:** Bestehendes ENV/YAML-Muster nutzen; nur Dateiverwaltung, notwendige Zuordnung und Abschlüsse implementieren.
- **Test scenarios:** Leerwert ist aus; doppelte/pfadähnliche Client-IDs können keine Dateien überschreiben oder Pfade verlassen; Rechte nach R5; Schreibfehler und gleichzeitig laufender Read/Abschluss erfüllen R6/KTD4.
- **Verification:** Isolierte Recorder-/Konfigurationstests und Race-Detector.

### U2. Vier Payload-Grenzen anbinden

- **Goal / Requirements:** R1–R3 und R6, KTD2–KTD4.
- **Dependencies:** U1.
- **Files:** Neu: `internal/server/debug_dump.go`, `internal/server/debug_dump_test.go`, `internal/llmclient/debug_dump_test.go`. Ändern: `internal/app/init_server.go`, `internal/server/http.go`, `internal/llmclient/client_request.go`. Bestehende Startpfadtests in `internal/server/http_start_test.go` erweitern.
- **Approach:** Recorder über den Requestkontext verbinden. Den vorhandenen Authentifizierungsnachweis und `core.GetRequestOrigin` verwenden; keine neue Identitätslogik. Vorhandene Fehler- und Netzwerkschichten beibehalten.
- **Execution note:** Zuerst den PII-Blockfall gegen einen synthetischen Mock-Upstream als fehlschlagenden Integrationstest festhalten.
- **Test scenarios:**
  1. JSON und SSE stimmen an allen vier Grenzen bytegenau mit Testclient/Mock überein; Reasoning, Toolargumente und unbekannte Felder bleiben erhalten.
  2. PII-Block: Providerdatei enthält das auslösende Token, Clientdatei nur die reguläre Ablehnung; Schutzwirkung unverändert.
  3. Kostenänderung samt finalem Flush, zurückgegebener Fehler und Panic landen vollständig im äußeren Clientmitschnitt. Sowohl Test-`ServeHTTP` als auch der echte Listenerpfad verwenden ihn.
  4. Gateway-Retry, Failover und zugelassener Redirect erhalten getrennte Einträge. Abgelehnter Redirect erzeugt keinen Phantomversuch. Wiederholtes `GetBody` verändert weder Requestpayload noch Inferenz.
  5. Clientabbruch, vorzeitiges Close, normaler Fehlerbody-Lesedeckel, Transport-/Dateifehler und ein nach Handlerende zurückkehrender Read bleiben als Teilstände erkennbar. Keine zusätzliche Drain-Arbeit für den Dump.
  6. Diagnose aus erzeugt weder Dateien noch Recorder-/Transportwrapper. Diagnose an funktioniert bei normalem Logging aus; No-Auth-Betrieb, abgewiesene Anmeldung, interner Modellaufruf und anderer Endpoint bleiben ohne Dump. Parallele Requests bleiben getrennt.
  7. Body oberhalb des bisherigen Request-Log-Limits wird nicht durch dieses Loglimit gekürzt; normale Ingress-/Streamlimits bleiben wirksam.
- **Verification:** Bestehende Testhelfer `internal/echotest` und `internal/providers/providertest` nutzen. Antworten und Abbrüche müssen mit/ohne Mitschnitt übereinstimmen, abgesehen vom akzeptierten I/O-Aufwand.

### U3. Bedienung dokumentieren und Image pruefen

- **Goal / Requirements:** R4, R7.
- **Dependencies:** U2.
- **Files:** `.env.template`, `config/config.example.yaml`.
- **Approach:** Leerwert, Neustartpflicht, Klartext, manuelle Löschung und Grenze nach KTD3 dokumentieren. Eigenes persistentes Dumpverzeichnis für Container vorsehen; Kunden-Compose und Backups nicht automatisch ändern.
- **Test expectation:** Keine zusätzlichen Tests für Kommentartext; Beispielkonfiguration muss laden. Isolierter Container-Smoke-Test nach Implementierung, an/aus, mit synthetischem Mock-Upstream. Ressourcen danach entfernen.
- **Verification:** Kein Kundenrollout als Teil dieser Umsetzung.

---

## Verification Contract

- Pakettests für `config`, `internal/debugdump`, `internal/llmclient`, `internal/httpclient`, `internal/server`, `internal/plugins/builtin/presidio` und `internal/requestlog`; Race-Detector für nebenläufige Recorder-/Transportpfade.
- Tests gemäß `AGENTS.md` mit `testify` und vorhandenen Testhelfern; keine neue Testplattform.
- Bytevergleich mit Mock und Testclient ist der Beleg, nicht bloß Dateiexistenz. Zusätzlich isolierter Image-Smoke-Test nach U3.
- In dieser Planungsrunde keine Tests, Builds oder Änderungen am Anwendungscode. Diese Prüfungen gehören zur späteren Umsetzung.

## Definition of Done

R1–R7, die U2-Abnahmefälle und der isolierte Smoke-Test sind belegt. Keine neue Abhängigkeit, kein veränderter PII-/Routingvertrag, kein experimenteller Restcode. Noch kein Kundenrollout.

**Schätzung:** 6–10 Arbeitsstunden für den hier abgegrenzten Anwendungsmitschnitt einschließlich Tests, Build und lokalem Smoke-Test. Nicht als Zusage für vollständiges physisches Netzwerk-Tracing verstehen.
