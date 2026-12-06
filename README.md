# Fluctus 🌊

**Load tester HTTP asincrono** — misura quanto regge un servizio sotto carico:
throughput, latenza con percentili (p50/p90/p95/p99), status code ed errori.
Profili di carico a stadi, scenari multi-endpoint, dashboard live nel terminale
e report HTML/JSON autoconsistenti.

![Python](https://img.shields.io/badge/python-3.8%2B-blue)
![Dependency](https://img.shields.io/badge/deps-httpx-green)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

> ⚠️ **Uso responsabile** — Fluctus serve a misurare la tenuta di servizi **tuoi**
> o per cui hai **autorizzazione scritta**. Mandare carico contro sistemi di terzi
> senza permesso è illegale. Prima di ogni run Fluctus mostra il picco previsto e
> chiede conferma; ogni esecuzione viene registrata in un audit log.

![Report HTML](docs/report.png)

---

## Caratteristiche

- **Due modelli di carico**: *closed* (N utenti virtuali concorrenti) e *open*
  (richieste/secondo target, arrival-rate) — più realistico sotto saturazione.
- **Profili a stadi**: gradini `livello + durata` definiti nello scenario, per
  trovare il punto di rottura con una curva a scalini.
- **Scenari multi-endpoint pesati**: simula traffico realistico su più rotte,
  con breakdown delle metriche per endpoint.
- **Dashboard live** nel terminale: sparkline del carico, salute del server in
  percentuale, latenza e status code aggiornati in tempo reale.
- **Report HTML** autoconsistente: throughput e latenza nel tempo, istogramma
  delle latenze, errori/sec, tabelle. Export anche in **JSON**.
- **Soglie SLO + exit code** (`--max-error-rate`, `--max-p95`): pronto per la CI.
- **Audit log** JSONL: una riga per run, per tracciabilità e responsabilità.
- Una sola dipendenza: [`httpx`](https://www.python-httpx.org/).

## Requisiti e installazione

```bash
git clone https://github.com/xPloits3c/Fluctus.git
cd Fluctus
pip install -r requirements.txt
```

Serve Python 3.8+.

## Uso

### Menu interattivo

```bash
python3 fluctus.py
```

Banner, scelta del test, conferma del picco e salvataggio report guidati.

### Riga di comando

```bash
# 50 utenti concorrenti per 30s, con report HTML
python3 fluctus.py https://tuosito.it/ -c 50 -d 30 --html report.html

# modello open: 200 richieste/secondo per 30s
python3 fluctus.py https://tuosito.it/ --rps 200 -d 30

# numero fisso di richieste
python3 fluctus.py https://tuosito.it/ -n 5000 -c 40

# scenario multi-endpoint con stadi + soglia SLO, non interattivo (CI)
python3 fluctus.py --scenario scenario.example.json --max-error-rate 5 --yes
```

Opzioni principali: `-c/--concurrency`, `--rps`, `-d/--duration`, `-n/--requests`,
`--ramp-up`, `-m/--method`, `-H/--header`, `--body`, `--timeout`, `--html`,
`-o/--json`, `--audit/--no-audit`, `--max-error-rate`, `--max-p95`, `-y/--yes`.
Elenco completo con `python3 fluctus.py --help`.

## Modelli di carico

| Modello | Cosa fa | Quando usarlo |
|---------|---------|---------------|
| **closed** | N utenti virtuali, ognuno rifà la richiesta appena arriva la risposta | capacità con un numero noto di utenti; il server fa da back-pressure |
| **open** | dispatcher a tasso fisso di req/s, con cap sulle richieste in volo | realismo del traffico reale; qui p95/p99 schizzano *prima* che il throughput crolli |

## Scenari e profili a stadi

Uno scenario è un JSON con gli endpoint (pesati) e, opzionalmente, gli stadi di
carico. Con `stages` presenti, il carico sale a gradini secondo durata e livello.

```json
{
  "base_url": "https://tuosito.it",
  "stages": [
    {"duration": 15, "target": 10},
    {"duration": 30, "target": 50},
    {"duration": 15, "target": 100}
  ],
  "requests": [
    {"method": "GET", "path": "/", "weight": 5, "label": "home"},
    {"method": "GET", "path": "/api/products", "weight": 3},
    {"method": "POST", "path": "/api/login", "weight": 1,
     "headers": {"Content-Type": "application/json"},
     "body": {"user": "demo", "pass": "demo"}}
  ]
}
```

Gli stadi usano `target` (concorrenza) **oppure** `rps` (open), non misti.
Genera un esempio pronto con l'opzione 3 del menu o parti da `scenario.example.json`.

## Dashboard live

Durante il run, nel terminale:

```
  Fluctus · https://tuosito.it/
  stadio 2/3 · 50 utenti · 12.3/60s
  load   ▁▂▃▅▇██▇▆▅▄▃  ~980/s
  salute █████████ 100%   ·   req 12.0k   ·   err 0
  lat ~14ms · p95 ~26ms · 200×11.9k  404×180
```

La **salute** è la quota di richieste onorate (non-5xx, non fallite) negli ultimi
~2 secondi: verde ≥99%, giallo ≥90%, rosso sotto. Fuori dal terminale (pipe/CI)
la dashboard ripiega su una riga singola.

## Soglie SLO e CI

Con `--max-error-rate` e/o `--max-p95`, se il run sfora la soglia Fluctus la
segnala nel report ed esce con codice `≠0`, così lo puoi usare come gate in una
pipeline:

```bash
python3 fluctus.py --scenario scenario.example.json \
    --max-error-rate 2 --max-p95 300 --yes || echo "SLO sforata!"
```

## Audit log

Ogni esecuzione appende una riga JSON a `fluctus_audit.jsonl` (target, profilo,
picco, error-rate %, p95/p99, SLO). Disattivabile con `--no-audit`, percorso
personalizzabile con `--audit PATH`.

## Report

- **HTML** (`--html`): dashboard statica con 4 grafici, tile, tabelle e breakdown
  per endpoint. Vedi lo screenshot sopra.
- **JSON** (`-o`): `summary`, `timeline` e `histogram` per analisi successive.

## Licenza

MIT — vedi [LICENSE](LICENSE).
