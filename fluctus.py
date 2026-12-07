#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Fluctus - load tester HTTP asincrono / benchmark.

Misura quanto regge un servizio HTTP sotto carico: throughput (req/s),
latenza (media, p50/p90/p95/p99), distribuzione degli status code ed errori.
Supporta scenari multi-endpoint pesati, profili di carico a stadi (a
concorrenza o a richieste/secondo), un menu interattivo, un audit log per
run e report su console, JSON e HTML autoconsistente.

Usa SOLO contro servizi che possiedi o per cui hai autorizzazione esplicita.
Mandare carico contro sistemi di terzi senza permesso e' illegale.

Requisiti:  pip install httpx

Uso rapido:
    python3 fluctus.py                        # menu interattivo
    python3 fluctus.py https://sito.it/ -c 50 -d 30 --html report.html
    python3 fluctus.py https://sito.it/ --rps 200 -d 30      # modello open
    python3 fluctus.py --scenario scenario.json             # con stadi
"""

from __future__ import annotations

import argparse
import asyncio
import html as _html
import json
import math
import os
import random
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

try:
    import httpx
except ImportError:
    sys.exit("Manca la dipendenza 'httpx'. Installa con:  pip install httpx")

VERSION = "1.17"
DEFAULT_AUDIT = "fluctus_audit.jsonl"

# --------------------------------------------------------------------------- #
#  Colori ANSI (disattivati se non TTY o se NO_COLOR e' impostato)
# --------------------------------------------------------------------------- #
_USE_COLOR = sys.stdout.isatty() and os.environ.get("NO_COLOR") is None


def _c(code: str) -> str:
    """Restituisce il codice colore ANSI solo se i colori sono attivi, altrimenti stringa vuota."""
    return code if _USE_COLOR else ""


RESET = _c("\033[0m"); BOLD = _c("\033[1m"); DIM = _c("\033[2m")
CYAN = _c("\033[96m"); GREEN = _c("\033[92m"); YELLOW = _c("\033[93m")
RED = _c("\033[91m"); BLUE = _c("\033[94m"); MAG = _c("\033[95m"); GREY = _c("\033[90m")


# --------------------------------------------------------------------------- #
#  Modello dati
# --------------------------------------------------------------------------- #
@dataclass
class Result:
    """Esito di una singola richiesta: tempo relativo, latenza, status, errore, byte, etichetta."""
    t: float            # secondi dall'inizio del test
    latency_ms: float
    status: int | None  # None = nessuna risposta (errore di rete/timeout)
    error: str | None
    nbytes: int
    label: str


@dataclass
class ReqSpec:
    """Specifica di una richiesta da inviare: metodo, URL, header, body, peso, etichetta."""
    method: str
    url: str
    headers: dict
    body: bytes | None
    weight: float
    label: str


@dataclass
class Stage:
    """Uno stadio del profilo di carico: durata + livello (concorrenza o rps), con rampa opzionale."""
    duration: float
    target: int | None = None        # concorrenza finale (modello closed)
    rps: float | None = None         # richieste/secondo finale (modello open)
    start_target: int | None = None  # se impostato: rampa lineare di concorrenza
    start_rps: float | None = None   # se impostato: rampa lineare di rps


@dataclass
class Config:
    """Configurazione completa di un run: bersaglio, profilo, motore, limiti, proxy, pool UA/Accept."""
    target: str
    specs: list
    stages: list                 # list[Stage]; vuoto => modalita' a conteggio
    model: str                   # "closed" | "open"
    total: int | None            # modalita' a conteggio (closed)
    concurrency: int             # modalita' a conteggio / semplice closed
    ramp_up: float               # solo closed a stadio singolo
    timeout: float
    max_inflight: int            # cap richieste in volo (open)
    max_error_rate: float | None  # soglia SLO (% errori)
    max_p95: float | None         # soglia SLO (ms)
    insecure: bool = False
    follow_redirects: bool = True
    engine: str = "http"          # "http" | "raw" | "browser"
    proxy: str | None = None      # un solo proxy esplicito (mai rotazione)
    throttled: int = 0           # richieste non partite per cap in-flight (open)
    ua_pool: list = field(default_factory=list)
    accept_pool: list = field(default_factory=list)
    t0: float = 0.0


class Budget:
    """Modalita' a conteggio: take() atomico (nessun await) tra i worker."""

    def __init__(self, total: int | None):
        self._remaining = total

    def take(self) -> bool:
        if self._remaining is not None:
            if self._remaining <= 0:
                return False
            self._remaining -= 1
        return True


def make_picker(specs: list):
    """Restituisce una funzione che sceglie una richiesta dal set (pesata se piu' d'una)."""
    if len(specs) == 1:
        only = specs[0]
        return lambda: only
    total = sum(s.weight for s in specs) or 1.0
    cum, acc = [], 0.0
    for s in specs:
        acc += s.weight
        cum.append(acc / total)

    def pick():
        x = random.random()
        for i, c in enumerate(cum):
            if x <= c:
                return specs[i]
        return specs[-1]

    return pick


# --------------------------------------------------------------------------- #
#  Scheduling degli stadi (a gradini / step-hold)
# --------------------------------------------------------------------------- #
def total_duration(stages: list) -> float:
    """Durata totale (secondi) di una lista di stadi."""
    return sum(s.duration for s in stages)


def stage_index(stages: list, elapsed: float) -> int:
    """Indice (1-based) dello stadio attivo al tempo `elapsed`."""
    acc = 0.0
    for i, s in enumerate(stages):
        if elapsed < acc + s.duration:
            return i + 1
        acc += s.duration
    return len(stages)


def level_at(stages: list, elapsed: float) -> int:
    """Concorrenza target al tempo `elapsed` (interpola se lo stadio e' una rampa)."""
    acc = 0.0
    for s in stages:
        if elapsed < acc + s.duration:
            if s.start_target is not None and s.duration > 0:
                frac = (elapsed - acc) / s.duration
                return max(1, int(round(s.start_target + (s.target - s.start_target) * frac)))
            return s.target
        acc += s.duration
    return stages[-1].target


def rate_at(stages: list, elapsed: float) -> float:
    """Richieste/secondo target al tempo `elapsed` (interpola se lo stadio e' una rampa)."""
    acc = 0.0
    for s in stages:
        if elapsed < acc + s.duration:
            if s.start_rps is not None and s.duration > 0:
                frac = (elapsed - acc) / s.duration
                return s.start_rps + (s.rps - s.start_rps) * frac
            return s.rps
        acc += s.duration
    return stages[-1].rps


PROFILES = ["costante", "rampa", "scalini", "spike", "soak"]


def _profile_default_dur(profile: str) -> float:
    """Durata di default consigliata per un profilo (il soak e' lungo)."""
    return 300.0 if profile == "soak" else 30.0


def build_profile(profile: str, model: str, peak, duration: float) -> list:
    """Genera gli stadi per un profilo di carico (peak = livello di picco)."""
    peak = max(peak, 1)

    def mk(level, dur, start=None):
        if model == "open":
            return Stage(dur, rps=float(level),
                         start_rps=(float(start) if start is not None else None))
        return Stage(dur, target=max(1, int(round(level))),
                     start_target=(max(1, int(round(start))) if start is not None else None))

    if profile in ("costante", "soak"):
        return [mk(peak, duration)]
    if profile == "rampa":
        return [mk(peak, duration, start=max(1, round(peak * 0.05)))]
    if profile == "scalini":
        q = duration / 4.0
        return [mk(peak * 0.25, q), mk(peak * 0.5, q), mk(peak * 0.75, q), mk(peak, q)]
    if profile == "spike":
        base = max(1, round(peak * 0.1))
        return [mk(base, duration * 0.4), mk(peak, duration * 0.2), mk(base, duration * 0.4)]
    raise ValueError(f"profilo sconosciuto: {profile}")


def resolve_model(stages: list) -> str:
    """Deduce il modello (closed/open) dagli stadi e valida che non siano misti."""
    has_rps = any(s.rps is not None for s in stages)
    has_tgt = any(s.target is not None for s in stages)
    if has_rps and has_tgt:
        raise ValueError("gli stadi devono usare tutti 'target' o tutti 'rps', non misti")
    if not has_rps and not has_tgt:
        raise ValueError("ogni stadio deve avere 'target' (concorrenza) o 'rps'")
    return "open" if has_rps else "closed"


# --------------------------------------------------------------------------- #
#  Motore
# --------------------------------------------------------------------------- #
# --------------------------------------------------------------------------- #
#  Motori di carico (driver intercambiabili dietro gli stessi engine/profili)
# --------------------------------------------------------------------------- #
class HttpxDriver:
    """Intelligente: client HTTP completo (redirect, TLS, cookie, decompressione)."""
    name = "http"

    def __init__(self, cfg):
        self.cfg = cfg
        self._client = None

    async def __aenter__(self):
        cfg = self.cfg
        limits = httpx.Limits(
            max_connections=cfg.max_inflight if cfg.model == "open" else None,
            max_keepalive_connections=cfg.max_inflight if cfg.model == "open" else None,
        )
        kwargs = dict(verify=not cfg.insecure, timeout=cfg.timeout, limits=limits,
                      follow_redirects=cfg.follow_redirects)
        if cfg.proxy:
            kwargs["proxy"] = cfg.proxy
        self._client = httpx.AsyncClient(**kwargs)
        await self._client.__aenter__()
        return self

    async def __aexit__(self, *exc):
        await self._client.__aexit__(*exc)

    async def fetch(self, spec, headers):
        r = await self._client.request(spec.method, spec.url,
                                       headers=headers or None, content=spec.body)
        return r.status_code, len(r.content)


class SocketManager:
    """Classe responsabile delle connessioni socket a basso livello, al servizio
    dei motori che ne hanno bisogno (es. Raw). Centralizza contesto TLS, timeout e
    chiusura pulita, nello stesso stile di sicurezza del resto del tool:
    connessioni bounded, timeout su ogni operazione, richieste HTTP/1.1 ben
    formate con 'Connection: close', nessun primitivo da flood."""

    def __init__(self, timeout: float = 10.0, insecure: bool = False):
        self.timeout = timeout
        self._insecure = insecure
        self._ssl = None

    def _ssl_ctx(self):
        if self._ssl is None:
            import ssl
            ctx = ssl.create_default_context()
            if self._insecure:
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
            self._ssl = ctx
        return self._ssl

    async def open(self, host: str, port: int, use_tls: bool):
        """Apre una connessione (con TLS se richiesto) entro il timeout."""
        ssl_arg = self._ssl_ctx() if use_tls else None
        return await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_arg,
                                    server_hostname=host if use_tls else None),
            timeout=self.timeout)

    async def request(self, method: str, url: str, headers: dict, body: bytes | None):
        """Esegue una richiesta HTTP/1.1 ben formata e restituisce (status, nbytes).
        Ogni passo (connect, write, read) e' protetto da timeout."""
        sp = urlsplit(url)
        host = sp.hostname
        port = sp.port or (443 if sp.scheme == "https" else 80)
        to = self.timeout
        reader, writer = await self.open(host, port, sp.scheme == "https")
        try:
            path = (sp.path or "/") + (("?" + sp.query) if sp.query else "")
            lines = [f"{method} {path} HTTP/1.1", f"Host: {host}", "Connection: close"]
            for k, v in (headers or {}).items():
                if k.lower() in ("host", "connection", "content-length"):
                    continue
                lines.append(f"{k}: {v}")
            body = body or b""
            if body:
                lines.append(f"Content-Length: {len(body)}")
            raw = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1", "ignore") + body
            writer.write(raw)
            await asyncio.wait_for(writer.drain(), timeout=to)
            status_line = await asyncio.wait_for(reader.readline(), timeout=to)
            if not status_line:
                raise ConnectionError("risposta vuota")
            parts = status_line.split()
            status = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=to)
                if line in (b"\r\n", b"\n", b""):
                    break
            body_bytes = await asyncio.wait_for(reader.read(), timeout=to)
            return status, len(body_bytes)
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass


class RawDriver:
    """Raw: HTTP/1.1 ben formato su socket (Connection: close). Zero dipendenze.
    Delega la gestione socket a SocketManager. Non segue i redirect: restituisce
    lo status grezzo (anche 3xx)."""
    name = "raw"

    def __init__(self, cfg):
        self.cfg = cfg
        self._sock = None

    async def __aenter__(self):
        self._sock = SocketManager(timeout=self.cfg.timeout, insecure=self.cfg.insecure)
        return self

    async def __aexit__(self, *exc):
        return False

    async def fetch(self, spec, headers):
        return await self._sock.request(spec.method, spec.url, headers, spec.body)


class BrowserDriver:
    """Browser JS: Chromium headless via Playwright. Renderizza ed esegue il JS.
    Pesante: usa concorrenza bassa. Richiede il pacchetto 'playwright' + Chromium."""
    name = "browser"

    def __init__(self, cfg):
        self.cfg = cfg
        self._pw = None
        self._browser = None

    async def __aenter__(self):
        from playwright.async_api import async_playwright
        self._pw = await async_playwright().start()
        launch_kwargs = {"headless": True}
        if self.cfg.proxy:
            launch_kwargs["proxy"] = {"server": self.cfg.proxy}
        self._browser = await self._pw.chromium.launch(**launch_kwargs)
        return self

    async def __aexit__(self, *exc):
        try:
            if self._browser:
                await self._browser.close()
        finally:
            if self._pw:
                await self._pw.stop()
        return False

    async def fetch(self, spec, headers):
        ctx = await self._browser.new_context(
            extra_http_headers={str(k): str(v) for k, v in (headers or {}).items()},
            ignore_https_errors=self.cfg.insecure,
        )
        page = await ctx.new_page()
        try:
            resp = await page.goto(spec.url, wait_until="load",
                                   timeout=self.cfg.timeout * 1000)
            status = resp.status if resp else 0
            try:
                nbytes = len(await resp.body()) if resp else 0
            except Exception:
                nbytes = 0
            return status, nbytes
        finally:
            await ctx.close()


def make_driver(cfg):
    """Crea il motore di carico giusto in base a cfg.engine (http/raw/browser)."""
    if cfg.engine == "raw":
        return RawDriver(cfg)
    if cfg.engine == "browser":
        return BrowserDriver(cfg)
    return HttpxDriver(cfg)


async def do_request(driver, cfg: Config, spec: ReqSpec, results: list):
    """Esegue una richiesta via driver, inietta UA/Accept coerenti (tranne col motore
    browser, che usa i suoi header nativi) e registra l'esito nella lista risultati."""
    t_rel = time.perf_counter() - cfg.t0
    t_start = time.perf_counter()
    try:
        headers = spec.headers
        # Il motore browser invia gli header nativi coerenti di Chromium: non li tocchiamo.
        if cfg.engine != "browser":
            ua = random.choice(cfg.ua_pool) if (cfg.ua_pool and not _has_ua(spec.headers)) else None
            set_accept = cfg.accept_pool and not any(k.lower() == "accept" for k in spec.headers)
            if ua or set_accept:
                headers = dict(spec.headers)
                if ua:
                    headers["User-Agent"] = ua
                if set_accept:
                    ref_ua = ua
                    if ref_ua is None:
                        for k, v in spec.headers.items():
                            if k.lower() == "user-agent":
                                ref_ua = v
                                break
                    for k, v in accept_for_ua(ref_ua or "", cfg.accept_pool).items():
                        if not any(h.lower() == k.lower() for h in headers):
                            headers[k] = v
        status, nbytes = await driver.fetch(spec, headers)
        lat = (time.perf_counter() - t_start) * 1000.0
        results.append(Result(t_rel, lat, status, None, nbytes, spec.label))
    except Exception as exc:  # noqa: BLE001 - classifichiamo ogni errore
        lat = (time.perf_counter() - t_start) * 1000.0
        results.append(Result(t_rel, lat, None, type(exc).__name__, 0, spec.label))


async def count_worker(driver, cfg, budget, results, picker):
    """Worker della modalita' a conteggio: invia finche' il budget di richieste non finisce."""
    while budget.take():
        await do_request(driver, cfg, picker(), results)


async def engine_closed(driver, cfg: Config, results: list, picker):
    """Motore closed a stadi: N utenti concorrenti che variano a gradini/rampa nel tempo."""
    dur = total_duration(cfg.stages)
    stop_at = cfg.t0 + dur
    max_c = max(s.target for s in cfg.stages)
    current = [level_at(cfg.stages, 0.0)]

    async def controller():
        try:
            while time.perf_counter() < stop_at:
                current[0] = level_at(cfg.stages, time.perf_counter() - cfg.t0)
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            pass

    async def gated(idx):
        while time.perf_counter() < stop_at:
            if idx < current[0]:
                await do_request(driver, cfg, picker(), results)
            else:
                await asyncio.sleep(0.02)

    ctl = asyncio.create_task(controller())
    workers = [asyncio.create_task(gated(i)) for i in range(max_c)]
    await asyncio.gather(*workers)
    ctl.cancel()


async def engine_simple(driver, cfg: Config, results: list, picker):
    """Closed a stadio singolo con ramp-up opzionale (attivazione sfalsata)."""
    dur = cfg.stages[0].duration
    c = cfg.stages[0].target
    stop_at = cfg.t0 + dur
    step = (cfg.ramp_up / c) if cfg.ramp_up > 0 and c else 0.0

    async def wk(delay):
        if delay > 0:
            await asyncio.sleep(delay)
        while time.perf_counter() < stop_at:
            await do_request(driver, cfg, picker(), results)

    await asyncio.gather(*[asyncio.create_task(wk(i * step)) for i in range(c)])


async def engine_open(driver, cfg: Config, results: list, picker):
    """Motore open: dispatcher che spara al tasso di req/s target, con cap sulle richieste in volo."""
    dur = total_duration(cfg.stages)
    stop_at = cfg.t0 + dur
    sem = asyncio.Semaphore(cfg.max_inflight)
    tasks: set = set()

    async def fire():
        async with sem:
            await do_request(driver, cfg, picker(), results)

    dt, carry = 0.05, 0.0
    while True:
        now = time.perf_counter()
        if now >= stop_at:
            break
        carry += rate_at(cfg.stages, now - cfg.t0) * dt
        n = int(carry)
        carry -= n
        for _ in range(n):
            if len(tasks) >= cfg.max_inflight:
                cfg.throttled += 1
                continue
            t = asyncio.create_task(fire())
            tasks.add(t)
            t.add_done_callback(tasks.discard)
        await asyncio.sleep(dt)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def run(cfg: Config):
    """Orchestratore di un run: crea il driver, avvia la dashboard e l'engine giusto,
    e ritorna (lista risultati, durata reale)."""
    driver = make_driver(cfg)
    async with driver:
        results: list = []
        picker = make_picker(cfg.specs)
        cfg.t0 = time.perf_counter()
        stop_flag = asyncio.Event()
        dur = None if cfg.total is not None else total_duration(cfg.stages)
        dash = asyncio.create_task(dashboard(cfg, results, stop_flag, dur))

        if cfg.total is not None:
            budget = Budget(cfg.total)
            workers = [asyncio.create_task(count_worker(driver, cfg, budget, results, picker))
                       for _ in range(cfg.concurrency)]
            await asyncio.gather(*workers)
        elif cfg.model == "open":
            await engine_open(driver, cfg, results, picker)
        elif len(cfg.stages) == 1 and cfg.stages[0].start_target is None and cfg.ramp_up > 0:
            await engine_simple(driver, cfg, results, picker)
        else:
            await engine_closed(driver, cfg, results, picker)

        wall = time.perf_counter() - cfg.t0
        stop_flag.set()
        await dash
        return results, wall


# --------------------------------------------------------------------------- #
#  Analisi
# --------------------------------------------------------------------------- #
def percentile(sorted_vals: list, p: float) -> float:
    """Percentile p (0-100) di una lista gia' ordinata, con interpolazione lineare."""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * (p / 100.0)
    lo, hi = math.floor(k), math.ceil(k)
    if lo == hi:
        return sorted_vals[int(k)]
    return sorted_vals[lo] * (hi - k) + sorted_vals[hi] * (k - lo)


def _lat_block(latencies: list) -> dict:
    """Riassunto latenze (min/media/p50/p90/p95/p99/max) da una lista di ms."""
    lat = sorted(latencies)
    return {
        "min": round(lat[0], 2) if lat else 0,
        "mean": round(sum(lat) / len(lat), 2) if lat else 0,
        "p50": round(percentile(lat, 50), 2),
        "p90": round(percentile(lat, 90), 2),
        "p95": round(percentile(lat, 95), 2),
        "p99": round(percentile(lat, 99), 2),
        "max": round(lat[-1], 2) if lat else 0,
    }


def profile_desc(cfg: Config):
    """(etichetta_modello, picco, durata_totale|None, richieste_stimate|None)."""
    if cfg.total is not None:
        return ("concorrenza", cfg.concurrency, None, None)
    dur = total_duration(cfg.stages)
    if cfg.model == "open":
        peak = max(s.rps for s in cfg.stages)
        est = int(sum(s.rps * s.duration for s in cfg.stages))
        return ("richieste/secondo", peak, dur, est)
    peak = max(s.target for s in cfg.stages)
    return ("concorrenza", peak, dur, None)


def summarize(cfg: Config, results: list, wall: float) -> dict:
    """Aggrega i risultati in un riepilogo: throughput, latenze, status, errori,
    breakdown per endpoint e stato delle soglie SLO."""
    total = len(results)
    ok = [r for r in results if r.status is not None]
    failed = [r for r in results if r.status is None]
    statuses = Counter(r.status for r in ok)
    errors = Counter(r.error for r in failed)
    nbytes = sum(r.nbytes for r in results)
    label, peak, _, _ = profile_desc(cfg)
    err_rate = round(len(failed) / total * 100, 2) if total else 0.0

    s = {
        "target": cfg.target,
        "method": cfg.specs[0].method if len(cfg.specs) == 1 else "MIXED",
        "model": cfg.model if cfg.total is None else "closed",
        "engine": cfg.engine,
        "proxy": cfg.proxy,
        "profile": label,
        "peak": peak,
        "stages": len(cfg.stages),
        "endpoints": len(cfg.specs),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "wall_seconds": round(wall, 3),
        "requests_total": total,
        "requests_ok": len(ok),
        "requests_failed": len(failed),
        "error_rate_pct": err_rate,
        "throttled": cfg.throttled,
        "throughput_rps": round(total / wall, 2) if wall > 0 else 0,
        "data_bytes": nbytes,
        "latency_ms": _lat_block([r.latency_ms for r in ok]),
        "status_codes": {str(k): v for k, v in sorted(statuses.items())},
        "errors": dict(errors),
    }

    breached = []
    if cfg.max_error_rate is not None and err_rate > cfg.max_error_rate:
        breached.append(f"error-rate {err_rate}% > {cfg.max_error_rate}%")
    if cfg.max_p95 is not None and s["latency_ms"]["p95"] > cfg.max_p95:
        breached.append(f"p95 {s['latency_ms']['p95']}ms > {cfg.max_p95}ms")
    s["slo_breached"] = breached

    if len(cfg.specs) > 1:
        groups: dict = {}
        for r in results:
            groups.setdefault(r.label, []).append(r)
        ep = {}
        for lbl, rs in groups.items():
            ok_rs = [x for x in rs if x.status is not None]
            lat = sorted(x.latency_ms for x in ok_rs)
            ep[lbl] = {
                "count": len(rs),
                "failed": len(rs) - len(ok_rs),
                "mean_ms": round(sum(lat) / len(lat), 2) if lat else 0,
                "p95_ms": round(percentile(lat, 95), 2),
            }
        s["by_endpoint"] = ep
    return s


def timeline(results: list, wall: float) -> dict:
    """Serie temporali al secondo (req/s, errori/s, latenza p50/p95) per i grafici."""
    buckets = max(int(math.ceil(wall)), 1)
    rps = [0] * buckets
    errs = [0] * buckets
    lat_bucket: list = [[] for _ in range(buckets)]
    for r in results:
        i = min(max(int(r.t), 0), buckets - 1)
        rps[i] += 1
        if r.status is None:
            errs[i] += 1
        else:
            lat_bucket[i].append(r.latency_ms)
    p50 = [round(percentile(sorted(b), 50), 2) if b else 0 for b in lat_bucket]
    p95 = [round(percentile(sorted(b), 95), 2) if b else 0 for b in lat_bucket]
    return {
        "seconds": list(range(buckets)),
        "rps": rps,
        "errors": errs,
        "latency_p50_ms": p50,
        "latency_p95_ms": p95,
    }


def latency_histogram(results: list, bins: int = 24) -> dict:
    """Istogramma della distribuzione delle latenze (conteggi per bin), per il report HTML."""
    lat = [r.latency_ms for r in results if r.status is not None]
    if not lat:
        return {"edges": [], "counts": [], "lo": 0, "hi": 0}
    lo, hi = min(lat), max(lat)
    if hi <= lo:
        hi = lo + 1.0
    width = (hi - lo) / bins
    counts = [0] * bins
    for v in lat:
        idx = min(int((v - lo) / width), bins - 1)
        counts[idx] += 1
    return {"counts": counts, "lo": round(lo, 1), "hi": round(hi, 1)}


# --------------------------------------------------------------------------- #
#  Dashboard live
# --------------------------------------------------------------------------- #
SPARK = "▁▂▃▄▅▆▇█"


def _sparkline(vals: list, width: int = 26) -> str:
    """Mini grafico a blocchi unicode dei valori recenti, per la dashboard live."""
    vals = vals[-width:]
    if not vals:
        return ""
    vmax = max(vals) or 1
    out = []
    for v in vals:
        idx = int((v / vmax) * (len(SPARK) - 1) + 0.5)
        out.append(SPARK[max(0, min(idx, len(SPARK) - 1))])
    return "".join(out)


def _bar(pct: float, cells: int = 9) -> str:
    """Barra testuale piena/vuota per una percentuale (es. salute server)."""
    filled = max(0, min(int(round(pct / 100 * cells)), cells))
    return "█" * filled + "░" * (cells - filled)


def _hcount(n: int) -> str:
    """Conteggio compatto per la dashboard (1.2k, 3.40M)."""
    if n < 1000:
        return str(n)
    if n < 1_000_000:
        return f"{n / 1000:.1f}k"
    return f"{n / 1e6:.2f}M"


def _recent_health(results: list, elapsed: float, window: float = 2.0):
    """Quota di richieste onorate (non-5xx, non fallite) negli ultimi `window` s."""
    cutoff = elapsed - window
    ok = tot = 0
    for r in reversed(results):
        if r.t < cutoff:
            break
        tot += 1
        if r.status is not None and r.status < 500:
            ok += 1
    if not tot:
        return None
    return ok / tot * 100.0


def _health_color(pct):
    """Colore della salute server: verde >=99%, giallo >=90%, rosso sotto."""
    if pct is None:
        return GREY
    if pct >= 99:
        return GREEN
    if pct >= 90:
        return YELLOW
    return RED


def _level_line(cfg: Config, results: list, elapsed: float, dur) -> str:
    """Riga di stato della dashboard: stadio corrente e livello (utenti o req/s)."""
    if cfg.total is not None:
        return f"{cfg.concurrency} utenti · {len(results)}/{cfg.total} req"
    si = stage_index(cfg.stages, elapsed)
    if cfg.model == "open":
        lvl = rate_at(cfg.stages, min(elapsed, dur - 1e-6)) if dur else 0
        return f"stadio {si}/{len(cfg.stages)} · target {lvl:g} req/s"
    lvl = level_at(cfg.stages, min(elapsed, dur - 1e-6)) if dur else 0
    return f"stadio {si}/{len(cfg.stages)} · {lvl} utenti"


async def dashboard(cfg: Config, results: list, stop_flag: asyncio.Event, dur):
    """Dashboard live nel terminale (sparkline del carico, salute server, latenza,
    status); fuori dal TTY ripiega su una riga singola. Gira finche' stop_flag e' set."""
    tty = sys.stdout.isatty()
    last_done = 0
    printed = 0
    interval = 0.4
    rps_hist: list = []
    while True:
        finished = False
        try:
            await asyncio.wait_for(stop_flag.wait(), timeout=interval)
            finished = True
        except asyncio.TimeoutError:
            pass
        done = len(results)
        elapsed = time.perf_counter() - cfg.t0
        inst = (done - last_done) / interval
        last_done = done
        rps_hist.append(inst)
        lat = [r.latency_ms for r in results if r.status is not None]
        fail = sum(1 for r in results if r.status is None)
        mean = sum(lat) / len(lat) if lat else 0
        p95 = percentile(sorted(lat), 95) if lat else 0
        statuses = Counter(r.status for r in results if r.status is not None)
        top = "  ".join(f"{k}×{v}" for k, v in sorted(statuses.items())[:5]) or "-"
        when = f"{elapsed:4.1f}/{dur:g}s" if dur else f"{elapsed:4.1f}s"
        health = _recent_health(results, elapsed)
        hcol = _health_color(health)
        hstr = f"{health:.0f}%" if health is not None else "--%"
        if tty:
            block = [
                f"  {CYAN}{BOLD}Fluctus{RESET} · {cfg.target}",
                f"  {_level_line(cfg, results, elapsed, dur)} · {when}",
                f"  load   {CYAN}{_sparkline(rps_hist)}{RESET}  ~{inst:.0f}/s",
                f"  salute {hcol}{_bar(health if health is not None else 0)} {hstr}{RESET}"
                f"   ·   req {_hcount(done)}   ·   err {(RED if fail else '')}{fail}{RESET}",
                f"  {DIM}lat ~{mean:.1f}ms · p95 ~{p95:.1f}ms · {top}{RESET}",
            ]
            if printed:
                sys.stdout.write(f"\033[{printed}A")
            for ln in block:
                sys.stdout.write("\r\033[K" + ln + "\n")
            printed = len(block)
            sys.stdout.flush()
        else:
            sys.stdout.write(
                f"\r  {elapsed:5.1f}s | {_level_line(cfg, results, elapsed, dur)} | "
                f"req {done} | ~{inst:.0f} rps | salute {hstr} | err {fail}   "
            )
            sys.stdout.flush()
        if finished:
            break
    if tty and printed:
        sys.stdout.write(f"\033[{printed}A")
        for _ in range(printed):
            sys.stdout.write("\r\033[K\n")
        sys.stdout.write(f"\033[{printed}A")
        sys.stdout.flush()
    elif not tty:
        sys.stdout.write("\r" + " " * 90 + "\r")
        sys.stdout.flush()


# --------------------------------------------------------------------------- #
#  Output console
# --------------------------------------------------------------------------- #
def human_bytes(n: int) -> str:
    """Byte in forma leggibile (B/KB/MB/GB)."""
    x = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if x < 1024 or unit == "GB":
            return f"{x:.1f} {unit}"
        x /= 1024
    return f"{x:.1f} GB"


def _fmt(v: float) -> str:
    """Numero senza decimali se intero, altrimenti con uno (per le etichette dei grafici)."""
    return f"{v:.0f}" if v == int(v) else f"{v:.1f}"


def print_report(s: dict) -> None:
    """Stampa il report finale sul terminale (profilo, latenze, status, errori,
    per-endpoint, soglie SLO)."""
    L = s["latency_ms"]
    line = "=" * 60
    print()
    print(CYAN + line + RESET)
    print(f"  {BOLD}Fluctus{RESET}  ·  {s['target']}")
    print(CYAN + line + RESET)
    peak_u = "req/s" if s["model"] == "open" else "utenti"
    print(f"  Motore / profilo      {s.get('engine', 'http')} · {s['model']} · "
          f"picco {s['peak']} {peak_u} · {s['stages'] or 1} stadio/i")
    if s.get("proxy"):
        print(f"  Proxy                 {s['proxy']}")
    print(f"  Metodo / endpoint     {s['method']}  ({s['endpoints']})")
    print(f"  Durata reale          {s['wall_seconds']} s")
    print(f"  Richieste totali      {BOLD}{s['requests_total']}{RESET}")
    fc = RED if s["requests_failed"] else GREEN
    print(f"  Riuscite / fallite    {GREEN}{s['requests_ok']}{RESET} / {fc}{s['requests_failed']}{RESET}"
          f"  ({s['error_rate_pct']}% errori)")
    if s["throttled"]:
        print(f"  {YELLOW}In volo limitato{RESET}      {s['throttled']} richieste non partite (cap in-flight)")
    print(f"  Throughput            {BOLD}{s['throughput_rps']}{RESET} req/s")
    print(f"  Dati trasferiti       {human_bytes(s['data_bytes'])}")
    print("  " + "-" * 58)
    print(f"  {BOLD}Latenza (ms){RESET}")
    print(f"    min {L['min']}   media {L['mean']}   max {L['max']}")
    print(f"    p50 {L['p50']}   p90 {L['p90']}   p95 {YELLOW}{L['p95']}{RESET}   p99 {YELLOW}{L['p99']}{RESET}")
    print("  " + "-" * 58)
    print(f"  {BOLD}Status code{RESET}")
    for code, n in s["status_codes"].items():
        col = GREEN if code.startswith("2") else (YELLOW if code.startswith("3") else RED)
        print(f"    {col}{code}{RESET}  x{n}")
    if s["errors"]:
        print(f"  {BOLD}Errori{RESET}")
        for err, n in s["errors"].items():
            print(f"    {RED}{err}{RESET}  x{n}")
    if s.get("by_endpoint"):
        print("  " + "-" * 58)
        print(f"  {BOLD}Per endpoint{RESET}")
        print(f"    {'endpoint':<30}{'n':>7}{'fail':>6}{'media ms':>12}{'p95 ms':>12}")
        for lbl, d in s["by_endpoint"].items():
            name = lbl if len(lbl) <= 29 else lbl[:26] + "..."
            print(f"    {name:<30}{d['count']:>7}{d['failed']:>6}{d['mean_ms']:>12.2f}{d['p95_ms']:>12.2f}")
    if s["slo_breached"]:
        print("  " + "-" * 58)
        print(f"  {RED}{BOLD}SLO SFORATE{RESET}")
        for b in s["slo_breached"]:
            print(f"    {RED}✗ {b}{RESET}")
    print(CYAN + line + RESET)


# --------------------------------------------------------------------------- #
#  Output HTML
# --------------------------------------------------------------------------- #
def esc(x) -> str:
    """Escape HTML per i testi inseriti nel report."""
    return _html.escape(str(x))


def _line_svg(title: str, series: list, colors: list, xs: list, names=None) -> str:
    """Grafico a linee SVG (throughput o latenza nel tempo) per il report HTML."""
    W, H, pad = 600, 220, 42
    allv = [v for ser in series for v in ser]
    vmax = max(allv) if allv else 1
    vmax = vmax or 1

    def pts(vals):
        n = len(vals)
        if n == 0:
            return ""
        if n == 1:
            y = H - pad - (vals[0] / vmax) * (H - 2 * pad)
            return f"{pad},{y:.1f} {W - pad},{y:.1f}"
        out = []
        for i, v in enumerate(vals):
            x = pad + (W - 2 * pad) * (i / (n - 1))
            y = H - pad - (v / vmax) * (H - 2 * pad)
            out.append(f"{x:.1f},{y:.1f}")
        return " ".join(out)

    lines = "".join(
        f'<polyline fill="none" stroke="{c}" stroke-width="2.5" '
        f'stroke-linejoin="round" points="{pts(ser)}"/>'
        for ser, c in zip(series, colors)
    )
    y0, ytop = H - pad, pad
    grid = (
        f'<line x1="{pad}" y1="{y0}" x2="{W - pad}" y2="{y0}" stroke="#2a2f3a"/>'
        f'<line x1="{pad}" y1="{ytop}" x2="{W - pad}" y2="{ytop}" '
        f'stroke="#20242e" stroke-dasharray="3 4"/>'
    )
    labels = (
        f'<text x="8" y="{y0 + 4}" fill="#8a93a6" font-size="11">0</text>'
        f'<text x="8" y="{ytop + 10}" fill="#8a93a6" font-size="11">{_fmt(vmax)}</text>'
        f'<text x="{pad}" y="{H - 14}" fill="#8a93a6" font-size="11">0s</text>'
        f'<text x="{W - pad - 20}" y="{H - 14}" fill="#8a93a6" font-size="11">{xs[-1] if xs else 0}s</text>'
    )
    legend = ""
    if names:
        lx = pad + 6
        for nm, c in zip(names, colors):
            legend += (f'<rect x="{lx}" y="{ytop - 2}" width="10" height="10" fill="{c}" rx="2"/>'
                       f'<text x="{lx + 14}" y="{ytop + 7}" fill="#c6ccd8" font-size="11">{esc(nm)}</text>')
            lx += 20 + len(nm) * 7
    return (
        f'<div class="chart"><h3>{esc(title)}</h3>'
        f'<svg viewBox="0 0 {W} {H}" width="100%" preserveAspectRatio="xMidYMid meet">'
        f"{grid}{lines}{labels}{legend}</svg></div>"
    )


def _hist_svg(title: str, hist: dict) -> str:
    """Istogramma SVG delle latenze per il report HTML."""
    W, H, pad = 600, 220, 42
    counts = hist.get("counts", [])
    inner = f'<svg viewBox="0 0 {W} {H}" width="100%" preserveAspectRatio="xMidYMid meet">'
    if counts:
        vmax = max(counts) or 1
        n = len(counts)
        bw = (W - 2 * pad) / n
        bars = ""
        for i, cnt in enumerate(counts):
            h = (cnt / vmax) * (H - 2 * pad)
            x = pad + i * bw
            y = H - pad - h
            bars += f'<rect x="{x:.1f}" y="{y:.1f}" width="{bw * 0.82:.1f}" height="{h:.1f}" fill="#9b7cff" rx="1"/>'
        axis = (f'<line x1="{pad}" y1="{H - pad}" x2="{W - pad}" y2="{H - pad}" stroke="#2a2f3a"/>'
                f'<text x="{pad}" y="{H - 14}" fill="#8a93a6" font-size="11">{hist["lo"]}ms</text>'
                f'<text x="{W - pad - 34}" y="{H - 14}" fill="#8a93a6" font-size="11">{hist["hi"]}ms</text>'
                f'<text x="8" y="{pad + 10}" fill="#8a93a6" font-size="11">{vmax}</text>')
        inner += bars + axis
    inner += "</svg>"
    return f'<div class="chart"><h3>{esc(title)}</h3>{inner}</div>'


def write_html(path: str, cfg: Config, s: dict, tl: dict, hist: dict) -> None:
    """Scrive il report HTML autoconsistente (tile, 4 grafici, tabelle, banner SLO)."""
    L = s["latency_ms"]
    peak_u = "req/s" if s["model"] == "open" else "utenti"
    c1 = _line_svg("Throughput (req/s)", [tl["rps"]], ["#4f8cff"], tl["seconds"])
    c2 = _line_svg("Latenza (ms) nel tempo", [tl["latency_p50_ms"], tl["latency_p95_ms"]],
                   ["#39c17e", "#ff8a4f"], tl["seconds"], names=["p50", "p95"])
    c3 = _hist_svg("Distribuzione latenze", hist)
    c4 = _line_svg("Errori/sec (salute server)", [tl["errors"]], ["#ff5d6c"], tl["seconds"])

    tiles_data = [
        ("Richieste", f"{s['requests_total']}"),
        ("Throughput", f"{s['throughput_rps']} <small>req/s</small>"),
        ("Error-rate", f"{s['error_rate_pct']} <small>%</small>"),
        ("Latenza p95", f"{L['p95']} <small>ms</small>"),
        ("Latenza p99", f"{L['p99']} <small>ms</small>"),
        ("Picco", f"{s['peak']} <small>{peak_u}</small>"),
    ]
    tiles = "".join(
        f'<div class="tile"><span class="k">{esc(k)}</span><span class="v">{v}</span></div>'
        for k, v in tiles_data
    )

    status_rows = "".join(
        f"<tr><td>{esc(code)}</td><td>{n}</td></tr>" for code, n in s["status_codes"].items()
    ) or '<tr><td colspan="2" class="muted">-</td></tr>'
    error_rows = "".join(
        f"<tr><td>{esc(err)}</td><td>{n}</td></tr>" for err, n in s["errors"].items()
    ) or '<tr><td colspan="2" class="muted">nessuno</td></tr>'

    endpoint_block = ""
    if s.get("by_endpoint"):
        rows = "".join(
            f"<tr><td>{esc(lbl)}</td><td>{d['count']}</td><td>{d['failed']}</td>"
            f"<td>{d['mean_ms']}</td><td>{d['p95_ms']}</td></tr>"
            for lbl, d in s["by_endpoint"].items()
        )
        endpoint_block = ('<h2>Per endpoint</h2><table class="lat">'
                          "<tr><th>Endpoint</th><th>n</th><th>fail</th><th>media ms</th><th>p95 ms</th></tr>"
                          f"{rows}</table>")

    slo_block = ""
    if s["slo_breached"]:
        items = "".join(f"<li>{esc(b)}</li>" for b in s["slo_breached"])
        slo_block = f'<div class="slo">⚠ SLO sforate<ul>{items}</ul></div>'

    html = f"""<!doctype html>
<html lang="it">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Fluctus - {esc(s['target'])}</title>
<style>
  :root {{ color-scheme: dark; }}
  * {{ box-sizing: border-box; }}
  body {{ margin:0; background:#0e1116; color:#e6e9ef;
         font:15px/1.5 -apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif; }}
  .wrap {{ max-width:900px; margin:0 auto; padding:32px 20px 64px; }}
  h1 {{ font-size:20px; margin:0 0 2px; }}
  h2 {{ font-size:14px; color:#c6ccd8; margin:24px 0 10px; }}
  .sub {{ color:#8a93a6; font-size:13px; margin-bottom:24px; word-break:break-all; }}
  .grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(130px,1fr)); gap:12px; margin-bottom:28px; }}
  .tile {{ background:#161a22; border:1px solid #232834; border-radius:12px; padding:14px 16px; }}
  .tile .k {{ display:block; color:#8a93a6; font-size:12px; margin-bottom:6px; }}
  .tile .v {{ display:block; font-size:22px; font-weight:600; }}
  .tile small {{ color:#8a93a6; font-size:12px; font-weight:400; }}
  .charts {{ display:grid; grid-template-columns:1fr 1fr; gap:16px; margin-bottom:8px; }}
  @media (max-width:620px) {{ .charts {{ grid-template-columns:1fr; }} }}
  .chart {{ background:#161a22; border:1px solid #232834; border-radius:12px; padding:16px; }}
  .chart h3 {{ margin:0 0 8px; font-size:13px; color:#c6ccd8; font-weight:600; }}
  table {{ width:100%; border-collapse:collapse; background:#161a22; border:1px solid #232834;
           border-radius:12px; overflow:hidden; margin-bottom:16px; }}
  th,td {{ text-align:left; padding:9px 14px; border-bottom:1px solid #232834; font-size:14px; }}
  th {{ color:#8a93a6; font-weight:600; font-size:12px; text-transform:uppercase; letter-spacing:.04em; }}
  tr:last-child td {{ border-bottom:none; }}
  .muted {{ color:#6b7483; }}
  .cols {{ display:grid; grid-template-columns:1fr 1fr; gap:16px; }}
  @media (max-width:620px) {{ .cols {{ grid-template-columns:1fr; }} }}
  .slo {{ background:#2a1416; border:1px solid #5b2327; color:#ff9aa2; border-radius:12px;
          padding:12px 16px; margin:8px 0 20px; font-size:14px; }}
  .slo ul {{ margin:6px 0 0; padding-left:20px; }}
  .foot {{ color:#6b7483; font-size:12px; margin-top:8px; }}
  .lat {{ font-variant-numeric:tabular-nums; }}
</style>
</head>
<body>
  <div class="wrap">
    <h1>Fluctus</h1>
    <div class="sub">{esc(s['method'])} {esc(s['target'])} · modello {esc(s['model'])} ·
      picco {s['peak']} {peak_u} · {s['stages'] or 1} stadio/i · {s['endpoints']} endpoint ·
      {s['wall_seconds']}s · {esc(s['timestamp_utc'])}</div>

    {slo_block}
    <div class="grid">{tiles}</div>
    <div class="charts">{c1}{c2}{c3}{c4}</div>

    <div class="cols">
      <table class="lat">
        <tr><th>Latenza</th><th>ms</th></tr>
        <tr><td>min</td><td>{L['min']}</td></tr>
        <tr><td>media</td><td>{L['mean']}</td></tr>
        <tr><td>p50</td><td>{L['p50']}</td></tr>
        <tr><td>p90</td><td>{L['p90']}</td></tr>
        <tr><td>p95</td><td>{L['p95']}</td></tr>
        <tr><td>p99</td><td>{L['p99']}</td></tr>
        <tr><td>max</td><td>{L['max']}</td></tr>
      </table>
      <div>
        <table><tr><th>Status</th><th>n</th></tr>{status_rows}</table>
        <table><tr><th>Errori</th><th>n</th></tr>{error_rows}</table>
      </div>
    </div>
    {endpoint_block}
    <div class="foot">Generato da Fluctus v{VERSION} · usa solo su servizi autorizzati.</div>
  </div>
</body>
</html>"""
    with open(path, "w", encoding="utf-8") as f:
        f.write(html)


# --------------------------------------------------------------------------- #
#  Audit log
# --------------------------------------------------------------------------- #
def write_audit(path: str, cfg: Config, s: dict) -> None:
    """Appende una riga JSON all'audit log: target, profilo, error-rate, p95/p99, SLO."""
    rec = {
        "ts": s["timestamp_utc"],
        "target": s["target"],
        "model": s["model"],
        "proxy": s.get("proxy"),
        "profile": s["profile"],
        "peak": s["peak"],
        "stages": s["stages"],
        "wall_seconds": s["wall_seconds"],
        "requests": s["requests_total"],
        "ok": s["requests_ok"],
        "failed": s["requests_failed"],
        "error_rate_pct": s["error_rate_pct"],
        "p95_ms": s["latency_ms"]["p95"],
        "p99_ms": s["latency_ms"]["p99"],
        "throughput_rps": s["throughput_rps"],
        "max_error_rate": cfg.max_error_rate,
        "max_p95": cfg.max_p95,
        "slo_breached": s["slo_breached"],
    }
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


# --------------------------------------------------------------------------- #
#  Scenari
# --------------------------------------------------------------------------- #
def _path_of(url: str) -> str:
    """Percorso + query di un URL (usato per le etichette degli endpoint)."""
    sp = urlsplit(url)
    return (sp.path or "/") + (("?" + sp.query) if sp.query else "")


def _encode_body(body) -> bytes | None:
    """Codifica un body (dict/list -> JSON, altrimenti stringa) in byte."""
    if body is None:
        return None
    if isinstance(body, (dict, list)):
        return json.dumps(body).encode("utf-8")
    return str(body).encode("utf-8")


def load_scenario(path: str):
    """Carica uno scenario JSON (endpoint pesati + stadi opzionali). Ritorna (specs, target, stadi)."""
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    base = (data.get("base_url") or "").rstrip("/")
    specs = []
    for item in data.get("requests", []):
        url = item.get("url")
        if not url:
            url = (base + item.get("path", "/")) if base else item.get("path", "/")
        method = str(item.get("method", "GET")).upper()
        headers = item.get("headers") or {}
        body = _encode_body(item.get("body"))
        weight = float(item.get("weight", 1))
        label = item.get("label") or f"{method} {_path_of(url)}"
        specs.append(ReqSpec(method, url, headers, body, weight, label))
    if not specs:
        raise ValueError("scenario senza richieste ('requests' vuoto)")

    stages = []
    for st in data.get("stages", []) or []:
        dur = float(st["duration"])
        if dur <= 0:
            raise ValueError("ogni stadio deve avere 'duration' > 0")
        tgt = st.get("target")
        rps = st.get("rps")
        stages.append(Stage(dur, int(tgt) if tgt is not None else None,
                            float(rps) if rps is not None else None))
    return specs, (base or specs[0].url), stages


_HTTP_METHODS = {"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"}


def load_requests_file(path: str, base_url: str = ""):
    """Carica un file di path/richieste: una richiesta per riga.
    Formato:  [METODO] percorso-o-URL [body]   (METODO opzionale, default GET).
    Righe vuote o che iniziano con '#' sono ignorate. I percorsi si uniscono
    all'URL base; una riga con URL completo (http...) e' usata cosi' com'e'."""
    base = (base_url or "").rstrip("/")
    specs = []
    with open(path, encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            method = "GET"
            rest = line
            head = line.split(None, 1)
            if head and head[0].upper() in _HTTP_METHODS:
                method = head[0].upper()
                rest = head[1] if len(head) > 1 else ""
            seg = rest.split(None, 1)
            target = seg[0] if seg else "/"
            body_s = seg[1].strip() if len(seg) > 1 else None
            url = target if "://" in target else ((base + target) if base else target)
            body = body_s.encode("utf-8") if body_s else None
            specs.append(ReqSpec(method, url, {}, body, 1.0, f"{method} {_path_of(url)}"))
    if not specs:
        raise ValueError("file vuoto (nessuna richiesta valida)")
    return specs


def _valid_proxy(url: str) -> bool:
    """True se la stringa e' un proxy valido (schema http/https/socks5 + host)."""
    sp = urlsplit(url)
    return sp.scheme in ("http", "https", "socks5", "socks5h") and bool(sp.hostname)


def load_proxy_file(path: str) -> str:
    """Carica UN SOLO proxy da file. Fluctus rifiuta la rotazione multi-proxy:
    usare molti IP serve ad aggirare rate-limit e blocchi, non e' un test pulito."""
    entries = []
    with open(path, encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            entries.append(line)
    if not entries:
        raise ValueError("nessun proxy nel file")
    if len(entries) > 1:
        raise ValueError(f"consentito un solo proxy, trovati {len(entries)}: "
                         "Fluctus non ruota i proxy (la rotazione multi-IP aggira i blocchi)")
    if not _valid_proxy(entries[0]):
        raise ValueError(f"proxy non valido: {entries[0]!r} (usa schema://host:porta)")
    return entries[0]


EXAMPLE_SCENARIO = {
    "base_url": "https://tuosito.it",
    "stages": [
        {"duration": 15, "target": 10},
        {"duration": 30, "target": 50},
        {"duration": 15, "target": 100},
    ],
    "requests": [
        {"method": "GET", "path": "/", "weight": 5, "label": "home"},
        {"method": "GET", "path": "/api/products", "weight": 3},
        {"method": "GET", "path": "/search?q=test", "weight": 2},
        {
            "method": "POST", "path": "/api/login", "weight": 1,
            "headers": {"Content-Type": "application/json"},
            "body": {"user": "demo", "pass": "demo"},
        },
    ],
}


# --------------------------------------------------------------------------- #
#  User-Agent: pool, rotazione e auto-aggiornamento
# --------------------------------------------------------------------------- #
UA_CACHE = Path.home() / ".fluctus" / "useragents.json"
UA_MAX_AGE_DAYS = 30
UA_FALLBACK_DATE = "2026-12"

# Pool di fallback curato: sempre disponibile, anche offline.
UA_FALLBACK = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) Gecko/20100101 Firefox/133.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:133.0) Gecko/20100101 Firefox/133.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Safari/605.1.15",
]

# Accept coerenti con la famiglia di browser dell'UA scelto.
# Niente Accept-Encoding (lo gestisce httpx, che decomprime da solo) ne'
# Accept-Charset (obsoleto: i browser non lo inviano piu').
CHROME_ACCEPT = ("text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,"
                 "image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7")
FIREFOX_ACCEPT = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
SAFARI_ACCEPT = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
ACCEPT_LANGS = [
    "en-US,en;q=0.9", "en-GB,en;q=0.9", "en-US,en;q=0.5",
    "it-IT,it;q=0.9,en-US;q=0.8,en;q=0.7", "fr-FR,fr;q=0.9,en;q=0.8", "de-DE,de;q=0.9,en;q=0.8",
]


def accept_for_ua(ua: str, langs: list) -> dict:
    """Accept coerente con la famiglia di browser dell'UA; Accept-Language a rotazione."""
    u = (ua or "").lower()
    if "firefox" in u:
        acc = FIREFOX_ACCEPT
    elif ("safari" in u and "chrome" not in u and "edg/" not in u) or "iphone" in u or "ipad" in u:
        acc = SAFARI_ACCEPT
    else:  # chrome, edge, android chrome, default
        acc = CHROME_ACCEPT
    return {"Accept": acc, "Accept-Language": random.choice(langs) if langs else "en-US,en;q=0.9"}

# Sorgenti ufficiali (first-party) per le versioni correnti dei browser.
UA_SRC_CHROME = "https://versionhistory.googleapis.com/v1/chrome/platforms/win/channels/stable/versions"
UA_SRC_FIREFOX = "https://product-details.mozilla.org/1.0/firefox_versions.json"


def _has_ua(headers: dict) -> bool:
    """True se gli header contengono gia' uno User-Agent esplicito."""
    return any(k.lower() == "user-agent" for k in headers)


def _fetch_browser_versions(timeout: float = 5.0):
    """Scarica le versioni correnti di Chrome e Firefox dalle API ufficiali (best-effort)."""
    chrome = firefox = None
    try:
        chrome = httpx.get(UA_SRC_CHROME, timeout=timeout).json()["versions"][0]["version"]
    except Exception:
        pass
    try:
        firefox = httpx.get(UA_SRC_FIREFOX, timeout=timeout).json().get("LATEST_FIREFOX_VERSION")
    except Exception:
        pass
    return chrome, firefox


def _refresh_ua_cache(source=None, timeout: float = 5.0):
    """Aggiorna il pool UA da sorgente ufficiale (o da `source` custom). Best-effort."""
    uas = []
    src = "chrome+firefox version API"
    if source:
        try:
            r = httpx.get(source, timeout=timeout)
            r.raise_for_status()
            txt = r.text
            try:
                parsed = json.loads(txt)
                uas = parsed if isinstance(parsed, list) else []
            except ValueError:
                uas = [l.strip() for l in txt.splitlines()
                       if l.strip() and not l.startswith(("#", "<"))]
            uas = [u for u in uas if isinstance(u, str) and u and not u.startswith("<")]
            src = source
        except Exception:
            return None
    else:
        chrome, firefox = _fetch_browser_versions(timeout)
        if not chrome and not firefox:
            return None
        if chrome:
            uas += [
                f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{chrome} Safari/537.36",
                f"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{chrome} Safari/537.36",
                f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{chrome} Safari/537.36 Edg/{chrome}",
                f"Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{chrome} Mobile Safari/537.36",
            ]
        if firefox:
            uas += [
                f"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:{firefox}) Gecko/20100101 Firefox/{firefox}",
                f"Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:{firefox}) Gecko/20100101 Firefox/{firefox}",
            ]
        uas += [u for u in UA_FALLBACK if "iPhone" in u][:1]

    uas = list(dict.fromkeys(uas))
    if not uas:
        return None
    data = {"updated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "source": src, "uas": uas}
    try:
        UA_CACHE.parent.mkdir(parents=True, exist_ok=True)
        UA_CACHE.write_text(json.dumps(data, indent=2), encoding="utf-8")
    except OSError:
        pass
    return data


def load_ua_pool(mode="rotate", ua_file=None, source=None, auto_update=True, force_update=False):
    """Ritorna (pool, nota). mode: 'rotate' | 'off' | '<stringa UA fissa>'."""
    if mode == "off":
        return [], ""
    if ua_file:
        try:
            with open(ua_file, encoding="utf-8") as f:
                lines = [l.strip() for l in f if l.strip() and not l.startswith("#")]
            return (lines or UA_FALLBACK), ("" if lines else "file UA vuoto: uso il pool integrato")
        except OSError as e:
            return UA_FALLBACK, f"file UA illeggibile ({e.strerror}): uso il pool integrato"
    if mode != "rotate":
        return [mode], ""  # UA fisso

    cache = None
    if UA_CACHE.exists():
        try:
            cache = json.loads(UA_CACHE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            cache = None
    stale = True
    if cache:
        try:
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(cache["updated"])).days
            stale = age >= UA_MAX_AGE_DAYS
        except Exception:
            stale = True

    if auto_update and (force_update or stale):
        fresh = _refresh_ua_cache(source)
        if fresh:
            return fresh["uas"], f"UA aggiornati ({fresh['updated'][:10]}, {len(fresh['uas'])} UA)"
        if cache and cache.get("uas"):
            return cache["uas"], f"auto-update UA non riuscito: uso la cache del {cache['updated'][:10]}"
        return UA_FALLBACK, f"auto-update UA non riuscito: uso il pool integrato ({UA_FALLBACK_DATE})"
    if cache and cache.get("uas"):
        return cache["uas"], ""
    return UA_FALLBACK, (f"pool UA integrato ({UA_FALLBACK_DATE})" if stale else "")


def _menu_ua():
    """Prompt del menu per la modalita' User-Agent (rotazione/fisso/off). Ritorna (pool, nota)."""
    q = ask("User-Agent: (r)otazione realistica / (f)isso / (o)ff", "r").lower()
    if q.startswith("f"):
        return load_ua_pool(ask("Stringa User-Agent", "") or "rotate")
    if q.startswith("o"):
        return load_ua_pool("off")
    return load_ua_pool("rotate")


# --------------------------------------------------------------------------- #
#  Conferma pre-run + esecuzione
# --------------------------------------------------------------------------- #
def preview_text(cfg: Config) -> str:
    """Riga di anteprima del profilo (modello, picco, durata, richieste stimate)."""
    label, peak, dur, est = profile_desc(cfg)
    unit = "req/s" if cfg.model == "open" and cfg.total is None else "utenti"
    if cfg.total is not None:
        return f"modello concorrenza · {cfg.concurrency} utenti · {cfg.total} richieste totali"
    base = f"modello {cfg.model} · {len(cfg.stages)} stadio/i · picco {peak:g} {unit} · durata {dur:g}s"
    if est is not None:
        base += f" · ~{est} richieste stimate"
    return base


def confirm_run(cfg: Config, assume_yes: bool) -> bool:
    """Mostra il picco previsto e chiede conferma prima dell'avvio (salta in
    non-interattivo o con --yes). E' la 'protezione del quanto'."""
    print(f"  {BOLD}Profilo:{RESET} {preview_text(cfg)}")
    if assume_yes or not sys.stdin.isatty():
        return True
    try:
        ans = input(f"  {YELLOW}Confermi l'avvio? [s/N]{RESET} ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        print()
        return False
    return ans.startswith("s")


def execute(cfg: Config, json_path=None, html_path=None, audit_path=None, assume_yes=False):
    """Conferma, esegue il run, stampa il report e salva JSON/HTML/audit se richiesti.
    Ritorna (summary, timeline, histogram) o None se annullato/errore."""
    if not confirm_run(cfg, assume_yes):
        print(f"  {DIM}annullato.{RESET}")
        return None
    print(f"  {GREEN}Fluctus{RESET} -> {cfg.target}")
    if cfg.engine == "raw" and cfg.proxy:
        print(f"  {YELLOW}Il motore raw va diretto: proxy ignorato.{RESET}")
    try:
        results, wall = asyncio.run(run(cfg))
    except KeyboardInterrupt:
        print("\n  interrotto.")
        return None
    except Exception as e:  # es. motore non disponibile / avvio browser fallito
        print(f"  {RED}Errore nel motore '{cfg.engine}': {e}{RESET}")
        return None
    summary = summarize(cfg, results, wall)
    tl = timeline(results, wall)
    hist = latency_histogram(results)
    print_report(summary)
    if json_path:
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump({"summary": summary, "timeline": tl, "histogram": hist}, f, indent=2, ensure_ascii=False)
        print(f"  Report JSON -> {json_path}")
    if html_path:
        write_html(html_path, cfg, summary, tl, hist)
        print(f"  Report HTML -> {html_path}")
    if audit_path:
        write_audit(audit_path, cfg, summary)
        print(f"  {DIM}Audit -> {audit_path}{RESET}")
    return summary, tl, hist


# --------------------------------------------------------------------------- #
#  Menu interattivo
# --------------------------------------------------------------------------- #
def banner():
    """Stampa il banner ASCII di Fluctus."""
    W = 46
    title = "   F L U C T U S   ·  v" + VERSION
    sub = "   load tester HTTP asincrono"
    bar = "─" * W

    def row(t: str) -> str:
        return f"  │{t}{' ' * (W - len(t))}│"

    print(CYAN + BOLD)
    print(f"  ╭{bar}╮")
    print(row(title))
    print(row(sub))
    print(f"  ╰{bar}╯" + RESET)
    print(f"  {DIM}misura quanto regge un servizio · non lo abbatte{RESET}")
    print(f"  {GREY}usa solo su sistemi tuoi o autorizzati{RESET}\n")


def ask(prompt: str, default=None) -> str:
    """Prompt interattivo con valore di default; ritorna la risposta o il default."""
    suffix = f" {GREY}[{default}]{RESET}" if default not in (None, "") else ""
    try:
        val = input(f"  {GREEN}>{RESET} {prompt}{suffix}: ").strip()
    except (EOFError, KeyboardInterrupt):
        print()
        return default if default is not None else ""
    return val or (default if default is not None else "")


def _ask_save(cfg, summary, tl, hist):
    """Chiede, a fine run nel menu, se salvare il report in HTML e/o JSON."""
    if ask("Salvare report HTML? (s/N)", "N").lower().startswith("s"):
        p = ask("Percorso file HTML", "report.html") or "report.html"
        write_html(p, cfg, summary, tl, hist)
        print(f"  {GREEN}salvato{RESET} -> {p}")
    if ask("Salvare report JSON? (s/N)", "N").lower().startswith("s"):
        p = ask("Percorso file JSON", "report.json") or "report.json"
        with open(p, "w", encoding="utf-8") as f:
            json.dump({"summary": summary, "timeline": tl, "histogram": hist}, f, indent=2, ensure_ascii=False)
        print(f"  {GREEN}salvato{RESET} -> {p}")


def _playwright_ok() -> bool:
    """True se il pacchetto Playwright e' importabile (motore browser disponibile)."""
    try:
        import importlib
        importlib.import_module("playwright")
        return True
    except Exception:
        return False


def _ensure_browser_engine() -> bool:
    """True se il motore Browser e' pronto; altrimenti offre l'installazione."""
    if _playwright_ok():
        return True
    print(f"  {YELLOW}Il motore Browser richiede Playwright + Chromium (~150 MB).{RESET}")
    if not ask("Installare ora? (s/N)", "N").lower().startswith("s"):
        print(f"  {DIM}Motore Browser non installato: uso l'Intelligente (httpx).{RESET}")
        return False
    print(f"  {DIM}Installazione in corso (puo' richiedere qualche minuto)...{RESET}")
    import subprocess
    import importlib
    try:
        subprocess.run([sys.executable, "-m", "pip", "install", "playwright"], check=True)
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium"], check=True)
    except Exception as e:  # noqa: BLE001
        print(f"  {RED}Installazione fallita: {e}{RESET}")
        return False
    importlib.invalidate_caches()
    return _playwright_ok()


def _ask_engine() -> str:
    """Prompt del menu per scegliere il motore (http/raw/browser); offre l'install del browser."""
    print(f"  {DIM}motore: 1 Intelligente (httpx) · 2 Raw (socket) · 3 Browser JS{RESET}")
    engine = {"1": "http", "2": "raw", "3": "browser"}.get(ask("Motore di carico", "1"), "http")
    if engine == "browser":
        if not _ensure_browser_engine():
            return "http"
        print(f"  {DIM}Browser: pesante, usa concorrenza bassa (5-15).{RESET}")
    return engine


def _ask_proxy(engine: str):
    """Chiede un singolo proxy (auto-rileva proxy.txt con conferma). Mai rotazione."""
    proxy = None
    if os.path.exists("proxy.txt"):
        if ask("Trovato proxy.txt — usarlo? (S/n)", "S").lower().startswith("s"):
            try:
                proxy = load_proxy_file("proxy.txt")
            except (OSError, ValueError) as e:
                print(f"  {RED}Proxy non valido: {e}{RESET}")
    if proxy is None:
        p = ask("Proxy singolo schema://host:porta (vuoto = nessuno)", "")
        if p.strip():
            if _valid_proxy(p.strip()):
                proxy = p.strip()
            else:
                print(f"  {RED}Proxy ignorato (formato non valido).{RESET}")
    if proxy:
        print(f"  {DIM}proxy: {proxy}{RESET}")
        if engine == "raw":
            print(f"  {YELLOW}Nota: il motore raw va diretto, il proxy sara' ignorato.{RESET}")
    return proxy


def _ask_profile() -> str:
    """Prompt del menu per scegliere il profilo di carico (costante/rampa/scalini/spike/soak)."""
    print(f"  {DIM}profili: 1 costante · 2 rampa · 3 scalini · 4 spike · 5 soak{RESET}")
    m = {"1": "costante", "2": "rampa", "3": "scalini", "4": "spike", "5": "soak"}
    v = ask("Profilo di carico", "1").lower()
    return m.get(v, v if v in PROFILES else "costante")


def menu_single():
    """Menu 'Carico su un URL': chiede URL, porta, file path, proxy, motore, profilo,
    durata e picco, poi esegue il run."""
    print(f"\n  {BOLD}Carico su un URL{RESET}")
    url = ask("URL del servizio (es. https://tuosito.it/)")
    if not url:
        print(f"  {RED}URL mancante.{RESET}")
        return
    if "://" not in url:
        url = "http://" + url
    sp = urlsplit(url)
    if sp.port is None:
        port = ask("Porta (vuoto = default 80/443)", "")
        if port.strip().isdigit():
            host = sp.hostname or sp.netloc
            url = urlunsplit((sp.scheme, f"{host}:{port.strip()}", sp.path or "/", sp.query, sp.fragment))
    specs_file = None
    # Auto-rilevamento (con conferma) di un paths.txt nella cartella corrente.
    if os.path.exists("paths.txt"):
        if ask("Trovato paths.txt in cartella — usarlo? (S/n)", "S").lower().startswith("s"):
            try:
                specs_file = load_requests_file("paths.txt", url)
                print(f"  {DIM}{len(specs_file)} richieste caricate da paths.txt.{RESET}")
            except (OSError, ValueError) as e:
                print(f"  {RED}File non valido: {e}{RESET}")
    if specs_file is None:
        pkt = ask("File di path .txt (vuoto = solo questo URL)", "")
        if pkt.strip():
            try:
                specs_file = load_requests_file(pkt.strip(), url)
                print(f"  {DIM}{len(specs_file)} richieste caricate dal file.{RESET}")
            except (OSError, ValueError) as e:
                print(f"  {RED}File non valido: {e}{RESET}")
                specs_file = None
    engine = _ask_engine()
    proxy = _ask_proxy(engine)
    model = "open" if ask("Modello: (c)oncorrenza o (r)ichieste/sec", "c").lower().startswith("r") else "closed"
    profile = _ask_profile()
    dd = _profile_default_dur(profile)
    dur = float(ask("Durata (secondi)", str(int(dd))) or dd)
    spec = specs_file if specs_file else [ReqSpec("GET", url, {}, None, 1.0, f"GET {_path_of(url)}")]
    if model == "open":
        peak = float(ask("Picco richieste/secondo", "100") or 100)
    else:
        dpeak = "8" if engine == "browser" else "50"
        peak = int(ask("Picco concorrenza (utenti)", dpeak) or dpeak)
    cfg = _mk_cfg(url, spec, build_profile(profile, model, peak, dur), model, engine=engine)
    cfg.proxy = proxy
    if engine == "browser":
        print(f"  {DIM}Il browser usa i suoi header nativi coerenti (UA di Chromium).{RESET}")
    else:
        cfg.ua_pool, ua_note = _menu_ua()
        if ua_note:
            print(f"  {DIM}{ua_note}{RESET}")
    print()
    out = execute(cfg, audit_path=DEFAULT_AUDIT)
    if out:
        _ask_save(cfg, *out)


def menu_scenario():
    """Menu 'Scenario avanzato': carica uno scenario JSON (endpoint + stadi) e lo esegue."""
    print(f"\n  {BOLD}Scenario avanzato{RESET}")
    path = ask("File scenario JSON", "scenario.json") or "scenario.json"
    try:
        specs, target, stages = load_scenario(path)
    except FileNotFoundError:
        print(f"  {RED}File non trovato: {path}{RESET}  {DIM}(opzione 3 per un esempio){RESET}")
        return
    except (ValueError, json.JSONDecodeError) as e:
        print(f"  {RED}Scenario non valido: {e}{RESET}")
        return
    print(f"  {DIM}{len(specs)} endpoint:{RESET}")
    for s in specs:
        print(f"    {GREY}·{RESET} {s.label}  {DIM}(peso {s.weight:g}){RESET}")
    if stages:
        try:
            model = resolve_model(stages)
        except ValueError as e:
            print(f"  {RED}Stadi non validi: {e}{RESET}")
            return
        print(f"  {DIM}{len(stages)} stadi ({model}):{RESET}")
        for st in stages:
            lv = f"{st.target} utenti" if st.target is not None else f"{st.rps:g} req/s"
            print(f"    {GREY}·{RESET} {lv} per {st.duration:g}s")
        cfg = _mk_cfg(target, specs, stages, model)
    else:
        print(f"  {DIM}Nessuno stadio nel file: scegli un profilo.{RESET}")
        model = "open" if ask("Modello: (c)oncorrenza o (r)ichieste/sec", "c").lower().startswith("r") else "closed"
        profile = _ask_profile()
        dd = _profile_default_dur(profile)
        dur = float(ask("Durata (secondi)", str(int(dd))) or dd)
        if model == "open":
            peak = float(ask("Picco richieste/secondo", "100") or 100)
        else:
            peak = int(ask("Picco concorrenza (utenti)", "20") or 20)
        cfg = _mk_cfg(target, specs, build_profile(profile, model, peak, dur), model)
    cfg.engine = _ask_engine()
    cfg.proxy = _ask_proxy(cfg.engine)
    if cfg.engine == "browser":
        print(f"  {DIM}Il browser usa i suoi header nativi coerenti (UA di Chromium).{RESET}")
    else:
        cfg.ua_pool, ua_note = _menu_ua()
        if ua_note:
            print(f"  {DIM}{ua_note}{RESET}")
    print()
    out = execute(cfg, audit_path=DEFAULT_AUDIT)
    if out:
        _ask_save(cfg, *out)


def menu_make_scenario():
    """Menu: genera un file scenario.json d'esempio."""
    print(f"\n  {BOLD}Crea scenario d'esempio{RESET}")
    path = ask("Dove salvarlo", "scenario.json") or "scenario.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(EXAMPLE_SCENARIO, f, indent=2, ensure_ascii=False)
    print(f"  {GREEN}creato{RESET} -> {path}")
    print(f"  {DIM}Modifica base_url, stadi ed endpoint, poi usa l'opzione 2.{RESET}")


def menu_info():
    """Menu: stampa la guida rapida (motori, modelli, profili, UA, proxy, sicurezza)."""
    print(f"""
  {BOLD}Fluctus{RESET} v{VERSION} - load tester HTTP asincrono

  {CYAN}Motori di carico{RESET}
    http    intelligente (httpx): redirect, TLS, cookie — default, il sicuro
    raw     socket HTTP/1.1 ben formato, zero dipendenze (non segue redirect)
    browser Chromium headless via Playwright: rende ed esegue il JS (opzionale)

  {CYAN}Modelli di carico{RESET}
    closed: N utenti virtuali concorrenti (ognuno invia appena risponde)
    open:   richieste/secondo target (arrival rate), piu' realistico

  {CYAN}Profili di carico{RESET}
    costante · rampa · scalini · spike · soak
    (su un URL con --profile, o a stadi liberi nello scenario)

  {CYAN}User-Agent / header{RESET}
    rotazione realistica di default (--ua rotate/off/"stringa", --ua-file),
    auto-update pigro da API ufficiali Chrome/Firefox (--ua-update/--no-ua-update),
    piu' Accept/Accept-Language coerenti con la famiglia dell'UA (--accept rotate/off)

  {CYAN}Proxy{RESET}
    un SOLO proxy esplicito (--proxy schema://host:porta, o proxy.txt).
    Fluctus NON ruota i proxy: niente evasione di rate-limit/blocchi.

  {CYAN}Path / richieste da file{RESET}
    --requests-file paths.txt (o dal menu): una richiesta per riga,
    [METODO] percorso [body]; i percorsi si uniscono all'URL base

  {CYAN}Misura{RESET}
    throughput, latenza p50/p90/p95/p99, status code, errori,
    breakdown per endpoint, istogramma latenze, errori/sec.

  {CYAN}Sicurezza / responsabilita'{RESET}
    conferma del picco prima dell'avvio (--yes per saltarla),
    audit log per run ({DEFAULT_AUDIT}), soglie SLO con exit code
    (--max-error-rate, --max-p95) per la CI.

  {CYAN}Esempi CLI{RESET}
    python3 fluctus.py https://sito.it/ -c 50 -d 30 --html report.html
    python3 fluctus.py https://sito.it/ --profile spike -c 100 -d 60
    python3 fluctus.py --scenario scenario.json --max-error-rate 5 --yes

  {YELLOW}Usa solo su servizi tuoi o con autorizzazione scritta.{RESET}
""")


def interactive():
    """Ciclo del menu interattivo (banner + scelta tra le modalita')."""
    banner()
    actions = {"1": menu_single, "2": menu_scenario, "3": menu_make_scenario, "4": menu_info}
    while True:
        print(f"  {BOLD}Menu{RESET}")
        print(f"   {CYAN}1{RESET}) Carico su un URL      {DIM}modello + profilo di carico{RESET}")
        print(f"   {CYAN}2{RESET}) Scenario avanzato     {DIM}multi-endpoint + stadi/profilo{RESET}")
        print(f"   {CYAN}3{RESET}) Crea scenario esempio {DIM}genera scenario.json{RESET}")
        print(f"   {CYAN}4{RESET}) Info")
        print(f"   {CYAN}0{RESET}) Esci")
        choice = ask("Scegli", "1")
        if choice in ("0", "q", "exit", "esci"):
            print(f"  {DIM}ciao.{RESET}")
            return
        action = actions.get(choice)
        if action:
            action()
            print()
        else:
            print(f"  {RED}Scelta non valida.{RESET}")


# --------------------------------------------------------------------------- #
#  Costruzione Config + CLI
# --------------------------------------------------------------------------- #
def _mk_cfg(target, specs, stages, model, total=None, concurrency=10, ramp=0.0,
            timeout=10.0, max_inflight=1000, max_error_rate=None, max_p95=None,
            insecure=False, follow=True, ua_pool=None, accept_pool=None, engine="http",
            proxy=None):
    """Costruisce un Config con default sensati (ricava la concorrenza dagli stadi)."""
    if stages and total is None:
        concurrency = max([s.target for s in stages if s.target], default=concurrency)
    return Config(
        target=target, specs=specs, stages=stages, model=model, total=total,
        concurrency=concurrency, ramp_up=ramp, timeout=timeout, max_inflight=max_inflight,
        max_error_rate=max_error_rate, max_p95=max_p95, insecure=insecure, follow_redirects=follow,
        engine=engine, proxy=proxy, ua_pool=ua_pool or [],
        accept_pool=(ACCEPT_LANGS if accept_pool is None else accept_pool),
    )


def parse_args(argv):
    """Definisce e analizza gli argomenti da riga di comando."""
    p = argparse.ArgumentParser(
        prog="fluctus",
        description="Load tester HTTP asincrono. Usa solo su servizi tuoi o autorizzati.",
    )
    p.add_argument("url", nargs="?", help="URL da testare; se omesso parte il menu interattivo")
    p.add_argument("-i", "--interactive", action="store_true", help="forza il menu interattivo")
    p.add_argument("--scenario", default=None, help="file JSON di scenario (endpoint + stadi)")
    p.add_argument("--requests-file", default=None,
                   help="file di path/richieste: una per riga ([METODO] percorso [body])")
    p.add_argument("-c", "--concurrency", type=int, default=10, help="utenti concorrenti (default 10)")
    p.add_argument("--rps", type=float, default=None, help="modello open: richieste/secondo target")
    p.add_argument("--profile", choices=["costante", "rampa", "scalini", "spike", "soak"],
                   default="costante", help="profilo di carico su URL (default costante)")
    g = p.add_mutually_exclusive_group()
    g.add_argument("-d", "--duration", type=float, default=None, help="durata in secondi (default 30 se non usi -n)")
    g.add_argument("-n", "--requests", type=int, default=None, help="numero totale di richieste (modello closed)")
    p.add_argument("--ramp-up", type=float, default=0.0, help="ramp-up graduale in secondi (closed a stadio singolo)")
    p.add_argument("-m", "--method", default="GET", help="metodo HTTP (default GET)")
    p.add_argument("-H", "--header", action="append", default=[], help="header 'Nome: valore' (ripetibile)")
    p.add_argument("--body", default=None, help="corpo della richiesta (stringa)")
    p.add_argument("--ua", default="rotate",
                   help="User-Agent: 'rotate' (default), 'off', o una stringa fissa")
    p.add_argument("--ua-file", default=None, help="file con UA (uno per riga) da ruotare")
    p.add_argument("--ua-source", default=None, help="URL sorgente UA personalizzata (lista)")
    p.add_argument("--ua-update", action="store_true", help="forza l'aggiornamento del pool UA")
    p.add_argument("--no-ua-update", action="store_true", help="disattiva l'auto-aggiornamento UA")
    p.add_argument("--accept", default="rotate",
                   help="rotazione header Accept/Accept-Language: 'rotate' (default) o 'off'")
    p.add_argument("--timeout", type=float, default=10.0, help="timeout per richiesta in s (default 10)")
    p.add_argument("--max-inflight", type=int, default=1000, help="cap richieste in volo nel modello open (default 1000)")
    p.add_argument("--max-error-rate", type=float, default=None, help="soglia SLO: %% errori max (exit!=0 se sforata)")
    p.add_argument("--max-p95", type=float, default=None, help="soglia SLO: p95 max in ms (exit!=0 se sforata)")
    p.add_argument("--no-follow-redirects", action="store_true",
                   help="NON seguire i redirect 3xx (default: li segue fino all'URL finale)")
    p.add_argument("--insecure", action="store_true", help="non verificare il certificato TLS")
    p.add_argument("--engine", choices=["http", "raw", "browser"], default="http",
                   help="motore: http (intelligente, default), raw (socket), browser (JS)")
    p.add_argument("--proxy", default=None, help="un singolo proxy (schema://host:porta)")
    p.add_argument("--proxy-file", default=None,
                   help="file con UN solo proxy (Fluctus rifiuta la rotazione multi-IP)")
    p.add_argument("-o", "--json", default=None, help="salva il report JSON su file")
    p.add_argument("--html", default=None, help="salva il report HTML su file")
    p.add_argument("--audit", default=DEFAULT_AUDIT, help=f"file audit JSONL (default {DEFAULT_AUDIT})")
    p.add_argument("--no-audit", action="store_true", help="disattiva l'audit log")
    p.add_argument("-y", "--yes", action="store_true", help="salta la conferma pre-run (per CI)")
    return p.parse_args(argv)


def main(argv=None):
    """Punto d'ingresso: menu interattivo senza argomenti, altrimenti run da riga di comando."""
    args = parse_args(argv if argv is not None else sys.argv[1:])

    if args.interactive or (not args.url and not args.scenario):
        interactive()
        return

    if args.concurrency < 1:
        sys.exit("La concorrenza deve essere >= 1")

    # endpoint / specs
    if args.scenario:
        try:
            specs, target, sc_stages = load_scenario(args.scenario)
        except FileNotFoundError:
            sys.exit(f"Scenario non trovato: {args.scenario}")
        except (ValueError, json.JSONDecodeError) as e:
            sys.exit(f"Scenario non valido: {e}")
    else:
        headers = {}
        for h in args.header:
            if ":" not in h:
                sys.exit(f"Header non valido (serve 'Nome: valore'): {h!r}")
            k, v = h.split(":", 1)
            headers[k.strip()] = v.strip()
        url = args.url if "://" in args.url else "http://" + args.url
        if args.requests_file:
            try:
                specs = load_requests_file(args.requests_file, url)
            except (OSError, ValueError) as e:
                sys.exit(f"File richieste non valido: {e}")
        else:
            method = args.method.upper()
            body = args.body.encode("utf-8") if args.body else None
            specs = [ReqSpec(method, url, headers, body, 1.0, f"{method} {_path_of(url)}")]
        target = url
        sc_stages = []

    # profilo: stadi da scenario > conteggio (-n) > open (--rps) > closed (-d)
    total = None
    if sc_stages:
        try:
            model = resolve_model(sc_stages)
        except ValueError as e:
            sys.exit(f"Stadi non validi: {e}")
        stages = sc_stages
    elif args.requests is not None:
        model, stages, total = "closed", [], args.requests
    elif args.rps is not None:
        model = "open"
        stages = build_profile(args.profile, "open", args.rps,
                               args.duration or _profile_default_dur(args.profile))
    else:
        model = "closed"
        stages = build_profile(args.profile, "closed", args.concurrency,
                               args.duration or _profile_default_dur(args.profile))

    ua_pool, ua_note = load_ua_pool(args.ua, ua_file=args.ua_file, source=args.ua_source,
                                    auto_update=not args.no_ua_update, force_update=args.ua_update)
    if ua_note:
        print(f"  {DIM}{ua_note}{RESET}")
    if args.engine == "browser" and not _playwright_ok():
        sys.exit("Motore browser: installa prima con  pip install playwright && playwright install chromium")
    proxy = args.proxy
    if args.proxy_file and not proxy:
        try:
            proxy = load_proxy_file(args.proxy_file)
        except (OSError, ValueError) as e:
            sys.exit(f"Proxy non valido: {e}")
    if proxy and not _valid_proxy(proxy):
        sys.exit(f"Proxy non valido: {proxy!r} (usa schema://host:porta)")
    accept_pool = [] if args.accept == "off" else ACCEPT_LANGS
    cfg = _mk_cfg(
        target, specs, stages, model, total=total, concurrency=args.concurrency,
        ramp=args.ramp_up, timeout=args.timeout, max_inflight=args.max_inflight,
        max_error_rate=args.max_error_rate, max_p95=args.max_p95,
        insecure=args.insecure, follow=not args.no_follow_redirects, ua_pool=ua_pool,
        accept_pool=accept_pool, engine=args.engine, proxy=proxy,
    )

    audit_path = None if args.no_audit else args.audit
    out = execute(cfg, json_path=args.json, html_path=args.html,
                  audit_path=audit_path, assume_yes=args.yes)
    if out and out[0]["slo_breached"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
