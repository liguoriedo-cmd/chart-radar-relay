#!/usr/bin/env python3
"""Il ripetitore dei prezzi: da Twelve Data ai browser, e nient'altro.

COSA FA, E SOPRATTUTTO COSA NON FA
----------------------------------
Tiene aperta UNA connessione con lo streaming di Twelve Data e ripete i
prezzi a chiunque stia guardando una pagina pubblica. Punto.

Non sa cosa sia un FVG, non riconosce un BoS, non tocca l'archivio, non
scrive niente da nessuna parte, non ha un solo percorso che accetti dati.
E' un tubo. Proprio perche' non fa niente di analitico gli bastano 256 MB di
memoria e due dollari al mese di hosting.

PERCHE' IL RICONOSCIMENTO RESTA SUL NAS
---------------------------------------
Il NAS continua a fare quello che ha sempre fatto: scarica le candele CHIUSE,
riconosce le figure, scrive le pagine, le manda su GitHub Pages. Resta dietro
Tailscale, mai raggiungibile da internet.

Questo servizio non lo conosce nemmeno di nome: non ha modo di raggiungerlo,
non ha sue credenziali, e se domani sparisse il pannello sul NAS continuerebbe
a funzionare identico. E' la stessa scelta di sicurezza di sempre, e questo
pezzo nuovo non la tocca.

PERCHE' SSE E NON UN WEBSOCKET VERSO IL BROWSER
-----------------------------------------------
Verso il browser i dati vanno in una direzione sola: prezzi in giu', niente
in su. Per un flusso a senso unico gli eventi inviati dal server (SSE) sono
la scelta piu' semplice e piu' robusta: viaggiano su HTTP normale, il
browser li riconnette da solo quando cadono, e passano attraverso proxy e
CDN che coi WebSocket a volte litigano. Un WebSocket qui aggiungerebbe la
possibilita' di ricevere messaggi dal browser -- cioe' una superficie
d'attacco -- in cambio di niente.

IL PROTOCOLLO DI TWELVE DATA VA CONFERMATO AL PRIMO COLLEGAMENTO
----------------------------------------------------------------
La documentazione del loro WebSocket sta su una pagina generata da
JavaScript, e non sono riuscito a leggerla da qui: la forma dei messaggi qui
sotto e' quella attesa, non una verificata.

Percio' il servizio non da' niente per scontato. Qualunque messaggio che non
sappia leggere finisce in `/stato`, in chiaro, nei primi venti esemplari: il
primo collegamento vero racconta come sono fatti davvero i messaggi, invece
di far sparire il problema in un log che nessuno guarda. Se la forma e'
diversa, si corregge `_prezzo_da` e nient'altro.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from collections import deque

import aiohttp
from aiohttp import web

log = logging.getLogger("relay")

# -- come si configura -------------------------------------------------------
#
# LA CHIAVE NON STA QUI DENTRO E NON DEVE MAI STARCI. Si mette nel pannello
# del fornitore di hosting, fra le variabili d'ambiente. Non finisce nel
# repository, non finisce in un file, non passa da nessuna conversazione.
CHIAVE = os.environ.get("TWELVEDATA_KEY", "")

# Chi puo' collegarsi. NON si usa "*": l'unica pagina che deve poter leggere
# questo flusso e' la nostra copia pubblica. Un asterisco lascerebbe che
# qualunque sito appoggi il proprio grafico sul nostro abbonamento.
ORIGINE = os.environ.get(
    "ORIGINE_CONSENTITA", "https://liguoriedo-cmd.github.io")

# Da dove si scopre la lista degli strumenti. Leggerla dalla pagina pubblica
# gia' pubblicata evita di tenere due elenchi allineati a mano: cambi la
# watchlist dal pannello sul NAS, e da qui la si rilegge al giro dopo.
INDICE_PUBBLICO = os.environ.get(
    "INDICE_PUBBLICO", "https://liguoriedo-cmd.github.io/chart-radar/index.html")
# Il ripiego, se quella pagina non si raggiunge.
SIMBOLI_RIPIEGO = [s.strip() for s in
                   os.environ.get("SIMBOLI", "").split(",") if s.strip()]

PORTA = int(os.environ.get("PORT", "8080"))
# L'indirizzo dello streaming. Si puo' sostituire da variabile
# d'ambiente per un motivo solo: poterlo puntare a un finto Twelve Data
# e provare tutto il percorso -- iscrizione, prezzi, diagnostica -- senza
# consumare crediti veri e senza una chiave vera.
SU = os.environ.get("SORGENTE_WS",
                    "wss://ws.twelvedata.com/v1/quotes/price")

# Ogni quanto rileggere la watchlist dalla pagina pubblica.
RILEGGI_SECONDI = 600
# Il battito che tiene viva la connessione SSE: senza, i proxy la chiudono
# per inattivita' quando il mercato e' fermo e non arrivano prezzi.
BATTITO_SECONDI = 20
# Quanti browser insieme. Non e' un limite di traffico: e' un freno perche'
# un errore altrui non ci lasci con diecimila connessioni aperte.
ASCOLTATORI_MASSIMI = int(os.environ.get("ASCOLTATORI_MASSIMI", "200"))


class Stato:
    """Quello che il servizio sa di se stesso, in un posto solo."""

    def __init__(self) -> None:
        self.ultimi: dict[str, dict] = {}      # simbolo -> {"p": .., "t": ..}
        self.ascoltatori: set[asyncio.Queue] = set()
        self.simboli: list[str] = list(SIMBOLI_RIPIEGO)
        self.collegato = False
        self.riconnessioni = 0
        self.ultimo_messaggio = 0.0
        self.acceso_da = time.time()
        # I messaggi che non ho saputo leggere: e' la parte che rende il
        # primo collegamento vero una diagnosi invece di un indovinello.
        self.non_capiti: deque = deque(maxlen=20)
        self.esito_iscrizione: dict | None = None


def _prezzo_da(m: dict) -> tuple[str, float, float] | None:
    """Estrae (simbolo, prezzo, quando) da un messaggio, se e' un prezzo.

    Tollerante di proposito sui nomi dei campi: la forma attesa e'
    `{"event":"price","symbol":"AAPL","price":123.45,"timestamp":...}`, ma
    finche' non l'ho vista davvero non ci scommetto sopra il servizio. Quello
    che NON e' tollerante e' il risultato: o si ricavano tutti e tre i valori,
    o il messaggio va fra i non capiti e si vede in `/stato`.
    """
    simbolo = m.get("symbol") or m.get("s")
    grezzo = m.get("price", m.get("p"))
    if simbolo is None or grezzo is None:
        return None
    try:
        prezzo = float(grezzo)
    except (TypeError, ValueError):
        return None
    quando = m.get("timestamp") or m.get("t") or time.time()
    try:
        quando = float(quando)
    except (TypeError, ValueError):
        quando = time.time()
    # Twelve Data manda secondi; se un giorno mandasse millisecondi, un
    # timestamp del 2033 e' piu' facile da riconoscere che da spiegare.
    if quando > 1e11:
        quando /= 1000.0
    return str(simbolo), prezzo, quando


async def _leggi_watchlist(sessione: aiohttp.ClientSession) -> list[str]:
    """Gli strumenti, letti dalla copia pubblica gia' pubblicata.

    Si guardano le celle del simbolo nell'elenco: `<td class="tk"
    data-v="EUR/USD">`. Il `data-v` porta il ticker VERO, con la barra --
    mentre il nome del file diventa `EUR_USD.html`. Prendere il ticker dal
    nome del file darebbe "EUR_USD", che a Twelve Data non significa niente.
    """
    async with sessione.get(INDICE_PUBBLICO, timeout=aiohttp.ClientTimeout(20)) as r:
        testo = await r.text()
    trovati = re.findall(r'<td class="tk" data-v="([^"]+)"', testo)
    # Ordine stabile e senza doppioni, senza perdere l'ordine di comparsa.
    visti, fuori = set(), []
    for t in trovati:
        if t not in visti:
            visti.add(t)
            fuori.append(t)
    return fuori


async def _diffondi(stato: Stato, riga: str) -> None:
    """Manda una riga a tutti gli ascoltatori, senza farsi bloccare da uno.

    Se una coda e' piena vuol dire che quel browser non sta leggendo abbastanza
    in fretta: si scarta il messaggio PER LUI e si va avanti. Aspettarlo
    fermerebbe il flusso di tutti gli altri, e un prezzo vecchio non vale
    comunque niente.
    """
    for coda in list(stato.ascoltatori):
        try:
            coda.put_nowait(riga)
        except asyncio.QueueFull:
            pass


async def flusso_superiore(stato: Stato) -> None:
    """La connessione con Twelve Data: una sola, e sempre viva.

    Non solleva mai: qualunque guasto diventa un'attesa e un altro tentativo.
    Un ripetitore che muore perche' la rete e' andata giu' un secondo e' un
    ripetitore che non serve a niente.
    """
    attesa = 1.0
    async with aiohttp.ClientSession() as sessione:
        # La watchlist si rilegge ogni tanto, in un compito suo: se la pagina
        # pubblica non risponde, si continua con l'elenco che gia' si aveva.
        async def aggiorna_elenco():
            while True:
                try:
                    nuovi = await _leggi_watchlist(sessione)
                    if nuovi and nuovi != stato.simboli:
                        log.info("watchlist cambiata: %s", ", ".join(nuovi))
                        stato.simboli = nuovi
                except Exception as exc:
                    log.warning("watchlist non riletta (%s); tengo quella di prima",
                                exc)
                await asyncio.sleep(RILEGGI_SECONDI)

        asyncio.create_task(aggiorna_elenco())

        while True:
            if not CHIAVE:
                log.error("TWELVEDATA_KEY non impostata: non mi collego")
                await asyncio.sleep(60)
                continue
            if not stato.simboli:
                try:
                    stato.simboli = await _leggi_watchlist(sessione)
                except Exception:
                    log.exception("nessuno strumento da seguire")
                    await asyncio.sleep(30)
                    continue
            try:
                async with sessione.ws_connect(f"{SU}?apikey={CHIAVE}",
                                               heartbeat=30) as ws:
                    stato.collegato = True
                    attesa = 1.0
                    await ws.send_json({"action": "subscribe", "params": {
                        "symbols": ",".join(stato.simboli)}})
                    log.info("collegato, %d strumenti", len(stato.simboli))

                    async for messaggio in ws:
                        if messaggio.type is not aiohttp.WSMsgType.TEXT:
                            continue
                        stato.ultimo_messaggio = time.time()
                        try:
                            m = json.loads(messaggio.data)
                        except ValueError:
                            stato.non_capiti.append(messaggio.data[:400])
                            continue
                        evento = m.get("event")
                        if evento == "heartbeat":
                            continue
                        if evento == "subscribe-status":
                            stato.esito_iscrizione = m
                            log.info("iscrizione: %s", json.dumps(m)[:400])
                            continue
                        letto = _prezzo_da(m)
                        if letto is None:
                            stato.non_capiti.append(json.dumps(m)[:400])
                            continue
                        simbolo, prezzo, quando = letto
                        stato.ultimi[simbolo] = {"p": prezzo, "t": quando}
                        await _diffondi(stato, json.dumps(
                            {"s": simbolo, "p": prezzo, "t": quando},
                            separators=(",", ":")))
            except Exception as exc:
                log.warning("flusso caduto (%s); riprovo fra %.0fs", exc, attesa)
            finally:
                stato.collegato = False
                stato.riconnessioni += 1
            await asyncio.sleep(attesa)
            attesa = min(attesa * 2, 60.0)      # ritirata progressiva


def _intestazioni() -> dict:
    return {
        "Access-Control-Allow-Origin": ORIGINE,
        "Cache-Control": "no-cache, no-transform",
        "X-Accel-Buffering": "no",             # niente bufferizzazione a monte
    }


async def flusso(richiesta: web.Request) -> web.StreamResponse:
    """Il flusso verso un browser."""
    stato: Stato = richiesta.app["stato"]
    if len(stato.ascoltatori) >= ASCOLTATORI_MASSIMI:
        return web.Response(status=503, text="troppi ascoltatori",
                            headers=_intestazioni())

    risposta = web.StreamResponse(headers={
        **_intestazioni(), "Content-Type": "text/event-stream; charset=utf-8"})
    await risposta.prepare(richiesta)

    coda: asyncio.Queue = asyncio.Queue(maxsize=100)
    stato.ascoltatori.add(coda)
    try:
        # CHI ARRIVA VEDE SUBITO I PREZZI, non il prossimo tick.
        # Senza questa istantanea, aprendo la pagina a mercato fermo non
        # comparirebbe niente finche' qualcosa non si muove -- e sembrerebbe
        # rotto proprio quando funziona.
        for simbolo, v in stato.ultimi.items():
            await risposta.write(f"data: {json.dumps({'s': simbolo, **v}, separators=(',', ':'))}\n\n".encode())
        ultimo_battito = time.monotonic()
        while True:
            try:
                riga = await asyncio.wait_for(coda.get(), timeout=5.0)
                await risposta.write(f"data: {riga}\n\n".encode())
            except asyncio.TimeoutError:
                pass
            if time.monotonic() - ultimo_battito > BATTITO_SECONDI:
                await risposta.write(b": battito\n\n")
                ultimo_battito = time.monotonic()
    except (asyncio.CancelledError, ConnectionResetError):
        pass
    finally:
        stato.ascoltatori.discard(coda)
    return risposta


async def stato_json(richiesta: web.Request) -> web.Response:
    """Come sta il servizio. Nessun dato sensibile, si puo' guardare da fuori.

    Della chiave dice SOLO se c'e', mai un pezzo del suo valore.
    """
    s: Stato = richiesta.app["stato"]
    adesso = time.time()
    return web.json_response({
        "collegato": s.collegato,
        "chiave_presente": bool(CHIAVE),
        "strumenti": s.simboli,
        "ascoltatori": len(s.ascoltatori),
        "riconnessioni": s.riconnessioni,
        "acceso_da_minuti": round((adesso - s.acceso_da) / 60, 1),
        "ultimo_messaggio_secondi_fa": (
            round(adesso - s.ultimo_messaggio, 1) if s.ultimo_messaggio else None),
        "prezzi": {k: {**v, "secondi_fa": round(adesso - v["t"], 1)}
                   for k, v in s.ultimi.items()},
        "esito_iscrizione": s.esito_iscrizione,
        # Vedi il commento in cima: e' qui che il primo collegamento vero
        # racconta com'e' fatto davvero il protocollo.
        "messaggi_non_capiti": list(s.non_capiti),
    }, headers=_intestazioni())


async def radice(_richiesta: web.Request) -> web.Response:
    return web.Response(text="Chart Radar - ripetitore dei prezzi. "
                             "/flusso per gli eventi, /stato per la salute.\n",
                        headers=_intestazioni())


def crea() -> web.Application:
    app = web.Application()
    app["stato"] = Stato()
    app.router.add_get("/", radice)
    app.router.add_get("/flusso", flusso)
    app.router.add_get("/stato", stato_json)

    async def avvia(a):
        a["compito"] = asyncio.create_task(flusso_superiore(a["stato"]))

    async def spegni(a):
        a["compito"].cancel()

    app.on_startup.append(avvia)
    app.on_cleanup.append(spegni)
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    web.run_app(crea(), port=PORTA)
