# Il ripetitore dei prezzi

Tiene aperta una connessione con lo streaming di Twelve Data e ripete i
prezzi ai browser che guardano la copia pubblica. Non fa altro.

## Cosa NON fa, di proposito

- non riconosce figure, non calcola niente: quello resta sul NAS
- non ha nessun percorso che accetti dati: si può solo leggere
- non conosce il NAS, non lo può raggiungere, non ha sue credenziali
- non scrive niente su disco

Se domani sparisse, la copia pubblica tornerebbe semplicemente com'è oggi:
pagine aggiornate ogni pochi minuti invece che live. Nient'altro si rompe.

## Le variabili d'ambiente

| variabile | serve | esempio |
|---|---|---|
| `TWELVEDATA_KEY` | **obbligatoria** | la chiave del piano Pro |
| `ORIGINE_CONSENTITA` | chi può leggere il flusso | `https://liguoriedo-cmd.github.io` |
| `INDICE_PUBBLICO` | da dove si legge la watchlist | `https://liguoriedo-cmd.github.io/chart-radar/index.html` |
| `SIMBOLI` | ripiego se la pagina non risponde | `AAPL,EUR/USD,XAU/USD` |
| `PORT` | la mette l'host da solo | — |

**La chiave si mette solo nel pannello dell'host**, fra le variabili
d'ambiente. Non in questo repository, non in un file, non in una chat.

## I due indirizzi

- `GET /flusso` — il flusso di eventi (SSE) che il browser ascolta
- `GET /stato` — come sta il servizio, in JSON. Nessun dato sensibile:
  della chiave dice solo *se* c'è, mai il valore.

## Il primo collegamento è una diagnosi

La documentazione del WebSocket di Twelve Data sta su una pagina generata da
JavaScript e non è stato possibile leggerla in fase di scrittura: la forma dei
messaggi attesa dal codice è quella dichiarata, non una verificata sul campo.

Perciò ogni messaggio che il servizio non sa leggere finisce in `/stato`, in
chiaro, nei primi venti esemplari. **Appena il servizio è acceso con la chiave
vera, guarda `/stato`**:

- `messaggi_non_capiti` vuoto e `prezzi` pieno → il protocollo è quello atteso
- `messaggi_non_capiti` pieno → lì dentro c'è la forma vera; si corregge
  `_prezzo_da` e nient'altro

## Provarlo senza chiave e senza crediti

`SORGENTE_WS` sostituisce l'indirizzo dello streaming: puntandolo a un finto
Twelve Data si prova tutto il percorso — iscrizione, prezzi, diffusione,
diagnostica — senza consumare un credito.
