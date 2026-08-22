# Un'immagine sola per tutti gli host.
#
# PERCHE' DOCKER E NON L'AMBIENTE PYTHON DEL FORNITORE. Render, Fly e un VPS
# qualunque sanno costruire da un Dockerfile, e quello che gira e' identico in
# tutti e tre. Senza, ogni fornitore sceglie la sua versione di Python e le
# sue convenzioni, e il giorno che si cambia host si scopre che qualcosa era
# diverso -- di solito mentre si sta cercando di rimettere in piedi qualcosa.
FROM python:3.12-slim

# NON gira come root. Se un giorno saltasse fuori una falla in aiohttp, il
# danno resta dentro un utente che non possiede niente.
RUN useradd --create-home --shell /bin/false radar
WORKDIR /app

# Le dipendenze prima del codice: cambiano di rado, e cosi' il livello resta
# in cache e ogni rilascio successivo impiega secondi invece di minuti.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY relay.py .
USER radar

# La porta la decide l'host con la variabile PORT; questa e' solo per chi lo
# lancia a mano. `relay.py` legge PORT e ripiega su 8080.
EXPOSE 8080
CMD ["python", "relay.py"]
