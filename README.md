# Tavolo del Diavolo

Giochi semplici da fare con gli amici, ognuno dal proprio telefono.

## Giochi

- **Poker a Memoria** (`poker-memoria.html`): 16 carte viste per 20 secondi e poi coperte, 3 carte comuni, ognuno sceglie in segreto 2 carte coperte. Vince la mano di poker migliore.
- **Il Solitario Più Basso** (`il-piu-basso.html`): mostra 2 carte, giocane una in segreto. Vince il numero più basso che nessun altro ha giocato.
- **Il Patto** (`il-patto.html`): in coppia, un segnale e poi patto o tradimento in segreto.
- **L'Alveare** (`l-alveare.html`): 19 esagoni numerati da memorizzare, poi 3 caselle in fila che fanno il numero uscito.
- **L'Asta del Diavolo** (`asta-diavolo.html`): offerte segrete per scrigni; solo il guardiano sa se sono tesori o maledetti.
- **Il Traditore** (`il-traditore.html`): tutti conoscono il numero tranne uno; un indizio a testa e poi si vota.
- **La Discesa del Diavolo** (`la-discesa.html`): griglia 5×5 di numeri e fiamme da memorizzare, poi si scende a griglia coperta per arrivare al numero del Diavolo senza superarlo. Da soli contro il Diavolo o in gruppo.

Ogni giocatore sceglie un nome e un'icona.

## Come si gioca

Apri il sito, scegli un gioco e crea un tavolo: gli altri entrano con il codice di 4 lettere. Non servono account. I telefoni si scambiano i messaggi attraverso due server pubblici gratuiti (MQTT su WebSocket sicuro, vedi `rete.js`), quindi il gioco funziona anche con i dati del telefono.

## Pubblicazione

Il sito è fatto solo di file HTML ed è pubblicato con GitHub Pages dal ramo `main`, cartella principale.
