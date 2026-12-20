# WebhookLab

Leichtgewichtiger, selbstgehosteter Webhook-Inspektor mit Live-WebSockets, Dark-Mode-UI und Ein-Klick-Replay (Node.js + Express + `ws`).

## Features
- Erzeugt sofort eigene Test-URLs (`/hook/<id>`) für beliebige HTTP-Methoden
- Live-Stream eingehender Requests über WebSockets ohne Reload
- Automatische JSON-Formatierung, Header-Inspektion und Größenanzeige
- Ein-Klick-**Replay** eines aufgezeichneten Requests an beliebige Ziel-URLs

## Quick Start
```bash
npm install
npm start
```
UI öffnen unter `http://localhost:3000`.

## Docker
```bash
docker build -t webhook-lab .
docker run -d -p 3000:3000 --name webhook-lab webhook-lab
```
