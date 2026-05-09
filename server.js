#!/usr/bin/env node
/**
 * Airlinel WebSocket Relay Server
 *
 * Relays search queries from the WordPress search page to the Chrome extension
 * scraper. The browser connects once per search, sends a query, and disconnects.
 * The extension maintains a persistent connection and receives forwarded queries.
 *
 * Usage:
 *   npm install
 *   node server.js
 *
 * Environment variables:
 *   WS_PORT   - Port to listen on (default: 9001)
 */

'use strict';

const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || process.env.WS_PORT || '9001', 10);
const wss  = new WebSocketServer({ port: PORT });

let scraper = null; // The Chrome extension connection

wss.on('connection', function(ws) {

    ws.on('message', function(raw) {
        let msg;
        try {
            msg = JSON.parse(raw.toString());
        } catch (e) {
            return;
        }

        // ── Extension registers itself as scraper ──────────────────────────
        if (msg.type === 'register' && msg.role === 'scraper') {
            if (scraper && scraper !== ws) {
                try { scraper.close(); } catch (e) {}
            }
            scraper = ws;
            ws._isScraper = true;
            log('Scraper extension connected');

            ws.on('close', function() {
                if (scraper === ws) {
                    scraper = null;
                    log('Scraper extension disconnected');
                }
            });
            return;
        }

        // ── Browser sends a search query ───────────────────────────────────
        if (msg.type === 'query') {
            log(`Query received: "${msg.pickup}" → "${msg.dropoff}"  hash=${msg.route_hash}`);

            if (scraper && scraper.readyState === 1 /* OPEN */) {
                scraper.send(JSON.stringify(msg));
                ws.send(JSON.stringify({ type: 'ack', route_hash: msg.route_hash }));
                log('Query forwarded to scraper');
            } else {
                ws.send(JSON.stringify({ type: 'error', message: 'Scraper not connected' }));
                log('Query dropped — scraper not connected');
            }
            return;
        }
    });

    ws.on('error', function(err) {
        if (ws._isScraper) {
            log('Scraper error: ' + err.message);
        }
    });
});

wss.on('error', function(err) {
    log('Server error: ' + err.message);
});

function log(msg) {
    console.log('[' + new Date().toISOString() + '] ' + msg);
}

log('Airlinel WS relay server listening on port ' + PORT);
