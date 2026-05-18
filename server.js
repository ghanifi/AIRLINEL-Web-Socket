#!/usr/bin/env node
/**
 * Airlinel WebSocket Relay Server
 *
 * Relays search queries from the WordPress booking page to the Chrome extension
 * scraper. Browser clients keep their connection open until they receive a
 * "prices_ready" push (or the 90-second safety timeout fires).
 *
 * Message flow:
 *   Browser → relay: { type: "query", ... }         → forwarded to scraper
 *   Scraper → relay: { type: "prices_ready", ... }  → broadcast to all browsers
 *
 * Environment variables:
 *   PORT      - Port to listen on (injected by Coolify, default: 3000)
 *   WS_PORT   - Alternative port variable (default: 9001)
 */

'use strict';

const http               = require('http');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || process.env.WS_PORT || '3000', 10);

let scraper   = null; // The Chrome extension connection
const browsers = new Set(); // All non-scraper connections

// ── HTTP server (health check + WS upgrade) ───────────────────────────────────

const server = http.createServer(function(req, res) {
    if (req.url === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ status: 'ok', scraper: scraper ? 'connected' : 'disconnected', browsers: browsers.size }));
        return;
    }
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Airlinel WS Relay');
});

const wss = new WebSocketServer({ server });

// ── WebSocket lifecycle ────────────────────────────────────────────────────────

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

            // Track this browser connection so we can push prices_ready back
            browsers.add(ws);
            ws.on('close', function() { browsers.delete(ws); });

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

        // ── Scraper signals that prices are saved ──────────────────────────
        if (msg.type === 'prices_ready') {
            log(`prices_ready received from scraper — hash=${msg.route_hash} — broadcasting to ${browsers.size} browser(s)`);
            const push = JSON.stringify({ type: 'prices_ready', route_hash: msg.route_hash });
            for (const browser of browsers) {
                if (browser.readyState === 1 /* OPEN */) {
                    browser.send(push);
                }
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

server.listen(PORT, function() {
    log('Airlinel WS relay server listening on port ' + PORT);
});

function log(msg) {
    console.log('[' + new Date().toISOString() + '] ' + msg);
}
