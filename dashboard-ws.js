// ============================================================
// DASHBOARD SERVER — dashboard-ws.js
//
// Standalone module version. Import into your bot file:
//
//   import {
//     initDashboard, broadcastTick, broadcastTrade,
//     broadcastSession, lastPrices
//   } from './dashboard-ws.js';
//
//   npm install ws
//
// Then call initDashboard() inside main() before your intervals.
// ============================================================

import { WebSocketServer, WebSocket } from 'ws';

let wss;
const dashClients = new Set();

// Tracks the most recent prices so manual commands can reference them
export const lastPrices = { up: 0, down: 0 };

// ─── INIT ─────────────────────────────────────────────────
export function initDashboard(port = 3001) {
    wss = new WebSocketServer({ port });
    console.log(`\n📊 Dashboard WS server started → ws://localhost:${port}`);
    console.log(`   Open dashboard.html in your browser\n`);

    wss.on('connection', (ws) => {
        dashClients.add(ws);
        console.log(`📟 Dashboard client connected (${dashClients.size} total)`);

        // Send welcome + current state
        ws.send(JSON.stringify({
            type: 'log',
            text: `Connected — balance $${mockState.balance.toFixed(2)} | Auto: ${mockState.autoEnabled ? 'ON' : 'OFF'}`
        }));

        ws.on('close',   () => dashClients.delete(ws));
        ws.on('message', (raw) => handleDashCommand(raw.toString()));
    });
}

// ─── BROADCAST ────────────────────────────────────────────
function broadcast(obj) {
    const msg = JSON.stringify(obj);
    for (const client of dashClients) {
        if (client.readyState === WebSocket.OPEN) client.send(msg);
    }
}

// ─── COMMAND HANDLER ──────────────────────────────────────
function handleDashCommand(raw) {
    try {
        const parsed = JSON.parse(raw);
        const { action, kellyOverride } = parsed;

        switch (action) {

            // ── Auto trading toggle ──────────────────────────
            case 'auto_on':
                mockState.autoEnabled = true;
                console.log(`\n🤖 [DASHBOARD] Auto trading ENABLED\n`);
                broadcast({ type: 'log', text: '🤖 Auto trading ENABLED' });
                break;

            case 'auto_off':
                mockState.autoEnabled = false;
                console.log(`\n⏸  [DASHBOARD] Auto trading DISABLED\n`);
                broadcast({ type: 'log', text: '⏸ Auto trading DISABLED' });
                break;

            // ── Skip current session entry ───────────────────
            case 'skip':
                if (!mockState.position) {
                    mockState.enteredThisSession = true;
                    console.log(`\n⏭  [DASHBOARD] Session entry SKIPPED\n`);
                    broadcast({ type: 'log', text: '⏭ Session entry skipped by user' });
                } else {
                    broadcast({ type: 'log', text: '⚠️ Already in position — skip ignored' });
                }
                break;

            // ── Manual force buys ────────────────────────────
            // kellyOverride from dashboard is a fraction (0–1), e.g. 0.10 = 10%
            case 'buy_up':
                if (!mockState.position && state.currentTokenIds.length >= 2) {
                    if (lastPrices.up) forceBuy('UP', lastPrices.up, kellyOverride);
                    else broadcast({ type: 'log', text: '⚠️ No price data yet' });
                } else {
                    broadcast({ type: 'log', text: '⚠️ Already in position or no market' });
                }
                break;

            case 'buy_down':
                if (!mockState.position && state.currentTokenIds.length >= 2) {
                    if (lastPrices.down) forceBuy('DOWN', lastPrices.down, kellyOverride);
                    else broadcast({ type: 'log', text: '⚠️ No price data yet' });
                } else {
                    broadcast({ type: 'log', text: '⚠️ Already in position or no market' });
                }
                break;

            // ── Manual force sell ────────────────────────────
            case 'sell':
                if (mockState.position) {
                    const price = mockState.position === 'UP' ? lastPrices.up : lastPrices.down;
                    if (price) forceSell(price);
                    else broadcast({ type: 'log', text: '⚠️ No price data for close' });
                } else {
                    broadcast({ type: 'log', text: '⚠️ No open position to close' });
                }
                break;

            default:
                broadcast({ type: 'log', text: `⚠️ Unknown action: ${action}` });
        }
    } catch (e) {
        console.error('Dashboard command error:', e.message);
    }
}

// ─── Force-buy helper ─────────────────────────────────────
// kellyOverride: fractional value from dashboard (0–1), e.g. 0.10 for 10%
// Falls back to STRATEGY.KELLY_FRACTION if not provided or invalid.
function forceBuy(side, price, kellyOverride) {
    const fraction = (typeof kellyOverride === 'number' && kellyOverride > 0 && kellyOverride <= 1)
        ? kellyOverride
        : STRATEGY.KELLY_FRACTION;

    const invest = parseFloat((mockState.balance * fraction).toFixed(4));
    const shares = invest / price;

    mockState.entryPrice         = price;
    mockState.entryTime          = Date.now();
    mockState.shares             = shares;
    mockState.invest             = invest;
    mockState.balance            = parseFloat((mockState.balance - invest).toFixed(4));
    mockState.position           = side;
    mockState.enteredThisSession = true;

    const pctLabel = `${(fraction * 100).toFixed(0)}%`;
    const msg = `⚡ FORCED BUY ${side} at $${price.toFixed(3)} | Invested $${invest.toFixed(2)} (${pctLabel} Kelly)`;
    console.log('\n' + msg + '\n');

    broadcast({
        type: 'trade', action: 'entry', pnl: 0,
        time: new Date().toLocaleTimeString('en-US', { hour12: false }),
        text: msg,
    });
}

// ─── Force-sell helper ────────────────────────────────────
function forceSell(price) {
    const proceeds = mockState.shares * price;
    const pnl      = proceeds - mockState.invest;
    mockState.balance = parseFloat((mockState.balance + proceeds).toFixed(4));

    const msg = `⚡ FORCED SELL ${mockState.position} at $${price.toFixed(3)} | P&L: ${pnl >= 0 ? '+' : ''}$${pnl.toFixed(2)} | Balance: $${mockState.balance.toFixed(2)}`;
    console.log('\n' + msg + '\n');

    broadcast({
        type: 'trade', action: 'exit', pnl,
        time: new Date().toLocaleTimeString('en-US', { hour12: false }),
        text: msg,
    });

    mockState.position   = null;
    mockState.shares     = 0;
    mockState.invest     = 0;
    mockState.entryPrice = 0;
    mockState.entryTime  = 0;
}

// ─── BROADCAST HELPERS ────────────────────────────────────
// Call inside your price-feed interval after log.feed():
export function broadcastTick({ up, down, secondsLeft, slug, balance, position, entryPrice, invest, shares, isPrime, autoEnabled }) {
    lastPrices.up   = parseFloat(up);
    lastPrices.down = parseFloat(down);

    broadcast({
        type: 'tick',
        time: new Date().toLocaleTimeString('en-US', { hour12: false }),
        up, down, secondsLeft, slug, balance,
        position, entryPrice, invest, shares,
        isPrime, autoEnabled,
    });
}

// Call inside log.trade():
export function broadcastTrade({ action, pnl, text, up, down }) {
    broadcast({
        type: 'trade', action, pnl,
        time: new Date().toLocaleTimeString('en-US', { hour12: false }),
        text, up, down,
    });
}

// Call inside syncMarketSession() when slug changes:
export function broadcastSession(slug) {
    broadcast({ type: 'session', slug });
}

// ─── HOW TO INTEGRATE ─────────────────────────────────────
//
//  1. npm install ws
//
//  2. Add to mockState:
//       autoEnabled: true,
//
//  3. Import at top of your bot file:
//       import {
//         initDashboard, broadcastTick, broadcastTrade,
//         broadcastSession, lastPrices
//       } from './dashboard-ws.js';
//
//  4. In main(), before setInterval calls:
//       initDashboard(3001);
//
//  5. In the price-feed setInterval, after log.feed(...):
//       broadcastTick({
//           up: upRes.price, down: downRes.price,
//           secondsLeft, slug: state.currentSlug,
//           balance: mockState.balance,
//           position: mockState.position,
//           entryPrice: mockState.entryPrice,
//           invest: mockState.invest,
//           shares: mockState.shares,
//           isPrime: isInPrimeHour(),
//           autoEnabled: mockState.autoEnabled,
//       });
//
//  6. In log.trade():
//       broadcastTrade({ action: isEntry ? 'entry' : 'exit', pnl, text: msg, up, down });
//
//  7. In syncMarketSession() when slug changes:
//       broadcastSession(slug);
//
//  8. In runStrategy() entry block, gate on auto flag:
//       if (!mockState.autoEnabled) return;
//
//  9. In handleDashCommand (this file), forceBuy already reads
//     mockState and STRATEGY from your bot's scope — make sure
//     this file is in the same module context or pass them in.