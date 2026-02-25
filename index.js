import 'dotenv/config';
import { ClobClient } from '@polymarket/clob-client';
import { Wallet } from 'ethers';
import axios from 'axios';
import http from 'http';
import https from 'https';
import fs from 'fs';
import { WebSocketServer, WebSocket } from 'ws';

const httpAgent  = new http.Agent({ keepAlive: true });
const httpsAgent = new https.Agent({ keepAlive: true });

const getLogFileName = () => {
    const date = new Date().toISOString().split('T')[0];
    return `./logs/logs_5m_${date}.csv`;
};

const writeToCSV = (dataArray) => {
    const fileName = getLogFileName();
    const row = dataArray.join(',') + '\n';
    if (!fs.existsSync(fileName)) {
        const header = "Timestamp,Slug,RealBalance,MockBalance,Position,UpPrice,DownPrice,Event\n";
        fs.writeFileSync(fileName, header);
    }
    fs.appendFileSync(fileName, row);
};

const CONFIG = {
    HOST:      'https://clob.polymarket.com',
    GAMMA_API: 'https://gamma-api.polymarket.com',
    CHAIN_ID:  137,
};

const SESSION_DURATION_SECONDS = 5 * 60;

// ============================================================
// STRATEGY — Data-driven from Feb 17–23 2026 tick analysis
//
//  ENTRY CONDITIONS (all must be true):
//    1. UTC hour is one of the 8 prime hours (23,14,18,2,7,1,5,10)
//    2. Winning side (higher) price is $0.75 – $0.85
//    3. Between 60–120 seconds remain in the market
//    4. No position already open this session
//    5. Auto trading is enabled
//
//  BET SIZING:
//    Kelly fraction of current bankroll (default 70%)
//    Overridable from dashboard per-trade
//
//  EXIT:
//    $0.99 reached  → WIN  (~400% profit at $0.15 entry)
//    Session ends   → LOSS (full bet lost — binary outcome)
//    No stop-loss   — the market resolves in ≤5 min anyway
//
//  SOURCE: 1.8M tick samples · 538 qualifying events · $10→$21,849
// ============================================================
const STRATEGY = {
    MIN_ENTRY_PRICE:    0.75,
    MAX_ENTRY_PRICE:    0.85,
    MIN_TTE_SECONDS:    60,
    ENTRY_SECONDS_LEFT: 120,
    KELLY_FRACTION:     0.7,   // default; overridable from dashboard
    PROFIT_TARGET:      0.99,
};

const PRIME_HOURS_LOCAL = new Set([1, 2, 5, 7, 10, 14, 18, 23]);

let mockState = {
    balance:             25.86,
    position:            null,    // 'UP' | 'DOWN' | null
    entryPrice:          0,
    entryTime:           0,
    shares:              0,
    invest:              0,
    sessionEndTime:      0,
    enteredThisSession:  false,
    autoEnabled:         true,    // controlled from dashboard toggle
};

// Tracks latest prices so dashboard manual commands can reference them
const lastPrices = { up: 0, down: 0 };

// ============================================================
// HOUR CHECK — GMT+2 local time (Harare)
// ============================================================
function isInPrimeHour() {
    const hourLocal = new Date().getHours();
    // return PRIME_HOURS_LOCAL.has(hourLocal);
    return true;
}

// ============================================================
// DASHBOARD — WebSocket server
// ============================================================
let wss;
const dashClients = new Set();

function initDashboard(port = 3001) {
    wss = new WebSocketServer({ port });
    console.log(`\n📊 Dashboard server started → ws://localhost:${port}`);
    console.log(`   Open dashboard.html in your browser\n`);

    wss.on('connection', (ws) => {
        dashClients.add(ws);
        console.log(`📟 Dashboard client connected (${dashClients.size} total)`);

        // Send current state on connect so the dashboard is in sync
        ws.send(JSON.stringify({
            type: 'log',
            text: `Connected — balance $${mockState.balance.toFixed(2)} | Auto: ${mockState.autoEnabled ? 'ON' : 'OFF'}`
        }));

        ws.on('close',   () => dashClients.delete(ws));
        ws.on('message', (raw) => handleDashCommand(raw.toString()));
    });
}

function broadcast(obj) {
    const msg = JSON.stringify(obj);
    for (const client of dashClients) {
        if (client.readyState === WebSocket.OPEN) client.send(msg);
    }
}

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
// kellyOverride: fractional override from dashboard (0–1), e.g. 0.10 for 10%
// Falls back to STRATEGY.KELLY_FRACTION if not provided.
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

    const time = new Date().toLocaleTimeString('en-US', { hour12: false });
    writeToCSV([time, state.currentSlug, state.currentBalance, mockState.balance.toFixed(2), side, lastPrices.up, lastPrices.down, `FORCE BUY ${side}`]);
    broadcast({ type: 'trade', action: 'entry', pnl: 0, time, text: msg });
}

// ─── Force-sell helper ────────────────────────────────────
function forceSell(price) {
    const proceeds = mockState.shares * price;
    const pnl      = proceeds - mockState.invest;
    mockState.balance = parseFloat((mockState.balance + proceeds).toFixed(4));

    const msg = `⚡ FORCED SELL ${mockState.position} at $${price.toFixed(3)} | P&L: ${pnl >= 0 ? '+' : ''}$${pnl.toFixed(2)} | Balance: $${mockState.balance.toFixed(2)}`;
    console.log('\n' + msg + '\n');

    const time = new Date().toLocaleTimeString('en-US', { hour12: false });
    writeToCSV([time, state.currentSlug, state.currentBalance, mockState.balance.toFixed(2), 'NONE', lastPrices.up, lastPrices.down, 'FORCE SELL']);
    broadcast({ type: 'trade', action: 'exit', pnl, time, text: msg });

    mockState.position   = null;
    mockState.shares     = 0;
    mockState.invest     = 0;
    mockState.entryPrice = 0;
    mockState.entryTime  = 0;
}

// ============================================================
// LOGGING
// ============================================================
const log = {
    trade: (msg, details = {}) => {
        console.log(`\n💰 [MOCK TRADE] ${msg}\n`);
        const time = new Date().toLocaleTimeString('en-US', { hour12: false });
        writeToCSV([
            time, state.currentSlug, state.currentBalance,
            mockState.balance.toFixed(2), mockState.position || 'NONE',
            details.up ?? '', details.down ?? '', `TRADE: ${msg}`
        ]);
        const isEntry   = msg.includes('ENTRY');
        const pnlMatch  = msg.match(/P&L: ([+\-]?\$?[\d.]+)/);
        const rawPnl    = pnlMatch ? pnlMatch[1].replace('$', '') : '0';
        const pnl       = parseFloat(rawPnl);
        broadcast({
            type:   'trade',
            action: isEntry ? 'entry' : 'exit',
            pnl,
            time,
            text:   msg,
            up:     details.up,
            down:   details.down,
        });
    },

    feed: (up, down, realBal, slug, timeLeft, pct) => {
        const time      = new Date().toLocaleTimeString('en-US', { hour12: false });
        const hourLocal = new Date().getHours();
        const pos       = mockState.position || 'NONE';
        const autoTag   = mockState.autoEnabled ? '🤖 AUTO' : '⏸ MANUAL';
        const hourTag   = isInPrimeHour()
            ? `  ⚡ ${String(hourLocal).padStart(2,'0')}:xx PRIME`
            : `  💤 ${String(hourLocal).padStart(2,'0')}:xx skip`;
        console.log(
            `[${time}] [${slug}] [$${mockState.balance.toFixed(2)} | ${pos}] [${autoTag}]` +
            ` | UP: $${Number.parseFloat(up).toFixed(3)}` +
            ` | DOWN: $${Number.parseFloat(down).toFixed(3)}` +
            ` | ${pct.toFixed(1)}% | ${timeLeft}s left${hourTag}`
        );
        writeToCSV([time, slug, realBal, mockState.balance.toFixed(2), pos, up, down, 'TICK']);

        broadcast({
            type:       'tick',
            time,
            up,
            down,
            secondsLeft: timeLeft,
            slug,
            balance:    mockState.balance,
            position:   mockState.position,
            entryPrice: mockState.entryPrice,
            invest:     mockState.invest,
            shares:     mockState.shares,
            isPrime:    isInPrimeHour(),
            autoEnabled: mockState.autoEnabled,
        });
    },
};

let state = {
    publicClient:    new ClobClient(CONFIG.HOST, CONFIG.CHAIN_ID),
    authClient:      null,
    currentBalance:  '0.00',
    currentTokenIds: [],
    currentSlug:     'Searching...'
};

// ============================================================
// MARKET SESSION SYNC
// ============================================================
async function syncMarketSession() {
    try {
        const now  = Math.floor(Date.now() / 1000);
        const slug = `btc-updown-5m-${Math.floor(now / 300) * 300}`;

        const { data } = await axios.get(`${CONFIG.GAMMA_API}/markets`, {
            params: { slug }, httpAgent, httpsAgent
        });
        const market = Array.isArray(data) ? data[0] : data;

        if (market?.active) {
            const newIds = typeof market.clobTokenIds === 'string'
                ? JSON.parse(market.clobTokenIds) : market.clobTokenIds;

            if (JSON.stringify(newIds) !== JSON.stringify(state.currentTokenIds)) {
                if (mockState.position) {
                    console.log(`\n⚠️  New session but position still open (${mockState.position}) — waiting...\n`);
                    return;
                }

                state.currentTokenIds        = newIds;
                state.currentSlug            = slug;
                mockState.sessionEndTime     = new Date(market.endDate).getTime();
                mockState.enteredThisSession = false;
                mockState.position           = null;
                mockState.shares             = 0;
                mockState.invest             = 0;
                mockState.entryPrice         = 0;

                const hourLocal = new Date().getHours();
                const prime    = isInPrimeHour();
                console.log(
                    `\n📍 New Session: ${slug}` +
                    ` | Ends: ${market.endDate}` +
                    ` | ${String(hourLocal).padStart(2,'0')}:xx local` +
                    ` | ${prime ? '⚡ PRIME HOUR — watching for entry' : '💤 Off-peak — will skip'}` +
                    ` | Auto: ${mockState.autoEnabled ? '🤖 ON' : '⏸ OFF'}`
                );

                broadcast({ type: 'session', slug });
            }
        }
    } catch (e) { /* silent */ }
}

// ============================================================
// STRATEGY ENGINE
// ============================================================
function runStrategy(upPrice, downPrice) {
    const now  = Date.now();
    const up   = parseFloat(upPrice);
    const down = parseFloat(downPrice);

    const secondsLeft = Math.max(0, Math.floor((mockState.sessionEndTime - now) / 1000));
    const sessionPct  = 100 - ((secondsLeft / SESSION_DURATION_SECONDS) * 100);

    // ── ENTRY ──────────────────────────────────────────────
    if (!mockState.position && !mockState.enteredThisSession) {

        // Gate on auto-trading flag
        if (!mockState.autoEnabled) return;

        if (!isInPrimeHour()) return;

        if (secondsLeft > STRATEGY.ENTRY_SECONDS_LEFT || secondsLeft < STRATEGY.MIN_TTE_SECONDS) return;

        const winner      = up > down ? 'UP' : 'DOWN';
        const winnerPrice = winner === 'UP' ? up : down;

        if (winnerPrice < STRATEGY.MIN_ENTRY_PRICE || winnerPrice > STRATEGY.MAX_ENTRY_PRICE) return;

        const invest = parseFloat((mockState.balance * STRATEGY.KELLY_FRACTION).toFixed(4));
        const shares = invest / winnerPrice;
        const upside = ((STRATEGY.PROFIT_TARGET / winnerPrice) - 1) * 100;

        mockState.entryPrice         = winnerPrice;
        mockState.entryTime          = now;
        mockState.shares             = shares;
        mockState.invest             = invest;
        mockState.balance            = parseFloat((mockState.balance - invest).toFixed(4));
        mockState.position           = winner;
        mockState.enteredThisSession = true;

        log.trade(
            `🚀 ENTRY: ${winner} (winning side) at $${winnerPrice.toFixed(3)}` +
            ` | Upside: ${upside.toFixed(1)}% to $0.99` +
            ` | Invested: $${invest.toFixed(2)} (${(STRATEGY.KELLY_FRACTION * 100).toFixed(0)}% Kelly)` +
            ` | Shares: ${shares.toFixed(2)}` +
            ` | ${secondsLeft}s remaining`,
            { up, down }
        );
        return;
    }

    // ── EXIT ───────────────────────────────────────────────
    if (!mockState.position) return;

    const price   = mockState.position === 'UP' ? up : down;
    const holdSec = (now - mockState.entryTime) / 1000;

    const isTarget = price >= STRATEGY.PROFIT_TARGET;
    const isExpiry = secondsLeft === 0;

    if (!isTarget && !isExpiry) {
        const pct = ((price / mockState.entryPrice) - 1) * 100;
        console.log(
            `   ⏳ ${mockState.position}: $${price.toFixed(3)}` +
            ` (${pct >= 0 ? '+' : ''}${pct.toFixed(1)}%)` +
            ` | $${mockState.invest.toFixed(2)} at risk | ~${secondsLeft}s left`
        );
        return;
    }

    const proceeds = mockState.shares * price;
    const pnl      = proceeds - mockState.invest;
    const pnlPct   = (pnl / mockState.invest) * 100;
    const mult     = price / mockState.entryPrice;

    mockState.balance = parseFloat((mockState.balance + proceeds).toFixed(4));

    const emoji  = isTarget ? '🎯' : '⏰';
    const reason = isTarget ? 'TARGET $0.99' : 'FORCE EXIT (SESSION END)';

    log.trade(
        `${emoji} EXIT: ${mockState.position} at $${price.toFixed(3)}` +
        ` | ${mult.toFixed(2)}x | ${reason}` +
        ` | Hold: ${holdSec.toFixed(1)}s` +
        ` | P&L: ${pnl >= 0 ? '+' : ''}$${pnl.toFixed(2)} (${pnlPct.toFixed(1)}%)` +
        ` | Balance: $${mockState.balance.toFixed(2)}`,
        { up, down }
    );

    mockState.position   = null;
    mockState.shares     = 0;
    mockState.invest     = 0;
    mockState.entryPrice = 0;
    mockState.entryTime  = 0;
}

// ============================================================
// MAIN
// ============================================================
async function main() {
    const { PRIVATE_KEY, FUNDER_ADDRESS } = process.env;
    const signer = new Wallet(PRIVATE_KEY);

    try {
        const l1 = new ClobClient(CONFIG.HOST, CONFIG.CHAIN_ID, signer, undefined, 1, FUNDER_ADDRESS);
        state.authClient = new ClobClient(
            CONFIG.HOST, CONFIG.CHAIN_ID, signer,
            await l1.deriveApiKey(), 1, FUNDER_ADDRESS
        );
        console.log('✅ Wallet Connected');
    } catch (e) { console.log('ℹ️  Auth Skipped'); }

    console.log(`\n🧠 Strategy: $${STRATEGY.MIN_ENTRY_PRICE}–$${STRATEGY.MAX_ENTRY_PRICE} winning side | Prime local hours (GMT+2): ${[...PRIME_HOURS_LOCAL].sort((a,b)=>a-b).join(', ')} | ${STRATEGY.KELLY_FRACTION * 100}% Kelly`);
    console.log(`💵 Starting balance: $${mockState.balance.toFixed(2)}`);
    console.log(`🤖 Auto trading: ON\n`);

    initDashboard(3001);

    await syncMarketSession();

    // Price feed — every 500ms
    setInterval(async () => {
        if (state.currentTokenIds.length < 2) return;
        try {
            const [upRes, downRes] = await Promise.all([
                state.publicClient.getPrice(state.currentTokenIds[0], 'BUY').catch(() => null),
                state.publicClient.getPrice(state.currentTokenIds[1], 'BUY').catch(() => null)
            ]);
            if (upRes?.price && downRes?.price) {
                lastPrices.up   = parseFloat(upRes.price);
                lastPrices.down = parseFloat(downRes.price);

                const secondsLeft = Math.max(0, Math.floor((mockState.sessionEndTime - Date.now()) / 1000));
                const sessionPct  = 100 - ((secondsLeft / SESSION_DURATION_SECONDS) * 100);
                log.feed(upRes.price, downRes.price, state.currentBalance, state.currentSlug, secondsLeft, sessionPct);
                runStrategy(upRes.price, downRes.price);
            }
        } catch (e) { /* silent */ }
    }, 500);

    // Session sync — every 20s
    setInterval(syncMarketSession, 20000);
}

main();