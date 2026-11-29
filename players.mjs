// Synthetic player spike for the op7 relay + signaller (no deps, Node >= 22).
//   node players.mjs --players 1000 --secs 120 --ramp 30 --workers 16 --relay ws://H:18791 --signal ws://H:18790
// Players split evenly over the four games; each match is a star (guests <-> host through relay pipes), Ocean adds
// a guest mesh. Per-pipe rates come from the games' net code (Road's host re-broadcast dominates). Every player also
// holds a PeerJS signalling socket with a 5 s heartbeat. Prints a 10 s time series and a summary.
import { fork } from 'node:child_process';
const A = process.argv.slice(2);
const arg = (k, d) => (A.includes('--' + k) ? A[A.indexOf('--' + k) + 1] : d);
const PLAYERS = +arg('players', 1000), SECS = +arg('secs', 120), RAMP = +arg('ramp', 30), WORKERS = +arg('workers', 16);
const RELAY = arg('relay'), SIGNAL = arg('signal'), SHARDS = +arg('shards', 0), BATCH = +arg('batch', 0), HUB = A.includes('--hub'); // --batch MS: PhoneRelay.js's batching (a quiet link sends at once, then messages wait out the window and leave as one frame) // --shards N: RELAY's port is the base, link id's first character picks base+shard (like the tunnel's path rules)
// [bytes/s, msgs/s] per direction of one pipe
const GAMES = {
    ocean: { n: 8, up: [450, 10], down: [3500, 40], mesh: [400, 10] },
    road: { n: 6, up: [1300, 30], down: [6000, 120] }, // down was 70000 before Road a844908 (host relay deltas),
    gaza: { n: 8, up: [1300, 20], down: [12000, 40] },
    lsc: { n: 16, up: [2600, 20], down: [20000, 25] },
};

if (A[0] !== 'worker') {
    // build matches, deal them to workers
    const names = Object.keys(GAMES), matches = [];
    let left = PLAYERS, gi = 0;
    const per = Object.fromEntries(names.map((g) => [g, Math.floor(PLAYERS / names.length)]));
    per[names[0]] += PLAYERS - Object.values(per).reduce((a, b) => a + b, 0);
    for (const g of names) { let p = per[g]; while (p > 0) { const k = Math.min(GAMES[g].n, p); matches.push({ g, k }); p -= k; } }
    void left; void gi;
    for (let i = matches.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [matches[i], matches[j]] = [matches[j], matches[i]]; }
    let pipes = 0;
    for (const m of matches) { const guests = m.k - 1; pipes += guests + (GAMES[m.g].mesh ? Math.min(guests * (guests - 1) / 2, guests * 4) : 0); }
    console.log(`players ${PLAYERS}, matches ${matches.length}, relay pipes wanted ${pipes} (${pipes * 2} sockets), signal sockets ${PLAYERS}, workers ${WORKERS}`);
    const series = new Map(); const finals = []; const whyAll = {}; let ipBase = 0;
    const kids = Array.from({ length: WORKERS }, (_, w) => {
        const mine = matches.filter((_, i) => i % WORKERS === w);
        const c = fork(new URL(import.meta.url).pathname, ['worker'], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
        c.send({ matches: mine, ipBase, RELAY, SIGNAL, SECS, RAMP, GAMES, w, SHARDS, BATCH, HUB });
        ipBase += mine.reduce((a, m) => a + m.k, 0);
        c.on('message', (m) => {
            if (m.final) { finals.push(m.final); for (const [k, v] of Object.entries(m.why || {})) whyAll[k] = (whyAll[k] || 0) + v; return; }
            const s = series.get(m.t) || { t: m.t, pipes: 0, sig: 0, rx: 0, msgs: 0, gm: 0, lat: [], refused: 0, closed: 0, stalled: 0, n: 0 };
            s.gm += m.gm; s.pipes += m.pipes; s.sig += m.sig; s.rx += m.rx; s.msgs += m.msgs; s.lat.push(...m.lat); s.refused += m.refused; s.closed += m.closed; s.stalled += m.stalled; s.n++;
            series.set(m.t, s);
            if (s.n === WORKERS) {
                s.lat.sort((a, b) => a - b); const q = (p) => (s.lat.length ? s.lat[Math.min(s.lat.length - 1, Math.floor(s.lat.length * p))].toFixed(0) : '-');
                console.log(`t=${String(s.t).padStart(4)}s  pipes ${String(s.pipes).padStart(5)}  signal ${String(s.sig).padStart(5)}  relayed ${(s.rx / 10 / 1048576).toFixed(1).padStart(6)} MB/s  ${Math.round(s.msgs / 10).toString().padStart(7)} msg/s  lat p50 ${q(.5)}ms p99 ${q(.99)}ms  refused ${s.refused} closed ${s.closed} senderStalled ${s.stalled}  game ${Math.round(s.gm / 10)} msg/s`);
                series.delete(m.t);
            }
        });
        return new Promise((r) => c.on('exit', r));
    });
    await Promise.all(kids);
    const f = finals.reduce((a, b) => { for (const k in b) a[k] = (a[k] || 0) + b[k]; return a; }, {});
    console.log('WHY ' + JSON.stringify(whyAll));
    console.log('SUMMARY ' + JSON.stringify({ ...f, deliveredPct: f.sentB ? +(100 * f.rxB / f.sentB).toFixed(1) : 0, sentGB: +(f.sentB / 1e9).toFixed(2) }));
    process.exit(0);
}

// ---- worker ----
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const rid = () => Math.random().toString(36).slice(2, 12) + Math.random().toString(36).slice(2, 12);
const ALPHA = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
const pairId = () => Array.from(crypto.getRandomValues(new Uint8Array(18)), (x) => ALPHA[x & 63]).join(''); // as the games' PhoneRelay.js
process.once('message', async ({ matches, ipBase, RELAY, SIGNAL, SECS, RAMP, GAMES, w, SHARDS, BATCH, HUB }) => {
    // --relay A,B: several tunnels to one relay; each link picks one from its pair id exactly as PhoneRelay.js's relayUrlFor()
    const RELAYS = RELAY.split(',');
    const relayUrl = (id) => { if (RELAYS.length > 1) return RELAYS[ALPHA.indexOf(id[0]) % RELAYS.length]; if (!SHARDS) return RELAY; const u = new URL(RELAY); u.port = String(+u.port + Math.floor(ALPHA.indexOf(id[0]) * SHARDS / 64)); return u.href.replace(/\/$/, ''); };
    let ipn = ipBase;
    const ipOf = () => { const n = ipn++; return `10.${(n >> 16) & 255}.${(n >> 8) & 255}.${n & 255}`; };
    const st = { pipes: 0, sig: 0, rx: 0, msgs: 0, gm: 0, lat: [], refused: 0, closed: 0, stalled: 0 };
    const why = {};
    const fin = { pipesOk: 0, pipesRefused: 0, sigOk: 0, sigRefused: 0, sentB: 0, rxB: 0, dropsAtSender: 0, closedMid: 0 };
    const flows = []; // {ws, bytes, rate, size, credit}
    // --hub: host merging as PhoneRelay.js: once the relay advises it ({"t":"paired","hub":1}: it is busy), a match's
    // host opens /g/<hub>, its link ends join it, and all their batches leave as one hub frame ([i u8][len u32 LE]
    // [frame])… per shared BATCH window
    const hubs = [];
    const openHub = (ip) => {
        const id = pairId(), h = { id, ws: null, open: false, n: 0, members: [], last: 0, ends: [] };
        h.start = () => {
            if (h.ws) return;
            h.ws = sock(`${relayUrl(id)}/g/${id}`, ip);
            h.ws.onopen = () => { h.open = true; for (const f of h.ends) joinHub(h, f); h.ends = []; };
            h.ws.onerror = () => {};
            h.ws.onclose = () => { h.open = false; for (const f of h.members) { f.hub = null; f.joining = false; } };
        };
        hubs.push(h);
        return h;
    };
    const joinHub = (h, f) => {
        if (!h.open) { h.ends.push(f); return; }
        if (h.n >= 256 || f.ws.readyState !== 1) return;
        f.idx = h.n++; f.joining = true; h.members.push(f);
        f.ws.send(JSON.stringify({ t: 'join', g: h.id, i: f.idx }));
    };
    // a fake client address only for the LAN test copies: Cloudflare refuses (403) a client that sends cf-connecting-ip,
    // and through the tunnel every player has this machine's address anyway (tunnel.sh raises the per-address limits)
    const sock = (url, ip) => (url.startsWith('wss:') ? new WebSocket(url) : new WebSocket(url, { headers: { 'cf-connecting-ip': ip } }));
    const openPipe = (hostIp, guestIp, upRate, downRate, hub = null, phase = Math.random()) => new Promise((done) => {
        const id = pairId(); let paired = 0, failed = false;
        const ends = [[guestIp, 'a', upRate], [hostIp, 'b', downRate]].map(([ip, s, rate]) => {
            const ws = sock(`${relayUrl(id)}/r/${id}?s=${s}`, ip); ws.binaryType = 'arraybuffer';
            const f = { ws, rate: rate[0], size: Math.max(16, Math.round(rate[0] / rate[1])), mps: rate[1], credit: s === 'b' ? phase : Math.random(), live: false, pend: 0, pendAt: 0, lastFrame: 0 };
            ws.onmessage = (e) => {
                if (typeof e.data === 'string') {
                    if (e.data.includes('paired') && !f.live) {
                        f.live = true;
                        if (s === 'b' && hub) { if (e.data.includes('"hub":1')) hub.start(); joinHub(hub, f); }
                        if (++paired === 2) { st.pipes++; fin.pipesOk++; done(); }
                    }
                    else if (e.data.includes('"joined"')) { f.joining = false; f.hub = hub; }
                    else if (e.data.includes('"nojoin"')) f.joining = false;
                    return;
                }
                st.rx += e.data.byteLength; fin.rxB += e.data.byteLength; st.msgs++; st.gm += new Uint16Array(e.data, 8, 1)[0] || 1;
                if (Math.random() < 0.02) st.lat.push(performance.timeOrigin + performance.now() - new Float64Array(e.data, 0, 1)[0]);
            };
            ws.onclose = (ev) => { if (f.live) { st.closed++; fin.closedMid++; f.live = false; if (paired === 2) { paired = 3; st.pipes--; } if (Date.now() < end) { const k = `live close ${ev.code} ${s}${ev.reason ? ' ' + ev.reason : ''}`; why[k] = (why[k] || 0) + 1; } } else if (!failed) { failed = true; const k = `close ${ev.code} ${s}${f.opened ? ' after open' : ''}`; why[k] = (why[k] || 0) + 1; st.refused++; fin.pipesRefused++; done(); } };
            ws.onopen = () => { f.opened = true; };
            ws.onerror = () => {};
            return f;
        });
        flows.push(...ends);
        setTimeout(() => { if (paired < 2 && !failed) { failed = true; const k = `timeout paired=${paired} open=${ends.filter((e) => e.opened).length}`; why[k] = (why[k] || 0) + 1; st.refused++; fin.pipesRefused++; ends.forEach((e) => e.ws.close()); done(); } }, 20000);
    });
    const openSignal = (ip) => {
        const ws = sock(`${SIGNAL}/peerjs?key=oceanonline&id=lt${rid()}&token=${rid()}`, ip); let ok = false;
        ws.onmessage = (e) => { if (!ok && String(e.data).includes('OPEN')) { ok = true; st.sig++; fin.sigOk++; const hb = setInterval(() => ws.readyState === 1 ? ws.send('{"type":"HEARTBEAT"}') : clearInterval(hb), 5000); } };
        ws.onclose = () => { if (ok) st.sig--; else fin.sigRefused++; };
        ws.onerror = () => {};
    };
    // ramp: spread match joins over RAMP seconds
    const t0 = Date.now(); const end = t0 + (RAMP + SECS) * 1000;
    let tick = 0;
    const TICK = BATCH ? 5 : 20;
    const frameOf = (k, at, bytes) => { const b = new ArrayBuffer(Math.max(16, bytes)); new Float64Array(b, 0, 1)[0] = at; new Uint16Array(b, 8, 1)[0] = k; return b; };
    const sender = setInterval(() => {
        const now = performance.timeOrigin + performance.now();
        for (const f of flows) {
            if (!f.live) continue;
            f.credit += f.mps * TICK / 1000;
            while (f.credit >= 1) {
                f.credit -= 1;
                if ((f.hub ? f.hub.ws : f.ws).bufferedAmount > 256 * 1024) { st.stalled++; fin.dropsAtSender++; continue; }
                if (!BATCH && !f.hub && !f.joining) { f.ws.send(frameOf(1, now, f.size)); fin.sentB += f.size; continue; }
                if (!f.pend) f.pendAt = now;
                f.pend++;
            }
            // as PhoneRelay.js: a quiet link sends at once; inside a window messages wait and leave as one frame (4 bytes a message more)
            if (f.hub || f.joining) continue; // sent with its hub (or waiting for the join answer, as PhoneRelay.js)
            if (BATCH && f.pend && now - f.lastFrame >= BATCH) {
                const bytes = f.pend === 1 ? f.size : 1 + f.pend * (4 + f.size);
                f.ws.send(frameOf(f.pend, f.pendAt, bytes)); fin.sentB += Math.max(16, bytes);
                f.pend = 0; f.lastFrame = now;
            }
        }
        for (const h of hubs) {
            if (!h.open || now - h.last < (BATCH || 0)) continue;
            const recs = [];
            for (const f of h.members) {
                if (!f.hub || !f.live || !f.pend) continue;
                const bytes = f.pend === 1 ? f.size : 1 + f.pend * (4 + f.size);
                recs.push([f.idx, frameOf(f.pend, f.pendAt, bytes)]);
                f.pend = 0;
            }
            if (!recs.length) continue;
            let n = 0; for (const [, b] of recs) n += 5 + b.byteLength;
            const out = new Uint8Array(n), dv = new DataView(out.buffer); let o = 0;
            for (const [i, b] of recs) { out[o] = i; dv.setUint32(o + 1, b.byteLength, true); out.set(new Uint8Array(b), o + 5); o += 5 + b.byteLength; }
            h.ws.send(out); fin.sentB += n - 5 * recs.length; h.last = now;
        }
    }, TICK);
    const reporter = setInterval(() => {
        tick += 10; process.send({ t: tick, pipes: st.pipes, sig: st.sig, rx: st.rx, msgs: st.msgs, gm: st.gm, lat: st.lat, refused: st.refused, closed: st.closed, stalled: st.stalled });
        st.rx = 0; st.msgs = 0; st.gm = 0; st.lat = []; st.refused = 0; st.closed = 0; st.stalled = 0;
    }, 10000);
    const gap = (RAMP * 1000) / Math.max(1, matches.length);
    for (const m of matches) {
        const G = GAMES[m.g]; const ips = Array.from({ length: m.k }, ipOf);
        ips.forEach(openSignal);
        const hub = HUB && m.k > 2 ? openHub(ips[0]) : null; // a host with 2+ guests merges (PhoneRelay.js: 2+ links)
        const phase = Math.random(); // the host sends to all its guests in the same game tick
        for (let i = 1; i < m.k; i++) openPipe(ips[0], ips[i], G.up, G.down, hub, phase);
        if (G.mesh) { let c = 0; for (let i = 1; i < m.k; i++) for (let j = i + 1; j < m.k; j++) if (c++ < (m.k - 1) * 4) openPipe(ips[i], ips[j], G.mesh, G.mesh); }
        await sleep(gap);
    }
    while (Date.now() < end) await sleep(200);
    clearInterval(sender); await sleep(1500); clearInterval(reporter);
    process.send({ final: fin, why });
    await sleep(200); process.exit(0);
});
