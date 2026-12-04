// 2.51.6 — service-worker.js: the app shell is served from the worker's own
// cache (no ~25 trips to the server before sign-in, no hang on a stalled
// connection); other network-first files fall back to the cache after a time
// limit; the Firebase SDK is preloaded at the versions firebase-init.js uses.
const fs = require('fs'); const path = require('path'); const vm = require('vm');
const root = path.join(__dirname, '..');
const src = fs.readFileSync(path.join(root, 'service-worker.js'), 'utf8');
const ORIGIN = 'https://ot.techorchestrator.cloud';
const handlers = {};
const self = {
    addEventListener: (t, fn) => { handlers[t] = fn; },
    registration: { scope: ORIGIN + '/' },
    clients: { claim: () => Promise.resolve() },
    skipWaiting: () => Promise.resolve(), location: { origin: ORIGIN }
};
// A cache keyed by absolute URL (exact match, query included, like the real one).
let store = new Map();
const abs = r => new URL(typeof r === 'string' ? r : r.url, ORIGIN + '/').href;
const cache = {
    match: async r => store.get(abs(r)),
    put: async (r, res) => { store.set(abs(r), res); },
    addAll: async () => {}, add: async () => {}
};
const caches = { open: async () => cache, keys: async () => [], delete: async () => true };
// fetch: scripted per test. 'hang' never answers; otherwise answers at once.
let net = {}; let fetched = [];
const fakeFetch = req => {
    const u = abs(req); fetched.push(u);
    const how = net[u];
    if (how === 'hang') return new Promise(() => {});
    if (how === 'fail') return Promise.reject(new TypeError('Failed to fetch'));
    return Promise.resolve({ ok: true, from: 'network', url: u, clone() { return this; } });
};
// Time limits run 100x faster so the test does not wait 4 s.
const fastTimeout = (fn, ms) => setTimeout(fn, Math.max(1, (ms || 0) / 100));
function Request(r) { return { url: abs(r), mode: (r && r.mode) || 'cors' }; }
vm.runInNewContext(src, { self, caches, fetch: fakeFetch, URL, console, Promise, Request, setTimeout: fastTimeout, clearTimeout, Set });

async function go(url, mode) {
    let p = null;
    handlers.fetch({ request: { url: ORIGIN + url, method: 'GET', mode: mode || 'cors' }, respondWith: x => { p = x; } });
    return p ? await p : 'not handled';
}
const cached = name => ({ ok: true, from: 'cache', name, clone() { return this; } });
const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });

(async () => {
    const reset = () => { store = new Map(); net = {}; fetched = []; };

    reset();
    store.set(ORIGIN + '/index.html', cached('index'));
    store.set(ORIGIN + '/script.js', cached('script'));
    net[ORIGIN + '/'] = 'hang'; net[ORIGIN + '/script.js'] = 'hang';
    let r = await go('/', 'navigate');
    t('membuka app: index.html dari cache, tanpa menunggu server', [r.from, r.name, fetched.length], ['cache', 'index', 0]);
    r = await go('/?action=damage', 'navigate');
    t('tautan ?action=… juga dari cache', [r.from, r.name], ['cache', 'index']);
    r = await go('/script.js');
    t('script.js dari cache, tanpa ke server', [r.from, r.name, fetched.length], ['cache', 'script', 0]);

    reset();
    r = await go('/js/boot.js');
    t('file inti belum di cache: ambil dari server', [r.from, fetched], ['network', [ORIGIN + '/js/boot.js']]);

    reset();
    store.set(ORIGIN + '/models3d-frame.html', cached('frame'));
    store.set(ORIGIN + '/index.html', cached('index'));
    r = await go('/models3d-frame.html', 'navigate');
    t('halaman lain (iframe 3D) tidak diganti index.html', [r.from, r.name], ['cache', 'frame']);

    reset();
    store.set(ORIGIN + '/data/agri-facts.json', cached('facts-old'));
    net[ORIGIN + '/data/agri-facts.json'] = 'hang';
    r = await go('/data/agri-facts.json');
    t('koneksi macet: salinan cache dipakai setelah batas waktu', [r.from, r.name], ['cache', 'facts-old']);

    reset();
    store.set(ORIGIN + '/data/agri-facts.json', cached('facts-old'));
    r = await go('/data/agri-facts.json');
    t('koneksi lancar: versi terbaru dari server', r.from, 'network');

    reset();
    store.set(ORIGIN + '/data/agri-facts.json', cached('facts-old'));
    net[ORIGIN + '/data/agri-facts.json'] = 'fail';
    r = await go('/data/agri-facts.json');
    t('offline: salinan cache', [r.from, r.name], ['cache', 'facts-old']);

    reset();
    let late; net[ORIGIN + '/data/agri-facts.json'] = 'hang';
    const p = go('/data/agri-facts.json').then(x => { late = x; });
    await new Promise(res => setTimeout(res, 100));
    t('tidak ada cache: tetap menunggu server (tidak menyerah)', late, undefined);
    void p;

    // Firebase SDK preloaded at exactly the versions firebase-init.js imports.
    const html = fs.readFileSync(path.join(root, 'index.html'), 'utf8');
    const init = fs.readFileSync(path.join(root, 'firebase-init.js'), 'utf8');
    const pre = [...html.matchAll(/rel="modulepreload" href="(https:\/\/www\.gstatic\.com\/firebasejs\/[^"]+)"/g)].map(m => m[1]).sort();
    // App Check is only preloaded while it is on (a site key is set).
    const appCheckOn = !/const APP_CHECK_SITE_KEY = '';/.test(init);
    const want = ['firebase-app', 'firebase-firestore', 'firebase-auth', ...(appCheckOn ? ['firebase-app-check'] : [])]
        .map(n => (init.match(new RegExp(`https://www\\.gstatic\\.com/firebasejs/[0-9.]+/${n}\\.js`)) || [''])[0]).sort();
    t('modulepreload = modul yang diimpor firebase-init.js (versi sama)', pre, want);
    t('CACHE_NAME dan APP_VERSION sama', (src.match(/tractor-monitor-([0-9.]+)/) || [])[1],
        (fs.readFileSync(path.join(root, 'js', 'version.js'), 'utf8').match(/APP_VERSION = 'v([0-9.]+)'/) || [])[1]);

    let pass = 0;
    T.forEach(x => { if (x.pass) pass++; console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}${x.pass ? '' : `\n        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`}`); });
    console.log(`\n${pass}/${T.length} lulus`);
    process.exit(pass === T.length ? 0 : 1);
})();
