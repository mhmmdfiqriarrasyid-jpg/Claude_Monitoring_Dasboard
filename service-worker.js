/* Tractor Monitoring Dashboard - Service Worker
   App shell from this worker's own cache (2.51.6), cache-first for static
   assets, network-only for Firebase live endpoints. A deploy reaches the
   device as a NEW worker (CACHE_NAME changes), which installs its whole shell
   in the background and takes over; the page then reloads itself
   (handleControllerChange in script.js). */

const CACHE_NAME = 'tractor-monitor-2.60.0';

// Same-origin core files — always revalidated from network first so a new
// deploy is picked up on the next reload (falls back to cache when offline).
const CORE = [
    './',
    './index.html',
    './js/version.js',
    './script.js',
    './js/units-edit.js',
    './js/implements.js',
    './js/coa.js',
    './js/radio.js',
    './js/radio-charts.js',
    './js/damage-log.js',
    './js/damage-photos.js',
    './js/unit-profile.js',
    './js/license-stock.js',
    './js/team.js',
    './js/shifts.js',
    './js/team-members.js',
    './js/work-logs.js',
    './js/report-calendar.js',
    './js/leave.js',
    './js/warehouse.js',
    './js/learning.js',
    './js/purchase.js',
    './js/devices.js',
    './js/vehicles.js',
    './js/stock.js',
    './js/decisions.js',
    './js/recap.js',
    './js/inspections.js',
    './js/data-quality.js',
    './js/master-lists.js',
    './js/datacheck.js',
    './js/paddocks.js',
    './js/license-plan.js',
    './js/offline-queue.js',
    './js/pending-edits.js',
    './js/pdf-tools.js',
    './js/boot.js',
    './projects.js',
    './tickets.js',
    './bast.js',
    './weeklyreport.js',
    './calendar.js',
    './tables.js',
    './models3d.js',
    './models3d-viewer.js',
    './models3d-frame.html',
    './functions/dailyCore.js',
    './report-assets/msg-cover.jpg',
    './report-assets/msg-content.jpg',
    './firebase-init.js',
    './style.css',
    './logo.png',
    './icons/icon-32.png',
    './icons/icon-192.png',
    './icons/apple-touch-icon.png',
    './icons/icon-96.png',
    './manifest.webmanifest',
    // Libraries and fonts, self-hosted since 2.11.1 (vendor/README.md).
    // vendor/xlsx.full.min.js lives in LIB_CACHE (below), kept across deploys.
    './vendor/chart.umd.js',
    './vendor/papaparse.min.js',
    './vendor/fonts.css',
    './vendor/fontawesome/css/all.min.css',
    './vendor/fontawesome/webfonts/fa-solid-900.woff2',
    './vendor/fontawesome/webfonts/fa-regular-400.woff2',
    './vendor/fonts/poppins-latin-500-normal.woff2',
    './vendor/fonts/poppins-latin-600-normal.woff2',
    './vendor/fonts/open-sans-latin-400-normal.woff2',
    './vendor/fonts/open-sans-latin-500-normal.woff2',
    './vendor/fonts/open-sans-latin-600-normal.woff2',
    './vendor/fonts/open-sans-latin-700-normal.woff2'
];

// Same-origin paths served network-first (kept fresh). Everything else
// same-origin (assets) is cache-first.
//
// These are resolved against the worker's own scope rather than written as
// absolute paths. Hosted in a subdirectory — a GitHub Pages project site, say,
// at /<repo>/ — absolute paths like '/style.css' never match the real request
// path, so the app shell silently fell back to cache-first and a fresh deploy
// kept serving the previous style.css and script.js.
const SCOPE_PATH = new URL('./', self.registration.scope).pathname;
const NETWORK_FIRST_PATHS = ['', 'index.html', 'js/version.js', 'script.js', 'js/units-edit.js', 'js/implements.js', 'js/coa.js', 'js/radio.js', 'js/radio-charts.js', 'js/damage-log.js', 'js/damage-photos.js', 'js/unit-profile.js', 'js/license-stock.js', 'js/team.js', 'js/shifts.js', 'js/team-members.js', 'js/work-logs.js', 'js/report-calendar.js', 'js/leave.js', 'js/warehouse.js', 'js/learning.js', 'js/purchase.js', 'js/devices.js', 'js/vehicles.js', 'js/stock.js', 'js/decisions.js', 'js/recap.js', 'js/inspections.js', 'js/data-quality.js', 'js/master-lists.js', 'js/datacheck.js', 'js/paddocks.js', 'js/license-plan.js', 'js/offline-queue.js', 'js/pending-edits.js', 'js/pdf-tools.js', 'js/boot.js', 'projects.js', 'tickets.js', 'bast.js', 'weeklyreport.js', 'calendar.js', 'tables.js', 'models3d.js', 'models3d-viewer.js', 'models3d-frame.html', 'functions/dailyCore.js', 'firebase-init.js', 'style.css', 'data/agri-facts.json']
    .map(file => SCOPE_PATH + file);

// Hosts whose responses must always go to the network (real-time data, auth).
const NETWORK_ONLY_HOSTS = [
    'firestore.googleapis.com',
    'firebasestorage.googleapis.com',   // 2.13.0: Learning Center files and videos
    'firebaseinstallations.googleapis.com',
    'firebaseremoteconfig.googleapis.com',
    'identitytoolkit.googleapis.com',
    'securetoken.googleapis.com',
    'www.googleapis.com',
    'firebaselogging-pa.googleapis.com',
    'fcmregistrations.googleapis.com'
];

// 2.47.4: big libraries kept across deploys (each deploy used to drop them, and the Excel
// reader — ~900 KB — then had to come down again on the next import, often on a weak field
// signal). Fetched once in the background after a deploy; served from here.
const LIB_CACHE = 'ot-libs-2';   // 2.51.13: xlsx 0.20.3 (bump when a LIB_FILES file changes)
const LIB_FILES = ['./vendor/xlsx.full.min.js'];
const isLib = url => LIB_FILES.some(f => url.pathname.endsWith(f.slice(1)));

self.addEventListener('install', event => {
    event.waitUntil((async () => {
        const cache = await caches.open(CACHE_NAME);
        // The app shell must be complete and from THIS deploy: cache:'reload'
        // skips the browser's HTTP cache (GitHub Pages sends max-age=600), so
        // a fresh index.html is never paired with the previous script.js. If
        // any core file fails, install fails and the old worker — with a
        // complete cache — stays in charge.
        await cache.addAll(CORE.map(u => new Request(u, { cache: 'reload' })));
    })());
    self.skipWaiting();
});

self.addEventListener('activate', event => {
    event.waitUntil((async () => {
        const keys = await caches.keys();
        await Promise.all(keys.filter(k => k !== CACHE_NAME && k !== LIB_CACHE).map(k => caches.delete(k)));
        await self.clients.claim();
        // Best effort: a weak signal leaves it for next time (or the first import fetches it).
        try {
            const lib = await caches.open(LIB_CACHE);
            for (const f of LIB_FILES) if (!(await lib.match(f))) await lib.add(f).catch(() => {});
        } catch (_) { /* next time */ }
    })());
});

self.addEventListener('message', event => {
    if (event.data === 'SKIP_WAITING') self.skipWaiting();
});

self.addEventListener('fetch', event => {
    if (event.request.method !== 'GET') return;

    let url;
    try { url = new URL(event.request.url); } catch (e) { return; }

    // Firebase/Firestore live endpoints: never cache, never intercept.
    if (NETWORK_ONLY_HOSTS.includes(url.hostname)) return;

    const sameOrigin = url.origin === self.location.origin;
    const isNavigation = event.request.mode === 'navigate';
    const isCorePath = sameOrigin && NETWORK_FIRST_PATHS.includes(url.pathname);

    // 2.51.6: the app shell comes from this worker's cache. It used to be
    // network-first with no time limit: every open made ~25 trips to the
    // server one after another before the sign-in form could work, and a
    // connection that stalled (full bars, no data moving) never fell back to
    // the cache at all — the app just hung. The shell in this cache was
    // installed in one piece for this worker's version, so serving it never
    // pairs a new index.html with an old script.js. New deploys arrive as a
    // new worker (see the header above).
    if (isShellRequest(url)) {
        event.respondWith(shellFirst(event.request, isNavigation && isAppPage(url)));
        return;
    }

    // Other network-first paths (data/agri-facts.json) and other pages:
    // fresh when the network answers in time, the cached copy when it does not.
    if (isNavigation || isCorePath) {
        event.respondWith(networkFirst(event.request));
        return;
    }

    // Cache-first for everything else (static assets, CDN libs, fonts).
    event.respondWith(cacheFirst(event.request));
});

// Same-origin files of the shell: everything in CORE, installed together.
// (data/agri-facts.json is not in CORE: it changes without a deploy.)
const SHELL_PATHS = new Set(CORE.map(u => new URL(u, self.registration.scope).pathname));
function isShellRequest(url) {
    if (url.origin !== self.location.origin) return false;
    return SHELL_PATHS.has(url.pathname);
}
// The app's own page (with or without ?action=…), as opposed to another page
// such as models3d-frame.html, which is a shell file of its own.
const isAppPage = url => url.pathname === SCOPE_PATH || url.pathname === SCOPE_PATH + 'index.html';

// How long a network-first request waits before the cached copy is used.
const NETWORK_TIMEOUT_MS = 4000;

async function shellFirst(request, isAppNavigation) {
    const cache = await caches.open(CACHE_NAME);
    // A navigation carries ?action=… and the like; the shell is one page.
    const cached = isAppNavigation
        ? (await cache.match('./index.html')) || (await cache.match('./'))
        : await cache.match(request);
    if (cached) return cached;
    // Not in the cache (first visit, or the browser evicted it): the network.
    return networkFirst(request);
}

async function networkFirst(request) {
    const cache = await caches.open(CACHE_NAME);
    // 'no-cache': revalidate with the server instead of taking a copy the
    // browser's HTTP cache may hold from the previous deploy.
    // (A navigation request cannot be re-issued with options — it throws —
    // and navigations revalidate on their own.)
    const net = fetch(request.mode === 'navigate' ? request : new Request(request, { cache: 'no-cache' }))
        .then(response => {
            if (response && response.ok) cache.put(request, response.clone()).catch(() => {});
            return response;
        });
    const fallback = async () => {
        const cached = await cache.match(request);
        if (cached) return cached;
        if (request.mode === 'navigate') return cache.match('./index.html');
        return undefined;
    };
    // Whichever comes first: the network's answer, or — after
    // NETWORK_TIMEOUT_MS — a cached copy. With nothing cached, keep waiting
    // for the network: a slow answer beats none.
    let timer;
    const late = new Promise(resolve => {
        timer = setTimeout(async () => { const c = await fallback(); if (c) resolve(c); }, NETWORK_TIMEOUT_MS);
    });
    try {
        return await Promise.race([net, late]);
    } catch (e) {
        const cached = await fallback();
        if (cached) return cached;
        throw e;
    } finally {
        clearTimeout(timer);
    }
}

async function cacheFirst(request) {
    let lib = false;
    try { lib = isLib(new URL(request.url)); } catch (_) { lib = false; }
    const cache = await caches.open(lib ? LIB_CACHE : CACHE_NAME);
    const cached = await cache.match(request);
    if (cached) return cached;
    try {
        const response = await fetch(request);
        if (response && response.ok) cache.put(request, response.clone());
        return response;
    } catch (e) {
        return cached;
    }
}

// ---- Push notifications (2.18.0) ----
// The server sends FCM data messages { title, body, url, tag }; they are
// shown here, and a tap opens (or focuses) the dashboard at that link.
self.addEventListener('push', event => {
    let p = {};
    try { p = event.data ? event.data.json() : {}; } catch (_) { p = {}; }
    const d = p.data || p.notification || {};
    event.waitUntil(self.registration.showNotification(d.title || 'OT Dashboard', {
        body: d.body || '',
        icon: './icons/icon-192.png',
        badge: './icons/icon-96.png',
        tag: d.tag || undefined,
        renotify: !!d.tag,
        data: { url: d.url || './' }
    }));
});
self.addEventListener('notificationclick', event => {
    event.notification.close();
    const url = new URL((event.notification.data && event.notification.data.url) || './', self.registration.scope).href;
    event.waitUntil(self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then(list => {
        const open = list.find(c => c.url.startsWith(self.registration.scope));
        if (open) return open.navigate(url).then(c => (c || open).focus()).catch(() => open.focus());
        return self.clients.openWindow(url);
    }));
});
