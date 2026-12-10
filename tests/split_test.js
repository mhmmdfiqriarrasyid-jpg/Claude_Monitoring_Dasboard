// 2.51.3 — script.js is split into parts (js/*.js) loaded as classic scripts.
// Guards that the split cannot quietly break the app:
//   - no top-level name declared twice across the app's scripts;
//   - nothing that runs while a file loads uses a name from a file loaded later;
//   - every app script is in the service worker's precache and network-first
//     lists (otherwise it is missing offline, or stale after a deploy);
//   - each part ends with its "loaded" marker, and in the browser every part
//     reports loaded with no page error;
//   - APP_VERSION (js/version.js) and CACHE_NAME name the same build.
const fs = require('fs');
const path = require('path');
const { launch, BASE_URL } = require('./_env');
const { analyse, classicScripts } = require('../scripts/split-check');

(async () => {
    const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
    const root = path.join(__dirname, '..');
    const html = fs.readFileSync(path.join(root, 'index.html'), 'utf8');
    const sw = fs.readFileSync(path.join(root, 'service-worker.js'), 'utf8');

    const r = analyse(root);
    t('tidak ada nama tingkat atas yang dideklarasikan dua kali', r.duplicates, []);
    t('tidak ada yang dipakai saat dimuat sebelum file-nya dimuat', r.tooEarly, []);
    t('tidak ada import() dengan path relatif (bergantung lokasi file script)', r.relativeImports, []);

    const scripts = classicScripts(html);
    t('js/version.js dimuat paling awal, sebelum script.js', scripts.slice(0, 2).map(s => s.src), ['js/version.js', 'script.js']);
    const core = [...(sw.match(/const CORE = \[([\s\S]*?)\];/) || ['', ''])[1].matchAll(/'\.\/([^']*)'/g)].map(m => m[1]);
    const nf = [...(sw.match(/const NETWORK_FIRST_PATHS = \[([^\]]*)\]/) || ['', ''])[1].matchAll(/'([^']*)'/g)].map(m => m[1]);
    const all = [...html.matchAll(/<script\b[^>]*\bsrc="([^"]+)"/g)].map(m => m[1]).filter(s => !/^https?:/.test(s));
    // docs/CODEMAP.md is the map Claude reads first: every app script must be on it.
    const codemap = fs.readFileSync(path.join(root, 'docs', 'CODEMAP.md'), 'utf8');
    t('docs/CODEMAP.md menyebut setiap script di index.html',
        all.filter(s => !s.startsWith('vendor/') && !codemap.includes(s.replace(/^js\//, '').replace(/\.js$/, ''))), []);
    t('setiap script di index.html ada di CORE service worker', all.filter(s => !core.includes(s)), []);
    t('setiap script aplikasi (bukan vendor) ada di NETWORK_FIRST_PATHS', all.filter(s => !s.startsWith('vendor/') && !nf.includes(s)), []);

    const parts = scripts.filter(s => s.part);
    const badEnd = parts.filter(s => {
        const lines = fs.readFileSync(path.join(root, s.src), 'utf8').trimEnd().split('\n');
        return !/^\/\/ @part /.test(lines[0]) || lines[lines.length - 1] !== `__otPartLoaded('${s.part}');`;
    }).map(s => s.src);
    t('setiap bagian diawali // @part dan diakhiri penanda dimuat', badEnd, []);
    t('setiap bagian ada di folder js/', parts.filter(s => !s.src.startsWith('js/')).map(s => s.src), []);

    const ver = (fs.readFileSync(path.join(root, 'js/version.js'), 'utf8').match(/const APP_VERSION = 'v([\d.]+)'/) || [])[1];
    const cache = (sw.match(/const CACHE_NAME = 'tractor-monitor-([\d.]+)'/) || [])[1];
    t('APP_VERSION dan CACHE_NAME sama', !!ver && ver === cache, true);

    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1280, height: 900 } });
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(800);
    const live = await page.evaluate(() => ({ missing: missingAppParts(), loaded: [..._otPartsLoaded].sort(), version: APP_VERSION }));
    t('di browser: semua bagian termuat', live.missing, []);
    t('di browser: penanda tiap bagian tercatat', live.loaded, parts.map(s => s.part).sort());
    t('di browser: APP_VERSION terbaca', live.version, 'v' + ver);
    t('tanpa error halaman', errors, []);

    // A part that fails to load is noticed: drop one and reload.
    if (parts.length) {
        const p2 = await b.newPage();
        await p2.route('**/' + parts[0].src, route => route.fulfill({ status: 200, contentType: 'text/javascript', body: 'throw new Error("broken part");' }));
        await p2.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
        await p2.waitForTimeout(500);
        t('bagian yang gagal dimuat terdeteksi', await p2.evaluate(() => missingAppParts()), [parts[0].part]);
    }
    await b.close();

    let pass = 0;
    for (const x of T) {
        if (x.pass) pass++;
        console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}`);
        if (!x.pass) console.log(`        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`);
    }
    console.log(`\n${pass}/${T.length} lulus`);
    process.exit(pass === T.length ? 0 : 1);
})();
