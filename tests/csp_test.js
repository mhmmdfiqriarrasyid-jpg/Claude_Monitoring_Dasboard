// 2.11.1 — Keamanan: library dan font dari situs sendiri (bukan CDN pihak
// ketiga), Content-Security-Policy terpasang, dan halaman berjalan tanpa
// satu pun pelanggaran CSP.
const fs = require('fs');
const path = require('path');
const { launch, BASE_URL } = require('./_env');

(async () => {
    const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
    const root = path.join(__dirname, '..');
    const html = fs.readFileSync(path.join(root, 'index.html'), 'utf8');
    // 2.51.3: every app script, not only script.js (it is split into js/ parts).
    const appJs = [...html.matchAll(/<script\b[^>]*\bsrc="([^"]+)"/g)].map(m => m[1]).filter(s => !/^https?:/.test(s) && !s.startsWith('vendor/'));
    const js = appJs.map(f => fs.readFileSync(path.join(root, f), 'utf8')).join('\n');
    // 2.51.6: a preload of the Firebase SDK that firebase-init.js already
    // imports (same URL) loads nothing new; it only starts the download sooner.
    const init = fs.readFileSync(path.join(root, 'firebase-init.js'), 'utf8');
    const preloadOk = tag => /rel="preconnect" href="https:\/\/www\.gstatic\.com"/.test(tag)
        || (/rel="modulepreload"/.test(tag) && (m => !!m && init.includes(`"${m[1]}"`))(tag.match(/href="(https:\/\/www\.gstatic\.com\/firebasejs\/[^"]+)"/)));
    const ext = [...html.matchAll(/<(?:script|link)[^>]+(?:src|href)="(https?:[^"]+)"[^>]*>/g)].filter(m => !preloadOk(m[0])).map(m => m[1]);
    t('index.html: tidak ada script/stylesheet dari luar', ext, []);
    t('script aplikasi: tidak memuat dari CDN', /cdnjs\.cloudflare\.com|cdn\.jsdelivr\.net|unpkg\.com|fonts\.googleapis\.com/.test(js), false);
    const csp = (html.match(/http-equiv="Content-Security-Policy" content="([^"]+)"/) || [])[1] || '';
    t('CSP terpasang', !!csp, true);
    t('CSP: object-src none, base-uri self', /object-src 'none'/.test(csp) && /base-uri 'self'/.test(csp), true);
    t('CSP: script hanya dari situs ini + Firebase', (csp.match(/script-src ([^;]+)/) || [])[1], "'self' 'unsafe-inline' https://www.gstatic.com");
    // 2.51.13: App Check (reCAPTCHA) is off since 2.51.10, so its hosts leave the CSP.
    t('2.51.13: CSP tanpa host reCAPTCHA', /www\.google\.com|recaptcha\.google\.com/.test(csp), false);
    t('2.51.13: CSP tetap mengizinkan Firebase Auth/Firestore/Functions',
        ["connect-src 'self' https://*.googleapis.com", 'https://*.cloudfunctions.net', "frame-src 'self' https://ot-monitoring-tractor.firebaseapp.com"].every(x => csp.includes(x)), true);
    ['vendor/chart.umd.js', 'vendor/papaparse.min.js', 'vendor/xlsx.full.min.js', 'vendor/fonts.css',
     'vendor/fontawesome/css/all.min.css', 'vendor/fontawesome/webfonts/fa-solid-900.woff2']
        .forEach(f => t(`ada ${f}`, fs.existsSync(path.join(root, f)), true));

    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1280, height: 900 } });
    await page.addInitScript(() => { window.__csp = []; document.addEventListener('securitypolicyviolation', e => window.__csp.push(e.violatedDirective + ' ' + e.blockedURI)); });
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(1200);
    const r = await page.evaluate(async () => {
        const X = await loadSheetJs().catch(e => null);
        const good = 'https://firebasestorage.googleapis.com/v0/b/ot-monitoring-tractor.firebasestorage.app/o/photos%2FdamagePhotos%2Fd1%2Fabc?alt=media&token=12ab-34cd';
        const photos = [safeImageSrc(good) === good, safeImageSrc('https://firebasestorage.googleapis.com/v0/b/other-project.appspot.com/o/x?alt=media'),
                        safeImageSrc(good + '" onerror="alert(1)'), safeImageSrc('https://evil.example/x.jpg')];
        return { chart: typeof Chart, papa: typeof Papa, emailjs: typeof emailjs, xlsx: !!(X && X.read), csp: window.__csp, photos };
    });
    t('library lokal termuat (Chart, Papa, SheetJS); EmailJS tidak lagi dimuat (2.14.0)', [r.chart, r.papa, r.emailjs, r.xlsx], ['function', 'object', 'undefined', true]);
    t('tanpa pelanggaran CSP', r.csp, []);
    t('2.17.0: foto dari Storage proyek ini boleh tampil, URL lain ditolak', r.photos, [true, '', '', '']);
    t('2.17.0: CSP img-src mengizinkan Storage', /img-src [^;]*https:\/\/firebasestorage\.googleapis\.com/.test(csp), true);
    await b.close();

    let pass = 0;
    for (const x of T) {
        if (x.pass) pass++;
        console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}`);
        if (!x.pass) console.log(`        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`);
    }
    console.log(`\n${pass}/${T.length} lulus`);
    console.log('PAGE ERRORS:', errors.length ? errors : 'none');
    process.exit(pass === T.length ? 0 : 1);
})();
