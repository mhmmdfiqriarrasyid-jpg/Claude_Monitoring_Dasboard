// 2.51.6 — "Signing you in…" lalu kembali ke form tanpa penjelasan: setelah
// batas aman 45 detik, form muncul lagi DENGAN pesan bahwa koneksi ke server
// Firebase/Google tidak tembus; sign-in yang akhirnya lolos tetap masuk dan
// pesannya hilang.
const { launch, BASE_URL } = require('./_env');

(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 390, height: 844 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    // No real Firebase: with it, its auth listener reports "signed out" at some
    // point during the fake clock's run and closes "Signing you in…" itself.
    // The stub below is the only cloud this test talks to (same on a machine
    // without access to gstatic and on CI, which has it).
    await page.route(/^https?:\/\/(?!localhost|127\.0\.0\.1)/, r => r.abort());
    await page.clock.install();
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.clock.runFor(1000);

    await page.evaluate(() => {
        window.__release = null;
        window.cloud = Object.assign(window.cloud || {}, {
            signIn: () => new Promise(res => { window.__release = () => res({ uid: 'u' }); }),
            signOutUser: async () => {}
        });
        showAuthGate('signin');
        document.getElementById('signInEmail').value = 'tim@x.id';
        document.getElementById('signInPassword').value = 'Rahasia123';
        handleSignIn(new Event('submit'));
    });
    const state = () => page.evaluate(() => ({
        overlay: document.getElementById('loadingOverlay').classList.contains('active'),
        btnDisabled: document.querySelector('#signInForm button[type="submit"]').disabled,
        err: document.getElementById('signInError').textContent,
        errShown: document.getElementById('signInError').style.display
    }));
    const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });

    await page.clock.runFor(20000);
    let s = await state();
    t('20 detik: masih "Signing you in…", tanpa pesan', [s.overlay, s.btnDisabled, s.err], [true, true, '']);

    await page.clock.runFor(26000);
    s = await state();
    t('46 detik: form kembali dan bisa dipakai', [s.overlay, s.btnDisabled], [false, false]);
    t('46 detik: pesan menjelaskan koneksi ke server tidak tembus', [/much longer than usual/.test(s.err), /another network/.test(s.err), s.errShown], [true, true, 'block']);

    const trace = await page.evaluate(() => localStorage.getItem('ot_signin_trace') || '');
    t('46 detik: jejak langkah sign-in disimpan untuk log error', [/^Slow sign-in: submit 0\.0s → 45s-limit 4[56]\.\ds/.test(trace), /cache /.test(trace)], [true, true]);

    // Sign-in lambat tapi lolos (20 detik): dilaporkan sekali ke log error.
    const reported = await page.evaluate(async () => {
        localStorage.removeItem('ot_signin_trace');
        const sent = [];
        window.cloud.logClientError = async r => { sent.push(r); };
        currentUser = { uid: 'u', email: 'tim@x.id' };
        signinTraceStart();
        return sent;
    });
    await page.clock.runFor(20000);
    const sent = await page.evaluate(() => { const out = []; window.cloud.logClientError = async r => { out.push(r); }; signinMark('auth'); signinTraceEnd('app'); return out.map(r => [r.kind, r.message]); });
    t('sign-in 20 detik dilaporkan (kind signin, langkah tercatat)', [sent.length, sent[0] && sent[0][0], sent[0] && /submit 0\.0s → auth 20\.0s → app 20\.0s/.test(sent[0][1])], [1, 'signin', true]);
    void reported;
    await page.evaluate(() => { currentUser = null; });

    await page.evaluate(() => { window.__release(); hideAuthGates(); });
    await page.clock.runFor(100);
    s = await state();
    t('sign-in lolos belakangan: pesan dibersihkan', [s.err, s.errShown], ['', 'none']);

    let pass = 0;
    T.forEach(x => { if (x.pass) pass++; console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}${x.pass ? '' : `\n        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`}`); });
    console.log(`\n${pass}/${T.length} lulus`);
    console.log('PAGE ERRORS:', errors.length ? errors.join(' | ') : 'none');
    await b.close();
    process.exit(pass === T.length && !errors.length ? 0 : 1);
})();
