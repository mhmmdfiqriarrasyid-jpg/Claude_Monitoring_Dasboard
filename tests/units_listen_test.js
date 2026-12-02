// 2.51.2 — The units listener: a failure no longer leaves "Cloud offline" beside a green dot.
// A passing failure listens again by itself; a refusal (rules / access) says so in red, asks for
// a reload and is written to the Error log.
const { launch, BASE_URL } = require('./_env');
(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1366, height: 800 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(800);
    const r = await page.evaluate(async () => {
        const wait = ms => new Promise(res => setTimeout(res, ms));
        const R = {}, calls = [], reported = [];
        window.reportClientError = (k, m) => reported.push(k + ':' + m);
        let fail = { code: 'unavailable' };
        window.cloud = Object.assign(window.cloud || {}, { isReady: true,
            subscribeUnits: (ok, bad) => { calls.push(1); setTimeout(() => fail ? bad(fail) : ok([{ id: 'u1', name: 'A', sn: 'S' }]), 0); return () => {}; } });
        cloudInitialized = true;
        const dot = document.getElementById('connectionDot'), lbl = document.getElementById('connectionLabel');
        dot.classList.add('connected');
        subscribeUnitsLive(); await wait(30);
        R.passing = [lbl.textContent, dot.classList.contains('connected'), dot.classList.contains('status-dot--error'), reported.slice(-1)[0]];
        // it listens again by itself (the first wait is 10 s: shortened here)
        fail = null; clearTimeout(_unitsRetryTimer); subscribeUnitsLive(); await wait(30);
        R.back = [dot.classList.contains('connected'), dot.classList.contains('status-dot--error'), /reconnecting|refused/.test(lbl.textContent), calls.length];
        fail = { code: 'permission-denied' }; subscribeUnitsLive(); await wait(30);
        R.refused = [lbl.textContent, dot.classList.contains('connected'), dot.classList.contains('status-dot--error'), /rules/.test(lbl.title), _unitsRetryTimer && calls.length];
        await wait(50);
        R.noRetry = calls.length;
        cloudInitialized = false;
        return R;
    });
    const T = [];
    const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
    t('a passing failure: grey dot, "reconnecting", logged', r.passing, ['Cloud offline — reconnecting', false, false, 'units-listen:Units listener stopped: unavailable']);
    t('…and the list comes back by listening again', r.back, [true, false, false, 2]);
    t('a refusal: red dot, asks for a reload, names the rules', r.refused.slice(0, 4), ['Cloud refused — reload', false, true, true]);
    t('a refusal is not retried', r.noRetry, 3);
    let pass = 0;
    T.forEach(x => { if (x.pass) pass++; console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}${x.pass ? '' : `\n        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`}`); });
    console.log(`\n${pass}/${T.length} lulus`);
    console.log(errors.length ? 'PAGE ERRORS: ' + errors.join(' | ') : 'PAGE ERRORS: none');
    await b.close();
    process.exit(pass === T.length && !errors.length ? 0 : 1);
})().catch(e => { console.error(e); process.exit(1); });
