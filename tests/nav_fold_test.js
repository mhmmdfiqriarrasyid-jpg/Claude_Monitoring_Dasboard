// 2.51.0 — Side menu categories fold like dropdowns (initNavGroups / toggleNavGroup /
// navGroupsSync): a click (or Enter) on Fleet / Operations / Admin folds it; the category of
// the page on screen never folds; the choice is kept on the device; a folded heading shows the
// sum of its links' badges.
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
        window.showToast = () => {};
        try { localStorage.removeItem('otNavFolded'); } catch (_) {}
        currentUser = { uid: 'o', email: 'o@x.id' };
        currentUserDoc = { uid: 'o', role: 'owner', status: 'active', email: 'o@x.id' };
        applyRoleGating();
        navigateTo('dashboard');
        const R = {};
        const ops = document.getElementById('navGroupOps'), fleet = document.getElementById('navGroupFleet');
        const folded = () => [...document.querySelectorAll('.sidebar__nav .nav-group--folded')].map(g => g.querySelector('.nav-group__label').id);
        R.start = [folded(), ops.getAttribute('aria-expanded'), ops.getAttribute('role')];
        ops.click();
        fleet.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }));
        await wait(50);
        await wait(350);   // the slide
        const tk = document.querySelector('.nav__link[data-view="tickets"]');
        R.folded = [folded(), ops.getAttribute('aria-expanded'), tk.closest('.nav-group__items').inert, Math.round(tk.closest('.nav-group__items').getBoundingClientRect().height)];
        const tb = document.getElementById('teamBadge'); tb.style.display = ''; tb.textContent = '2';
        await wait(50);
        R.sum = [ops.querySelector('.nav-group__sum').dataset.n, ops.querySelector('.nav-group__sum').hidden, ops.textContent.trim()];
        R.stored = JSON.parse(localStorage.getItem('otNavFolded')).sort();
        navigateTo('warehouse'); await wait(50);
        R.activeOpen = folded();
        ops.click(); await wait(20);
        R.cannotFoldActive = folded();
        navigateTo('dashboard'); await wait(20);
        R.backFolded = folded().sort();
        ops.click(); await wait(20);
        R.reopened = [folded(), JSON.parse(localStorage.getItem('otNavFolded'))];
        return R;
    });
    const T = [];
    const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
    t('all categories open at first, headings are buttons', r.start, [[], 'true', 'button']);
    t('click / Enter folds a category: its links slide shut and cannot be tabbed to', r.folded, [['navGroupFleet', 'navGroupOps'], 'false', true, 0]);
    t('a folded heading shows the badge sum (its text stays its name)', r.sum, ['2', false, 'Operations']);
    t('the choice is kept on the device', r.stored, ['navGroupFleet', 'navGroupOps']);
    t('the category of the page on screen opens', r.activeOpen, ['navGroupFleet']);
    t('…and cannot be folded away', r.cannotFoldActive, ['navGroupFleet']);
    t('leaving it: it folds again as chosen', r.backFolded, ['navGroupFleet', 'navGroupOps']);
    t('a click opens it again', r.reopened, [['navGroupFleet'], ['navGroupFleet']]);
    let pass = 0;
    T.forEach(x => { if (x.pass) pass++; console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}${x.pass ? '' : `\n        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`}`); });
    console.log(`\n${pass}/${T.length} lulus`);
    console.log(errors.length ? 'PAGE ERRORS: ' + errors.join(' | ') : 'PAGE ERRORS: none');
    await b.close();
    process.exit(pass === T.length && !errors.length ? 0 : 1);
})().catch(e => { console.error(e); process.exit(1); });
