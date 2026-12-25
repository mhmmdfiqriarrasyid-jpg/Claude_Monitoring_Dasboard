// 2.10.7 — Implement Group: field di implement, daftar di Master lists,
// kolom + filter di tabel, dan menetapkan group ke beberapa implement sekaligus.
const { launch, BASE_URL } = require('./_env');

(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1280, height: 900 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(1000);

    await page.addScriptTag({ content: `(async () => { try {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const tick = ms => new Promise(r => setTimeout(r, ms || 30));
        const toasts = []; window.showToast = m => toasts.push(String(m));
        const pushed = [];
        const ok = () => Promise.resolve();
        window.cloud = { isReady: true, addHistoryEvents: ok, saveImplement: r => { pushed.push(JSON.parse(JSON.stringify(r))); return ok(); },
            saveMasterList: ok };
        currentUser = { uid: 'o', email: 'o@x.id' };
        currentUserDoc = { uid: 'o', role: 'owner', status: 'active', email: 'o@x.id' };
        hideAuthGates(); applyRoleGating();
        const seed = [
            { id: 'i1', profileName: 'Offset Harrow', brand: 'Grizzly', equipmentType: 'Offset Harrow', code: 'OHZ', operation: 'Tillage' },
            { id: 'i2', profileName: 'Bed Ripper', brand: 'ISJ', equipmentType: 'Bed Ripper', code: 'BRI', operation: 'Tillage' },
            { id: 'i3', profileName: 'Billet Planter', brand: 'Hodge', equipmentType: 'Billet Planter', code: 'BPH', operation: 'Seeding' }];
        globalImplements = seed.map(x => ({ ...x }));
        navigateTo('implements'); globalImplements = seed.map(x => ({ ...x })); renderImplementsTable(); await tick();
        const groups = () => [...document.querySelectorAll('#implGroups .coa-col__item')].map(x => x.textContent.trim());
        const names = () => [...document.querySelectorAll('#implList .coa-col__name')].map(x => x.firstChild.textContent);
        const facts = () => Object.fromEntries([...document.querySelectorAll('#implDetail dl > div')].map(x => [x.firstChild.textContent, x.lastChild.textContent]));
        t('belum ada group: satu kolom "No group yet"', [groups(), facts().Group], [['All groups3', 'No group yet3'], '—']);
        t('implement berurut nama, yang pertama terbuka', [names(), document.querySelector('#implDetail h2').textContent, facts().Code], [['Bed Ripper', 'Billet Planter', 'Offset Harrow'], 'Bed Ripper', 'BRI']);

        // form: isi group
        editImplement('i1'); await tick();
        document.getElementById('implGroup').value = 'Primary Tillage';
        saveImplement({ preventDefault() {} }); await tick();
        t('group tersimpan dari form', globalImplements.find(x => x.id === 'i1').group, 'Primary Tillage');

        // pilih beberapa → Set group
        renderImplementsTable(); await tick();
        document.querySelectorAll('.impl-check').forEach(cb => { if (cb.dataset.id !== 'i1') cb.checked = true; });
        updateSelectedImplementCount();
        t('tombol Set group muncul saat dipilih', [document.getElementById('btnGroupSelectedImpl').style.display, document.getElementById('groupImplCount').textContent], ['', '2']);
        window.prompt = () => 'Planting';
        setGroupForSelectedImplements(); await tick();
        t('Set group untuk beberapa implement', globalImplements.map(x => x.group || ''), ['Primary Tillage', 'Planting', 'Planting']);

        // filter
        t('kolom dan pilihan HP berisi group yang dipakai', [groups(), [...document.querySelectorAll('#implementGroupFilter option')].map(o => o.textContent)],
          [['All groups3', 'Planting2', 'Primary Tillage1'], ['All groups (3)', 'Planting (2)', 'Primary Tillage (1)']]);
        t('centang dilepas setelah Set group', document.querySelectorAll('.impl-check:checked').length, 0);
        document.querySelector('[data-impl-id="i1"]').click();
        t('klik implement: detailnya terbuka, fokus tetap', [document.querySelector('#implDetail h2').textContent, document.activeElement.dataset.implId], ['Offset Harrow', 'i1']);
        const ticked = () => [...selectedImplementIds].sort();
        document.querySelectorAll('.impl-check').forEach(cb => { if (cb.dataset.id !== 'i3') cb.checked = true; });
        updateSelectedImplementCount();
        document.querySelector('[data-impl-id="i2"]').click();
        t('membuka detail tidak melepas centang', ticked(), ['i1', 'i2']);
        document.querySelector('[data-impl-group="planting"]').click();
        t('pilih group: daftar menyempit, centang yang tak terlihat dilepas', [names(), ticked(), document.getElementById('selectedImplCount').textContent], [['Bed Ripper', 'Billet Planter'], ['i2'], '1']);
        document.getElementById('implementSearch').value = 'ohz'; renderImplementsTable();
        t('cari kode: group ikut menyesuaikan', [names(), groups()], [['Offset Harrow'], ['All groups1', 'Primary Tillage1']]);
        document.getElementById('implementSearch').value = 'zzz'; renderImplementsTable();
        t('cari tanpa hasil: pesan', [document.getElementById('implNone').hidden, document.getElementById('implBrowse').hidden, ticked()], [false, true, []]);
        document.getElementById('implementSearch').value = ''; pickImplementGroup('planting');
        editImplement('i3'); document.getElementById('implGroup').value = 'Primary Tillage'; saveImplement({ preventDefault() {} });
        t('disimpan dengan group baru: daftar mengikuti implement itu', [_implGroupSel, document.querySelector('#implDetail h2').textContent], ['primary tillage', 'Billet Planter']);
        globalImplements = globalImplements.map(x => x.id === 'i3' ? { ...x, group: 'Planting' } : x);
        pickImplementGroup(''); await tick();

        // master list membatasi pilihan
        masterLists.implGroup = ['Primary Tillage', 'Planting', 'Harvesting'];
        editImplement('i2'); await tick();
        document.getElementById('implGroup').value = 'Asal ketik';
        saveImplement({ preventDefault() {} }); await tick();
        t('group di luar Master lists ditolak', /not in the Implement Group list/.test(toasts.pop() || ''), true);
        document.getElementById('implGroup').value = 'harvesting';
        saveImplement({ preventDefault() {} }); await tick();
        t('ejaan disamakan dengan Master lists', globalImplements.find(x => x.id === 'i2').group, 'Harvesting');
        closeImplementModal && closeImplementModal(true);
        openMasterLists('implGroup'); await tick();
        t('tab Implement Groups di Master lists', [...document.querySelectorAll('#mlTabs .team-tab')].some(x => /Implement Groups/.test(x.textContent)), true);
        closeMasterLists();

        const kept = globalImplements.map(x => ({ ...x }));
        // Units: group tampil di bawah nama implement, dan bisa dicari
        const units = [{ id: 'u1', name: 'GGTR130G_OHZ', implement: 'Offset Harrow — Grizzly', status: 'Good', site: 'PT. A' },
                       { id: 'u2', name: 'GGTR131G_BPH', implement: 'Billet Planter — Hodge', status: 'Good', site: 'PT. A' }];
        globalData = units.slice(); navigateTo('editUnits'); globalData = units.slice(); renderEditTable(); await tick();
        t('Units: group di kolom Implement', [...document.querySelectorAll('#editBody td[data-label="Implement"] .unit-impl-group')].map(x => x.textContent), ['Primary Tillage', 'Planting']);
        document.getElementById('editSearch').value = 'planting'; renderEditTable(); await tick();
        t('Units: cari berdasarkan group', document.querySelectorAll('#editBody tr').length, 1);
        document.getElementById('editSearch').value = '';

        // Traktor per implement: angkanya sama dengan isi Units yang dibukanya
        const heavyFree = units.concat([{ id: 'u3', name: 'T3', status: 'Good', site: 'PT. A' }]);
        globalData = heavyFree; navigateTo('implements'); globalData = heavyFree; globalImplements = globalImplements.length ? globalImplements : []; pickImplement('i1');
        t('jumlah traktor dan traktor tanpa implement', [document.querySelector('.impl-det__use').textContent.trim(), document.getElementById('implNoneSet').hidden, document.getElementById('implNoneSetText').textContent],
          ['1 tractor uses this, show in Units', false, '1 tractor has no implement set']);
        for (const again of [1, 2]) {
            navigateTo('implements'); globalData = heavyFree; globalImplements = kept.map(x => ({ ...x })); pickImplement('i1');
            document.querySelector('.impl-det__use button').click(); globalData = heavyFree; globalImplements = kept.map(x => ({ ...x })); renderEditTable();
            t('buka Units, kali ke-' + again, [currentView, [...document.querySelectorAll('#editBody tr')].length], ['editUnits', 1]);
        }
        editToolFilter = ''; globalData = units.slice();

        currentUserDoc = { uid: 'v', role: 'staff', status: 'active', access: { implements: 'view' } }; currentUser = { uid: 'v', email: 'v@x.id' }; applyRoleGating();
        navigateTo('implements'); globalImplements = kept.map(x => ({ ...x })); selectedImplementIds.add('i1'); renderImplementsTable();
        t('hanya lihat: tanpa Edit/Delete dan tanpa centang', [document.querySelectorAll('#implDetail .row-actions button').length, selectedImplementIds.size, document.getElementById('btnDeleteSelectedImpl').style.display], [0, 0, 'none']);
        currentUser = { uid: 'o', email: 'o@x.id' }; currentUserDoc = { uid: 'o', role: 'owner', status: 'active', email: 'o@x.id' }; applyRoleGating();

        // Ekspor CSV Units membawa kolom Implement Group
        let blobText = null;
        const origURL = URL.createObjectURL;
        let xb = null; URL.createObjectURL = b => { xb = b; return 'blob:x'; };
        const origClick = HTMLAnchorElement.prototype.click; HTMLAnchorElement.prototype.click = function () {};
        await exportCSV(units); blobText = xb ? await (async b => { const rr = xlsxRowsOf(await loadSheetJs(), await b.arrayBuffer()); return toCSV(rr[0] || [], rr.slice(1)); })(xb) : null;
        URL.createObjectURL = origURL; HTMLAnchorElement.prototype.click = origClick;
        const lines = (blobText || '').replace(/^\\uFEFF/, '').split('\\n').map(l => l.replace(/"/g, ''));
        const head = lines[0].split(','), r1 = lines[1].split(',');
        t('ekspor: kolom Implement Group setelah Implement', head.slice(4, 6), ['Implement', 'Implement Group']);
        t('ekspor: isi group per unit', [r1[5], lines[2].split(',')[5]], ['Primary Tillage', 'Planting']);
        window.__T = T;
    } catch (e) { window.__T = [{ n: 'CRASH ' + e.message + ' ' + (e.stack || '').split('\\n')[1], pass: false }]; } })()` });

    await page.waitForFunction(() => window.__T, null, { timeout: 30000 });
    const T = await page.evaluate(() => window.__T);
    let pass = 0;
    for (const x of T) {
        if (x.pass) pass++;
        console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}`);
        if (!x.pass && 'g' in x) console.log(`        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`);
    }
    console.log(`\n${pass}/${T.length} lulus`);
    console.log('PAGE ERRORS:', errors.length ? errors : 'none');
    await b.close();
    process.exit(pass === T.length && !errors.length ? 0 : 1);
})();
