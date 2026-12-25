// 2.54.0 — COA (js/coa.js): satu struktur 9 digit, impor dengan pratinjau,
// setiap perubahan = revisi baru, kode dinonaktifkan bukan dihapus, dan
// pilihan COA di form Implements (teks lama tetap terbaca).
const { launch, BASE_URL } = require('./_env');

(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1366, height: 900 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(1000);

    await page.addScriptTag({ content: `(async () => { try {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const tick = ms => new Promise(r => setTimeout(r, ms || 30));
        const $ = id => document.getElementById(id);
        const toasts = []; window.showToast = m => toasts.push(String(m));
        const asked = []; window.confirm = m => { asked.push(m); return true; };
        const ok = () => Promise.resolve();
        const revs = [], impl = [];
        let fail = null;
        window.cloud = { isReady: true, addHistoryEvents: ok, logExport: ok, newExportLogId: () => 'x',
            saveImplement: r => { impl.push(JSON.parse(JSON.stringify(r))); return ok(); },
            saveImplements: l => { l.forEach(r => impl.push(JSON.parse(JSON.stringify(r)))); return ok(); },
            saveCoaRevision: r => { if (fail) return Promise.reject(fail); revs.push(JSON.parse(JSON.stringify(r))); return ok(); },
            listCoaRevisions: () => Promise.resolve(revs.slice().reverse()) };
        currentUser = { uid: 'o', email: 'o@x.id' };
        currentUserDoc = { uid: 'o', role: 'owner', status: 'active', email: 'o@x.id', name: 'Owner' };
        cloudInitialized = true;
        hideAuthGates(); applyRoleGating();
        globalImplements = [
            { id: 'i1', profileName: 'Harrow A', chartOfAccounts: ['5100-001 Spare Parts'] },
            { id: 'i2', profileName: 'Ripper B', chartOfAccounts: [] }];
        applyCoaSnapshot(null);

        // ---------- halaman kosong ----------
        navigateTo('coa'); await tick();
        t('kosong: pesan tampil, tabel tidak', [$('coaEmpty').hidden, $('coaCard').hidden, $('coaExportBtn').hidden], [false, true, true]);

        // ---------- membaca baris Excel ----------
        const H = ['Process', 'Process Name', 'SubProces', 'Subprocess Name', 'Group', 'Group Name', 'Operation', 'Operation Name', 'COA'];
        const R = (s, sn, g, gn, o, on, coa) => [1, 'Sugarcane', s, sn, g, gn, o, on, coa === undefined ? '' : coa];
        const base = [[], [], [], H,
            R(1, 'Land Clearing', 1, 'Land Clearing', 101, 'Blocking Area', '010101101'),
            R(1, 'Land Clearing', 1, 'Land Clearing', 104, 'Stacking', 10101104),
            R(2, 'Land Preparation', 4, 'Land Preparation', 121, 'Harrowing', '010204121'),
            R(4, 'Road and Drainage', 1, 'Road Construction', 140, 'Speading', '010401140'),
            [1, 'Sugarcane', 6, 'Upkeep', 0, '(Blank)', 0, '#N/A', '0106000'],
            [1, 'Sugarcane Total'], ['1 Total'], ['Grand Total']];
        const d = coaFromRows(base);
        t('kode dibentuk dari bagiannya, nol depan tetap', d.active, ['010101101', '010101104', '010204121', '010401140']);
        t('baris total dan (Blank) dilewati, tanpa error', [d.skipped, d.errors], [[9, 10, 11, 12], []]);
        t('nomor group sama, subprocess beda, nama beda: boleh', [d.names.g['010101'], d.names.g['010401']], ['Land Clearing', 'Road Construction']);
        t('tanpa kolom COA yang dikenal → null', coaFromRows([['a', 'b'], [1, 2]]), null);
        const err = row => coaFromRows([H, base[4], row]).errors.map(e => e.row + ' ' + e.text);
        t('COA tidak cocok dengan bagiannya', err(R(1, 'Land Clearing', 1, 'Land Clearing', 102, 'X', '010101103')), ['3 COA is 010101103, but its parts make 010101102']);
        t('kode ganda', err(base[4]), ['3 010101101 is already on row 2']);
        t('nama beda untuk nomor yang sama', err(R(2, 'Land Preparation', 4, 'LP', 101, 'Blocking')), ['3 Operation 101 is "Blocking" here but "Blocking Area" on row 2']);
        t('nama kosong / nomor terlalu panjang / bukan angka', [err(R(1, 'Land Clearing', 1, 'Land Clearing', 102, '')), err(R(1, 'Land Clearing', 1, 'Land Clearing', 1020, 'X')), err(R('A', 'Land Clearing', 1, 'Land Clearing', 102, 'X'))].map(x => x.length), [1, 1, 1]);

        // ---------- impor lewat berkas .xlsx (sheet tersembunyi diabaikan) ----------
        const X = await loadSheetJs();
        const book = (rows, hiddenRows) => { const wb = X.utils.book_new();
            if (hiddenRows) X.utils.book_append_sheet(wb, X.utils.aoa_to_sheet(hiddenRows), 'Source');
            X.utils.book_append_sheet(wb, X.utils.aoa_to_sheet(rows), 'Sheet2');
            if (hiddenRows) wb.Workbook = { Sheets: [{ Hidden: 1 }, { Hidden: 0 }] };
            return new File([X.write(wb, { type: 'array', bookType: 'xlsx' })], 'COA.xlsx'); };
        const pick = f => importCoaFile({ target: { files: [f], value: '' } });
        await pick(book(base, [H, base[4]])); await tick();
        t('pratinjau terbuka dari sheet yang terlihat', [$('coaImportModal').classList.contains('open'), _coaImport.sheet, _coaImport.diff.added.length, /row 9, 10, 11, 12/.test($('coaImportFile').textContent)], [true, 'Sheet2', 4, true]);
        await saveCoaImport();
        t('catatan revisi wajib', [toasts.pop(), revs.length], ['Write what this revision is for', 0]);
        $('coaImportNote').value = 'Daftar awal';
        await saveCoaImport(); await tick();
        t('revisi 1 tersimpan', [revs[0].rev, revs[0].active.length, revs[0].note, revs[0].source, revs[0].byUid, revs[0].summary.added], [1, 4, 'Daftar awal', 'import', 'o', 4]);
        const col = i => [...document.querySelectorAll('#coaCols .coa-col')][i];
        const items = i => [...col(i).querySelectorAll('.coa-col__item')].map(x => x.textContent);
        const codes = () => [...document.querySelectorAll('#coaBody .coa-code')].map(x => x.textContent);
        t('kolom Process, Subprocess, Group; dialog tertutup', [[0, 1, 2].map(i => col(i).querySelector('.coa-col__head').textContent), $('coaImportModal').classList.contains('open')], [['Process', 'Subprocess', 'Group'], false]);
        t('pilihan pertama terbuka', [items(0), items(1), items(2), codes()], [['01Sugarcane4'], ['01Land Clearing2', '02Land Preparation1', '04Road and Drainage1'], ['01Land Clearing2'], ['010101101', '010101104']]);
        col(1).querySelectorAll('.coa-col__item')[2].click();
        t('klik subprocess: group dan operation ikut', [items(2), codes(), document.activeElement.dataset.coaKey, $('coaSel_s').value], [['01Road Construction1'], ['010401140'], '0104', '0104']);
        $('coaSearch').value = 'harrowing'; renderCoaRows();
        t('cari: kolom hanya berisi yang cocok', [items(1), codes(), $('coaCount').textContent], [['02Land Preparation1'], ['010204121'], '1 code']);
        $('coaSearch').value = 'zzz'; renderCoaRows();
        t('cari tanpa hasil: pesan', [$('coaNone').hidden, $('coaCols').hidden, codes()], [false, true, []]);
        $('coaSearch').value = ''; pickCoa(0, '01');

        // ---------- impor revisi: nama berubah, kode hilang, kode baru ----------
        globalImplements[1].chartOfAccounts = ['010204121'];
        const v2 = [H, base[4], base[5], R(4, 'Road and Drainage', 1, 'Road Construction', 140, 'Spreading'), R(1, 'Land Clearing', 1, 'Land Clearing', 103, 'Wood Falling')];
        await pick(book(v2)); await tick();
        t('beda: baru, nama, nonaktif', [_coaImport.diff.added, _coaImport.diff.renamed.map(r => [r.from, r.to, r.codes]), _coaImport.diff.off], [['010101103'], [['Speading', 'Spreading', ['010401140']]], ['010204121']]);
        t('nama berubah: simpan terkunci sampai dikonfirmasi', $('coaImportSave').disabled, true);
        t('kode yang dipakai implement diberi tanda', /1 implement/.test($('coaImportBody').textContent), true);
        $('coaOffMissing').click();
        t('tanpa menonaktifkan: kode yang tidak ada di file tetap aktif', [_coaImport.diff.off.length, _coaImport.next.active.includes('010204121')], [0, true]);
        $('coaOffMissing').click();
        $('coaRenameOk').click();
        t('sesudah dikonfirmasi: bisa disimpan', $('coaImportSave').disabled, false);
        $('coaImportNote').value = 'Revisi Januari'; await saveCoaImport(); await tick();
        t('revisi 2: kode hilang jadi nonaktif, tidak dihapus', [revs[1].rev, revs[1].inactive, revs[1].names.o['121']], [2, ['010204121'], 'Harrowing']);
        await pick(book(v2)); await tick();
        t('file yang sama: tidak ada yang disimpan', [$('coaImportSave').disabled, /nothing to save/.test($('coaImportBody').textContent)], [true, true]);
        closeCoaImport();
        await pick(book([H, base[4], base[4]])); await tick();
        t('file dengan error: tidak bisa disimpan', [$('coaImportSave').disabled, $('coaImportFoot').hidden, /Row 3/.test($('coaImportBody').textContent)], [true, true, true]);
        closeCoaImport();

        // ---------- tambah lewat form ----------
        openCoaForm();
        $('coaPick_s').value = '0101'; _coaPicked('s'); $('coaPick_g').value = '010101'; _coaPicked('g');
        $('coaPick_o').value = 'new'; _coaPicked('o'); $('coaNo_o').value = '101'; $('coaNm_o').value = 'Lain';
        _coaFormPreview();
        t('nomor operation yang sudah ada ditolak', $('coaFormMsg').textContent, 'Operation 101 already exists: Blocking Area');
        $('coaPick_o').value = '121'; _coaPicked('o');
        t('kode terbentuk sendiri', $('coaFormCode').textContent, '010101121');
        $('coaFormNote').value = 'Tambah harrowing'; await submitCoaForm({ preventDefault() {} }); await tick();
        t('revisi 3 dari form', [revs[2].rev, revs[2].active.includes('010101121'), revs[2].source], [3, true, 'form']);
        pickCoa(1, '0104'); document.querySelector('#coaCols [data-coa-pen="g"]').click();
        t('ganti nama group dari pensilnya: hanya bagian itu, nomor terkunci', [$('coaFormTitle').textContent, [...document.querySelectorAll('#coaFormParts .coa-form__row')].filter(r => !r.hidden).map(r => r.dataset.level), $('coaNo_g').disabled], ['Rename group 01', ['g'], true]);
        $('coaNm_g').value = 'Road Building'; $('coaFormNote').value = 'Nama group'; await submitCoaForm({ preventDefault() {} }); await tick();
        t('revisi 4: nama group berubah, kode tetap', [revs[3].names.g['010401'], revs[3].active.join() === revs[2].active.join()], ['Road Building', true]);
        await toggleCoaCode('010101104'); await tick();
        t('nonaktifkan satu kode', [revs[4].inactive, /revision 5/.test(asked.pop())], [['010101104', '010204121'], true]);

        // ---------- gagal simpan ----------
        fail = Object.assign(new Error('x'), { code: 'permission-denied' });
        await toggleCoaCode('010101103'); await tick();
        t('ditolak server: daftar tidak berubah', [coaCurrent.rev, /firestore.rules/.test(toasts.pop())], [5, true]);
        fail = null;
        t('revisi dari daftar basi ditolak', [await saveCoa(_coaCopy(coaCurrent), 'x', 'form', 3), revs.length], [false, 5]);

        // ---------- riwayat ----------
        await openCoaHistory();
        t('riwayat: semua revisi', document.querySelectorAll('.coa-hist__item').length, 5);
        viewCoaRevision(1);
        t('revisi lama terbuka, hanya baca', [$('coaOldRev').hidden, $('coaCount').textContent, document.querySelectorAll('#coaCard .btn-icon').length], [false, '4 codes', 0]);
        closeCoaRevision();

        // ---------- export → impor lagi tanpa perubahan ----------
        let out = null; const real = window.exportXlsx;
        window.exportXlsx = (n, h, r) => { out = [h, ...r]; return Promise.resolve(true); };
        await exportCoa(); window.exportXlsx = real;
        t('export bisa diimpor lagi: sama persis', coaDiffCount(coaDiff(coaCurrent, coaMerge(coaCurrent, coaFromRows(out), true))), 0);

        // ---------- Implements ----------
        t('daftar implement berformat lama', $('coaLegacyTitle').textContent, '1 implement still uses the old COA format');
        editImplement('i1'); await tick();
        t('form: pilihan COA, teks lama tetap ada', [$('implCoaPicker').hidden, $('implCoaAddBtn').hidden, /5100-001 Spare Parts/.test($('implChartOfAccountsList').textContent), /Old format/.test($('implChartOfAccountsList').textContent)], [false, true, true, true]);
        const find = q => { $('implCoaSearch').value = q; renderCoaChoices(); return [...document.querySelectorAll('.coa-choice .coa-code')].map(x => x.textContent); };
        t('cari per kegiatan / kode; nonaktif tidak ditawarkan', [find('harrowing'), find('stacking'), find('010101103')], [['010101121'], [], ['010101103']]);
        saveImplement({ preventDefault() {} });
        t('pencarian yang belum dipilih tidak hilang diam-diam', [toasts.pop(), impl.length], ['Pick the Chart of Account from the results, or clear the search', 0]);
        document.querySelector('.coa-choice').click();
        saveImplement({ preventDefault() {} });
        t('tersimpan: teks lama tetap + kode baru', impl[0].chartOfAccounts, ['5100-001 Spare Parts', '010101103']);
        editImplement('i1'); removeCoaPick(0); saveImplement({ preventDefault() {} }); await tick();
        t('teks lama dilepas oleh pengguna', [impl[1].chartOfAccounts, $('coaLegacy').hidden], [['010101103'], true]);
        navigateTo('implements'); await tick();
        pickImplement('i1');
        t('detail Implements menampilkan nama kegiatan', /010101103 Wood Falling/.test($('implDetail').textContent), true);
        t('kode dari file: nol depan hilang, dengan nama, teks lama', [coaCodeOf('10101103'), coaCodeOf('010101103 Wood Falling'), coaCodeOf('159361_Scooping'), coaCodeOf('0101011031')], ['010101103', '010101103', null, null]);
        coaCurrent = null; editImplement('i1');
        t('tanpa daftar COA: isian teks seperti dulu', [$('implCoaPicker').hidden, collectChartOfAccounts()], [true, ['010101103']]);
        closeImplementModal();

        // ---------- akses ----------
        applyCoaSnapshot(revs[4]);
        currentUserDoc = { uid: 'v', role: 'staff', status: 'active', access: { implements: 'edit' } };
        applyRoleGating(); navigateTo('coa'); await tick();
        t('editor implement: melihat, tidak merevisi', [currentView, document.querySelectorAll('#coaCard .btn-icon').length, await saveCoa(_coaCopy(coaCurrent), 'x', 'form', 5)], ['coa', 0, false]);
        t('tombol Import dan Add code tersembunyi', [...document.querySelectorAll('#viewCoa [data-owner-only]')].every(e => e.style.display === 'none'), true);
        currentUserDoc = { uid: 'n', role: 'staff', status: 'active', access: {} };
        applyRoleGating(); navigateTo('coa');
        t('tanpa akses Implements: halaman tertutup', [currentView, document.querySelector('.nav__link[data-view="coa"]').style.display], ['dashboard', 'none']);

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
