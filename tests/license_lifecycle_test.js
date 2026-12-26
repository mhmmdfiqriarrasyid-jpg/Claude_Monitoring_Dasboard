// Siklus lisensi (2.55.1): habis → SF-1 / G5 Basic, diperpanjang → SF-RTK / G5 Advance
// dengan tanggal berakhir dari perpanjangannya. Dan dua sebab data unit mundur:
//   1. mengubah satu kolom mengirim SELURUH unit, jadi HP dengan salinan lama
//      mengembalikan status dan lisensi yang sudah diubah perangkat lain;
//   2. penurunan otomatis berjalan dari salinan di perangkat, sebelum server menjawab.
const { launch, BASE_URL } = require('./_env');

(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1440, height: 900 } });
    await page.clock.setFixedTime('2026-12-26T08:00:00');
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(800);

    const T = await page.evaluate(async () => {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const wait = ms => new Promise(r => setTimeout(r, ms));
        const ok = () => Promise.resolve();
        const parts = [], whole = [];
        let unitsCb = null, licCb = null;
        window.confirm = () => true;
        window.showToast = () => {};
        window.cloud = { isReady: true, saveUnits: l => { whole.push(...l); return ok(); },
            updateUnitsFields: l => { parts.push(...JSON.parse(JSON.stringify(l))); return ok(); },
            addHistoryEvents: ok, saveLicense: ok, saveLicenses: ok, deleteLicense: ok,
            subscribeUnits: cb => { unitsCb = cb; return () => {}; } };
        currentUser = { uid: 'uO', email: 'o@x.id' };
        currentUserDoc = { role: 'owner', status: 'active', email: 'o@x.id' };
        localStorage.setItem('tractorLicenseDatesApplied_v2', '1');
        hideAuthGates(); applyRoleGating();

        const KIND = {
            gps: { top: 'SF-RTK', low: 'SF-1', type: 'gpsLicense', start: 'gpsLicenseStartDate', end: 'gpsLicenseEndDate', was: 'gpsLicenseExpiredAt' },
            display: { top: 'G5 Advance', low: 'G5 Basic', type: 'licenseDisplay', start: 'displayLicenseStartDate', end: 'displayLicenseEndDate', was: 'displayLicenseExpiredAt' }
        };
        const unit = (id, x) => Object.assign({ id, name: 'GGTR' + id, sn: 'SN' + id, unitGroup: 'tractor', status: 'Good', site: 'GPA',
            display: 'Good', gps: 'Good', steering: 'Good', jdlink: 'Good', gpsLicense: '', licenseDisplay: '', remarks: '' }, x || {});
        const lic = (K, start, end) => ({ [K.type]: K.top, [K.start]: start, [K.end]: end });
        const rec = (id, unitId, type, date, x) => Object.assign({ id, txnType: 'OUT', licenseType: type, qty: 1, unitId,
            unitName: 'GGTR' + unitId, sn: 'SN' + unitId, date, createdAt: 1, note: '' }, x || {});
        const seed = (units, recs) => { globalData = units; globalLicenseStock = [rec('stok', '', K_IN, '2025-01-01', { txnType: 'IN', qty: 99 })].concat(recs || []); parts.length = whole.length = 0; };
        const K_IN = 'SF-RTK';
        const read = K => { const u = globalData[0]; return [u[K.type], u[K.start], u[K.end], u[K.was] || '']; };
        const distribute = (type, date) => {
            showAddLicenseForm('OUT');
            document.getElementById('licType').value = type;
            document.getElementById('licDate').value = date;
            document.getElementById('licUnit').value = damageUnitLabel(globalData[0]);
            saveLicenseStock({ preventDefault() {} });
        };

        for (const kind of ['gps', 'display']) {
            const K = KIND[kind];
            // ---- habis, lalu diperpanjang ----
            seed([unit('a', lic(K, '2025-12-20', '2026-12-20'))]);
            applyExpiredLicenseDowngrades();
            t(`${K.top}: habis → ${K.low}, tanggal habisnya disimpan`, read(K), [K.low, '2025-12-20', '', '2026-12-20']);
            t(`${K.top}: penurunan hanya mengirim kolom lisensi`, Object.keys(parts[0]).sort(), ['id', K.type, K.end, K.was].sort());
            applyExpiredLicenseDowngrades();
            t(`${K.top}: tidak diturunkan dua kali`, parts.length, 1);
            distribute(K.top, '2026-12-26');
            t(`${K.top}: perpanjangan setelah habis → setahun dari tanggal perpanjangan`, read(K), [K.top, '2026-12-26', '2027-12-26', '']);
            applyExpiredLicenseDowngrades();
            t(`${K.top}: sesudah diperpanjang tidak turun lagi`, read(K)[0], K.top);

            // ---- diperpanjang sebelum habis ----
            seed([unit('a', lic(K, '2026-01-10', '2027-01-10'))]);
            distribute(K.top, '2026-12-26');
            t(`${K.top}: perpanjangan sebelum habis → tetap setahun dari tanggal perpanjangan`, read(K), [K.top, '2026-12-26', '2027-12-26', '']);

            // ---- diperpanjang dengan aturan lama (berakhir lebih lama) ----
            const old = rec('r0', 'a', K.top, '2026-12-01');
            seed([unit('a', lic(K, '2026-12-01', '2028-01-10'))], [old]);
            applyExpiredLicenseDowngrades();
            t(`${K.top}: tanggal dari aturan lama tidak dipendekkan sendiri`, [read(K)[2], parts.length], ['2028-01-10', 0]);
            deleteLicenseStock('r0');
            t(`${K.top}: menghapus distribusinya tetap mengosongkan lisensi unit`, read(K), ['', '', '', '']);

            // ---- diperpanjang tepat waktu, baru dicatat setelah unit turun ----
            seed([unit('a', { [K.type]: K.low, [K.start]: '2025-12-20', [K.end]: '', [K.was]: '2026-12-20' })]);
            distribute(K.top, '2026-12-18');
            t(`${K.top}: tepat waktu tapi telat dicatat → setahun dari tanggal perpanjangan`, read(K)[2], '2027-12-18');

            // ---- lisensi yang sudah di unit dicatat ke buku stok ----
            seed([unit('a', lic(K, '2026-03-01', '2027-03-01'))]);
            distribute(K.top, '2026-03-01');
            t(`${K.top}: mencatat lisensi yang sedang berjalan tidak menambah setahun`, read(K)[2], '2027-03-01');

            // ---- buku stok sudah punya perpanjangan, unit belum ----
            seed([unit('a', lic(K, '2025-12-20', '2026-12-20'))], [rec('r1', 'a', K.top, '2026-12-22')]);
            applyExpiredLicenseDowngrades();
            t(`${K.top}: ada perpanjangan di stok → memakai perpanjangan, bukan turun`, read(K), [K.top, '2026-12-22', '2027-12-22', '']);
            seed([unit('a', { [K.type]: K.low, [K.start]: '2025-12-20', [K.end]: '', [K.was]: '2026-12-20' })], [rec('r1', 'a', K.top, '2026-12-22')]);
            applyExpiredLicenseDowngrades();
            t(`${K.top}: unit yang terlanjur turun kembali ke perpanjangannya`, read(K), [K.top, '2026-12-22', '2027-12-22', '']);
            seed([unit('a', { [K.type]: K.low, [K.start]: '', [K.end]: '' })], [rec('r1', 'a', K.top, '2026-12-22')]);
            applyExpiredLicenseDowngrades();
            t(`${K.low} yang memang dipilih orang tidak diubah sendiri`, [read(K)[0], parts.length], [K.low, 0]);

            // ---- tombol Renew ----
            seed([unit('a', { [K.type]: K.low, [K.end]: '', [K.was]: '2026-12-20' })]);
            renewLicenseFor('a', kind);
            t(`Renew mengisi ${K.top}, bukan ${K.low}`, document.getElementById('licType').value, K.top);
            closeLicenseModal();

            // ---- diketik langsung di unit ----
            updateUnit('a', { [K.type]: K.top, [K.start]: '2026-12-26', [K.end]: '2027-12-26' });
            t(`${K.top}: perpanjangan lewat form unit menghapus tanda habis lama`, read(K), [K.top, '2026-12-26', '2027-12-26', '']);
        }

        // =============== SATU KOLOM = SATU KOLOM ===============
        seed([unit('a', { gpsLicense: 'SF-RTK', gpsLicenseEndDate: '2027-06-30' })]);
        updateUnit('a', { remarks: 'dicek' });
        t('mengubah Remarks hanya mengirim Remarks', parts, [{ id: 'a', remarks: 'dicek' }]);
        parts.length = 0;
        updateUnit('a', { status: 'Breakdown', breakdownReason: 'Hidrolik' });
        t('status ikut membawa kolom downtime saja', Object.keys(parts[0]).sort(), ['breakdownReason', 'breakdownStartedAt', 'id', 'status']);
        parts.length = 0;
        updateUnit('a', { status: 'Good' });
        t('kembali Good: downtime tercatat', [parts[0].breakdownStartedAt, parts[0].breakdownReason, parts[0].downtimeHistory.length], [null, '', 1]);
        parts.length = 0;
        bulkUpdateUnitsFromCSV([{ sn: 'SNa', site: 'MNM' }]);
        t('impor CSV hanya mengirim kolom yang berubah', parts, [{ id: 'a', site: 'MNM' }]);
        t('tidak ada unit utuh yang dikirim', whole.length, 0);

        // =============== SALINAN PERANGKAT TIDAK MENURUNKAN ===============
        const old = () => [unit('a', lic(KIND.gps, '2025-12-20', '2026-12-20'))];
        const renewed = () => [unit('a', lic(KIND.gps, '2026-12-20', '2027-12-20'))];
        seed([], []);
        _licensesConfirmed = true;
        navigateTo('dashboard');
        subscribeUnitsLive();
        unitsCb(old(), { fromCache: true }); await wait(30);
        t('salinan perangkat: tidak ada penurunan', [globalData[0].gpsLicense, parts.length], ['SF-RTK', 0]);
        unitsCb(renewed(), { fromCache: false }); await wait(30);
        t('jawaban server: perpanjangan orang lain utuh', [globalData[0].gpsLicenseEndDate, parts.length], ['2027-12-20', 0]);
        unitsCb(old(), { fromCache: true }); await wait(30);
        unitsCb(null, { fromCache: false }); await wait(30);
        t('server membenarkan salinan itu: baru diturunkan', [globalData[0].gpsLicense, parts.length], ['SF-1', 1]);
        parts.length = 0; _licensesConfirmed = false;
        unitsCb(old(), { fromCache: false }); await wait(30);
        t('buku stok belum dari server: menunggu dulu', [globalData[0].gpsLicense, parts.length], ['SF-RTK', 0]);
        parts.length = whole.length = 0;
        _firstUnitsSnapshot = true;
        unitsCb([], { fromCache: true }); await wait(30);
        t('salinan kosong tidak mengunggah ulang data lokal', [whole.length, globalData.length], [0, 1]);
        return T;
    });

    T.push({ n: 'tanpa error halaman', g: errors, w: [], pass: errors.length === 0 });
    T.forEach(r => console.log(`${r.pass ? 'PASS' : 'FAIL'}  ${r.n}${r.pass ? '' : `\n      dapat ${JSON.stringify(r.g)}\n      harus ${JSON.stringify(r.w)}`}`));
    console.log(`\n${T.filter(r => r.pass).length}/${T.length} lulus`);
    await b.close();
    process.exit(T.every(r => r.pass) ? 0 : 1);
})();
