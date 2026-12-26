// 2.55.2 — Edit ticket & project tidak menimpa perubahan orang lain: hanya
// selisihnya yang ditaruh di data server saat itu (js/pending-edits.js), yang
// belum terkirim bertahan di perangkat, dan dialog Restore: Cancel = batal.
const { launch, BASE_URL } = require('./_env');
(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1366, height: 900 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(1000);
    const T = await page.evaluate(async () => {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const tick = ms => new Promise(r => setTimeout(r, ms || 40));
        const copy = x => JSON.parse(JSON.stringify(x));
        const toasts = []; window.showToast = m => toasts.push(String(m));
        window.confirm = () => true; window.prompt = () => 'x';
        const ok = () => Promise.resolve();
        // A server: mergeRecord reads and writes it, or fails while `down`.
        const srv = { tickets: {}, projects: {} }; let down = false, refuse = '', whole = 0, pendingNew = false;
        window.cloud = { isReady: true, addHistoryEvents: ok, saveTicketPhoto: ok, saveProjectPhoto: ok, saveTicketStaff: ok, deleteProject: ok,
            hasPendingWrites: async () => pendingNew,
            saveTicket: async r => { whole++; srv.tickets[r.id] = copy(r); }, saveProject: async r => { whole++; srv.projects[r.id] = copy(r); },
            mergeRecord: async (kind, id, merge) => {
                if (down) throw Object.assign(new Error('offline'), { code: 'unavailable' });
                if (refuse) throw Object.assign(new Error('no'), { code: refuse });
                if (!srv[kind][id]) throw Object.assign(new Error('none'), { code: 'record-missing' });
                return copy(srv[kind][id] = copy(merge(copy(srv[kind][id]))));
            } };
        const online = async () => { down = false; refuse = ''; await flushPendingEdits(); await tick(); };
        currentUser = { uid: 'a', email: 'a@x.id' }; currentUserDoc = { uid: 'a', role: 'owner', status: 'active', displayName: 'A' };
        hideAuthGates(); applyRoleGating(); globalData = []; otJobs = []; localStorage.removeItem('ot.pendingEdits');
        const ev = (at, type, text) => ({ at, by: 'Z', byUid: 'z', type, text });
        const TK = o => ({ id: 't1', no: 'TK-1', title: 'GPS', category: 'GPS', priority: 'high', status: 'assigned', assigneeUid: 'z', assigneeName: 'Z', units: [], jobIds: [], photoIds: [],
            reportedByUid: 'r', reportedAt: 1000, updatedAt: 1000, events: [ev(1, 'created'), ev(2, 'assign')], ...o });
        const seedT = o => { srv.tickets.t1 = TK(o); applyTicketsSnapshot([copy(srv.tickets.t1)]); };
        const note = s => { showTicketDetail('t1'); document.getElementById('tkComment').value = s; commentTicket('t1'); };
        const types = r => r.events.map(e => e.type);

        // ---- ticket ----
        seedT(); down = true; note('catatan A'); await tick();
        t('offline: catatan tampil, belum di server, tersimpan di perangkat', [types(tickets[0]).pop(), srv.tickets.t1.events.length, pendingEditIds('tickets')], ['comment', 2, ['t1']]);
        t('dihitung "waiting to send"', [..._queued.tickets], ['t1']);
        Object.assign(srv.tickets.t1, { status: 'resolved', resolution: 'Antena diganti', resolvedAt: 5000, events: srv.tickets.t1.events.concat([ev(5, 'resolved', 'Antena diganti')]) });
        applyTicketsSnapshot([copy(srv.tickets.t1)]);
        t('data server masuk, catatan A tetap di atasnya', [tickets[0].status, types(tickets[0])], ['resolved', ['created', 'assign', 'resolved', 'comment']]);
        await online();
        t('terkirim: Resolved & solusi orang lain tidak hilang, catatan masuk', [srv.tickets.t1.status, srv.tickets.t1.resolution, types(srv.tickets.t1), pendingEditIds('tickets').length],
          ['resolved', 'Antena diganti', ['created', 'assign', 'resolved', 'comment'], 0]);
        seedT(); down = true; setTicketStatus('t1', 'progress'); await tick();
        Object.assign(srv.tickets.t1, { status: 'closed', resolution: 'OK', resolvedAt: 5, closedAt: 6 }); await online();
        t('"Start work" dari HP offline tidak membuka lagi ticket yang sudah selesai', [srv.tickets.t1.status, srv.tickets.t1.closedAt, types(srv.tickets.t1).pop()], ['closed', 6, 'progress']);
        seedT({ status: 'resolved', resolvedAt: 5, resolution: 'x' }); setTicketStatus('t1', 'open'); await tick();
        t('membuka lagi ticket tetap bisa', [srv.tickets.t1.status, srv.tickets.t1.resolvedAt], ['assigned', null]);
        // form dibuka, orang lain mengubah lokasi, lalu form disimpan
        seedT(); editTicket('t1'); srv.tickets.t1.location = 'JAGF-1'; applyTicketsSnapshot([copy(srv.tickets.t1)]);
        document.getElementById('tkTitle').value = 'GPS mati'; saveTicket(); await tick();
        t('form lama yang disimpan hanya mengirim yang diubah', [srv.tickets.t1.title, srv.tickets.t1.location], ['GPS mati', 'JAGF-1']);
        t('edit tidak pernah menulis ticket utuh', whole, 0);

        // ---- project ----
        const PJ = o => ({ id: 'p1', name: 'P', status: 'active', start: '2026-10-01', end: '2027-01-30', createdByUid: 'a', updatedAt: 1, updates: [], materials: [{ id: 'm1', name: 'Kabel', qty: 2, have: 0 }],
            target: { mode: 'units', units: [{ id: 'u1', name: 'U1', done: false, doneAt: '' }, { id: 'u2', name: 'U2', done: false, doneAt: '' }] }, ...o });
        const seedP = o => { srv.projects.p1 = PJ(o); applyProjectsSnapshot([copy(srv.projects.p1)]); };
        const done = () => srv.projects.p1.target.units.map(u => !!u.done);
        seedP(); down = true; _pjApplyToggle('p1', 'unit', 1, true, '2026-12-01'); await tick();
        srv.projects.p1.target.units[0].done = true; srv.projects.p1.updates.push({ id: 'uB', at: 3, text: 'B' }); srv.projects.p1.materials[0].have = 2;
        await online();
        t('unit yang ditandai orang lain, update dan barangnya tetap', [done(), srv.projects.p1.updates.map(u => u.text), srv.projects.p1.materials[0].have], [[true, true], ['B', 'Marked done: U2'], 2]);
        // dua edit berurutan, lalu aplikasi dibuka ulang
        seedP(); down = true; _pjApplyToggle('p1', 'unit', 0, true, '2026-12-01'); _pjApplyToggle('p1', 'unit', 1, true, '2026-12-01'); await tick();
        resetPendingEdits(); projects = []; applyProjectsSnapshot([copy(srv.projects.p1)]);
        t('setelah dibuka ulang edit yang belum terkirim masih ada', [pendingEditIds('projects').length, projects[0].target.units.map(u => u.done)], [2, [true, true]]);
        await online(); t('keduanya terkirim', [done(), srv.projects.p1.updates.length, pendingEditIds('projects').length], [[true, true], 2, 0]);
        // terkirim tetapi jawabannya hilang
        seedP(); const real = window.cloud.mergeRecord;
        window.cloud.mergeRecord = async (...a) => { await real(...a); throw Object.assign(new Error('x'), { code: 'unavailable' }); };
        _pjApplyToggle('p1', 'unit', 0, true, '2026-12-01'); await tick(); window.cloud.mergeRecord = real; await online();
        t('jawaban hilang: tidak tercatat dua kali', srv.projects.p1.updates.length, 1);
        // target angka
        const cnt = { mode: 'count', count: 10, done: 3, units: [{ id: 'u1', name: 'U1', done: false }, { id: 'u2', name: 'U2', done: false }] };
        seedP({ target: copy(cnt) }); down = true; _pjApplyToggle('p1', 'unit', 0, true, '2026-12-01'); await tick();
        srv.projects.p1.target.units[1].done = true; srv.projects.p1.target.done = 4; await online();
        t('angka: tambahan dua orang dijumlah', srv.projects.p1.target.done, 5);
        seedP({ target: copy(cnt) }); down = true; _pjApplyToggle('p1', 'unit', 0, true, '2026-12-01'); await tick();
        srv.projects.p1.target.units[0].done = true; srv.projects.p1.target.done = 4; await online();
        t('angka: unit yang sama ditandai dua orang dihitung sekali', srv.projects.p1.target.done, 4);
        // barang dihapus di sini, ditambah di sana
        seedP(); down = true; removeProjectMaterial('p1', 'm1'); await tick(); srv.projects.p1.materials.push({ id: 'm2', name: 'Baut', qty: 1 }); await online();
        t('barang: yang dihapus hilang, yang ditambah orang lain tetap', srv.projects.p1.materials.map(m => m.id), ['m2']);
        // form lama
        seedP(); editProject('p1'); srv.projects.p1.target.units[0].done = true; applyProjectsSnapshot([copy(srv.projects.p1)]);
        document.getElementById('pjName').value = 'P baru'; saveProject(); await tick();
        t('form project lama tidak membatalkan unit yang selesai', [srv.projects.p1.name, done()], ['P baru', [true, false]]);

        // ---- gagal ----
        seedP(); toasts.length = 0; refuse = 'permission-denied'; _pjApplyToggle('p1', 'unit', 0, true, '2026-12-01'); await tick(); refuse = '';
        t('ditolak server: kembali ke data server, tidak dicoba terus, ada pesan', [projects[0].target.units[0].done, pendingEditIds('projects').length, toasts.some(x => /firestore.rules/.test(x))], [false, 0, true]);
        seedP(); toasts.length = 0; delete srv.projects.p1; _pjApplyToggle('p1', 'unit', 0, true, '2026-12-01'); await tick();
        t('project sudah dihapus orang lain: tidak dihidupkan lagi', [!!srv.projects.p1, toasts.some(x => /deleted meanwhile/.test(x))], [false, true]);
        seedP(); const made = srv.projects.p1; delete srv.projects.p1; pendingNew = true; _pjApplyToggle('p1', 'unit', 0, true, '2026-12-01'); await tick();
        t('project baru yang masih dikirim: edit menunggu', pendingEditIds('projects').length, 1);
        srv.projects.p1 = made; pendingNew = false; await online(); t('lalu terkirim', done(), [true, false]);
        down = true; _pjApplyToggle('p1', 'unit', 1, true, '2026-12-01'); await tick(); currentUser = { uid: 'b', email: 'b@x.id' }; down = false; await online();
        t('edit akun lain tidak dikirim atas nama akun ini', [done(), pendingEditIds('projects').length, _peAll().length], [[true, false], 0, 1]);
        currentUser = { uid: 'a', email: 'a@x.id' }; localStorage.removeItem('ot.pendingEdits');
        t('"Sign out & erase" ikut menghapus antrean ini', DEVICE_DATA_KEYS.includes('ot.pendingEdits'), true);

        // ---- dialog Restore ----
        const file = () => new File([JSON.stringify({ version: 5, units: [{ id: 'a', name: 'A', sn: 'SA' }] })], 'b.json', { type: 'application/json' });
        document.querySelectorAll('.modal-overlay.open').forEach(m => m.classList.remove('open'));
        const open = () => document.getElementById('restoreModeModal').classList.contains('open');
        const del = []; Object.assign(window.cloud, { deleteUnits: async ids => { del.push(...ids); }, saveUnits: ok, updateUnitsFields: ok });
        const seedU = () => { globalData = [{ id: 'a', name: 'A lama', sn: 'SA', status: 'Good' }, { id: 'b', name: 'B', sn: 'SB', status: 'Good' }]; };
        seedU(); window.confirm = () => { throw new Error('tidak boleh bertanya'); };
        importBackup(file()); await tick(200); t('dialog terbuka, pilihan awal = tambah yang kurang', [open(), document.querySelector('input[name="restoreMode"]:checked').value], [true, 'merge']);
        document.querySelector('#restoreModeModal .btn-secondary').click(); await tick(100);
        t('Cancel = tidak ada yang berubah', [open(), globalData.map(u => u.name), del], [false, ['A lama', 'B'], []]);
        importBackup(file()); await tick(200); closeTopModal(); await tick(100); t('Esc = batal juga', [open(), globalData.length], [false, 2]);
        importBackup(file()); await tick(200); document.getElementById('restoreModeGo').click(); await tick(300);
        t('Add missing: yang ada tetap', [globalData.map(u => u.name), del], [['A lama', 'B'], []]); closeRestoreReport();
        let asked = 0; window.confirm = () => { asked++; return false; };
        importBackup(file()); await tick(200); document.querySelector('input[name="restoreMode"][value="replace"]').click();
        const go = document.getElementById('restoreModeGo'); t('Replace: tombolnya merah dan menyebut akibatnya', [go.textContent, go.classList.contains('btn-danger')], ['Replace current data', true]);
        go.click(); await tick(200); t('Replace ditanya sekali lagi; tidak = tidak berubah', [asked, globalData.length, del], [1, 2, []]);
        window.confirm = () => true; importBackup(file()); await tick(200); document.querySelector('input[name="restoreMode"][value="replace"]').click(); go.click(); await tick(300);
        t('Replace disetujui: diganti isi berkas', [globalData.map(u => u.id), del], [['a'], ['b']]);
        return T;
    });
    let fail = 0;
    T.forEach(x => { if (!x.pass) { fail++; console.log('FAIL', x.n, '\n   got ', JSON.stringify(x.g), '\n   want', JSON.stringify(x.w)); } });
    if (errors.length) { fail++; console.log('PAGE ERRORS', errors); }
    console.log(`${T.length - fail}/${T.length} lulus`);
    await b.close();
    process.exit(fail ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
