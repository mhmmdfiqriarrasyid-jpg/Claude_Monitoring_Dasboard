// 2.55.4 — Leave, Inspection, Jobs, Purchase, Paddocks, Devices, Implements:
// perangkat dengan data lama tidak menimpa perubahan orang lain.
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
        const tick = ms => new Promise(r => setTimeout(r, ms || 60)), copy = x => JSON.parse(JSON.stringify(x)), ev = { preventDefault() {} };
        const toasts = []; window.showToast = m => toasts.push(String(m));
        window.confirm = () => true; let answer = 'x'; window.prompt = () => answer;
        const ok = () => Promise.resolve();
        const srv = {}, whole = [], fields = []; let down = true;
        window.cloud = { isReady: true, addHistoryEvents: ok, hasPendingWrites: async () => false, saveDamage: ok, saveUnits: ok, updateUnitsFields: ok, saveStockItem: ok, getInspectionPhotos: async () => ({}),
            updateRecordFields: (k, items) => { fields.push([k, copy(items)]); return ok(); },
            mergeRecord: async (kind, id, merge) => {
                if (down) throw Object.assign(new Error('offline'), { code: 'unavailable' });
                if (!srv[id]) throw Object.assign(new Error('none'), { code: 'record-missing' });
                return copy(srv[id] = copy(merge(copy(srv[id]))));
            } };
        ['saveLeaveRequest', 'saveInspection', 'saveInspectionPlan', 'saveOtJob', 'savePurchaseRequest', 'savePaddockList', 'saveDevice', 'saveImplement'].forEach(n => { window.cloud[n] = r => { whole.push([n, copy(r)]); return ok(); }; });
        currentUser = { uid: 'a', email: 'a@x.id' }; currentUserDoc = { uid: 'a', role: 'owner', status: 'active', displayName: 'A' };
        hideAuthGates(); applyRoleGating(); localStorage.removeItem('ot.pendingEdits');
        globalData = [{ id: 'h1', name: 'EX-1', sn: 'H1', unitGroup: 'heavy' }, { id: 'h2', name: 'EX-2', sn: 'H2', unitGroup: 'heavy' }]; globalDamages = [];
        // data masuk; A bekerja offline; B mengubah server; lalu A online
        const seed = (rec, apply) => { localStorage.removeItem('ot.pendingEdits'); down = true; srv[rec.id] = copy(rec); apply([copy(rec)]); };
        const other = (id, o) => Object.assign(srv[id], o), online = async () => { down = false; await flushPendingEdits(); await tick(); };
        const PEND = { approval: 'pending', submittedAt: 1, createdAt: 1, updatedAt: 1, createdByUid: 'z', submittedByUid: 'z' };
        const CHANGED = 'Not saved — it was changed or checked meanwhile — open it again';

        // ---- Leave ----
        const LV = { id: 'lv_1', memberId: 'm1', memberName: 'Budi', type: 'izin', dateFrom: '2026-12-20', dateTo: '2026-12-20', days: 1, reason: 'x', ...PEND };
        seed(LV, applyCloudLeaveSnapshot); approveLeave('lv_1'); await tick();
        t('leave offline: tampil Approved, dihitung menunggu', [leaveRequests[0].approval, [..._queued.leaveRequests]], ['approved', ['lv_1']]);
        other('lv_1', { dateTo: '2026-12-27', days: 8, submittedAt: 2 }); await online();
        t('tanggal cuti berubah: tidak disetujui', [srv.lv_1.approval, srv.lv_1.days, leaveRequests[0].approval, toasts.pop()], ['pending', 8, 'pending', CHANGED]);
        seed(LV, applyCloudLeaveSnapshot); approveLeave('lv_1'); await online(); t('leave: approve biasa', srv.lv_1.approval, 'approved');
        seed(LV, applyCloudLeaveSnapshot); reviseLeave('lv_1'); await online(); t('leave: send back biasa', [srv.lv_1.approval, srv.lv_1.revisionNote], ['revision', 'x']);

        // ---- Inspection ----
        const key = inspectionComponents()[0].key;
        const INS = { id: 'ins_1', unitId: 'h1', unitName: 'EX-1', date: '2026-12-20', results: { [key]: 'bad' }, notes: { [key]: 'retak' }, note: '', photoKeys: [], ...PEND };
        seed(INS, l => applyCloudInspectionsSnapshot(l, [])); approveInspection('ins_1'); await tick(); other('ins_1', { results: { [key]: 'good' }, submittedAt: 2 }); await online(); await tick(200);
        t('inspeksi berubah: ditolak dan tidak ada Damage yang dibuat', [srv.ins_1.approval, globalDamages.length, toasts.includes(CHANGED)], ['pending', 0, true]);
        seed(INS, l => applyCloudInspectionsSnapshot(l, [])); whole.length = 0; approveInspection('ins_1'); await online(); await tick(200);
        t('inspeksi disetujui: Damage dibuat, capnya hanya kolom cap', [srv.ins_1.approval, globalDamages.length, whole.filter(w => w[0] === 'saveInspection').map(w => Object.keys(w[1]).sort())],
          ['approved', 1, [['appliedAt', 'appliedBy', 'appliedDamageIds', 'appliedKeys', 'id', 'updatedAt']]]);
        seed({ id: 'ip_1', date: '2026-12-30', unitIds: ['h1'], note: '', createdAt: 1, updatedAt: 1 }, applyCloudInspectionPlansSnapshot);
        showInspectionPlanForm('ip_1'); document.getElementById('insPlanNote').value = 'dari A'; saveInspectionPlan(ev); other('ip_1', { unitIds: ['h1', 'h2'] }); await online();
        t('jadwal: unit yang ditambah orang lain tetap', [srv.ip_1.unitIds, srv.ip_1.note], [['h1', 'h2'], 'dari A']);

        // ---- Jobs ----
        const JB = { id: 'job_1', date: '2026-12-20', category: 'Calibration', description: 'lama', status: 'open', issue: '', units: [], photoIds: [], files: [], createdByUid: 'z', createdAt: 1, updatedAt: 1 };
        seed(JB, applyOtJobsSnapshot); editJob('job_1'); document.getElementById('otJobDesc').value = 'dari A'; saveJob(ev); await tick(); other('job_1', { issue: 'dari B', hours: 3 }); await online();
        t('job: isian orang lain tetap', [srv.job_1.description, srv.job_1.issue, srv.job_1.hours], ['dari A', 'dari B', 3]);

        // ---- Purchase ----
        const it = o => ({ id: 'i1', spec: 'Kabel', qty: 10, uom: 'm', price: '', receivedQty: 0, ...o });
        const PR = o => ({ id: 'pr_1', prNo: 'PR-1', title: 'Kabel', company: 'PT A', prDate: '2026-12-01', requestType: 'Normal', budgetType: 'Expense', notes: '', items: [it()], photoIds: [], receipts: [],
            status: 'po', poNo: 'P1', statusHistory: [{ status: 'po', at: 1, by: 'z', note: '' }], createdByUid: 'z', createdAt: 1, updatedAt: 1, ...o });
        const receive = q => { showPurchaseReceive('pr_1'); document.querySelector('#prReceiveItems input[data-item]').value = q; document.getElementById('prReceiveToStock').checked = false; savePurchaseReceipt(ev); };
        const rcB = q => ({ items: [it({ receivedQty: q })], receipts: [{ id: 'rcB', date: '2026-12-20', items: [{ itemId: 'i1', qty: q }], photoIds: [], stockIds: [] }], status: 'partial' });
        const P = () => [srv.pr_1.status, srv.pr_1.items[0].receivedQty, srv.pr_1.receipts.length];
        seed(PR(), applyCloudPurchaseSnapshot); receive(3); await tick(); other('pr_1', rcB(4)); await online(); t('dua penerimaan barang: keduanya dihitung', P(), ['partial', 7, 2]);
        seed(PR(), applyCloudPurchaseSnapshot); receive(6); await tick(); other('pr_1', rcB(4)); await online();
        t('bersama-sama lengkap: statusnya Received, juga di riwayat', [P(), srv.pr_1.statusHistory.pop().status], [['received', 10, 2], 'received']);
        seed(PR(), applyCloudPurchaseSnapshot); receive(3); await tick(); other('pr_1', { status: 'cancelled' }); await online(); t('PR sudah dibatalkan: tetap batal, penerimaannya tercatat', P(), ['cancelled', 3, 1]);
        const SUB = PR({ status: 'submitted', poNo: '' });
        seed(SUB, applyCloudPurchaseSnapshot); setPurchaseStatus('pr_1', 'approved'); await tick(); other('pr_1', { items: [it({ qty: 999 })] }); await online();
        t('jumlah barang berubah sejak dibaca: tidak disetujui', [srv.pr_1.status, srv.pr_1.items[0].qty, toasts.pop()], ['submitted', 999, CHANGED]);
        seed(SUB, applyCloudPurchaseSnapshot); setPurchaseStatus('pr_1', 'approved'); await tick(); other('pr_1', { status: 'rejected' }); await online(); t('sudah ditolak orang lain: tetap ditolak', srv.pr_1.status, 'rejected');
        seed(SUB, applyCloudPurchaseSnapshot); setPurchaseStatus('pr_1', 'approved'); await online(); t('approve PR biasa', [srv.pr_1.status, srv.pr_1.statusHistory.length], ['approved', 2]);

        // ---- Paddocks ----
        const PD = { id: 'pta', company: 'PT A', items: [{ pid: 'P-1', landuse: '', ha: 1 }, { pid: 'P-9', landuse: '', ha: 1 }] };
        const pids = () => srv.pta.items.map(i => i.pid).sort();
        seed(PD, applyPaddocksSnapshot); const L = () => paddockListFor('PT A');
        _savePaddockList('PT A', L().items.concat([{ pid: 'P-3' }]), 'x'); _savePaddockList('PT A', L().items.filter(i => i.pid !== 'P-9'), 'x'); await tick();
        t('paddock offline: tampil benar', L().items.map(i => i.pid), ['P-1', 'P-3']);
        srv.pta.items.push({ pid: 'p-2 ', landuse: '', ha: 2 }); await online(); t('paddock orang lain tetap', pids(), ['P-1', 'P-2', 'P-3']);
        t('yang disimpan di perangkat hanya selisihnya', (() => { down = true; _savePaddockList('PT A', L().items.concat([{ pid: 'P-4' }]), 'x'); const e = _peAll().pop(); return [e.base.items.length, e.next.items.length]; })(), [0, 1]);
        whole.length = 0; _savePaddockList('PT A', [{ pid: 'Z-1' }], 'x', true); await tick();
        t('import Replace: seluruh daftar, edit lama yang menunggu dibuang', [whole[0][0], whole[0][1].items.length, pendingEditIds('paddocks').length], ['savePaddockList', 1, 0]);

        // ---- Devices ----
        const DV = { id: 'd1', sn: 'S1', type: 'Display', status: 'warehouse', location: 'Rak 1', brand: '', model: '', photoIds: [], note: '', createdAt: 1, updatedAt: 1 };
        const sentKeys = () => Object.keys(fields[fields.length - 1][1][0].fields).filter(k => k !== 'updatedAt').sort();
        masterLists = { ...masterLists, deviceType: [] };
        applyCloudDevicesSnapshot([copy(DV)]); editDevice('d1'); document.getElementById('devNote').value = 'catatan'; saveDevice(ev); await tick();
        const extra = sentKeys().filter(k => !['note', 'hasBattery', 'batterySn'].includes(k)); t('device: ubah catatan tidak mengirim status/lokasi', [sentKeys().includes('note'), extra.filter(k => DEVICE_PLACE_KEYS.includes(k))], [true, []]);
        editDevice('d1'); applyCloudDevicesSnapshot([{ ...DV, brand: 'dari B' }]); document.getElementById('devLocation').value = 'Rak 2'; saveDevice(ev); await tick();
        t('device: pindah tempat mengirim semua kolom tempat, bukan brand', [DEVICE_PLACE_KEYS.every(k => sentKeys().includes(k)), sentKeys().includes('brand')], [true, false]);

        // ---- Implements ----
        masterLists = { ...masterLists, site: ['PT. A', 'PT. B'], implGroup: [], brand: [] };
        const IM = { id: 'im1', profileName: 'Plough A', equipmentType: 'Plough', brand: 'X', group: '', owned: { 'PT. A': 1, 'PT. B': 5, 'PT. Lama': 2 }, chartOfAccounts: [], createdAt: 1, updatedAt: 1 };
        globalImplements = [copy(IM)]; editImplement('im1'); globalImplements = [{ ...copy(IM), group: 'dari B' }];
        document.querySelector('#implOwnedBox input[data-site="PT. A"]').value = ''; document.querySelector('#implOwnedBox input[data-site="PT. B"]').value = 6; saveImplement(ev); await tick();
        const im = fields[fields.length - 1][1][0];
        t('implement: hanya jumlah per PT yang diubah', [Object.keys(im.fields), im.maps, globalImplements[0].group, globalImplements[0].owned], [['updatedAt'], { owned: { 'PT. A': null, 'PT. B': 6 } }, 'dari B', { 'PT. B': 6, 'PT. Lama': 2 }]);
        t('tidak ada record lama yang ditulis utuh', whole.filter(w => !['savePaddockList', 'saveInspection'].includes(w[0])).length, 0);
        return T;
    });
    T.push({ n: 'tidak ada error halaman', pass: !errors.length, g: errors, w: [] });
    let bad = 0;
    T.forEach(r => { console.log((r.pass ? 'PASS  ' : 'FAIL  ') + r.n); if (!r.pass) { bad++; console.log('        dapat=' + JSON.stringify(r.g) + ' harap=' + JSON.stringify(r.w)); } });
    console.log(`\n${T.length - bad}/${T.length} lulus`);
    await b.close();
    process.exit(bad ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
