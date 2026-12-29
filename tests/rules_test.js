// firestore.rules diuji di Firestore Emulator — BUKAN bagian dari `npm test`
// (butuh Java dan firebase-tools). Jalankan sebelum mem-publish rules:
//
//   npm i --no-save --legacy-peer-deps firebase-tools@13 @firebase/rules-unit-testing@3 firebase@10
//   npx firebase emulators:exec --only firestore --project demo-ot "node tests/rules_test.js"
//
// Setiap serangan yang ditemukan audit harus DITOLAK, dan setiap tulisan yang
// dilakukan aplikasi sendiri harus tetap DITERIMA — rules yang terlalu ketat
// mengunci tim dari pekerjaannya sendiri.
const fs = require('fs');
const path = require('path');
const { initializeTestEnvironment, assertSucceeds, assertFails } = require('@firebase/rules-unit-testing');
const { doc, setDoc, getDoc, getDocs, collection, query, where, orderBy, updateDoc, deleteDoc, serverTimestamp, writeBatch, increment } = require('firebase/firestore');

const T = [];
async function check(name, p, expectOk) {
    try {
        if (expectOk) await assertSucceeds(p); else await assertFails(p);
        T.push({ name, pass: true });
    } catch (e) {
        T.push({ name, pass: false, err: String(e && e.message || e).slice(0, 160) });
    }
}

(async () => {
    const env = await initializeTestEnvironment({
        projectId: 'demo-ot',
        firestore: { rules: fs.readFileSync(path.join(__dirname, '..', 'firestore.rules'), 'utf8'),
                     host: '127.0.0.1', port: Number(process.env.FIRESTORE_PORT || 8181) }
    });

    // Seed users and records without rules.
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        const u = (uid, role, access) => setDoc(doc(db, 'users', uid), { uid, email: uid + '@x.id', role, status: 'active', access: access || {} });
        await u('owner', 'owner');
        await u('writer', 'staff', { teamLog: 'edit' });
        await u('boss', 'staff', { teamLogApprove: 'edit', leader: 'view' });
        await u('both', 'staff', { teamLog: 'edit', teamLogApprove: 'edit' });
        await u('shiftOnly', 'staff', { teamShift: 'view', editUnits: 'edit' });
        await u('nobody', 'khl', {});
        await u('tech', 'khl', { inspection: 'edit' });
        await u('sup', 'staff', { inspection: 'view', inspectionApprove: 'edit', damage: 'edit' });
        await u('wh', 'staff', { warehouse: 'edit' });
        await u('whv', 'staff', { warehouse: 'view' });
        await u('licv', 'staff', { licenseStock: 'view' });
        await setDoc(doc(db, 'workLogs', 'wl_1'), { id: 'wl_1', task: 'x', approval: 'pending', createdByUid: 'writer' });
        await setDoc(doc(db, 'workLogs', 'wl_ok'), { id: 'wl_ok', task: 'x', approval: 'approved', approvedByEmail: 'boss@x.id', createdByUid: 'writer' });
        await setDoc(doc(db, 'workLogs', 'wl_both'), { id: 'wl_both', task: 'x', approval: 'pending', createdByUid: 'both' });
        await setDoc(doc(db, 'leaveRequests', 'lv_1'), { id: 'lv_1', reason: 'demam', approval: 'pending', createdByUid: 'writer' });
        await setDoc(doc(db, 'workLogPhotos', 'lv_1'), { id: 'lv_1', photos: ['data:image/png;base64,AA'] });
        await setDoc(doc(db, 'history', 'h1'), { id: 'h1', timestamp: 1, action: 'x' });
        await setDoc(doc(db, 'units', 'u1'), { id: 'u1', name: 'T' });
    });
    const as = (uid, email) => env.authenticatedContext(uid, { email: (email || uid + '@x.id') }).firestore();
    const W = as('writer'), B = as('boss'), BOTH = as('both'), O = as('owner'), S = as('shiftOnly'), N = as('nobody');

    // ---- persetujuan: laporan harian ----
    const reseed = (id, data) => env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'workLogs', id), { id, task: 'x', createdByUid: 'writer', ...data }));
    await check('editor: buat laporan baru langsung dikirim (pending)', setDoc(doc(W, 'workLogs', 'wl_new'), { id: 'wl_new', task: 'y', approval: 'pending', createdByUid: 'writer', submittedByUid: 'writer' }), true);
    await check('editor: buat laporan sebagai draf', setDoc(doc(W, 'workLogs', 'wl_draft'), { id: 'wl_draft', task: 'y', approval: 'draft', createdByUid: 'writer' }), true);
    await check('editor: buat laporan yang langsung "approved" DITOLAK', setDoc(doc(W, 'workLogs', 'wl_bad'), { id: 'wl_bad', task: 'y', approval: 'approved', createdByUid: 'writer' }), false);
    await check('editor: buat laporan "revision" DITOLAK', setDoc(doc(W, 'workLogs', 'wl_bad3'), { id: 'wl_bad3', task: 'y', approval: 'revision', createdByUid: 'writer' }), false);
    await check('editor: buat laporan atas nama penulis lain DITOLAK', setDoc(doc(W, 'workLogs', 'wl_bad2'), { id: 'wl_bad2', task: 'y', approval: 'pending', createdByUid: 'boss' }), false);
    await check('editor: menyetujui lewat console DITOLAK', setDoc(doc(W, 'workLogs', 'wl_1'), { approval: 'approved', approvedBy: 'Boss', approvedByEmail: 'boss@x.id', approvedAt: 1 }, { merge: true }), false);
    // kunci
    await check('kunci: mengubah isi laporan yang MENUNGGU DITOLAK', setDoc(doc(W, 'workLogs', 'wl_1'), { task: 'diubah', approval: 'pending' }, { merge: true }), false);
    await check('kunci: mengubah isi laporan yang DISETUJUI DITOLAK', setDoc(doc(W, 'workLogs', 'wl_ok'), { id: 'wl_ok', task: 'z', approval: 'pending', approvedBy: '', approvedByEmail: '', approvedAt: 0, revisionNote: '', createdByUid: 'writer' }), false);
    await check('kunci: menghapus laporan yang DISETUJUI DITOLAK', deleteDoc(doc(W, 'workLogs', 'wl_ok')), false);
    await check('kunci: menghapus laporan yang MENUNGGU DITOLAK', deleteDoc(doc(W, 'workLogs', 'wl_1')), false);
    await check('kunci: laporan lama tanpa field approval terkunci', (async () => { await reseed('wl_old', {}); })().then(() => setDoc(doc(W, 'workLogs', 'wl_old'), { task: 'ubah' }, { merge: true })), false);
    // draf
    await check('draf: diubah dan tetap draf', setDoc(doc(W, 'workLogs', 'wl_draft'), { task: 'lebih lengkap', approval: 'draft' }, { merge: true }), true);
    await check('draf: dikirim (draft → pending)', setDoc(doc(W, 'workLogs', 'wl_draft'), { approval: 'pending', submittedAt: 7, submittedByUid: 'writer' }, { merge: true }), true);
    // tarik kembali
    await reseed('wl_wd', { approval: 'pending' });
    await check('tarik kembali: orang lain DITOLAK', setDoc(doc(BOTH, 'workLogs', 'wl_wd'), { approval: 'draft', updatedAt: 8 }, { merge: true }), false);
    await check('tarik kembali: sambil mengubah isi DITOLAK', setDoc(doc(W, 'workLogs', 'wl_wd'), { approval: 'draft', task: 'diam-diam', updatedAt: 8 }, { merge: true }), false);
    await check('tarik kembali: pengirimnya sendiri (pending → draft)', setDoc(doc(W, 'workLogs', 'wl_wd'), { approval: 'draft', updatedAt: 8 }, { merge: true }), true);
    await check('tarik kembali: setelah itu bisa diubah', setDoc(doc(W, 'workLogs', 'wl_wd'), { task: 'dibetulkan', approval: 'pending', submittedByUid: 'writer' }, { merge: true }), true);
    await reseed('wl_wd2', { approval: 'approved', approvedByEmail: 'boss@x.id' });
    await check('tarik kembali: yang sudah DISETUJUI DITOLAK', setDoc(doc(W, 'workLogs', 'wl_wd2'), { approval: 'draft', updatedAt: 9 }, { merge: true }), false);
    // atasan
    await check('approver: menyetujui draf (belum dikirim) DITOLAK', (async () => { await reseed('wl_d2', { approval: 'draft' }); })().then(() => setDoc(doc(B, 'workLogs', 'wl_d2'), { approval: 'approved', approvedByEmail: 'boss@x.id', approvedAt: 1 }, { merge: true })), false);
    await check('approver: menyetujui laporan orang lain dengan emailnya sendiri', setDoc(doc(B, 'workLogs', 'wl_1'), { approval: 'approved', approvedBy: 'Boss', approvedByEmail: 'boss@x.id', approvedAt: 2, revisionNote: '', updatedAt: 2 }, { merge: true }), true);
    await reseed('wl_1', { approval: 'pending' });
    await check('approver: menyetujui atas nama orang lain DITOLAK', setDoc(doc(B, 'workLogs', 'wl_1'), { approval: 'approved', approvedByEmail: 'owner@x.id', approvedAt: 3 }, { merge: true }), false);
    await check('approver: mengubah isi laporan DITOLAK', setDoc(doc(B, 'workLogs', 'wl_1'), { task: 'diubah' }, { merge: true }), false);
    await check('approver: minta revisi TANPA catatan DITOLAK', setDoc(doc(B, 'workLogs', 'wl_1'), { approval: 'revision', revisionNote: '', updatedAt: 4 }, { merge: true }), false);
    await check('approver: minta revisi', setDoc(doc(B, 'workLogs', 'wl_1'), { approval: 'revision', revisionNote: 'jam salah', approvedBy: '', approvedByEmail: '', approvedAt: 0, reviewedBy: 'Boss', reviewedAt: 4, updatedAt: 4 }, { merge: true }), true);
    await check('approver: menyetujui yang sedang direvisi DITOLAK (harus dikirim ulang)', setDoc(doc(B, 'workLogs', 'wl_1'), { approval: 'approved', approvedByEmail: 'boss@x.id', approvedAt: 5 }, { merge: true }), false);
    await check('revisi: penulis memperbaiki lalu mengirim ulang', setDoc(doc(W, 'workLogs', 'wl_1'), { task: 'jam dibetulkan', approval: 'pending', revisionNote: '', submittedByUid: 'writer' }, { merge: true }), true);
    await check('approver: membuka kembali yang sudah disetujui (approved → revision)', setDoc(doc(B, 'workLogs', 'wl_ok'), { approval: 'revision', revisionNote: 'paddock salah', approvedBy: '', approvedByEmail: '', approvedAt: 0, updatedAt: 6 }, { merge: true }), true);
    await check('revisi: laporan yang dibuka kembali bisa dihapus penulis', deleteDoc(doc(W, 'workLogs', 'wl_ok')), true);
    await check('approver+editor: menyetujui laporannya SENDIRI DITOLAK', setDoc(doc(BOTH, 'workLogs', 'wl_both'), { approval: 'approved', approvedByEmail: 'both@x.id', approvedAt: 5 }, { merge: true }), false);
    // ---- pemisahan penulis / pengirim / pemeriksa (v149) ----
    const BI = as('bothIns');
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'users', 'bothIns'), { uid: 'bothIns', email: 'bothIns@x.id', role: 'staff', status: 'active', access: { inspection: 'edit', inspectionApprove: 'edit' } }));
    await check('pemisahan: buat laporan TANPA createdByUid DITOLAK', setDoc(doc(BOTH, 'workLogs', 'wl_noauth'), { id: 'wl_noauth', task: 'y', approval: 'pending', submittedByUid: 'both' }), false);
    await check('pemisahan: buat draf TANPA createdByUid DITOLAK', setDoc(doc(W, 'workLogs', 'wl_noauth2'), { id: 'wl_noauth2', task: 'y', approval: 'draft' }), false);
    await check('pemisahan: kirim (pending) tanpa submittedByUid DITOLAK', setDoc(doc(W, 'workLogs', 'wl_nosub'), { id: 'wl_nosub', task: 'y', approval: 'pending', createdByUid: 'writer' }), false);
    await check('pemisahan: kirim atas nama pengirim lain DITOLAK', setDoc(doc(W, 'workLogs', 'wl_fakesub'), { id: 'wl_fakesub', task: 'y', approval: 'pending', createdByUid: 'writer', submittedByUid: 'boss' }), false);
    await reseed('wl_rv', { approval: 'revision', revisionNote: 'ulang', createdByUid: 'writer', submittedByUid: 'writer' });
    await check('pemisahan: approver+editor menulis ulang laporan rekan yang direvisi lalu mengirimnya', setDoc(doc(BOTH, 'workLogs', 'wl_rv'), { task: 'ditulis ulang', approval: 'pending', revisionNote: '', submittedByUid: 'both' }, { merge: true }), true);
    await check('pemisahan: lalu menyetujui laporan yang ia kirim sendiri DITOLAK', setDoc(doc(BOTH, 'workLogs', 'wl_rv'), { approval: 'approved', approvedBy: 'Both', approvedByEmail: 'both@x.id', approvedAt: 9, updatedAt: 9 }, { merge: true }), false);
    await check('pemisahan: approver lain tetap bisa menyetujuinya', setDoc(doc(B, 'workLogs', 'wl_rv'), { approval: 'approved', approvedBy: 'Boss', approvedByEmail: 'boss@x.id', approvedAt: 9, updatedAt: 9 }, { merge: true }), true);
    await reseed('wl_legacy', { approval: 'pending', createdByUid: '' });
    await check('pemisahan: laporan lama tanpa penulis tetap bisa disetujui approver', setDoc(doc(B, 'workLogs', 'wl_legacy'), { approval: 'approved', approvedByEmail: 'boss@x.id', approvedAt: 9 }, { merge: true }), true);
    await check('pemisahan: cek alat berat — buat & kirim sendiri', setDoc(doc(BI, 'inspections', 'r_bi'), { id: 'r_bi', unitId: 'h1', approval: 'pending', createdByUid: 'bothIns', submittedByUid: 'bothIns' }), true);
    await check('pemisahan: cek alat berat — menyetujui sendiri DITOLAK', setDoc(doc(BI, 'inspections', 'r_bi'), { approval: 'approved', approvedByEmail: 'bothIns@x.id', approvedAt: 1 }, { merge: true }), false);
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'inspections', 'r_rv'), { id: 'r_rv', unitId: 'h1', approval: 'revision', revisionNote: 'x', createdByUid: 'tech', submittedByUid: 'tech' }));
    await check('pemisahan: cek alat berat — kirim ulang laporan rekan lalu setujui DITOLAK', setDoc(doc(BI, 'inspections', 'r_rv'), { approval: 'pending', revisionNote: '', submittedByUid: 'bothIns' }, { merge: true })
        .then(() => setDoc(doc(BI, 'inspections', 'r_rv'), { approval: 'approved', approvedByEmail: 'bothIns@x.id', approvedAt: 2 }, { merge: true })), false);
    await check('owner: tetap boleh apa saja', setDoc(doc(O, 'workLogs', 'wl_both'), { approval: 'approved', approvedByEmail: 'owner@x.id' }, { merge: true }), true);
    await check('owner: migrasi foto pada laporan disetujui', setDoc(doc(O, 'workLogs', 'wl_both'), { photos: [], photoCount: 2 }, { merge: true }), true);
    await check('editor: mengganti penulis laporan draf DITOLAK', setDoc(doc(W, 'workLogs', 'wl_draft'), { createdByUid: 'someone', approval: 'draft' }, { merge: true }), false);
    // foto ikut terkunci
    await reseed('wl_ph', { approval: 'pending' });
    await check('foto: mengganti foto laporan yang MENUNGGU DITOLAK', setDoc(doc(W, 'workLogPhotos', 'wl_ph'), { id: 'wl_ph', photos: [] }), false);
    await check('foto: laporan baru (belum ada) boleh — foto ditulis duluan', setDoc(doc(W, 'workLogPhotos', 'wl_brandnew'), { id: 'wl_brandnew', photos: ['data:image/png;base64,AA'] }), true);
    await reseed('wl_ph2', { approval: 'draft' });
    await check('foto: laporan draf boleh', setDoc(doc(W, 'workLogPhotos', 'wl_ph2'), { id: 'wl_ph2', photos: [] }), true);
    await check('surat: pengajuan yang MENUNGGU DITOLAK', setDoc(doc(W, 'workLogPhotos', 'lv_1'), { id: 'lv_1', photos: [] }), false);
    // 2.26.1: foto boleh menyusul laporan yang baru dikirim — hanya oleh pengirimnya.
    await reseed('wl_sent', { approval: 'pending', submittedByUid: 'writer' });
    await check('foto menyusul: pengirim laporan pending boleh', setDoc(doc(W, 'workLogPhotos', 'wl_sent'), { id: 'wl_sent', photos: ['data:image/png;base64,AA'] }), true);
    await check('foto menyusul: editor lain DITOLAK', setDoc(doc(BOTH, 'workLogPhotos', 'wl_sent'), { id: 'wl_sent', photos: [] }), false);
    await reseed('wl_sentok', { approval: 'approved', submittedByUid: 'writer', approvedByEmail: 'boss@x.id' });
    await check('foto menyusul: laporan disetujui tetap terkunci', setDoc(doc(W, 'workLogPhotos', 'wl_sentok'), { id: 'wl_sentok', photos: [] }), false);
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'leaveRequests', 'lv_sent'), { id: 'lv_sent', approval: 'pending', createdByUid: 'writer', submittedByUid: 'writer' }));
    await check('surat menyusul: pengirim pengajuan pending boleh', setDoc(doc(W, 'workLogPhotos', 'lv_sent'), { id: 'lv_sent', photos: ['data:image/png;base64,AA'] }), true);
    // 2.45.0 (S6): the record is the one the id names (lv_ = leave request), not a look-alike draft work log.
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'leaveRequests', 'lv_look'), { id: 'lv_look', approval: 'approved', createdByUid: 'writer', submittedByUid: 'writer', approvedByEmail: 'boss@x.id' });
        await setDoc(doc(db, 'workLogPhotos', 'lv_look'), { id: 'lv_look', photos: ['sp:photos/workLogPhotos/lv_look/a'] });
    });
    await check('S6 surat: membuat laporan harian ber-id lv_ (milik izin) DITOLAK', setDoc(doc(W, 'workLogs', 'lv_look'), { id: 'lv_look', task: 'x', approval: 'draft', createdByUid: 'writer' }), false);
    await check('S6 surat: laporan harian ber-id lv_ baru juga DITOLAK', setDoc(doc(W, 'workLogs', 'lv_evil'), { id: 'lv_evil', task: 'x', approval: 'pending', createdByUid: 'writer', submittedByUid: 'writer' }), false);
    await check('S6 surat: mengganti surat izin yang DISETUJUI DITOLAK', setDoc(doc(W, 'workLogPhotos', 'lv_look'), { id: 'lv_look', photos: ['data:image/png;base64,BB'] }), false);
    await check('S6 izin: id tanpa lv_ DITOLAK', setDoc(doc(W, 'leaveRequests', 'zz_leave'), { id: 'zz_leave', approval: 'draft', createdByUid: 'writer' }), false);
    await check('S6 owner: tetap boleh memulihkan id apa saja', setDoc(doc(O, 'leaveRequests', 'zz_restore'), { id: 'zz_restore', approval: 'draft', createdByUid: 'writer' }), true);

    // ---- persetujuan: izin / sakit ----
    await check('izin: editor menyetujui lewat console DITOLAK', setDoc(doc(W, 'leaveRequests', 'lv_1'), { approval: 'approved', approvedByEmail: 'boss@x.id' }, { merge: true }), false);
    await check('izin: approver menyetujui', setDoc(doc(B, 'leaveRequests', 'lv_1'), { approval: 'approved', approvedBy: 'Boss', approvedByEmail: 'boss@x.id', approvedAt: 6, revisionNote: '', updatedAt: 6 }, { merge: true }), true);
    await check('izin: mengubah yang sudah disetujui DITOLAK', setDoc(doc(W, 'leaveRequests', 'lv_1'), { dateTo: '2026-12-31', approval: 'pending' }, { merge: true }), false);
    await check('izin: buat draf', setDoc(doc(W, 'leaveRequests', 'lv_d'), { id: 'lv_d', approval: 'draft', createdByUid: 'writer' }), true);
    await check('izin: tarik kembali yang menunggu', (async () => { await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'leaveRequests', 'lv_p'), { id: 'lv_p', approval: 'pending', createdByUid: 'writer' })); })().then(() => setDoc(doc(W, 'leaveRequests', 'lv_p'), { approval: 'draft', updatedAt: 1 }, { merge: true })), true);

    // ---- pengecekan alat berat ----
    const TE = as('tech'), SU = as('sup');
    const seedIns = (id, data) => env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'inspections', id), { id, unitId: 'h1', createdByUid: 'tech', ...data }));
    await check('cek: teknisi membuat jadwal', setDoc(doc(TE, 'inspectionPlans', 'p1'), { id: 'p1', date: '2026-10-02', unitIds: ['h1'] }), true);
    await check('cek: atasan membuat jadwal', setDoc(doc(SU, 'inspectionPlans', 'p2'), { id: 'p2', date: '2026-10-03', unitIds: ['h1'] }), true);
    await check('cek: tanpa akses TIDAK bisa membuat jadwal', setDoc(doc(W, 'inspectionPlans', 'p3'), { id: 'p3', date: '2026-10-03', unitIds: [] }), false);
    await check('cek: tanpa akses TIDAK bisa membaca laporan', (async () => { await seedIns('r0', { approval: 'pending' }); })().then(() => getDoc(doc(W, 'inspections', 'r0'))), false);
    await check('cek: foto ditulis duluan (laporan belum ada)', setDoc(doc(TE, 'inspectionPhotos', 'r1'), { id: 'r1', photos: { cameraAi: 'data:image/jpeg;base64,AA' } }), true);
    await check('cek: teknisi mengirim laporan', setDoc(doc(TE, 'inspections', 'r1'), { id: 'r1', unitId: 'h1', approval: 'pending', createdByUid: 'tech', submittedByUid: 'tech' }), true);
    await check('cek: teknisi membuat laporan "approved" DITOLAK', setDoc(doc(TE, 'inspections', 'r2'), { id: 'r2', unitId: 'h1', approval: 'approved', createdByUid: 'tech' }), false);
    await check('cek: laporan menunggu TIDAK bisa diubah teknisi', setDoc(doc(TE, 'inspections', 'r1'), { date: '2026-01-01' }, { merge: true }), false);
    // 2.45.0: like the Daily Report (2.26.1) — only its sender may still finish the photos of a pending report.
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'users', 'tech2'), { uid: 'tech2', email: 'tech2@x.id', role: 'khl', status: 'active', access: { inspection: 'edit' } }));
    await check('cek: foto laporan menunggu TIDAK bisa diganti teknisi lain', setDoc(doc(as('tech2'), 'inspectionPhotos', 'r1'), { id: 'r1', photos: {} }), false);
    await check('S6 cek: foto menyusul — pengirim laporan pending boleh', setDoc(doc(TE, 'inspectionPhotos', 'r1'), { id: 'r1', photos: { cameraAi: 'data:image/jpeg;base64,AA' } }), true);
    await check('cek: teknisi tidak bisa menyetujui', setDoc(doc(TE, 'inspections', 'r1'), { approval: 'approved', approvedByEmail: 'tech@x.id' }, { merge: true }), false);
    await check('cek: pengguna laporan harian (teamLogApprove) tidak bisa menyetujui laporan cek', setDoc(doc(B, 'inspections', 'r1'), { approval: 'approved', approvedByEmail: 'boss@x.id', approvedAt: 1 }, { merge: true }), false);
    await check('cek: atasan menyetujui', setDoc(doc(SU, 'inspections', 'r1'), { approval: 'approved', approvedBy: 'Sup', approvedByEmail: 'sup@x.id', approvedAt: 1, revisionNote: '', updatedAt: 1 }, { merge: true }), true);
    await check('cek: atasan mencatat temuan sudah diterapkan', setDoc(doc(SU, 'inspections', 'r1'), { appliedAt: 2, appliedBy: 'Sup', appliedDamageIds: ['d1'], updatedAt: 2 }, { merge: true }), true);
    await check('cek: stempel diterapkan sambil mengubah hasil DITOLAK', setDoc(doc(SU, 'inspections', 'r1'), { appliedAt: 3, results: { cameraAi: 'good' } }, { merge: true }), false);
    await check('cek: laporan disetujui TIDAK bisa dihapus teknisi', deleteDoc(doc(TE, 'inspections', 'r1')), false);
    await check('S6 cek: foto laporan disetujui TIDAK bisa diganti pengirimnya', setDoc(doc(TE, 'inspectionPhotos', 'r1'), { id: 'r1', photos: {} }), false);
    await check('cek: atasan membuka kembali (minta revisi)', setDoc(doc(SU, 'inspections', 'r1'), { approval: 'revision', revisionNote: 'foto buram', approvedBy: '', approvedByEmail: '', approvedAt: 0, updatedAt: 4 }, { merge: true }), true);
    await check('cek: setelah revisi teknisi boleh mengganti foto', setDoc(doc(TE, 'inspectionPhotos', 'r1'), { id: 'r1', photos: { cameraAi: 'data:image/jpeg;base64,BB' } }), true);
    await check('cek: dan mengirim ulang', setDoc(doc(TE, 'inspections', 'r1'), { approval: 'pending', revisionNote: '', submittedByUid: 'tech' }, { merge: true }), true);
    await check('cek: atasan tidak bisa menyetujui laporannya sendiri', (async () => { await seedIns('r3', { approval: 'pending', createdByUid: 'sup' }); })().then(() => setDoc(doc(SU, 'inspections', 'r3'), { approval: 'approved', approvedByEmail: 'sup@x.id', approvedAt: 1 }, { merge: true })), false);
    await check('cek: foto laporan bisa dibaca atasan', getDoc(doc(SU, 'inspectionPhotos', 'r1')), true);
    await check('cek: foto laporan TIDAK bisa dibaca tanpa akses', getDoc(doc(N, 'inspectionPhotos', 'r1')), false);
    // 2.45.0 (B9): reopened after its findings were logged in Damage, approved again —
    // the stamp (appliedKeys: what is logged) is added to by the Damage side only.
    await seedIns('r_ap', { approval: 'revision', revisionNote: 'komponen salah', submittedByUid: 'tech', appliedAt: 2, appliedBy: 'Sup', appliedDamageIds: ['d1'], appliedKeys: ['rotaryLamp'] });
    await check('B9 cek: teknisi mengosongkan stempel saat revisi DITOLAK', setDoc(doc(TE, 'inspections', 'r_ap'), { approval: 'pending', revisionNote: '', submittedByUid: 'tech', appliedKeys: [] }, { merge: true }), false);
    await check('B9 cek: teknisi mengirim ulang hasil yang dibetulkan (stempel tetap)', setDoc(doc(TE, 'inspections', 'r_ap'), { approval: 'pending', revisionNote: '', submittedByUid: 'tech', results: { cameraAi: 'bad', rotaryLamp: 'good' } }, { merge: true }), true);
    await check('B9 cek: atasan menyetujui lagi', setDoc(doc(SU, 'inspections', 'r_ap'), { approval: 'approved', approvedBy: 'Sup', approvedByEmail: 'sup@x.id', approvedAt: 5, revisionNote: '', updatedAt: 5 }, { merge: true }), true);
    await check('B9 cek: teknisi (tanpa Damage) menulis stempel DITOLAK', setDoc(doc(TE, 'inspections', 'r_ap'), { appliedKeys: ['rotaryLamp', 'cameraAi'] }, { merge: true }), false);
    await check('B9 cek: appliedKeys bukan daftar DITOLAK', setDoc(doc(SU, 'inspections', 'r_ap'), { appliedKeys: 'cameraAi', updatedAt: 6 }, { merge: true }), false);
    await check('B9 cek: atasan (Damage) menambah komponen yang baru dicatat', setDoc(doc(SU, 'inspections', 'r_ap'), { appliedAt: 6, appliedBy: 'Sup', appliedDamageIds: ['d1', 'd2'], appliedKeys: ['rotaryLamp', 'cameraAi'], updatedAt: 6 }, { merge: true }), true);
    await check('B9 cek: laporan baru dengan stempel diterapkan DITOLAK', setDoc(doc(TE, 'inspections', 'r_ap2'), { id: 'r_ap2', unitId: 'h1', approval: 'pending', createdByUid: 'tech', submittedByUid: 'tech', appliedAt: 1, appliedKeys: ['cameraAi'] }), false);
    await check('B9 cek: laporan baru tanpa stempel tetap boleh', setDoc(doc(TE, 'inspections', 'r_ap3'), { id: 'r_ap3', unitId: 'h1', approval: 'pending', createdByUid: 'tech', submittedByUid: 'tech' }), true);

    // ---- baca per area ----
    await check('surat sakit: tanpa akses laporan TIDAK bisa dibaca', getDoc(doc(N, 'workLogPhotos', 'lv_1')), false);
    await check('surat sakit: jadwal-saja TIDAK bisa dibaca', getDoc(doc(S, 'workLogPhotos', 'lv_1')), false);
    await check('surat sakit: pengisi laporan bisa membaca', getDoc(doc(W, 'workLogPhotos', 'lv_1')), true);
    await check('surat sakit: atasan penyetuju bisa membaca', getDoc(doc(B, 'workLogPhotos', 'lv_1')), true);
    // Kendaraan operasional dan catatan BBM (v158): area Warehouse.
    const WH = as('wh'), WHV = as('whv');
    await check('kendaraan: editor gudang boleh menambah', setDoc(doc(WH, 'vehicles', 'veh_1'), { id: 'veh_1', plate: 'PA 1234 XY', startKm: 8880, handoverDate: '2026-10-16' }), true);
    await check('kendaraan: id di dokumen harus sama', setDoc(doc(WH, 'vehicles', 'veh_2'), { id: 'lain', plate: 'X' }), false);
    await check('kendaraan: tanpa akses gudang TIDAK boleh menulis', setDoc(doc(N, 'vehicles', 'veh_3'), { id: 'veh_3', plate: 'X' }), false);
    await check('kendaraan: hanya-lihat gudang TIDAK boleh menulis', setDoc(doc(WHV, 'vehicles', 'veh_4'), { id: 'veh_4', plate: 'X' }), false);
    await check('catatan BBM: editor gudang boleh menulis', setDoc(doc(WH, 'fuelLogs', 'fuel_1'), { id: 'fuel_1', vehicleId: 'veh_1', date: '2026-10-16', liters: 3.2, km: 9012 }), true);
    await check('catatan BBM: pengguna aktif bisa membaca', getDoc(doc(W, 'fuelLogs', 'fuel_1')), true);
    await check('catatan BBM: tanpa akses TIDAK boleh menghapus', deleteDoc(doc(N, 'fuelLogs', 'fuel_1')), false);
    await check('foto struk: editor gudang boleh menulis', setDoc(doc(WH, 'fuelPhotos', 'fuel_1'), { id: 'fuel_1', photo: 'data:image/jpeg;base64,AA' }), true);
    await check('foto struk: hanya-lihat gudang bisa membaca', getDoc(doc(WHV, 'fuelPhotos', 'fuel_1')), true);
    await check('foto struk: tanpa akses gudang TIDAK bisa membaca', getDoc(doc(N, 'fuelPhotos', 'fuel_1')), false);

    // Foto kerusakan Before = damagePhotos/{id}, After = damagePhotos/{id}__after.
    await check('foto After kerusakan: penyunting kerusakan boleh menulis', setDoc(doc(SU, 'damagePhotos', 'dmg_1__after'), { id: 'dmg_1', side: 'after', photo: 'data:image/jpeg;base64,AA', updatedAt: 1 }), true);
    await check('foto After kerusakan: penyunting kerusakan bisa membaca', getDoc(doc(SU, 'damagePhotos', 'dmg_1__after')), true);
    await check('foto After kerusakan: tanpa akses TIDAK bisa membaca', getDoc(doc(N, 'damagePhotos', 'dmg_1__after')), false);
    await check('foto After kerusakan: tanpa akses TIDAK bisa menulis', setDoc(doc(N, 'damagePhotos', 'dmg_2__after'), { id: 'dmg_2', photo: '' }), false);
    await check('izin: tanpa akses TIDAK bisa dibaca', getDoc(doc(N, 'leaveRequests', 'lv_1')), false);
    await check('izin: penyusun jadwal bisa membaca (penanda di grid)', getDoc(doc(S, 'leaveRequests', 'lv_1')), true);
    await check('laporan: tanpa akses TIDAK bisa dibaca', getDoc(doc(N, 'workLogs', 'wl_1')), false);
    await check('riwayat: tanpa akses history TIDAK bisa dibaca', getDoc(doc(W, 'history', 'h1')), false);
    await check('riwayat: owner bisa membaca', getDoc(doc(O, 'history', 'h1')), true);
    await check('unit: tetap bisa dibaca semua user aktif', getDoc(doc(N, 'units', 'u1')), true);

    // ---- riwayat audit ----
    const ev = (x) => Object.assign({ id: 'e1', timestamp: Date.now(), action: 'update', unitId: '', unitName: 'x', field: '', before: '', after: '',
        actorUid: 'writer', actorEmail: 'writer@x.id', actorName: 'W', actorRole: 'staff' }, x || {});
    await check('riwayat: catatan sah dari aplikasi diterima', setDoc(doc(W, 'history', 'e1'), ev()), true);
    await check('riwayat: email pelaku palsu DITOLAK', setDoc(doc(W, 'history', 'e2'), ev({ id: 'e2', actorEmail: 'owner@x.id' })), false);
    await check('riwayat: tanggal jauh di masa depan DITOLAK', setDoc(doc(W, 'history', 'e3'), ev({ id: 'e3', timestamp: 9e15 })), false);
    await check('riwayat: field tambahan DITOLAK', setDoc(doc(W, 'history', 'e4'), ev({ id: 'e4', blob: 'x' })), false);
    await check('riwayat: id tidak sama dengan dokumen DITOLAK', setDoc(doc(W, 'history', 'e5'), ev({ id: 'lain' })), false);

    // ---- users ----
    const newbie = env.authenticatedContext('newbie', { email: 'newbie@x.id' }).firestore();
    const signup = x => Object.assign({ uid: 'newbie', email: 'newbie@x.id', displayName: 'Baru', role: 'viewer', status: 'pending', createdAt: 1, updatedAt: 1, updatedBy: null }, x || {});
    await check('daftar: memakai email orang lain DITOLAK', setDoc(doc(newbie, 'users', 'newbie'), signup({ email: 'boss@x.id' })), false);
    await check('daftar: field tambahan DITOLAK', setDoc(doc(newbie, 'users', 'newbie'), signup({ activeSession: { device: '<img>' } })), false);
    await check('daftar: nama sangat panjang DITOLAK', setDoc(doc(newbie, 'users', 'newbie'), signup({ displayName: 'x'.repeat(500) })), false);
    await check('daftar: pendaftaran sah (alur aplikasi) diterima', setDoc(doc(newbie, 'users', 'newbie'), signup(), { merge: true }), true);
    await check('sesi: klaim sesi sah diterima', setDoc(doc(W, 'users', 'writer'), { activeSession: { id: 's_1_abc', startedAt: 1, device: 'Chrome · Android' } }, { merge: true }), true);
    await check('sesi: nama perangkat panjang/berisi field lain DITOLAK', setDoc(doc(W, 'users', 'writer'), { activeSession: { id: 's', device: 'x'.repeat(200), extra: 1 } }, { merge: true }), false);
    // ---- sesi: dikeluarkan owner lalu masuk lagi (v149) ----
    // Dokumen yang macet oleh versi lama: revokedAt/revokedBy tertinggal di map.
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'users', 'writer'),
        { activeSession: { id: 'revoked_1', revokedAt: 1, revokedBy: 'owner@x.id', startedAt: 1, device: 'Chrome · Android' } }, { merge: true }));
    await check('sesi: klaim gaya lama (merge) pada map macet DITOLAK — inilah bug-nya', setDoc(doc(W, 'users', 'writer'), { activeSession: { id: 's_2', startedAt: 2, device: 'HP' } }, { merge: true }), false);
    await check('sesi: klaim yang MENGGANTI seluruh map memulihkan akun macet', updateDoc(doc(W, 'users', 'writer'), { activeSession: { id: 's_3', startedAt: 3, device: 'HP' } }), true);
    await check('sesi: owner mengeluarkan (bentuk 3 kunci)', updateDoc(doc(O, 'users', 'writer'), { activeSession: { id: 'revoked_4', startedAt: 4, device: 'Signed out by owner@x.id' } }), true);
    await check('sesi: setelah dikeluarkan, pengguna bisa masuk lagi', updateDoc(doc(W, 'users', 'writer'), { activeSession: { id: 's_5', startedAt: 5, device: 'HP' } }), true);
    await check('sesi: map pengganti dengan kunci lain tetap DITOLAK', updateDoc(doc(W, 'users', 'writer'), { activeSession: { id: 's_6', startedAt: 6, device: 'HP', role: 'owner' } }), false);
    await check('sesi: tidak bisa menaikkan role sendiri', setDoc(doc(W, 'users', 'writer'), { role: 'owner' }, { merge: true }), false);

    // ---- owner dikunci lewat UID ----
    const OWNER_UID = 'vWZZ3jz1LTdzrU5c5Q1Gzco8nh72';
    const fake = env.authenticatedContext('penyusup', { email: 'owner@company.test' }).firestore();
    await check('owner: akun lain dengan email owner TIDAK bisa menjadikan dirinya owner',
        setDoc(doc(fake, 'users', 'penyusup'), { uid: 'penyusup', email: 'owner@company.test', role: 'owner', status: 'active' }), false);
    const real = env.authenticatedContext(OWNER_UID, { email: 'owner@company.test' }).firestore();
    await check('owner: UID owner bisa membuat/memulihkan dokumennya sendiri',
        setDoc(doc(real, 'users', OWNER_UID), { uid: OWNER_UID, email: 'owner@company.test', role: 'owner', status: 'active' }), true);

    // ---- id dan nilai shift ----
    await check('unit: id di data berbeda dengan dokumen DITOLAK', setDoc(doc(O, 'units', 'u2'), { id: 'u1', name: 'X' }), false);
    await check('unit: id cocok diterima', setDoc(doc(O, 'units', 'u2'), { id: 'u2', name: 'X' }), true);
    await check('shift: nilai di luar daftar DITOLAK', setDoc(doc(O, 'shifts', '2026-09-30_m1'), { id: '2026-09-30_m1', shift: 'pagi"><img>' }), false);
    await check('shift: nilai sah diterima', setDoc(doc(O, 'shifts', '2026-09-30_m1'), { id: '2026-09-30_m1', shift: 'pagi' }), true);

    // ---- daftar master (Site / Brand / Company) ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'impl'), { uid: 'impl', email: 'impl@x.id', role: 'staff', status: 'active', access: { implements: 'edit' } });
        await setDoc(doc(db, 'users', 'team'), { uid: 'team', email: 'team@x.id', role: 'staff', status: 'active', access: { teamMembers: 'edit' } });
    });
    const IM = as('impl'), TM = as('team');
    const ml = (kind, values) => ({ id: kind, values: values || ['A'], updatedAt: 1, updatedBy: 'x' });
    await check('master: semua akun aktif bisa membaca', getDoc(doc(N, 'masterLists', 'site')), true);
    await check('master: editor unit menulis daftar Site', setDoc(doc(S, 'masterLists', 'site'), ml('site', ['PT. GPA'])), true);
    await check('master: editor unit menulis daftar Brand', setDoc(doc(S, 'masterLists', 'brand'), ml('brand')), true);
    await check('master: editor unit TIDAK bisa menulis Company', setDoc(doc(S, 'masterLists', 'company'), ml('company')), false);
    await check('master: editor Implements menulis Brand', setDoc(doc(IM, 'masterLists', 'brand'), ml('brand', ['Gessner'])), true);
    await check('master: editor Implements TIDAK bisa menulis Site', setDoc(doc(IM, 'masterLists', 'site'), ml('site')), false);
    await check('master: editor unit menulis Heavy Equipment Brand', setDoc(doc(S, 'masterLists', 'heavyBrand'), ml('heavyBrand', ['LiuGong'])), true);
    await check('master: editor Implements TIDAK bisa menulis Heavy Equipment Brand', setDoc(doc(IM, 'masterLists', 'heavyBrand'), ml('heavyBrand')), false);
    await check('master: editor anggota tim menulis Company', setDoc(doc(TM, 'masterLists', 'company'), ml('company', ['PT. GPA'])), true);
    await check('master: tanpa akses TIDAK bisa menulis', setDoc(doc(N, 'masterLists', 'site'), ml('site')), false);
    await check('master: daftar lain di luar site/brand/company DITOLAK', setDoc(doc(O, 'masterLists', 'role'), ml('role')), false);
    await check('master: id beda dengan dokumen DITOLAK', setDoc(doc(O, 'masterLists', 'site'), ml('brand')), false);
    await check('master: values bukan list DITOLAK', setDoc(doc(O, 'masterLists', 'site'), { id: 'site', values: 'PT. GPA' }), false);
    await check('master: lebih dari 500 nilai DITOLAK', setDoc(doc(O, 'masterLists', 'site'), ml('site', Array.from({ length: 501 }, (_, i) => 'S' + i))), false);
    await check('master: owner menulis apa pun dari tiga daftar', setDoc(doc(O, 'masterLists', 'company'), ml('company')), true);

    // ---- syarat lisensi per jenis implement ----
    await env.withSecurityRulesDisabled(async ctx => {
        await setDoc(doc(ctx.firestore(), 'users', 'lic'), { uid: 'lic', email: 'lic@x.id', role: 'staff', status: 'active', access: { licenseStock: 'edit' } });
    });
    const LI = as('lic');
    const lr = (id, gps, display) => ({ id, type: 'Bed Ripper', gps, display, updatedAt: 1 });
    await check('lisensi: semua akun aktif bisa membaca syarat', getDoc(doc(N, 'licenseRequirements', 'bed-ripper')), true);
    await check('lisensi: editor License Stock menulis syarat', setDoc(doc(LI, 'licenseRequirements', 'bed-ripper'), lr('bed-ripper', 'SF-RTK', 'G5 Advance')), true);
    await check('lisensi: editor unit TIDAK bisa menulis syarat', setDoc(doc(S, 'licenseRequirements', 'bed-ripper'), lr('bed-ripper', 'SF-RTK', 'G5 Basic')), false);
    await check('lisensi: nilai lisensi asing DITOLAK', setDoc(doc(LI, 'licenseRequirements', 'bed-ripper'), lr('bed-ripper', 'SF-RTK<x>', 'G5 Advance')), false);
    await check('lisensi: id beda dengan dokumen DITOLAK', setDoc(doc(LI, 'licenseRequirements', 'bed-ripper'), lr('other', 'SF-RTK', '')), false);
    await check('lisensi: editor License Stock menghapus syarat', deleteDoc(doc(LI, 'licenseRequirements', 'bed-ripper')), true);

    // ---- v162: kerusakan menahan status unit (editor Damage tanpa edit unit) ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'dmg'), { uid: 'dmg', email: 'dmg@x.id', role: 'staff', status: 'active', access: { damage: 'edit', editUnits: 'view' } });
        await setDoc(doc(db, 'users', 'dmgv'), { uid: 'dmgv', email: 'dmgv@x.id', role: 'staff', status: 'active', access: { damage: 'view' } });
        await setDoc(doc(db, 'units', 'hx'), { id: 'hx', name: 'EX-01', sn: 'SNX', unitGroup: 'heavy', status: 'Good', cameraAi: 'Good',
            site: 'PT. GPA', breakdownReason: '', downtimeHistory: [{ start: 1, end: 2 }, { start: 3, end: 4 }] });
    });
    const DM = as('dmg'), DV = as('dmgv');
    const T0 = Date.now();
    await check('damage→unit: editor Damage set Breakdown + alasan + id kerusakan', updateDoc(doc(DM, 'units', 'hx'),
        { status: 'Breakdown', breakdownReason: 'Mekanis: bocor', breakdownStartedAt: T0, breakdownDamageId: 'dmg_1' }), true);
    await check('damage→unit: jam breakdown diubah tanpa ganti status DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { breakdownStartedAt: T0 - 3600000 }), false);
    await check('damage→unit: id kerusakan sangat panjang DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { breakdownDamageId: 'x'.repeat(200) }), false);
    await check('damage→unit: alasan + id pindah ke kerusakan lain', updateDoc(doc(DM, 'units', 'hx'), { breakdownReason: 'Software: ECU', breakdownDamageId: 'dmg_2' }), true);
    await check('damage→unit: editor Damage set komponen Breakdown', updateDoc(doc(DM, 'units', 'hx'), { cameraAi: 'Breakdown' }), true);
    await check('damage→unit: interval palsu (mulai bukan jam breakdown) DITOLAK', updateDoc(doc(DM, 'units', 'hx'),
        { status: 'Good', breakdownReason: '', breakdownStartedAt: null, breakdownDamageId: '',
          downtimeHistory: [{ start: 1, end: 2 }, { start: 3, end: 4 }, { start: T0 - 99999, end: T0 + 10, durationMs: 99999 + 10 }] }), false);
    await check('damage→unit: riwayat lama diubah (jumlah sama) DITOLAK', updateDoc(doc(DM, 'units', 'hx'),
        { downtimeHistory: [{ start: 0, end: 0 }, { start: 0, end: 0 }] }), false);
    await check('damage→unit: kembali Good dengan satu interval downtime baru', updateDoc(doc(DM, 'units', 'hx'),
        { status: 'Good', breakdownReason: '', breakdownStartedAt: null, breakdownDamageId: '',
          downtimeHistory: [{ start: 1, end: 2 }, { start: 3, end: 4 }, { start: T0, end: T0 + 10, durationMs: 10 }] }), true);
    await check('damage→unit: jam breakdown tahun 1970 DITOLAK', updateDoc(doc(DM, 'units', 'hx'),
        { status: 'Breakdown', breakdownReason: 'x', breakdownStartedAt: 0, breakdownDamageId: 'dmg_3' }), false);
    await check('damage→unit: menghapus riwayat downtime DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { downtimeHistory: [] }), false);
    await check('damage→unit: menambah dua interval sekaligus DITOLAK', updateDoc(doc(DM, 'units', 'hx'),
        { downtimeHistory: [{ start: 1, end: 2 }, { start: 3, end: 4 }, { start: 10, end: 20 }, { start: 30, end: 40 }, { start: 50, end: 60 }] }), false);
    await check('damage→unit: mengubah nama unit DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { name: 'EX-99' }), false);
    await check('damage→unit: mengubah kelompok unit DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { unitGroup: 'tractor' }), false);
    await check('damage→unit: status + site sekaligus DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { status: 'Breakdown', site: 'PT. MNM' }), false);
    await check('damage→unit: nilai status selain Good/Breakdown DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { status: 'Rusak' }), false);
    await check('damage→unit: alasan bukan teks DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { breakdownReason: 5 }), false);
    await check('damage→unit: alasan sangat panjang DITOLAK', updateDoc(doc(DM, 'units', 'hx'), { breakdownReason: 'x'.repeat(1200) }), false);
    await check('damage→unit: firebase-init lama (set merge parsial) diterima', setDoc(doc(DM, 'units', 'hx'), { id: 'hx', status: 'Good' }, { merge: true }), true);
    await check('damage→unit: editor Damage TIDAK boleh membuat unit', setDoc(doc(DM, 'units', 'hy'), { id: 'hy', name: 'Baru', status: 'Good' }), false);
    await check('damage→unit: editor Damage TIDAK boleh menghapus unit', deleteDoc(doc(DM, 'units', 'hx')), false);
    await check('damage→unit: hanya-lihat Damage TIDAK boleh mengubah status', updateDoc(doc(DV, 'units', 'hx'), { status: 'Breakdown' }), false);
    await check('damage→unit: tanpa akses TIDAK boleh mengubah status', updateDoc(doc(N, 'units', 'hx'), { status: 'Breakdown' }), false);
    await check('damage→unit: editor unit tetap boleh mengubah apa pun', updateDoc(doc(S, 'units', 'hx'), { name: 'EX-01b', site: 'PT. MNM', downtimeHistory: [] }), true);

    // ---- v165: akun yang dibatasi ke satu kelompok unit ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        const u = (uid, access) => setDoc(doc(db, 'users', uid), { uid, email: uid + '@x.id', role: 'staff', status: 'active', access });
        await u('hv', { editUnits: 'edit', damage: 'edit', implements: 'edit', inspection: 'edit', unitScope: 'heavy' });
        await u('ag', { editUnits: 'view', implements: 'edit', licenseStock: 'edit', leader: 'view', unitScope: 'tractor' });
        await u('badsc', { editUnits: 'edit', unitScope: '' });
        await setDoc(doc(db, 'users', 'own2'), { uid: 'own2', email: 'own2@x.id', role: 'owner', status: 'active', access: { unitScope: 'heavy' } });
        await setDoc(doc(db, 'implements', 'im1'), { id: 'im1', profileName: 'Rotary' });
        await setDoc(doc(db, 'licenseStock', 'ls1'), { id: 'ls1', txnType: 'IN' });
        await setDoc(doc(db, 'inspections', 'ins1'), { id: 'ins1', approval: 'approved', createdByUid: 'tech' });
    });
    const HV = as('hv'), AG = as('ag'), BAD = as('badsc'), OW2 = as('own2');
    await check('kelompok: alat berat saja TIDAK boleh mengubah unit (hanya lihat)', updateDoc(doc(HV, 'units', 'u1'), { name: 'X' }), false);
    await check('kelompok: alat berat saja TIDAK boleh menulis kerusakan', setDoc(doc(HV, 'damageRecords', 'dmg_hv'), { id: 'dmg_hv', unitId: 'hx' }), false);
    await check('kelompok: alat berat saja TIDAK boleh mengubah status lewat kerusakan', updateDoc(doc(HV, 'units', 'hx'), { status: 'Breakdown' }), false);
    await check('kelompok: alat berat saja membaca unit alat berat', getDoc(doc(HV, 'units', 'hx')), true);
    await check('kelompok: alat berat saja TIDAK bisa membaca daftar implement', getDocs(collection(HV, 'implements')), false);
    await check('kelompok: alat berat saja TIDAK bisa membaca stok lisensi', getDocs(collection(HV, 'licenseStock')), false);
    await check('kelompok: alat berat saja TIDAK bisa membaca syarat lisensi', getDocs(collection(HV, 'licenseRequirements')), false);
    await check('kelompok: alat berat saja TIDAK boleh menulis implement', setDoc(doc(HV, 'implements', 'im2'), { id: 'im2' }), false);
    await check('kelompok: alat berat saja tetap bisa membuat jadwal pengecekan', setDoc(doc(HV, 'inspectionPlans', 'pl_hv'), { id: 'pl_hv', unitId: 'hx' }), true);
    await check('kelompok: alat berat saja tetap bisa membaca laporan pengecekan', getDocs(collection(HV, 'inspections')), true);
    await check('kelompok: alat berat saja tetap boleh menulis riwayat (punya edit Inspection)', setDoc(doc(HV, 'history', 'h_hv'),
        { id: 'h_hv', timestamp: Date.now(), action: 'add', unitId: 'hx', unitName: 'EX', field: 'x', before: '', after: '', actorUid: 'hv', actorEmail: 'hv@x.id', actorName: 'hv', actorRole: 'staff' }), true);
    await check('kelompok: pertanian saja menulis implement', setDoc(doc(AG, 'implements', 'im3'), { id: 'im3', profileName: 'Bajak' }), true);
    await check('kelompok: pertanian saja membaca stok lisensi', getDocs(collection(AG, 'licenseStock')), true);
    await check('kelompok: pertanian saja TIDAK bisa membaca laporan pengecekan (walau Leader)', getDocs(collection(AG, 'inspections')), false);
    await check('kelompok: pertanian saja TIDAK bisa membaca jadwal pengecekan', getDocs(collection(AG, 'inspectionPlans')), false);
    await check('kelompok: nilai kelompok kosong ditutup (tidak boleh mengubah unit)', updateDoc(doc(BAD, 'units', 'u1'), { name: 'Y' }), false);
    await check('kelompok: owner tidak pernah dibatasi', updateDoc(doc(OW2, 'units', 'u1'), { name: 'T' }), true);
    await check('kelompok: owner memberi batas Heavy Equipment', updateDoc(doc(O, 'users', 'writer'), { access: { teamLog: 'edit', unitScope: 'heavy' } }), true);
    await check('kelompok: owner memberi batas yang tidak dikenal DITOLAK', updateDoc(doc(O, 'users', 'writer'), { access: { teamLog: 'edit', unitScope: 'semua' } }), false);
    await check('kelompok: ganti role akun bernilai kelompok rusak tetap bisa', updateDoc(doc(O, 'users', 'badsc'), { role: 'pbt' }), true);
    await check('kelompok: keluarkan paksa akun bernilai kelompok rusak tetap bisa', updateDoc(doc(O, 'users', 'badsc'),
        { activeSession: { id: 'revoked_x', startedAt: 1, device: 'x' } }), true);
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'users', 'oddacc'), { uid: 'oddacc', email: 'oddacc@x.id', role: 'staff', status: 'active', access: 'rusak' }));
    await check('kelompok: field access bukan map tidak membuat bacaan gagal', getDocs(collection(as('oddacc'), 'implements')), true);
    await check('kelompok: akun terbatas TIDAK boleh mengubah batasnya sendiri', updateDoc(doc(HV, 'users', 'hv'), { access: { unitScope: 'all', editUnits: 'edit' } }), false);

    // ---- v167: bacaan unit, kerusakan, foto dan riwayat dikunci per kelompok ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'hvv'), { uid: 'hvv', email: 'hvv@x.id', role: 'staff', status: 'active',
            access: { editUnits: 'view', damage: 'view', history: 'view', unitScope: 'heavy' } });
        await setDoc(doc(db, 'units', 'tx'), { id: 'tx', name: 'TR', unitGroup: 'tractor' });
        await setDoc(doc(db, 'units', 'ux'), { id: 'ux', name: 'TR lama' });
        await setDoc(doc(db, 'damageRecords', 'dh'), { id: 'dh', unitId: 'hx', unitGroup: 'heavy' });
        await setDoc(doc(db, 'damageRecords', 'dt'), { id: 'dt', unitId: 'tx', unitGroup: 'tractor' });
        await setDoc(doc(db, 'damagePhotos', 'dh'), { id: 'dh', photo: 'x' });
        await setDoc(doc(db, 'damagePhotos', 'dh__after'), { id: 'dh', side: 'after', photo: 'x' });
        await setDoc(doc(db, 'damagePhotos', 'dt'), { id: 'dt', photo: 'x' });
        for (const [id, g] of [['hh', 'heavy'], ['ht', 'tractor'], ['hs', 'shared']]) {
            await setDoc(doc(db, 'history', id), { id, timestamp: 1, action: 'x', unitGroup: g });
        }
    });
    const HVV = as('hvv');
    await check('rahasia: alat berat saja membaca unit kelompoknya (query per kelompok)', getDocs(query(collection(HVV, 'units'), where('unitGroup', '==', 'heavy'))), true);
    await check('rahasia: alat berat saja TIDAK bisa membaca seluruh koleksi unit', getDocs(collection(HVV, 'units')), false);
    await check('rahasia: alat berat saja TIDAK bisa meminta unit pertanian', getDocs(query(collection(HVV, 'units'), where('unitGroup', '==', 'tractor'))), false);
    await check('rahasia: alat berat saja TIDAK bisa membuka satu unit pertanian', getDoc(doc(HVV, 'units', 'tx')), false);
    await check('rahasia: alat berat saja TIDAK bisa membuka unit tanpa kelompok', getDoc(doc(HVV, 'units', 'ux')), false);
    await check('rahasia: alat berat saja membuka satu unit alat berat', getDoc(doc(HVV, 'units', 'hx')), true);
    await check('rahasia: kerusakan per kelompok terbaca', getDocs(query(collection(HVV, 'damageRecords'), where('unitGroup', '==', 'heavy'))), true);
    await check('rahasia: seluruh koleksi kerusakan DITOLAK', getDocs(collection(HVV, 'damageRecords')), false);
    await check('rahasia: kerusakan pertanian DITOLAK', getDoc(doc(HVV, 'damageRecords', 'dt')), false);
    await check('rahasia: foto kerusakan alat berat terbaca', getDoc(doc(HVV, 'damagePhotos', 'dh')), true);
    await check('rahasia: foto After kerusakan alat berat terbaca', getDoc(doc(HVV, 'damagePhotos', 'dh__after')), true);
    await check('rahasia: foto kerusakan pertanian DITOLAK', getDoc(doc(HVV, 'damagePhotos', 'dt')), false);
    await check('rahasia: riwayat kelompoknya + bersama terbaca (query per kelompok)', getDocs(query(collection(HVV, 'history'),
        where('unitGroup', 'in', ['heavy', 'shared']), orderBy('timestamp', 'desc'))), true);
    await check('rahasia: seluruh riwayat DITOLAK', getDocs(query(collection(HVV, 'history'), orderBy('timestamp', 'desc'))), false);
    await check('rahasia: baris riwayat pertanian DITOLAK', getDoc(doc(HVV, 'history', 'ht')), false);
    await check('rahasia: akun tanpa batas tetap membaca semua unit', getDocs(collection(S, 'units')), true);
    await check('rahasia: owner tetap membaca semua kerusakan', getDocs(collection(O, 'damageRecords')), true);
    await check('rahasia: baris riwayat baru membawa kelompoknya', setDoc(doc(W, 'history', 'h_g1'),
        { id: 'h_g1', timestamp: Date.now(), action: 'x', unitId: '', unitName: '[Team] x', field: '', before: '', after: '', actorUid: 'writer', actorEmail: 'writer@x.id', actorName: 'w', actorRole: 'staff', unitGroup: 'shared' }), true);
    await check('rahasia: kelompok riwayat yang tidak dikenal DITOLAK', setDoc(doc(W, 'history', 'h_g2'),
        { id: 'h_g2', timestamp: Date.now(), action: 'x', unitId: '', unitName: 'x', field: '', before: '', after: '', actorUid: 'writer', actorEmail: 'writer@x.id', actorName: 'w', actorRole: 'staff', unitGroup: 'semua' }), false);

    // ---- v168: perbaikan review ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'units', 'unone'), { id: 'unone', unitGroup: 'none' });
        await setDoc(doc(db, 'history', 'hold'), { id: 'hold', timestamp: 1, action: 'x' });
    });
    await check('rahasia: kelompok tak dikenal ("none") tidak membaca dokumen bernilai "none"', getDoc(doc(BAD, 'units', 'unone')), false);
    await check('rahasia: editor kerusakan TIDAK boleh mengosongkan kelompok catatan', updateDoc(doc(DM, 'damageRecords', 'dt'), { unitGroup: '' }), false);
    await check('rahasia: editor kerusakan tetap boleh mengedit catatan (kelompok tetap)', updateDoc(doc(DM, 'damageRecords', 'dt'), { description: 'x' }), true);
    await check('riwayat lama: owner menambahkan kelompok sekali', updateDoc(doc(O, 'history', 'hold'), { unitGroup: 'shared' }), true);
    await check('riwayat lama: kelompok yang sudah ada TIDAK bisa diubah', updateDoc(doc(O, 'history', 'hold'), { unitGroup: 'heavy' }), false);
    await check('riwayat lama: bukan owner TIDAK boleh menambahkan kelompok', updateDoc(doc(W, 'history', 'h1'), { unitGroup: 'shared' }), false);
    await check('riwayat lama: owner TIDAK boleh mengubah kolom lain', updateDoc(doc(O, 'history', 'h1'), { unitGroup: 'shared', after: 'diubah' }), false);

    // ---- v175: Daily Report "own" dan peran kustom ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'mine'), { uid: 'mine', email: 'mine@x.id', role: 'staff', status: 'active', access: { teamLog: 'own', teamShift: 'view' } });
        await setDoc(doc(db, 'users', 'mine2'), { uid: 'mine2', email: 'mine2@x.id', role: 'staff', status: 'active', access: { teamLog: 'own' } });
        await setDoc(doc(db, 'workLogs', 'own_open'), { id: 'own_open', task: 'x', approval: 'draft', createdByUid: 'mine' });
        await setDoc(doc(db, 'workLogs', 'own_ok'), { id: 'own_ok', task: 'x', approval: 'approved', approvedByEmail: 'boss@x.id', createdByUid: 'mine' });
        await setDoc(doc(db, 'workLogs', 'other_open'), { id: 'other_open', task: 'x', approval: 'draft', createdByUid: 'mine2' });
        await setDoc(doc(db, 'leaveRequests', 'own_lv'), { id: 'own_lv', reason: 'x', approval: 'draft', createdByUid: 'mine' });
        await setDoc(doc(db, 'leaveRequests', 'other_lv'), { id: 'other_lv', reason: 'x', approval: 'draft', createdByUid: 'mine2' });
        await setDoc(doc(db, 'workLogPhotos', 'own_open'), { id: 'own_open', photos: [] });
        await setDoc(doc(db, 'workLogPhotos', 'other_open'), { id: 'other_open', photos: [] });
        await setDoc(doc(db, 'roles', 'role_x'), { id: 'role_x', name: 'Field', access: { teamLog: 'own' }, csv: 'none' });
        await setDoc(doc(db, 'users', 'tmEd'), { uid: 'tmEd', email: 'tm@x.id', role: 'staff', status: 'active', access: { teamMembers: 'edit' } });
        await setDoc(doc(db, 'teamMembers', 'm_mine'), { id: 'm_mine', name: 'Mine', accountUid: 'mine' });
        await setDoc(doc(db, 'teamMembers', 'm_other'), { id: 'm_other', name: 'Other', accountUid: 'mine2' });
        await setDoc(doc(db, 'teamMembers', 'm_free'), { id: 'm_free', name: 'Free' });
    });
    const MY = as('mine'), MY2 = as('mine2');
    await check('own: membaca laporannya sendiri', getDoc(doc(MY, 'workLogs', 'own_open')), true);
    await check('own: membaca laporan orang lain DITOLAK', getDoc(doc(MY, 'workLogs', 'other_open')), false);
    await check('own: query laporannya sendiri (where createdByUid)', getDocs(query(collection(MY, 'workLogs'), where('createdByUid', '==', 'mine'))), true);
    await check('own: query semua laporan DITOLAK', getDocs(collection(MY, 'workLogs')), false);
    await check('own: membuat laporan atas namanya sendiri', setDoc(doc(MY, 'workLogs', 'own_new'), { id: 'own_new', task: 'y', approval: 'pending', createdByUid: 'mine', submittedByUid: 'mine' }), true);
    await check('own: membuat laporan atas nama orang lain DITOLAK', setDoc(doc(MY, 'workLogs', 'own_bad'), { id: 'own_bad', task: 'y', approval: 'draft', createdByUid: 'mine2' }), false);
    await check('own: mengubah draf sendiri', setDoc(doc(MY, 'workLogs', 'own_open'), { task: 'lebih lengkap', approval: 'draft' }, { merge: true }), true);
    await check('own: mengubah draf orang lain DITOLAK', setDoc(doc(MY, 'workLogs', 'other_open'), { task: 'diubah', approval: 'draft' }, { merge: true }), false);
    await check('own: menghapus draf orang lain DITOLAK', deleteDoc(doc(MY, 'workLogs', 'other_open')), false);
    await check('own: laporan sendiri yang DISETUJUI hanya bisa dibaca', setDoc(doc(MY, 'workLogs', 'own_ok'), { task: 'diubah', approval: 'pending', submittedByUid: 'mine' }, { merge: true }), false);
    await check('own: laporan sendiri yang DISETUJUI tetap bisa dibaca', getDoc(doc(MY, 'workLogs', 'own_ok')), true);
    await check('own: menghapus laporan sendiri yang disetujui DITOLAK', deleteDoc(doc(MY, 'workLogs', 'own_ok')), false);
    await check('own: menyetujui laporan sendiri DITOLAK', setDoc(doc(MY, 'workLogs', 'own_new'), { approval: 'approved', approvedByEmail: 'mine@x.id', approvedAt: 1 }, { merge: true }), false);
    await check('own: menarik kembali kirimannya sendiri', setDoc(doc(MY, 'workLogs', 'own_new'), { approval: 'draft', updatedAt: 9 }, { merge: true }), true);
    await check('own: menghapus draf sendiri', deleteDoc(doc(MY, 'workLogs', 'own_new')), true);
    // ---- 2.16.0: member tertaut ke akun login ----
    await check('own: laporan atas member yang tertaut ke dirinya', setDoc(doc(MY, 'workLogs', 'own_m1'), { id: 'own_m1', task: 'y', approval: 'draft', createdByUid: 'mine', memberId: 'm_mine' }), true);
    await check('own: laporan atas member milik akun lain DITOLAK', setDoc(doc(MY, 'workLogs', 'own_m2'), { id: 'own_m2', task: 'y', approval: 'draft', createdByUid: 'mine', memberId: 'm_other' }), false);
    await check('own: laporan atas member yang belum tertaut', setDoc(doc(MY, 'workLogs', 'own_m3'), { id: 'own_m3', task: 'y', approval: 'draft', createdByUid: 'mine', memberId: 'm_free' }), true);
    await check('own: mengganti member draf ke milik akun lain DITOLAK', setDoc(doc(MY, 'workLogs', 'own_m1'), { memberId: 'm_other', approval: 'draft' }, { merge: true }), false);
    await check('member: editor tim (bukan owner) TIDAK bisa menautkan akun', setDoc(doc(as('tmEd'), 'teamMembers', 'm_free'), { accountUid: 'tmEd' }, { merge: true }), false);
    await check('member: editor tim tetap bisa mengubah jabatan member tertaut', setDoc(doc(as('tmEd'), 'teamMembers', 'm_mine'), { jobTitle: 'Operator' }, { merge: true }), true);
    await check('member: editor tim TIDAK bisa membuat member dengan akun', setDoc(doc(as('tmEd'), 'teamMembers', 'm_new'), { id: 'm_new', name: 'N', accountUid: 'x' }), false);
    await check('member: owner menautkan akun', setDoc(doc(O, 'teamMembers', 'm_free'), { accountUid: 'mine2', accountEmail: 'mine2@x.id' }, { merge: true }), true);
    await check('own: izin sendiri bisa dibuat', setDoc(doc(MY2, 'leaveRequests', 'lv_new2'), { id: 'lv_new2', reason: 'y', approval: 'draft', createdByUid: 'mine2' }), true);
    await check('own (tanpa jadwal): membaca izin orang lain DITOLAK', getDoc(doc(MY2, 'leaveRequests', 'own_lv')), false);
    await check('own (dengan jadwal): membaca izin orang lain untuk jadwal', getDoc(doc(MY, 'leaveRequests', 'other_lv')), true);
    await check('own: mengubah izin orang lain DITOLAK', setDoc(doc(MY, 'leaveRequests', 'other_lv'), { reason: 'ubah', approval: 'draft' }, { merge: true }), false);
    await check('own: foto laporannya sendiri bisa dibaca', getDoc(doc(MY, 'workLogPhotos', 'own_open')), true);
    await check('own: foto laporan orang lain DITOLAK', getDoc(doc(MY, 'workLogPhotos', 'other_open')), false);
    await check('own: menulis foto laporan orang lain DITOLAK', setDoc(doc(MY, 'workLogPhotos', 'other_open'), { id: 'other_open', photos: ['x'] }), false);
    await check('own: menulis foto laporan baru (belum ada laporan)', setDoc(doc(MY, 'workLogPhotos', 'own_fresh'), { id: 'own_fresh', photos: ['x'] }), true);
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'workLogs', 'own_sent'), { id: 'own_sent', task: 'x', approval: 'pending', createdByUid: 'mine', submittedByUid: 'mine' }));
    await check('own: foto menyusul laporannya yang baru dikirim', setDoc(doc(MY, 'workLogPhotos', 'own_sent'), { id: 'own_sent', photos: ['x'] }), true);
    await check('own: boleh menulis riwayat (laporannya sendiri)', setDoc(doc(MY, 'history', 'h_own'),
        { id: 'h_own', timestamp: Date.now(), action: 'create', unitId: '', unitName: '[Team] x', field: '', before: '', after: '', actorUid: 'mine', actorEmail: 'mine@x.id', actorName: 'm', actorRole: 'staff', unitGroup: 'shared' }), true);
    await check('peran: owner membaca dan membuat peran', getDocs(collection(O, 'roles')), true);
    await check('peran: owner menyimpan peran', setDoc(doc(O, 'roles', 'role_y'), { id: 'role_y', name: 'Tech', access: { damage: 'edit' }, csv: 'none' }), true);
    await check('peran: nama kosong DITOLAK', setDoc(doc(O, 'roles', 'role_z'), { id: 'role_z', name: '', access: {} }), false);
    await check('peran: bukan owner TIDAK bisa membaca', getDocs(collection(W, 'roles')), false);
    await check('peran: bukan owner TIDAK bisa menulis', setDoc(doc(W, 'roles', 'role_w'), { id: 'role_w', name: 'X', access: {} }), false);
    await check('peran: owner menghapus peran', deleteDoc(doc(O, 'roles', 'role_y')), true);
    await check('peran: owner memberi peran (roleId + access)', updateDoc(doc(O, 'users', 'mine2'), { roleId: 'role_x', roleName: 'Field', access: { teamLog: 'own', unitScope: 'all' } }), true);
    await check('peran: orang itu TIDAK bisa memberi dirinya peran', updateDoc(doc(MY2, 'users', 'mine2'), { roleId: 'role_y', access: { teamLog: 'edit' } }), false);

    // ---- v185: foto warehouse ----
    const PH_ED = as('wh'), PH_RD = as('whv');
    await check('foto gudang: editor warehouse menyimpan foto', setDoc(doc(PH_ED, 'warehousePhotos', 'd1__p1'), { id: 'd1__p1', ownerId: 'd1', photo: 'data:image/jpeg;base64,AA' }), true);
    await check('foto gudang: pembaca warehouse bisa membuka', getDoc(doc(PH_RD, 'warehousePhotos', 'd1__p1')), true);
    await check('foto gudang: pembaca TIDAK bisa menulis', setDoc(doc(PH_RD, 'warehousePhotos', 'd1__p2'), { id: 'd1__p2', ownerId: 'd1', photo: 'x' }), false);
    await check('foto gudang: tanpa akses warehouse TIDAK bisa membaca', getDoc(doc(N, 'warehousePhotos', 'd1__p1')), false);
    await check('foto gudang: foto terlalu besar DITOLAK', setDoc(doc(PH_ED, 'warehousePhotos', 'd1__p3'), { id: 'd1__p3', ownerId: 'd1', photo: 'x'.repeat(400001) }), false);
    await check('foto gudang: editor menghapus foto', deleteDoc(doc(PH_ED, 'warehousePhotos', 'd1__p1')), true);

    // ---- v186: daftar Damage Types ----
    await check('Damage Types: editor Damage menyimpan daftar', setDoc(doc(as('sup'), 'masterLists', 'damageType'), { id: 'damageType', values: ['Electrical'] }), true);
    await check('Damage Types: tanpa edit Damage DITOLAK', setDoc(doc(as('whv'), 'masterLists', 'damageType'), { id: 'damageType', values: ['X'] }), false);

    // ---- 2.9.0: Purchase Request ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'prE'), { uid: 'prE', email: 'pre@x.id', role: 'staff', status: 'active', access: { purchase: 'edit' } });
        await setDoc(doc(db, 'users', 'prV'), { uid: 'prV', email: 'prv@x.id', role: 'staff', status: 'active', access: { purchase: 'view' } });
        await setDoc(doc(db, 'users', 'prO'), { uid: 'prO', email: 'pro@x.id', role: 'staff', status: 'active', access: { purchase: 'own' } });
        await setDoc(doc(db, 'purchaseRequests', 'pr_mine'), { id: 'pr_mine', title: 'x', status: 'draft', createdByUid: 'prO' });
        await setDoc(doc(db, 'purchaseRequests', 'pr_sub'), { id: 'pr_sub', title: 'x', status: 'submitted', createdByUid: 'prO' });
        await setDoc(doc(db, 'purchaseRequests', 'pr_other'), { id: 'pr_other', title: 'x', status: 'draft', createdByUid: 'prE' });
    });
    const PE = as('prE'), PV = as('prV'), PO_ = as('prO');
    await check('PR: editor membaca semua', getDocs(collection(PE, 'purchaseRequests')), true);
    await check('PR: editor membuat permintaan', setDoc(doc(PE, 'purchaseRequests', 'pr_new'), { id: 'pr_new', title: 'y', status: 'submitted', createdByUid: 'prE' }), true);
    await check('PR: editor menyetujui / mencatat PO', setDoc(doc(PE, 'purchaseRequests', 'pr_sub'), { status: 'po', poNo: 'PO-1' }, { merge: true }), true);
    await check('PR: editor atas nama orang lain DITOLAK', setDoc(doc(PE, 'purchaseRequests', 'pr_fake'), { id: 'pr_fake', title: 'y', status: 'draft', createdByUid: 'prO' }), false);
    await check('PR: pembaca membaca semua', getDocs(collection(PV, 'purchaseRequests')), true);
    await check('PR: pembaca TIDAK bisa menulis', setDoc(doc(PV, 'purchaseRequests', 'pr_v'), { id: 'pr_v', title: 'y', status: 'draft', createdByUid: 'prV' }), false);
    await check('PR: tanpa akses TIDAK bisa membaca', getDocs(collection(N, 'purchaseRequests')), false);
    await check('PR own: query miliknya sendiri', getDocs(query(collection(PO_, 'purchaseRequests'), where('createdByUid', '==', 'prO'))), true);
    await check('PR own: query semua DITOLAK', getDocs(collection(PO_, 'purchaseRequests')), false);
    await check('PR own: membaca milik orang lain DITOLAK', getDoc(doc(PO_, 'purchaseRequests', 'pr_other')), false);
    await check('PR own: membuat draf sendiri', setDoc(doc(PO_, 'purchaseRequests', 'pr_o1'), { id: 'pr_o1', title: 'y', status: 'draft', createdByUid: 'prO' }), true);
    await check('PR own: membuat langsung Approved DITOLAK', setDoc(doc(PO_, 'purchaseRequests', 'pr_o2'), { id: 'pr_o2', title: 'y', status: 'approved', createdByUid: 'prO' }), false);
    await check('PR own: mengajukan drafnya', setDoc(doc(PO_, 'purchaseRequests', 'pr_mine'), { status: 'submitted' }, { merge: true }), true);
    await check('PR own: mengubah yang sudah diajukan DITOLAK', setDoc(doc(PO_, 'purchaseRequests', 'pr_mine'), { title: 'ubah' }, { merge: true }), false);
    await check('PR own: menghapus yang sudah diajukan DITOLAK', deleteDoc(doc(PO_, 'purchaseRequests', 'pr_mine')), false);
    await check('PR own: menghapus drafnya sendiri', deleteDoc(doc(PO_, 'purchaseRequests', 'pr_o1')), true);
    await check('PR own: mengubah draf orang lain DITOLAK', setDoc(doc(PO_, 'purchaseRequests', 'pr_other'), { title: 'ubah' }, { merge: true }), false);
    await check('PR foto: editor menyimpan', setDoc(doc(PE, 'purchasePhotos', 'pr_new__p1'), { id: 'pr_new__p1', ownerId: 'pr_new', photo: 'data:image/jpeg;base64,AA' }), true);
    await check('PR foto: own menyimpan lampiran', setDoc(doc(PO_, 'purchasePhotos', 'pr_mine__p1'), { id: 'pr_mine__p1', ownerId: 'pr_mine', photo: 'data:image/jpeg;base64,AA' }), true);
    await check('PR foto: pembaca membuka', getDoc(doc(PV, 'purchasePhotos', 'pr_new__p1')), true);
    await check('PR foto: pembaca TIDAK bisa menulis', setDoc(doc(PV, 'purchasePhotos', 'pr_v__p1'), { id: 'pr_v__p1', ownerId: 'pr_v', photo: 'x' }), false);
    await check('PR foto: tanpa akses TIDAK bisa membaca', getDoc(doc(N, 'purchasePhotos', 'pr_new__p1')), false);
    await check('PR foto: terlalu besar DITOLAK', setDoc(doc(PE, 'purchasePhotos', 'pr_new__p2'), { id: 'pr_new__p2', ownerId: 'pr_new', photo: 'x'.repeat(400001) }), false);
    await check('PR: pemegang own boleh menulis riwayat', setDoc(doc(PO_, 'history', 'h_pr'),
        { id: 'h_pr', timestamp: Date.now(), action: 'create', unitId: '', unitName: '[Purchase] x', field: '', before: '', after: '', actorUid: 'prO', actorEmail: 'prO@x.id', actorName: 'p', actorRole: 'staff', unitGroup: 'shared' }), true);

    // ---- 2.10.0: Paddock per PT dan Job Types ----
    const PTM = as('team');   // teamMembers: edit
    const PDL = { id: 'ptglobalpapuaabadi', company: 'PT. Global Papua Abadi', items: [{ pid: 'JAGF-1-A-001', landuse: 'CU', ha: 3.6 }] };
    await check('paddock: pengelola anggota menyimpan daftar PT', setDoc(doc(PTM, 'paddocks', PDL.id), PDL), true);
    await check('paddock: semua akun aktif bisa membaca', getDocs(collection(as('writer'), 'paddocks')), true);
    await check('paddock: tanpa edit anggota DITOLAK', setDoc(doc(as('writer'), 'paddocks', PDL.id), PDL), false);
    await check('paddock: id dokumen harus sama', setDoc(doc(PTM, 'paddocks', 'lain'), PDL), false);
    await check('paddock: tanpa nama PT DITOLAK', setDoc(doc(PTM, 'paddocks', 'x'), { id: 'x', company: '', items: [] }), false);
    await check('paddock: items harus daftar', setDoc(doc(PTM, 'paddocks', 'y'), { id: 'y', company: 'PT. Y', items: 'JAGF' }), false);
    await check('paddock: lebih dari 3000 DITOLAK', setDoc(doc(PTM, 'paddocks', 'z'), { id: 'z', company: 'PT. Z', items: Array.from({ length: 3001 }, (_, i) => ({ pid: 'P-' + i })) }), false);
    await check('paddock: pengelola menghapus daftar', deleteDoc(doc(PTM, 'paddocks', PDL.id)), true);

    // ---------- COA (2.54.0): revisi append-only, hanya owner ----------
    const coaOwn = as('owner');
    const COA = (rev, over) => ({ rev, active: ['010101101', '010101102'], inactive: [], names: { p: { '01': 'Sugarcane' }, s: {}, g: {}, o: {} },
        note: 'awal', source: 'import', at: 1, byUid: 'owner', byEmail: 'owner@x.id', byName: 'O', summary: { added: 2 }, ...over });
    const coaSet = (db, id, d) => setDoc(doc(db, 'coaRevisions', id), d);
    await check('coa: bukan owner DITOLAK', coaSet(as('writer'), '1', COA(1, { byUid: 'writer', byEmail: 'writer@x.id' })), false);
    await check('coa: revisi 2 tanpa revisi 1 DITOLAK', coaSet(coaOwn, '2', COA(2)), false);
    await check('coa: kode 8 digit DITOLAK', coaSet(coaOwn, '1', COA(1, { active: ['10101101'] })), false);
    await check('coa: kode angka DITOLAK', coaSet(coaOwn, '1', COA(1, { active: [101011010] })), false);
    await check('coa: kode berkoma DITOLAK', coaSet(coaOwn, '1', COA(1, { active: ['010101101,010101102'], inactive: ['010101102'] })), false);
    await check('coa: kode ganda DITOLAK', coaSet(coaOwn, '1', COA(1, { inactive: ['010101101'] })), false);
    await check('coa: tanpa catatan DITOLAK', coaSet(coaOwn, '1', COA(1, { note: '' })), false);
    await check('coa: atas nama orang lain DITOLAK', coaSet(coaOwn, '1', COA(1, { byUid: 'writer', byEmail: 'writer@x.id' })), false);
    await check('coa: id harus sama dengan nomor revisi', coaSet(coaOwn, '01', COA(1)), false);
    await check('coa: owner membuat revisi 1', coaSet(coaOwn, '1', COA(1)), true);
    await check('coa: revisi 2 yang membuang kode DITOLAK', coaSet(coaOwn, '2', COA(2, { active: ['010101101'] })), false);
    await check('coa: revisi 2, kode dinonaktifkan', coaSet(coaOwn, '2', COA(2, { active: ['010101101'], inactive: ['010101102'] })), true);
    await check('coa: revisi lama tidak bisa ditimpa', coaSet(coaOwn, '1', COA(1, { note: 'ubah' })), false);
    await check('coa: revisi tidak bisa dihapus', deleteDoc(doc(coaOwn, 'coaRevisions', '1')), false);
    const coaBig = Array.from({ length: 3000 }, (_, i) => String(10000000 + i).padStart(9, '0'));
    await check('coa: 3000 kode tersimpan', coaSet(coaOwn, '3', COA(3, { active: coaBig, inactive: ['010101101', '010101102'] })), true);
    await check('coa: 3000 kode, revisi berikutnya', coaSet(coaOwn, '4', COA(4, { active: coaBig, inactive: ['010101101', '010101102'] })), true);
    // Cara aplikasi menyimpan (firebase-init.js saveCoaRevision): transaksi, nomor yang sudah dipakai ditolak.
    const { runTransaction, limit } = require('firebase/firestore');
    const coaTx = n => runTransaction(coaOwn, async tx => { const r = doc(coaOwn, 'coaRevisions', String(n)); if ((await tx.get(r)).exists()) throw new Error('conflict'); tx.set(r, COA(n, { active: coaBig, inactive: ['010101101', '010101102'] })); });
    await check('coa: simpan lewat transaksi', coaTx(5), true);
    const coaLast = await getDocs(query(collection(as('writer'), 'coaRevisions'), orderBy('rev', 'desc'), limit(1)));
    T.push({ name: 'coa: revisi terbaru terbaca pertama', pass: coaLast.docs[0].data().rev === 5 });
    await check('coa: akun aktif membaca', getDocs(collection(as('writer'), 'coaRevisions')), true);
    // ---------- Trafik Radio HT (2.56.0): semua membaca, hanya owner menulis; ID hanya owner ----------
    const by = { at: 1, byUid: 'owner', byName: 'O' }, RD = o => ({ day: '2026-01-05', kinds: ['Voice group call|a|b|c'], rows: '091520|c1|c2|0|6|0|1', calls: 1, ...by, ...o });
    const rdSet = (db, col, id, d, opt) => setDoc(doc(db, col, id), d, opt || {});
    await check('radio: owner menyimpan satu tanggal', rdSet(O, 'radioDays', '2026-01-05', RD()), true);
    await check('radio: owner menambah panggilan', rdSet(O, 'radioDays', '2026-01-05', RD({ calls: 2 })), true);
    await check('radio: bukan owner DITOLAK', rdSet(W, 'radioDays', '2026-01-06', RD({ day: '2026-01-06', byUid: 'writer' })), false);
    await check('radio: tanggal harus sama dengan id', rdSet(O, 'radioDays', '2026-01-06', RD()), false);
    await check('radio: id bukan tanggal DITOLAK', rdSet(O, 'radioDays', 'x', RD({ day: 'x' })), false);
    await check('radio: field asing DITOLAK', rdSet(O, 'radioDays', '2026-01-05', RD({ callerId: '7001' })), false);
    await check('radio: atas nama orang lain DITOLAK', rdSet(O, 'radioDays', '2026-01-05', RD({ byUid: 'writer' })), false);
    await check('radio: owner menyimpan nama', rdSet(O, 'radioContacts', 'names', { next: 2, unnamed: 0, list: { c1: { n: 'Budi', at: '' } }, lastUpload: { at: 1, byName: 'O' } }), true);
    await check('radio: field asing di nama DITOLAK', rdSet(O, 'radioContacts', 'names', { next: 2, unnamed: 0, list: {}, ids: { c1: '7001' } }), false);
    await check('radio: owner menyimpan ID', rdSet(O, 'radioIds', 'ids', { ids: { c1: '7001' } }), true);
    await check('radio: owner menambah ID', rdSet(O, 'radioIds', 'ids', { ids: { c1: '7001', c2: 'abc1' } }), true);
    await check('radio: ID yang sudah ada tidak bisa diganti', rdSet(O, 'radioIds', 'ids', { ids: { c1: '9999', c2: 'abc1' } }), false);
    await check('radio: ID yang sudah ada tidak bisa hilang', rdSet(O, 'radioIds', 'ids', { ids: { c1: '7001' } }), false);
    await check('radio: owner membaca ID', getDoc(doc(O, 'radioIds', 'ids')), true);
    for (const [who, db] of [['staff', W], ['tanpa akses', N], ['belum masuk', env.unauthenticatedContext().firestore()]]) {
        await check('radio: ' + who + ' TIDAK membaca ID', getDoc(doc(db, 'radioIds', 'ids')), false);
        await check('radio: ' + who + ' TIDAK mendaftar ID', getDocs(collection(db, 'radioIds')), false);
    }
    await check('radio: akun aktif tanpa area membaca panggilan', getDocs(query(collection(N, 'radioDays'), orderBy('day', 'desc'))), true);
    await check('radio: akun aktif membaca nama', getDoc(doc(N, 'radioContacts', 'names')), true);
    await check('radio: belum masuk TIDAK membaca panggilan', getDocs(collection(env.unauthenticatedContext().firestore(), 'radioDays')), false);
    const RF = '2026-01-07_120000_c1_c2_8', rf = o => ({ id: RF, day: '2026-01-07', ...by, ...o });
    await check('radio: owner mengisi status darurat', rdSet(O, 'radioFollowups', RF, rf({ status: 'Uji coba' }), { merge: true }), true);
    await check('radio: owner mengisi catatan', rdSet(O, 'radioFollowups', RF, rf({ note: 'uji' }), { merge: true }), true);
    await check('radio: status asing DITOLAK', rdSet(O, 'radioFollowups', RF, rf({ status: 'x' }), { merge: true }), false);
    await check('radio: catatan > 300 huruf DITOLAK', rdSet(O, 'radioFollowups', RF, rf({ note: 'x'.repeat(301) }), { merge: true }), false);
    await check('radio: bukan owner mengubah status DITOLAK', rdSet(W, 'radioFollowups', RF, rf({ status: 'Uji coba', byUid: 'writer' }), { merge: true }), false);
    await check('radio: akun aktif membaca status', getDocs(collection(N, 'radioFollowups')), true);
    await check('radio: data tidak bisa dihapus dari aplikasi', deleteDoc(doc(O, 'radioDays', '2026-01-05')), false);

    await check('Job Types: pengelola anggota menyimpan daftar', setDoc(doc(PTM, 'masterLists', 'jobType'), { id: 'jobType', values: ['Tillage'] }), true);
    await check('Job Types: penulis laporan saja DITOLAK', setDoc(doc(as('writer'), 'masterLists', 'jobType'), { id: 'jobType', values: ['X'] }), false);
    await check('laporan: baris paddock (jobs) boleh disimpan', setDoc(doc(as('writer'), 'workLogs', 'wl_jobs'), { id: 'wl_jobs', task: 'olah', approval: 'pending',
        createdByUid: 'writer', submittedByUid: 'writer', paddock: 'JAGF-1-A-001', jobs: [{ paddock: 'JAGF-1-A-001', jobType: 'Tillage', units: [{ id: 'u1', name: 'T', sn: '' }] }] }), true);

    // ---- 2.10.7: Implement Groups ----
    await env.withSecurityRulesDisabled(async ctx => {
        await setDoc(doc(ctx.firestore(), 'users', 'implEd'), { uid: 'implEd', email: 'implEd@x.id', role: 'staff', status: 'active', access: { implements: 'edit' } });
    });
    await check('Implement Groups: editor Implements menyimpan daftar', setDoc(doc(as('implEd'), 'masterLists', 'implGroup'), { id: 'implGroup', values: ['Primary Tillage'] }), true);
    await check('Implement Groups: tanpa edit Implements DITOLAK', setDoc(doc(as('writer'), 'masterLists', 'implGroup'), { id: 'implGroup', values: ['X'] }), false);
    await check('Implement: field group boleh disimpan', setDoc(doc(as('implEd'), 'implements', 'imp_g'), { id: 'imp_g', profileName: 'Harrow', group: 'Primary Tillage' }), true);

    // ---- 2.12.0: Learning Center ----
    await env.withSecurityRulesDisabled(async ctx => {
        await setDoc(doc(ctx.firestore(), 'users', 'lcEd'), { uid: 'lcEd', email: 'lcEd@x.id', role: 'staff', status: 'active', access: { learning: 'edit' } });
    });
    const LCE = as('lcEd');
    await check('Learning: editor menambah materi', setDoc(doc(LCE, 'learningItems', 'lc_1'), { id: 'lc_1', title: 'StarFire guide', source: 'upload' }), true);
    await check('Learning: judul kosong DITOLAK', setDoc(doc(LCE, 'learningItems', 'lc_2'), { id: 'lc_2', title: '' }), false);
    await check('Learning: akun aktif tanpa akses tetap bisa membaca', getDocs(collection(as('nobody'), 'learningItems')), true);
    await check('Learning: tanpa akses edit TIDAK bisa menambah', setDoc(doc(as('writer'), 'learningItems', 'lc_3'), { id: 'lc_3', title: 'x' }), false);
    await check('Learning: editor menyimpan potongan file', setDoc(doc(LCE, 'learningFiles', 'f_1__0'), { id: 'f_1__0', itemId: 'f_1', idx: 0, data: 'JVBERi0' }), true);
    await check('Learning: potongan terlalu besar DITOLAK', setDoc(doc(LCE, 'learningFiles', 'f_1__1'), { id: 'f_1__1', data: 'x'.repeat(950001) }), false);
    await check('Learning: semua akun aktif membaca potongan', getDoc(doc(as('nobody'), 'learningFiles', 'f_1__0')), true);
    await check('Learning: tanpa akses edit TIDAK bisa menulis potongan', setDoc(doc(as('writer'), 'learningFiles', 'f_9__0'), { id: 'f_9__0', data: 'x' }), false);
    await check('Learning: editor menghapus', deleteDoc(doc(LCE, 'learningItems', 'lc_1')), true);
    await check('Learning Categories: editor menyimpan daftar', setDoc(doc(LCE, 'masterLists', 'learnCategory'), { id: 'learnCategory', values: ['SOP'] }), true);
    // ---- 2.14.0: email server (Cloud Functions) ----
    const EM = { recipients: ['a@x.id'], dailyEnabled: true, updatedAt: 1, updatedBy: 'o@x.id' };
    await check('Email: owner menyimpan penerima', setDoc(doc(as('owner'), 'settings', 'email'), EM), true);
    await check('Email: pembaca License Stock bisa melihat', getDoc(doc(as('licv'), 'settings', 'email')), true);
    await check('Email: pembaca License Stock TIDAK bisa mengubah', setDoc(doc(as('licv'), 'settings', 'email'), EM), false);
    await check('Email: tanpa akses lisensi TIDAK bisa melihat', getDoc(doc(as('nobody'), 'settings', 'email')), false);
    await check('Email: lebih dari 10 penerima DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, recipients: Array.from({ length: 11 }, (_, i) => i + '@x.id') }), false);
    await check('Email: owner memilih jam kirim', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, sendHour: 16 }), true);
    await check('Email: jam di luar 0–23 DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, sendHour: 24 }), false);
    await check('Email: jam bukan angka bulat DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, sendHour: '7' }), false);
    await check('Notif: owner menyimpan pengingat Daily Report + breakdown', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, sendHour: 7, reminderEnabled: true, reminderHour: 17, reminderRecipients: ['sup@x.id'], damageEnabled: true, damageRecipients: ['mgr@x.id'] }), true);
    await check('Notif: owner menyimpan Daily Report manajer (2.39.0)', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, mgrEnabled: true, mgrHour: 7, mgrRecipients: ['boss@x.id'] }), true);
    await check('Notif: Daily Report manajer — jam salah DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, mgrHour: 25 }), false);
    await check('Notif: Daily Report manajer — aktif bukan boolean DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, mgrEnabled: 'yes' }), false);
    await check('Notif: jam pengingat di luar 0–23 DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, reminderHour: -1 }), false);
    await check('Notif: penerima breakdown lebih dari 10 DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, damageRecipients: Array.from({ length: 11 }, (_, i) => i + '@x.id') }), false);
    await check('Notif: saklar bukan boolean DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, damageEnabled: 'yes' }), false);
    await check('Notif: owner menyimpan laporan bulanan', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, monthlyEnabled: true, monthlyHour: 8, monthlyRecipients: ['boss@x.id'] }), true);
    await check('Notif: jam laporan bulanan di luar 0–23 DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, monthlyHour: 30 }), false);
    // 2.45.0: a token has the FCM shape (FID ':' APA91b…, ~163 characters).
    const FCM = s => ('d' + s).padEnd(22, 'Q') + ':APA91b' + 'Kx9_-'.repeat(27);
    await check('Push: akun aktif menyimpan token perangkatnya', setDoc(doc(as('licv'), 'pushTokens', FCM('1')), { token: FCM('1'), uid: 'licv', ua: 'x', createdAt: 1 }), true);
    await check('Push: token atas nama akun lain DITOLAK', setDoc(doc(as('licv'), 'pushTokens', FCM('2')), { token: FCM('2'), uid: 'owner', ua: 'x', createdAt: 1 }), false);
    await check('Push: id dokumen harus sama dengan token', setDoc(doc(as('licv'), 'pushTokens', FCM('3')), { token: 'lain', uid: 'licv', ua: 'x', createdAt: 1 }), false);
    await check('Push: akun lain TIDAK bisa membaca token', getDoc(doc(as('nobody'), 'pushTokens', FCM('1'))), false);
    await check('Push: pemilik token menghapusnya', deleteDoc(doc(as('licv'), 'pushTokens', FCM('1'))), true);
    await check('S12 Push: id karangan pendek (junk1) DITOLAK', setDoc(doc(as('licv'), 'pushTokens', 'junk1'), { token: 'junk1', uid: 'licv', ua: '', createdAt: 1 }), false);
    await check('S12 Push: id panjang dengan karakter di luar token FCM DITOLAK', setDoc(doc(as('licv'), 'pushTokens', 'j.'.repeat(80)), { token: 'j.'.repeat(80), uid: 'licv', ua: '', createdAt: 1 }), false);
    await check('S12 Push: id lebih dari 400 karakter DITOLAK', setDoc(doc(as('licv'), 'pushTokens', 'a'.repeat(401)), { token: 'a'.repeat(401), uid: 'licv', ua: '', createdAt: 1 }), false);
    await check('S12 Push: createdAt berupa map DITOLAK', setDoc(doc(as('licv'), 'pushTokens', FCM('4')), { token: FCM('4'), uid: 'licv', ua: '', createdAt: { toString: 'x' } }), false);
    await check('S12 Push: createdAt teks DITOLAK', setDoc(doc(as('licv'), 'pushTokens', FCM('5')), { token: FCM('5'), uid: 'licv', ua: '', createdAt: 'kemarin' }), false);
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'pushTokens', 'junk_old'), { token: 'junk_old', uid: 'licv', ua: '', createdAt: 1 }));
    await check('S12 Push: token lama berbentuk lain tetap bisa dihapus pemiliknya', deleteDoc(doc(as('licv'), 'pushTokens', 'junk_old')), true);
    await check('Push: owner menyimpan saklar push', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, pushDamage: false, pushApprovals: true }), true);
    await check('Push: saklar push bukan boolean DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, pushDamage: 'on' }), false);
    await check('Jadwal: mingguan Jumat / bulanan tgl 15 tersimpan', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, sendFreq: 'weekly', sendWeekday: 5, monthlyFreq: 'monthly', monthlyMonthday: 15, reminderFreq: 'daily' }), true);
    await check('Jadwal: frekuensi tak dikenal DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, sendFreq: 'yearly' }), false);
    await check('Jadwal: hari di luar 0–6 DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, reminderWeekday: 7 }), false);
    await check('Jadwal: tanggal 29–31 DITOLAK (tidak ada di semua bulan)', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, monthlyMonthday: 31 }), false);
    await check('Notif: mailState tertutup dari browser', getDoc(doc(as('owner'), 'mailState', 'daily')), false);
    await check('Email: kolom asing DITOLAK', setDoc(doc(as('owner'), 'settings', 'email'), { ...EM, gmailPassword: 'x' }), false);
    await check('Email: dokumen settings lain DITOLAK', setDoc(doc(as('owner'), 'settings', 'other'), { dailyEnabled: true }), false);
    await check('Email: mailLog tidak bisa ditulis dari browser', setDoc(doc(as('owner'), 'mailLog', 'm1'), { kind: 'x' }), false);
    await check('Email: owner membaca mailLog', getDoc(doc(as('owner'), 'mailLog', 'm1')), true);
    // 2.45.0 (S13): only who opens the Notifications page — the owner and License Stock viewers.
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'licT'), { uid: 'licT', email: 'licT@x.id', role: 'staff', status: 'active', access: { licenseStock: 'view', unitScope: 'tractor' } });
        await setDoc(doc(db, 'users', 'dmgV'), { uid: 'dmgV', email: 'dmgV@x.id', role: 'staff', status: 'active', access: { damage: 'view', teamLog: 'view' } });
        await setDoc(doc(db, 'mailLog', 'm2'), { kind: 'damageAlert', recipients: ['mgr@x.id'], subject: 'Breakdown: HEX02 — Camera AI', recordId: 'd5', at: 1 });
    });
    await check('S13 Email: pembaca Daily Report TIDAK bisa melihat pengaturan', getDoc(doc(as('writer'), 'settings', 'email')), false);
    await check('S13 Email: pembaca Damage TIDAK bisa melihat pengaturan', getDoc(doc(as('dmgV'), 'settings', 'email')), false);
    await check('S13 Email: pembaca License Stock satu kelompok tetap melihat pengaturan', getDoc(doc(as('licT'), 'settings', 'email')), true);
    await check('S13 mailLog: pembaca Daily Report TIDAK bisa membaca', getDoc(doc(as('writer'), 'mailLog', 'm2')), false);
    await check('S13 mailLog: pembaca Damage TIDAK bisa membaca', getDoc(doc(as('dmgV'), 'mailLog', 'm2')), false);
    await check('S13 mailLog: query pembaca Damage DITOLAK', getDocs(query(collection(as('dmgV'), 'mailLog'), orderBy('at', 'desc'))), false);
    await check('S13 mailLog: pembaca License Stock (semua kelompok) membaca baris "terakhir dikirim"', getDocs(query(collection(as('licv'), 'mailLog'), orderBy('at', 'desc'))), true);
    await check('S13 mailLog: pembaca License Stock terbatas satu kelompok DITOLAK', getDoc(doc(as('licT'), 'mailLog', 'm2')), false);
    await check('S13 mailLog: owner query', getDocs(query(collection(as('owner'), 'mailLog'), orderBy('at', 'desc'))), true);
    // ---- 2.19.0: catatan error + jejak belajar ----
    // 2.52.1: entri + penghitung harian dalam satu batch, seperti logClientError di firebase-init.js.
    const DAY = Math.floor(Date.now() / 86400000);
    const ER = { message: 'x is not defined', stack: 'at y', kind: 'error', view: 'dashboard', version: 'v2.19.0', url: '/', ua: 'UA', uid: 'nobody', email: 'nobody@x.id', at: 1, day: DAY };
    const ERP = { ...ER, uid: 'pend', email: 'pend@x.id' };
    const logErr = (fs, id, rec, q) => {
        const b = writeBatch(fs), r = rec || ER;
        b.set(doc(fs, 'clientErrors', id), r);
        b.set(doc(fs, 'errorQuota', (q && q.qid) || `${r.uid}_${r.day}`), { count: increment(1), last: (q && q.last) || id, day: r.day }, { merge: true });
        return b.commit();
    };
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'users', 'pend'), { uid: 'pend', email: 'pend@x.id', role: 'viewer', status: 'pending' }));
    await check('Error log: akun mana pun mencatat errornya sendiri', logErr(as('nobody'), 'e1'), true);
    await check('Error log: akun pending juga boleh (log masuk macet)', logErr(as('pend'), 'ep1', ERP), true);
    await check('Error log: akun tanpa profil DITOLAK', logErr(as('ghost'), 'eg1', { ...ER, uid: 'ghost', email: 'ghost@x.id' }), false);
    await check('Error log: tanpa penghitung (setDoc langsung) DITOLAK', setDoc(doc(as('nobody'), 'clientErrors', 'e0'), ER), false);
    await check('Error log: atas nama akun lain DITOLAK', logErr(as('nobody'), 'e2', { ...ER, uid: 'owner' }, { qid: `nobody_${DAY}` }), false);
    await check('Error log: e-mail akun lain DITOLAK', logErr(as('nobody'), 'e2b', { ...ER, email: 'owner@x.id' }), false);
    await check('Error log: pesan terlalu panjang DITOLAK', logErr(as('nobody'), 'e3', { ...ER, message: 'x'.repeat(501) }), false);
    await check('Error log: kolom view raksasa DITOLAK', logErr(as('nobody'), 'e3b', { ...ER, view: 'x'.repeat(5000) }), false);
    await check('Error log: waktu jauh di masa depan DITOLAK', logErr(as('nobody'), 'e3c', { ...ER, at: Date.now() + 3 * 86400000 }), false);
    await check('Error log: kolom asing DITOLAK', logErr(as('nobody'), 'e4', { ...ER, extra: 1 }), false);
    await check('Error log: hari jauh di masa lalu DITOLAK', logErr(as('nobody'), 'e5', { ...ER, day: DAY - 5 }), false);
    await check('Error log: hari kemarin (jam HP meleset / antre offline) diterima', logErr(as('nobody'), 'e6', { ...ER, day: DAY - 1 }), true);
    await check('Error log: penghitung menunjuk entri lain DITOLAK', logErr(as('nobody'), 'e7', ER, { last: 'e1' }), false);
    await check('Penghitung: ditulis sendiri tanpa entri DITOLAK', setDoc(doc(as('nobody'), 'errorQuota', `nobody_${DAY}`), { count: 1, last: 'zz', day: DAY }), false);
    await check('Penghitung: diturunkan ke 0 DITOLAK', updateDoc(doc(as('nobody'), 'errorQuota', `nobody_${DAY}`), { count: 0 }), false);
    await check('Penghitung: milik akun lain DITOLAK', logErr(as('nobody'), 'e8', ER, { qid: `owner_${DAY}` }), false);
    // Batas harian 50 per akun: 'nobody' sudah punya 1 hari ini (e1).
    let filled = true;
    for (let i = 2; i <= 50; i++) { try { await logErr(as('nobody'), `ef${i}`); } catch (e) { filled = false; } }
    T.push({ name: 'Error log: sampai 50 entri sehari diterima', pass: filled });
    await check('Error log: entri ke-51 di hari yang sama DITOLAK', logErr(as('nobody'), 'ef51'), false);
    await check('Error log: akun lain tetap bisa mencatat (batas per akun)', logErr(as('pend'), 'ep2', ERP), true);
    await check('Error log: bukan owner TIDAK bisa membaca', getDoc(doc(as('nobody'), 'clientErrors', 'e1')), false);
    await check('Error log: owner membaca dan menghapus', getDoc(doc(as('owner'), 'clientErrors', 'e1')), true);
    await check('Penghitung: bukan owner TIDAK bisa membaca', getDoc(doc(as('nobody'), 'errorQuota', `nobody_${DAY}`)), false);
    // ---- 2.52.0: log export (hanya bisa ditambah) ----
    const XL = () => ({ uid: 'writer', email: 'writer' + '@x.id', name: 'Writer', role: 'staff', area: 'Damage', file: 'OT_Damage.xlsx',
        rows: 3, filtered: false, at: serverTimestamp(), clientAt: 1, version: 'v2.52.0' });
    await check('Export log: akun aktif mencatat export-nya sendiri', setDoc(doc(W, 'exportLog', 'x1'), XL()), true);
    await check('Export log: atas nama akun lain DITOLAK', setDoc(doc(W, 'exportLog', 'x2'), { ...XL(), uid: 'boss', email: 'boss' + '@x.id' }), false);
    await check('Export log: email orang lain DITOLAK', setDoc(doc(W, 'exportLog', 'x3'), { ...XL(), email: 'boss' + '@x.id' }), false);
    await check('Export log: waktu buatan sendiri (bukan jam server) DITOLAK', setDoc(doc(W, 'exportLog', 'x4'), { ...XL(), at: 5 }), false);
    await check('Export log: kolom asing DITOLAK', setDoc(doc(W, 'exportLog', 'x5'), { ...XL(), extra: 1 }), false);
    await check('Export log: akun tanpa profil aktif DITOLAK', setDoc(doc(as('ghost'), 'exportLog', 'x6'), { ...XL(), uid: 'ghost', email: 'ghost' + '@x.id' }), false);
    await check('Export log: akun khl aktif tetap tercatat', setDoc(doc(N, 'exportLog', 'x7'), { ...XL(), uid: 'nobody', email: 'nobody' + '@x.id' }), true);
    await check('Export log: pengekspor TIDAK bisa membaca', getDoc(doc(W, 'exportLog', 'x1')), false);
    await check('Export log: pengekspor TIDAK bisa mengubah', setDoc(doc(W, 'exportLog', 'x1'), { rows: 0 }, { merge: true }), false);
    await check('Export log: pengekspor TIDAK bisa menghapus', deleteDoc(doc(W, 'exportLog', 'x1')), false);
    await check('Export log: owner membaca', getDocs(query(collection(O, 'exportLog'), orderBy('at', 'desc'))), true);
    await check('Export log: owner pun TIDAK bisa mengubah', setDoc(doc(O, 'exportLog', 'x1'), { rows: 0 }, { merge: true }), false);
    await check('Export log: owner pun TIDAK bisa menghapus', deleteDoc(doc(O, 'exportLog', 'x1')), false);
    const LV = { itemId: 'lc_9', uid: 'nobody', name: 'N', email: 'n@x.id', firstAt: 1, lastAt: 2, count: 1 };
    await check('Jejak belajar: mencatat bukaan sendiri', setDoc(doc(as('nobody'), 'learningViews', 'lc_9__nobody'), LV), true);
    await check('Jejak belajar: id harus materi__uid sendiri', setDoc(doc(as('nobody'), 'learningViews', 'lc_9__owner'), LV), false);
    await check('Jejak belajar: atas nama akun lain DITOLAK', setDoc(doc(as('nobody'), 'learningViews', 'lc_9__owner'), { ...LV, uid: 'owner' }), false);
    await check('Jejak belajar: editor Learning membaca', getDocs(query(collection(LCE, 'learningViews'), where('itemId', '==', 'lc_9'))), true);
    await check('Jejak belajar: akun lain TIDAK bisa membaca jejak orang lain', getDoc(doc(as('writer'), 'learningViews', 'lc_9__nobody')), false);
    // ---- 2.22.0: pengetahuan tebu ----
    const AF = { id: 'af_1', term: 'Pol', text: 'kadar sukrosa', source: 'P3GI', url: 'https://example.org/pol', createdAt: 1, updatedAt: 1, by: 'x' };
    await check('Agri: editor Learning menambah fakta', setDoc(doc(LCE, 'agriFacts', 'af_1'), AF), true);
    await check('Agri: tanpa sumber DITOLAK', setDoc(doc(LCE, 'agriFacts', 'af_2'), { ...AF, id: 'af_2', source: '' }), false);
    await check('Agri: tautan bukan https DITOLAK', setDoc(doc(LCE, 'agriFacts', 'af_3'), { ...AF, id: 'af_3', url: 'http://x.id' }), false);
    await check('Agri: bukan editor Learning DITOLAK', setDoc(doc(as('writer'), 'agriFacts', 'af_4'), { ...AF, id: 'af_4' }), false);
    await check('Agri: semua akun aktif membaca', getDoc(doc(as('nobody'), 'agriFacts', 'af_1')), true);
    await check('Agri: editor Learning mematikan fakta bawaan', setDoc(doc(LCE, 'settings', 'agri'), { builtIns: false, updatedAt: 1 }), true);
    await check('Agri: editor Learning menyembunyikan materi harian', setDoc(doc(LCE, 'settings', 'agri'), { builtIns: true, hidden: ['fao-water-need'], updatedAt: 1 }), true);
    await check('Agri: hidden bukan daftar DITOLAK', setDoc(doc(LCE, 'settings', 'agri'), { builtIns: true, hidden: 'x', updatedAt: 1 }), false);
    await check('Agri: pengaturan dibaca semua akun aktif', getDoc(doc(as('nobody'), 'settings', 'agri')), true);
    await check('Agri: bukan editor TIDAK bisa mengubah pengaturan', setDoc(doc(as('writer'), 'settings', 'agri'), { builtIns: true }), false);
    await check('Device Categories: editor warehouse menyimpan daftar', setDoc(doc(as('wh'), 'masterLists', 'deviceType'), { id: 'deviceType', values: ['Basestation'] }), true);
    await check('Device Categories: pembaca warehouse TIDAK bisa menyimpan', setDoc(doc(as('whv'), 'masterLists', 'deviceType'), { id: 'deviceType', values: ['X'] }), false);
    // 2.29.0: Projects & Jobs
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'pjE'), { uid: 'pjE', email: 'pjE@x.id', role: 'staff', status: 'active', access: { projects: 'edit' } });
        await setDoc(doc(db, 'users', 'pjO'), { uid: 'pjO', email: 'pjO@x.id', role: 'staff', status: 'active', access: { projects: 'own' } });
        await setDoc(doc(db, 'users', 'pjV'), { uid: 'pjV', email: 'pjV@x.id', role: 'staff', status: 'active', access: { projects: 'view' } });
        await setDoc(doc(db, 'projects', 'p_other'), { id: 'p_other', name: 'Radio', createdByUid: 'pjE' });
        await setDoc(doc(db, 'otJobs', 'j_other'), { id: 'j_other', category: 'Calibration', createdByUid: 'pjE' });
    });
    const PJE = as('pjE'), PJO = as('pjO'), PJV = as('pjV');
    await check('Projects: editor membuat project', setDoc(doc(PJE, 'projects', 'p1'), { id: 'p1', name: 'Camera AI', createdByUid: 'pjE' }), true);
    await check('Projects: tanpa nama DITOLAK', setDoc(doc(PJE, 'projects', 'p2'), { id: 'p2', name: '', createdByUid: 'pjE' }), false);
    await check('Projects: pembuat palsu DITOLAK', setDoc(doc(PJE, 'projects', 'p3'), { id: 'p3', name: 'x', createdByUid: 'someone' }), false);
    await check('Projects: own membuat miliknya', setDoc(doc(PJO, 'projects', 'p_own'), { id: 'p_own', name: 'RTK', createdByUid: 'pjO' }), true);
    await check('Projects: own mengubah miliknya', setDoc(doc(PJO, 'projects', 'p_own'), { id: 'p_own', name: 'RTK base', createdByUid: 'pjO' }), true);
    await check('Projects: own TIDAK bisa mengubah milik orang lain', setDoc(doc(PJO, 'projects', 'p_other'), { id: 'p_other', name: 'x', createdByUid: 'pjO' }), false);
    await check('Projects: own TIDAK bisa menghapus milik orang lain', deleteDoc(doc(PJO, 'projects', 'p_other')), false);
    await check('Projects: own membaca semua project', getDoc(doc(PJO, 'projects', 'p_other')), true);
    await check('Projects: view membaca', getDoc(doc(PJV, 'projects', 'p_other')), true);
    await check('Projects: view TIDAK bisa menulis', setDoc(doc(PJV, 'projects', 'p_v'), { id: 'p_v', name: 'x', createdByUid: 'pjV' }), false);
    await check('Projects: tanpa akses TIDAK bisa membaca', getDoc(doc(N, 'projects', 'p_other')), false);
    await check('Projects: editor mengubah milik orang lain', setDoc(doc(PJE, 'projects', 'p_own'), { id: 'p_own', name: 'RTK base', createdByUid: 'pjO' }), true);
    await check('Jobs: own mencatat job', setDoc(doc(PJO, 'otJobs', 'job_1'), { id: 'job_1', category: 'Calibration', createdByUid: 'pjO' }), true);
    await check('Jobs: tanpa kategori DITOLAK', setDoc(doc(PJO, 'otJobs', 'job_2'), { id: 'job_2', category: '', createdByUid: 'pjO' }), false);
    await check('Jobs: own TIDAK bisa mengubah job orang lain', setDoc(doc(PJO, 'otJobs', 'j_other'), { id: 'j_other', category: 'Meeting', createdByUid: 'pjO' }), false);
    await check('Jobs: editor menghapus job', deleteDoc(doc(PJE, 'otJobs', 'j_other')), true);
    await check('Foto project: own menyimpan', setDoc(doc(PJO, 'projectPhotos', 'p_own__p1'), { id: 'p_own__p1', ownerId: 'p_own', photo: 'sp:photos/projectPhotos/p_own__p1/a' }), true);
    await check('Foto project: view TIDAK bisa menyimpan', setDoc(doc(PJV, 'projectPhotos', 'ph2'), { id: 'ph2', photo: 'x' }), false);
    await check('Job Categories: editor projects menyimpan daftar', setDoc(doc(PJE, 'masterLists', 'jobCategory'), { id: 'jobCategory', values: ['Calibration'] }), true);
    await check('Project Types: editor projects menyimpan daftar', setDoc(doc(PJE, 'masterLists', 'projectType'), { id: 'projectType', values: ['Radio & Network'] }), true);
    await check('Project Types: own TIDAK bisa menyimpan daftar', setDoc(doc(PJO, 'masterLists', 'projectType'), { id: 'projectType', values: ['X'] }), false);
    await check('Project Types: view TIDAK bisa menyimpan daftar', setDoc(doc(PJV, 'masterLists', 'projectType'), { id: 'projectType', values: ['X'] }), false);
    await check('Departments: own TIDAK bisa menyimpan daftar', setDoc(doc(PJO, 'masterLists', 'department'), { id: 'department', values: ['Workshop'] }), false);
    await check('Riwayat: akun own projects boleh mencatat history', setDoc(doc(PJO, 'history', 'h_pj'), { id: 'h_pj', timestamp: Date.now(), action: 'create', unitId: '', unitName: '[Project] RTK', field: 'Project', before: '', after: 'x',
        actorUid: 'pjO', actorEmail: 'pjO@x.id', actorName: 'O', actorRole: 'staff' }), true);
    await check('Riwayat: akun view projects TIDAK boleh mencatat history', setDoc(doc(PJV, 'history', 'h_pv'), { id: 'h_pv', timestamp: Date.now(), action: 'create', unitId: '', unitName: 'x', field: '', before: '', after: '',
        actorUid: 'pjV', actorEmail: 'pjV@x.id', actorName: 'V', actorRole: 'staff' }), false);
    // 2.30.0: Tickets
    const otEvSeed = () => ({ at: 1, by: 'E', byUid: 'tkE', type: 'resolved', text: 'Antena diganti' });
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'tkE'), { uid: 'tkE', email: 'tkE@x.id', role: 'staff', status: 'active', access: { tickets: 'edit' } });
        await setDoc(doc(db, 'users', 'tkV'), { uid: 'tkV', email: 'tkV@x.id', role: 'staff', status: 'active', access: { tickets: 'view' } });
        await setDoc(doc(db, 'users', 'khl1'), { uid: 'khl1', email: 'khl1@x.id', role: 'khl', status: 'active', access: {} });
        await setDoc(doc(db, 'users', 'khl2'), { uid: 'khl2', email: 'khl2@x.id', displayName: 'Andi', role: 'khl', status: 'active', access: {} });
        await setDoc(doc(db, 'tickets', 'tk_res'), { id: 'tk_res', title: 'GPS', category: 'GPS', priority: 'high', status: 'resolved', reportedByUid: 'khl1', events: [otEvSeed()], resolution: 'fixed', resolvedAt: 1 });
        await setDoc(doc(db, 'tickets', 'tk_res2'), { id: 'tk_res2', title: 'GPS', category: 'GPS', priority: 'high', status: 'resolved', reportedByUid: 'khl1', events: [otEvSeed()], resolution: 'fixed', resolvedAt: 1 });
        await setDoc(doc(db, 'tickets', 'tk_res3'), { id: 'tk_res3', title: 'GPS', category: 'GPS', priority: 'high', status: 'resolved', reportedByUid: 'khl1', assigneeUid: 'tkE', events: [otEvSeed()], resolution: 'fixed', resolvedAt: 1 });
        await setDoc(doc(db, 'tickets', 'tk_other'), { id: 'tk_other', title: 'HT', category: 'Radio', priority: 'low', status: 'open', reportedByUid: 'someone', events: [] });
        await setDoc(doc(db, 'tickets', 'tk_cap'), { id: 'tk_cap', title: 'HT', category: 'Radio', priority: 'low', status: 'progress', reportedByUid: 'khl1',
            events: Array.from({ length: 300 }, (_, i) => ({ at: i + 1, by: 'E', byUid: 'tkE', type: 'comment', text: 'n' + i })) });
    });
    const TKE = as('tkE'), TKV = as('tkV'), TK1 = as('khl1'), TK2 = as('khl2');
    // As tickets.js writes them (saveTicket / _tkEvent); khl1 has no profile name, so it signs as the e-mail's local part.
    const tkEv = (type, o) => Object.assign({ at: Date.now(), by: 'khl1', byUid: 'khl1', type }, o);
    const ev0 = tkEv('created', { text: 'Medium priority' });
    const tkNew = o => Object.assign({ id: 'tk_n', no: 'TK-261120-0800AB', title: 'Display mati', category: 'Display', priority: 'medium', description: '', location: '', units: [], company: '',
        photoIds: [], status: 'open', reportedByUid: 'khl1', reportedBy: 'khl1', reportedByEmail: 'khl1@x.id', reportedAt: Date.now(), assigneeUid: '', assigneeName: '', jobIds: [],
        events: [ev0], updatedAt: Date.now(), lastActorUid: 'khl1' }, o);
    await check('Tickets: akun tanpa akses (KHL) membuat ticket miliknya', setDoc(doc(TK1, 'tickets', 'tk_n'), tkNew()), true);
    await check('Tickets: membuat atas nama orang lain DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_x'), tkNew({ id: 'tk_x', reportedByUid: 'tkE' })), false);
    await check('Tickets: membuat langsung resolved DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_y'), tkNew({ id: 'tk_y', status: 'resolved' })), false);
    await check('Tickets: prioritas tidak dikenal DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_z'), tkNew({ id: 'tk_z', priority: 'urgent' })), false);
    await check('Tickets: pelapor membaca miliknya', getDoc(doc(TK1, 'tickets', 'tk_n')), true);
    await check('Tickets: pelapor TIDAK membaca milik orang lain', getDoc(doc(TK1, 'tickets', 'tk_other')), false);
    await check('Tickets: pelapor query miliknya', getDocs(query(collection(TK1, 'tickets'), where('reportedByUid', '==', 'khl1'))), true);
    const ev1 = tkEv('comment', { text: 'Masih mati pagi ini' });
    await check('Tickets: pelapor menambah catatan', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1], updatedAt: Date.now(), lastActorUid: 'khl1' }), true);
    await check('Tickets: pelapor TIDAK bisa mengubah prioritas', updateDoc(doc(TK1, 'tickets', 'tk_n'), { priority: 'high' }), false);
    await check('Tickets: pelapor TIDAK bisa me-resolve sendiri', updateDoc(doc(TK1, 'tickets', 'tk_n'), { status: 'resolved' }), false);
    await check('Tickets: pelapor menutup ticket yang resolved', updateDoc(doc(TK1, 'tickets', 'tk_res'), { status: 'closed', closedAt: Date.now(), events: [otEvSeed(), tkEv('closed')], updatedAt: Date.now(), lastActorUid: 'khl1' }), true);
    // ---- 2.45.0 (S9): the reporter writes only as itself ----
    // A new ticket is a fresh one.
    await check('S9 Ticket baru: dengan resolvedAt DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s1'), tkNew({ id: 'tk_s1', resolvedAt: Date.now() })), false);
    await check('S9 Ticket baru: dengan resolution DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s2'), tkNew({ id: 'tk_s2', resolution: 'Selesai' })), false);
    await check('S9 Ticket baru: dengan PIC pilihan pelapor DITOLAK (push "assigned")', setDoc(doc(TK1, 'tickets', 'tk_s3'), tkNew({ id: 'tk_s3', assigneeUid: 'tkE', assigneeName: 'Lead OT' })), false);
    await check('S9 Ticket baru: closedAt DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s4'), tkNew({ id: 'tk_s4', closedAt: Date.now() })), false);
    await check('S9 Ticket baru: nama pelapor palsu DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s5'), tkNew({ id: 'tk_s5', reportedBy: 'General Manager' })), false);
    await check('S9 Ticket baru: e-mail pelapor palsu DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s6'), tkNew({ id: 'tk_s6', reportedByEmail: 'gm@x.id' })), false);
    await check('S9 Ticket baru: timeline palsu (resolved oleh tim OT) DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s7'), tkNew({ id: 'tk_s7', events: [tkEv('resolved', { by: 'Budi (OT)', byUid: 'tkE', text: 'Selesai' })] })), false);
    await check('S9 Ticket baru: event "created" atas nama orang lain DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s8'), tkNew({ id: 'tk_s8', events: [tkEv('created', { byUid: 'tkE' })] })), false);
    await check('S9 Ticket baru: dua event DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s9'), tkNew({ id: 'tk_s9', events: [ev0, tkEv('comment')] })), false);
    await check('S9 Ticket baru: reportedAt 60 hari lalu DITOLAK (langsung overdue)', setDoc(doc(TK1, 'tickets', 'tk_s10'), tkNew({ id: 'tk_s10', reportedAt: Date.now() - 60 * 86400000 })), false);
    await check('S9 Ticket baru: kolom asing (startedAt) DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_s11'), tkNew({ id: 'tk_s11', startedAt: Date.now() })), false);
    await check('S9 Ticket baru: dari job (satu jobId) diterima', setDoc(doc(TK1, 'tickets', 'tk_s12'), tkNew({ id: 'tk_s12', jobIds: ['job_1'] })), true);
    await check('S9 Ticket baru: terkirim dari antrean offline (2 hari lalu) diterima', setDoc(doc(TK1, 'tickets', 'tk_s13'), tkNew({ id: 'tk_s13', reportedAt: Date.now() - 2 * 86400000 })), true);
    const evA = { at: Date.now(), by: 'Andi', byUid: 'khl2', type: 'created', text: 'High priority' };
    await check('S9 Ticket baru: akun dengan nama profil menandatangani dengan nama itu', setDoc(doc(TK2, 'tickets', 'tk_a1'), tkNew({ id: 'tk_a1', reportedByUid: 'khl2', reportedBy: 'Andi', reportedByEmail: 'khl2@x.id', lastActorUid: 'khl2', events: [evA] })), true);
    await check('S9 Ticket baru: akun dengan nama profil memakai nama lain DITOLAK', setDoc(doc(TK2, 'tickets', 'tk_a2'), tkNew({ id: 'tk_a2', reportedByUid: 'khl2', reportedBy: 'khl2', reportedByEmail: 'khl2@x.id', lastActorUid: 'khl2', events: [evA] })), false);
    await check('S9 Tim OT: tetap bebas membuat ticket dengan PIC', setDoc(doc(TKE, 'tickets', 'tk_h1'), tkNew({ id: 'tk_h1', reportedByUid: 'tkE', reportedBy: 'X', assigneeUid: 'tkE', assigneeName: 'E', events: [] })), true);
    await check('S10 Ticket: reportedAt berupa map DITOLAK (juga untuk tim OT)', setDoc(doc(TKE, 'tickets', 'tk_h2'), tkNew({ id: 'tk_h2', reportedByUid: 'tkE', reportedBy: 'X', reportedAt: { toString: 'x' }, events: [] })), false);
    await check('S10 Ticket: updatedAt berupa map DITOLAK', updateDoc(doc(TKE, 'tickets', 'tk_h1'), { updatedAt: { toString: 'x' } }), false);
    await check('S10 Ticket: resolvedAt null (dibuka lagi) tetap boleh', updateDoc(doc(TKE, 'tickets', 'tk_h1'), { resolvedAt: null, updatedAt: Date.now() }), true);
    // The reporter adds exactly one event of its own at the end.
    const ev2 = tkEv('comment', { text: 'Sudah dicek ulang' });
    await check('S9 Pelapor: menghapus timeline DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: mengganti event lama DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [{ ...ev0, text: 'High priority' }, ev1, ev2], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: menyisipkan event di tengah DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev2, ev1], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: dua event sekaligus DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, ev2, tkEv('comment')], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: event atas nama tim OT DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, tkEv('comment', { by: 'Budi (OT)', byUid: 'tkE' })], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: nama palsu pada event-nya sendiri DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, tkEv('comment', { by: 'Budi (OT)' })], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: event "resolved" DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, tkEv('resolved')], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: mengisi resolvedAt DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, ev2], resolvedAt: Date.now(), updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: mengubah photoIds DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, ev2], photoIds: ['tk_other__p1'], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: lastActorUid orang lain DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, ev2], updatedAt: Date.now(), lastActorUid: 'tkE' }), false);
    await check('S9 Pelapor: catatan berikutnya diterima', updateDoc(doc(TK1, 'tickets', 'tk_n'), { events: [ev0, ev1, ev2], updatedAt: Date.now(), lastActorUid: 'khl1' }), true);
    await check('S9 Pelapor: menutup tanpa event "closed" DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_res2'), { status: 'closed', closedAt: Date.now(), events: [otEvSeed(), tkEv('comment')], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    // Reopen: resolvedAt goes.
    await check('S9 Pelapor: "Not fixed — reopen" yang menyimpan resolvedAt DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_res2'), { status: 'open', closedAt: null, events: [otEvSeed(), tkEv('reopen', { text: 'Masih mati' })], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('S9 Pelapor: "Not fixed — reopen" menghapus resolvedAt', updateDoc(doc(TK1, 'tickets', 'tk_res2'), { status: 'open', closedAt: null, resolvedAt: null, events: [otEvSeed(), tkEv('reopen', { text: 'Masih mati' })], updatedAt: Date.now(), lastActorUid: 'khl1' }), true);
    // 2.48.0: with a PIC the reporter reopens it to Assigned; without one, Assigned is refused.
    await check('2.48.0 Pelapor: reopen ke Assigned tanpa PIC DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_res2'), { status: 'assigned', closedAt: null, resolvedAt: null, events: [otEvSeed(), tkEv('reopen', { text: 'Masih mati' }), tkEv('reopen', { text: 'lagi' })].slice(0, 2), updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    await check('2.48.0 Pelapor: reopen ke Assigned (ada PIC) diterima', updateDoc(doc(TK1, 'tickets', 'tk_res3'), { status: 'assigned', closedAt: null, resolvedAt: null, events: [otEvSeed(), tkEv('reopen', { text: 'Masih mati' })], updatedAt: Date.now(), lastActorUid: 'khl1' }), true);
    await check('S9 Pelapor: "reopen" pada ticket yang belum resolved DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_s12'), { status: 'open', resolvedAt: null, events: [ev0, tkEv('reopen')], updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    // At the 300 cap the app drops the oldest event.
    const capEvs = Array.from({ length: 300 }, (_, i) => ({ at: i + 1, by: 'E', byUid: 'tkE', type: 'comment', text: 'n' + i }));
    const capNow = capEvs.slice(1).concat([tkEv('comment', { text: 'cap' })]);
    await check('S9 Pelapor: di batas 300 event, yang terlama tergeser — diterima', updateDoc(doc(TK1, 'tickets', 'tk_cap'), { events: capNow, updatedAt: Date.now(), lastActorUid: 'khl1' }), true);
    await check('S9 Pelapor: di batas 300 event, membuang event di tengah DITOLAK', updateDoc(doc(TK1, 'tickets', 'tk_cap'), { events: capNow.slice(0, 150).concat(capNow.slice(151), [tkEv('comment')]), updatedAt: Date.now(), lastActorUid: 'khl1' }), false);
    // The OT team is unaffected.
    await check('S9 Tim OT: tetap bisa menulis timeline dan resolvedAt', updateDoc(doc(TKE, 'tickets', 'tk_other'), { events: [{ at: 1, by: 'E', byUid: 'tkE', type: 'resolved' }], status: 'resolved', resolvedAt: Date.now() }), true);
    await check('Tickets: view membaca semua', getDoc(doc(TKV, 'tickets', 'tk_other')), true);
    await check('Tickets: view TIDAK bisa mengubah', updateDoc(doc(TKV, 'tickets', 'tk_other'), { status: 'assigned' }), false);
    await check('Tickets: tim OT menugaskan & mengerjakan', updateDoc(doc(TKE, 'tickets', 'tk_other'), { status: 'progress', assigneeUid: 'tkE' }), true);
    await check('Tickets: pelapor TIDAK bisa menghapus', deleteDoc(doc(TK1, 'tickets', 'tk_n')), false);
    await check('Ticket staff: tim OT menulis kartunya sendiri', setDoc(doc(TKE, 'ticketStaff', 'tkE'), { uid: 'tkE', name: 'E', email: 'tkE@x.id', updatedAt: 1 }), true);
    await check('Ticket staff: kartu orang lain DITOLAK', setDoc(doc(TKE, 'ticketStaff', 'tkV'), { uid: 'tkV', name: 'V' }), false);
    await check('Ticket staff: pelapor TIDAK bisa membaca', getDoc(doc(TK1, 'ticketStaff', 'tkE')), false);
    await check('Foto ticket: pelapor menyimpan untuk ticket miliknya', setDoc(doc(TK1, 'ticketPhotos', 'tk_n__p1'), { id: 'tk_n__p1', ownerId: 'tk_n', photo: 'sp:photos/ticketPhotos/tk_n__p1/a' }), true);
    await check('Foto ticket: pelapor TIDAK untuk ticket orang lain', setDoc(doc(TK1, 'ticketPhotos', 'tk_other__p1'), { id: 'tk_other__p1', ownerId: 'tk_other', photo: 'sp:photos/ticketPhotos/tk_other__p1/a' }), false);
    await check('Foto ticket: pelapor membaca foto ticket miliknya', getDoc(doc(TK1, 'ticketPhotos', 'tk_n__p1')), true);
    await check('Ticket Categories: tim OT menyimpan daftar', setDoc(doc(TKE, 'masterLists', 'ticketCategory'), { id: 'ticketCategory', values: ['GPS'] }), true);
    // 2.27.0: satuan barang Purchase Request
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'prE'), { uid: 'prE', email: 'prE@x.id', role: 'staff', status: 'active', access: { purchase: 'edit' } });
        await setDoc(doc(db, 'users', 'prOwn'), { uid: 'prOwn', email: 'prOwn@x.id', role: 'staff', status: 'active', access: { purchase: 'own' } });
    });
    await check('Item Units: editor purchase menyimpan daftar', setDoc(doc(as('prE'), 'masterLists', 'uom'), { id: 'uom', values: ['pcs', 'drum'] }), true);
    await check('Item Units: akun purchase own TIDAK bisa menyimpan', setDoc(doc(as('prOwn'), 'masterLists', 'uom'), { id: 'uom', values: ['x'] }), false);
    await check('Item Units: editor warehouse TIDAK bisa menyimpan', setDoc(doc(as('wh'), 'masterLists', 'uom'), { id: 'uom', values: ['x'] }), false);

    // ---- 2.43.0: audit keamanan Fase 1 ----
    // (a) Foto purchase / project / ticket: akun 'own' hanya menyentuh foto record miliknya.
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'purchasePhotos', 'pr_other__p1'), { id: 'pr_other__p1', ownerId: 'pr_other', photo: 'sp:photos/purchasePhotos/pr_other__p1/a' });
        await setDoc(doc(db, 'purchasePhotos', 'pr_sub__p9'), { id: 'pr_sub__p9', ownerId: 'pr_sub', photo: 'sp:photos/purchasePhotos/pr_sub__p9/a' });
        await setDoc(doc(db, 'purchasePhotos', 'pr_sub__rc1__p1'), { id: 'pr_sub__rc1__p1', ownerId: 'pr_sub__rc1', photo: 'sp:photos/purchasePhotos/pr_sub__rc1__p1/a' });
        await setDoc(doc(db, 'purchasePhotos', 'pr_gone__p1'), { id: 'pr_gone__p1', ownerId: 'pr_gone', photo: 'sp:photos/purchasePhotos/pr_gone__p1/a' });
        await setDoc(doc(db, 'purchaseRequests', 'pr_mine2'), { id: 'pr_mine2', title: 'x', status: 'draft', createdByUid: 'prO' });
        await setDoc(doc(db, 'projects', 'pj_other'), { id: 'pj_other', name: 'Radio', createdByUid: 'pjE' });
        await setDoc(doc(db, 'otJobs', 'job_mine'), { id: 'job_mine', category: 'Calibration', createdByUid: 'pjO' });
        await setDoc(doc(db, 'otJobs', 'job_other'), { id: 'job_other', category: 'Calibration', createdByUid: 'pjE' });
        await setDoc(doc(db, 'projects', 'job_other'), { id: 'job_other', name: 'Look-alike', createdByUid: 'pjO' });
        await setDoc(doc(db, 'projectPhotos', 'pj_other__p1'), { id: 'pj_other__p1', ownerId: 'pj_other', photo: 'sp:photos/projectPhotos/pj_other__p1/a' });
        await setDoc(doc(db, 'projectPhotos', 'job_other__p1'), { id: 'job_other__p1', ownerId: 'job_other', photo: 'sp:photos/projectPhotos/job_other__p1/a' });
        await setDoc(doc(db, 'ticketPhotos', 'tk_other__p1'), { id: 'tk_other__p1', ownerId: 'tk_other', photo: 'sp:photos/ticketPhotos/tk_other__p1/a' });
    });
    const PO2 = as('prO');
    const prPh = (id, o) => Object.assign({ id, ownerId: id.split('__p')[0], photo: 'sp:photos/purchasePhotos/' + id + '/a' }, o);
    await check('F1 PR foto: own membaca foto request miliknya', getDoc(doc(PO2, 'purchasePhotos', 'pr_sub__p9')), true);
    await check('F1 PR foto: own membaca foto receipt request miliknya', getDoc(doc(PO2, 'purchasePhotos', 'pr_sub__rc1__p1')), true);
    await check('F1 PR foto: own TIDAK membaca foto request orang lain', getDoc(doc(PO2, 'purchasePhotos', 'pr_other__p1')), false);
    await check('F1 PR foto: own TIDAK menimpa foto request orang lain', setDoc(doc(PO2, 'purchasePhotos', 'pr_other__p1'), prPh('pr_other__p1')), false);
    await check('F1 PR foto: own TIDAK menghapus foto request orang lain', deleteDoc(doc(PO2, 'purchasePhotos', 'pr_other__p1')), false);
    await check('F1 PR foto: own TIDAK menambah foto ke request orang lain', setDoc(doc(PO2, 'purchasePhotos', 'pr_other__p7'), prPh('pr_other__p7')), false);
    await check('F1 PR foto: own TIDAK memakai ownerId request lain', setDoc(doc(PO2, 'purchasePhotos', 'pr_mine2__p7'), prPh('pr_mine2__p7', { ownerId: 'pr_other' })), false);
    await check('F1 PR foto: own menyimpan foto Storage di foldernya sendiri', setDoc(doc(PO2, 'purchasePhotos', 'pr_mine2__p8'), prPh('pr_mine2__p8')), true);
    await check('F1 PR foto: own menghapus foto request miliknya', deleteDoc(doc(PO2, 'purchasePhotos', 'pr_mine2__p8')), true);
    await check('F1 PR foto: own merapikan foto request yang sudah dihapus', deleteDoc(doc(PO2, 'purchasePhotos', 'pr_gone__p1')), true);
    await check('F1 PR foto: own membuka foto yang belum ada (tanpa error)', getDoc(doc(PO2, 'purchasePhotos', 'pr_other__p404')), true);
    await check('F1 PR foto: editor tetap mengelola foto siapa pun', setDoc(doc(as('prE'), 'purchasePhotos', 'pr_other__p1'), prPh('pr_other__p1')), true);
    // Bukti penerimaan dan foto request yang sudah diproses tidak bisa diganti pemohon.
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'purchaseRequests', 'pr_po'), { id: 'pr_po', title: 'x', status: 'po', createdByUid: 'prO' });
        await setDoc(doc(db, 'purchasePhotos', 'pr_po__p1'), { id: 'pr_po__p1', ownerId: 'pr_po', photo: 'sp:photos/purchasePhotos/pr_po__p1/a' });
        await setDoc(doc(db, 'purchasePhotos', 'pr_po__rc1__p1'), { id: 'pr_po__rc1__p1', ownerId: 'pr_po__rc1', photo: 'sp:photos/purchasePhotos/pr_po__rc1__p1/a' });
    });
    await check('F1 PR foto: own TIDAK menimpa foto receipt request miliknya', setDoc(doc(PO2, 'purchasePhotos', 'pr_po__rc1__p1'), prPh('pr_po__rc1__p1', { ownerId: 'pr_po__rc1' })), false);
    await check('F1 PR foto: own TIDAK menghapus foto receipt request miliknya', deleteDoc(doc(PO2, 'purchasePhotos', 'pr_po__rc1__p1')), false);
    await check('F1 PR foto: own TIDAK menghapus foto request yang sudah PO', deleteDoc(doc(PO2, 'purchasePhotos', 'pr_po__p1')), false);
    await check('F1 PR foto: own TIDAK menambah foto ke request yang sudah PO', setDoc(doc(PO2, 'purchasePhotos', 'pr_po__p2'), prPh('pr_po__p2')), false);
    await check('F1 PR foto: own tetap membaca foto receipt request miliknya', getDoc(doc(PO2, 'purchasePhotos', 'pr_po__rc1__p1')), true);
    await check('F1 PR foto: editor mencatat foto receipt', setDoc(doc(as('prE'), 'purchasePhotos', 'pr_po__rc2__p1'), prPh('pr_po__rc2__p1', { ownerId: 'pr_po__rc2' })), true);
    // 2.43.2: foto yang masih menunggu di HP pemohon tetap bisa diselesaikan setelah request di-approve.
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'purchasePhotos', 'pr_po__p7'), { id: 'pr_po__p7', ownerId: 'pr_po', photo: 'pending:abc123', updatedAt: 1 }));
    await check('F1 PR foto: pemohon menyelesaikan foto yang menunggu (request sudah PO)', updateDoc(doc(PO2, 'purchasePhotos', 'pr_po__p7'), { photo: 'sp:photos/purchasePhotos/pr_po__p7/x1', updatedAt: 2 }), true);
    await check('F1 PR foto: setelah selesai TIDAK bisa diganti lagi', updateDoc(doc(PO2, 'purchasePhotos', 'pr_po__p7'), { photo: 'sp:photos/purchasePhotos/pr_po__p7/x2', updatedAt: 3 }), false);
    await env.withSecurityRulesDisabled(ctx => setDoc(doc(ctx.firestore(), 'purchasePhotos', 'pr_po__p8'), { id: 'pr_po__p8', ownerId: 'pr_po', photo: 'pending:abc124', updatedAt: 1 }));
    await check('F1 PR foto: menyelesaikan sambil mengubah field lain DITOLAK', updateDoc(doc(PO2, 'purchasePhotos', 'pr_po__p8'), { photo: 'sp:photos/purchasePhotos/pr_po__p8/x1', ownerId: 'pr_po', note: 'x', updatedAt: 2 }), false);
    await check('F1 PR foto: menyelesaikan ke folder lain DITOLAK', updateDoc(doc(PO2, 'purchasePhotos', 'pr_po__p8'), { photo: 'sp:photos/purchasePhotos/pr_po__p1/a', updatedAt: 2 }), false);
    // 2.43.2: id record baru berbentuk seperti buatan aplikasi.
    await check('F1 id: job dengan id seperti project DITOLAK', setDoc(doc(PJO, 'otJobs', 'pj_other'), { id: 'pj_other', category: 'Calibration', createdByUid: 'pjO' }), false);
    await check('F1 id: project dengan id seperti job DITOLAK', setDoc(doc(PJO, 'projects', 'job_mine'), { id: 'job_mine', name: 'x', createdByUid: 'pjO' }), false);
    await check('F1 id: request dengan "__" (seperti receipt) DITOLAK', setDoc(doc(PO2, 'purchaseRequests', 'pr_po__rc1'), { id: 'pr_po__rc1', title: 'y', status: 'draft', createdByUid: 'prO', receipts: [] }), false);
    await check('F1 id: ticket dengan "__" DITOLAK', setDoc(doc(TK1, 'tickets', 'tk_other__x'), { id: 'tk_other__x', title: 'x', category: 'GPS', priority: 'low', status: 'open', reportedByUid: 'khl1', events: [] }), false);
    await check('F1 id: project baru berbentuk pj_… diterima', setDoc(doc(PJO, 'projects', 'pj_new1'), { id: 'pj_new1', name: 'x', createdByUid: 'pjO' }), true);
    await check('F1 id: job baru berbentuk job_… diterima', setDoc(doc(PJO, 'otJobs', 'job_new1'), { id: 'job_new1', category: 'Calibration', createdByUid: 'pjO' }), true);

    // ---- 2.44.0: 3D Models ----
    await env.withSecurityRulesDisabled(async ctx => {
        const db = ctx.firestore();
        await setDoc(doc(db, 'users', 'm3E'), { uid: 'm3E', email: 'm3E@x.id', role: 'staff', status: 'active', access: { models3d: 'edit' } });
    });
    const M3E = as('m3E');
    const m3 = (id, o) => Object.assign({ id, name: 'Harrell Series 50', kind: 'glb', category: 'Implement', description: '',
        file: { path: `models3d/${id}/rake.glb`, name: 'rake.glb', size: 1000, contentType: 'model/gltf-binary' }, thumb: '',
        implements: ['Rock Rake'], unitModels: [], parts: { 'n0_1': { itemNo: 'F1', partNumber: '85-566-50', name: 'Main Tool Bar', qty: 1, note: '' } },
        createdByUid: 'm3E', createdAt: 1, updatedAt: 1 }, o);
    await check('3D: editor menambah model GLB', setDoc(doc(M3E, 'models3d', 'm3_a1'), m3('m3_a1')), true);
    await check('3D: editor menambah studio HTML', setDoc(doc(M3E, 'models3d', 'm3_a2'), m3('m3_a2', { kind: 'studio', file: { path: 'models3d/m3_a2/studio.html', name: 'studio.html', size: 9, contentType: 'text/plain' } })), true);
    await check('3D: semua akun aktif membaca', getDoc(doc(as('nobody'), 'models3d', 'm3_a1')), true);
    await check('3D: akun tanpa akses edit TIDAK bisa menambah', setDoc(doc(as('nobody'), 'models3d', 'm3_a3'), m3('m3_a3')), false);
    await check('3D: path file di luar folder model DITOLAK', setDoc(doc(M3E, 'models3d', 'm3_a4'), m3('m3_a4', { file: { path: 'learning/f1/book.pdf', name: 'x' } })), false);
    await check('3D: path file model lain DITOLAK', setDoc(doc(M3E, 'models3d', 'm3_a4'), m3('m3_a4', { file: { path: 'models3d/m3_a1/rake.glb', name: 'x' } })), false);
    await check('3D: jenis tidak dikenal DITOLAK', setDoc(doc(M3E, 'models3d', 'm3_a4'), m3('m3_a4', { kind: 'exe' })), false);
    await check('3D: id bentuk lain DITOLAK', setDoc(doc(M3E, 'models3d', 'x1'), m3('x1', { file: { path: 'models3d/x1/a.glb' } })), false);
    await check('3D: gambar kartu di tempat lain DITOLAK', setDoc(doc(M3E, 'models3d', 'm3_a4'), m3('m3_a4', { thumb: 'photos/x/y' })), false);
    await check('3D: akun tanpa akses edit TIDAK bisa menghapus', deleteDoc(doc(as('nobody'), 'models3d', 'm3_a1')), false);
    await check('3D: editor menghapus', deleteDoc(doc(M3E, 'models3d', 'm3_a2')), true);
    await check('3D: owner selalu bisa', setDoc(doc(O, 'models3d', 'm3_a5'), m3('m3_a5')), true);
    // (b) Isi foto tidak boleh menunjuk ke file lain di bucket.
    await check('F1 path: ref ke Learning DITOLAK', setDoc(doc(PO2, 'purchasePhotos', 'pr_mine2__p6'), prPh('pr_mine2__p6', { photo: 'sp:learning/f1/book.pdf' })), false);
    await check('F1 path: ref ke folder foto lain DITOLAK', setDoc(doc(PO2, 'purchasePhotos', 'pr_mine2__p6'), prPh('pr_mine2__p6', { photo: 'sp:photos/purchasePhotos/pr_other__p1/a' })), false);
    await check('F1 path: editor pun TIDAK bisa menunjuk file lain', setDoc(doc(as('prE'), 'purchasePhotos', 'pr_other__p5'), prPh('pr_other__p5', { photo: 'sp:backups/2026-11-10/users.json.gz' })), false);
    await check('F1 path: naik folder (..) DITOLAK', setDoc(doc(as('prE'), 'purchasePhotos', 'pr_other__p5'), prPh('pr_other__p5', { photo: 'sp:photos/purchasePhotos/pr_other__p5/../../../learning/x' })), false);
    await check('F1 path: awalan lain di depan DITOLAK', setDoc(doc(as('prE'), 'purchasePhotos', 'pr_other__p5'), prPh('pr_other__p5', { photo: 'xsp:photos/purchasePhotos/pr_other__p5/a' })), false);
    await check('F1 path: id dokumen aneh DITOLAK', setDoc(doc(as('prE'), 'purchasePhotos', 'pr_other.x'), { id: 'pr_other.x', ownerId: 'pr_other', photo: 'data:image/jpeg;base64,AA' }), false);
    await check('F1 path: foto inline tetap diterima', setDoc(doc(PO2, 'purchasePhotos', 'pr_mine2__p5'), prPh('pr_mine2__p5', { photo: 'data:image/jpeg;base64,AA' })), true);
    await check('F1 path: token outbox tetap diterima', setDoc(doc(PO2, 'purchasePhotos', 'pr_mine2__p4'), prPh('pr_mine2__p4', { photo: 'pending:mi3k2abc9z' })), true);
    // projects / jobs
    const pjPh = (id, o) => Object.assign({ id, ownerId: id.split('__p')[0], photo: 'sp:photos/projectPhotos/' + id + '/a' }, o);
    await check('F1 Foto project: own TIDAK menimpa foto project orang lain', setDoc(doc(PJO, 'projectPhotos', 'pj_other__p1'), pjPh('pj_other__p1')), false);
    await check('F1 Foto project: own TIDAK menghapus foto project orang lain', deleteDoc(doc(PJO, 'projectPhotos', 'pj_other__p1')), false);
    await check('F1 Foto job: own TIDAK menimpa foto job orang lain', setDoc(doc(PJO, 'projectPhotos', 'job_other__p1'), pjPh('job_other__p1')), false);
    await check('F1 Foto job: own TIDAK menghapus foto job orang lain (meski punya project bernama sama)', deleteDoc(doc(PJO, 'projectPhotos', 'job_other__p1')), false);
    await check('F1 Foto job: own menyimpan foto job miliknya', setDoc(doc(PJO, 'projectPhotos', 'job_mine__p1'), pjPh('job_mine__p1')), true);
    await check('F1 Foto job: own menghapus foto job miliknya', deleteDoc(doc(PJO, 'projectPhotos', 'job_mine__p1')), true);
    await check('F1 Foto project: own tetap membaca semua (seperti project-nya)', getDoc(doc(PJO, 'projectPhotos', 'pj_other__p1')), true);
    await check('F1 Foto project: editor menimpa foto siapa pun', setDoc(doc(PJE, 'projectPhotos', 'job_mine__p2'), pjPh('job_mine__p2')), true);
    // tickets
    const tkPh = (id, o) => Object.assign({ id, ownerId: id.split('__p')[0], photo: 'sp:photos/ticketPhotos/' + id + '/a' }, o);
    await check('F1 Foto ticket: ticket karangan (tidak ada) DITOLAK', setDoc(doc(TK1, 'ticketPhotos', 'tk_ghost__p1'), tkPh('tk_ghost__p1')), false);
    await check('F1 Foto ticket: TIDAK menimpa foto ticket orang lain lewat ownerId palsu', setDoc(doc(TK1, 'ticketPhotos', 'tk_other__p1'), tkPh('tk_other__p1', { ownerId: 'tk_n' })), false);
    await check('F1 Foto ticket: TIDAK memindahkan foto ke ticket sendiri', updateDoc(doc(TK1, 'ticketPhotos', 'tk_other__p1'), { ownerId: 'tk_n' }), false);
    await check('F1 Foto ticket: pelapor TIDAK membaca foto ticket orang lain', getDoc(doc(TK1, 'ticketPhotos', 'tk_other__p1')), false);
    await check('F1 Foto ticket: pelapor memperbarui fotonya (outbox)', updateDoc(doc(TK1, 'ticketPhotos', 'tk_n__p1'), { photo: 'sp:photos/ticketPhotos/tk_n__p1/b', updatedAt: 5 }), true);
    await check('F1 Foto ticket: tim OT menyimpan foto ticket mana pun', setDoc(doc(TKE, 'ticketPhotos', 'tk_other__p2'), tkPh('tk_other__p2')), true);
    // (c) Nilai yang masuk ke class HTML hanya nilai yang dikenal.
    await check('F1 RAG: nilai dikenal diterima', setDoc(doc(PJO, 'projects', 'p_own'), { id: 'p_own', name: 'RTK', createdByUid: 'pjO', ragOverride: 'red' }), true);
    await check('F1 RAG: nilai berisi markup DITOLAK', setDoc(doc(PJO, 'projects', 'p_own'), { id: 'p_own', name: 'RTK', createdByUid: 'pjO', ragOverride: 'x"><img src=x onerror=alert(1)>' }), false);
    await check('F1 RAG: editor pun DITOLAK', setDoc(doc(PJE, 'projects', 'p1'), { id: 'p1', name: 'Camera AI', createdByUid: 'pjE', ragOverride: 'evil' }), false);
    await check('F1 Learning: format dikenal diterima', setDoc(doc(O, 'learningItems', 'lc_f1'), { id: 'lc_f1', title: 'Book', source: 'upload', file: { id: 'f1', format: 'epub', name: 'b.epub' } }), true);
    await check('F1 Learning: data lama tanpa format diterima', setDoc(doc(O, 'learningItems', 'lc_f2'), { id: 'lc_f2', title: 'Old', source: 'upload', file: { id: 'f2', name: 'a.pdf' } }), true);
    await check('F1 Learning: format berisi markup DITOLAK', setDoc(doc(O, 'learningItems', 'lc_f3'), { id: 'lc_f3', title: 'X', source: 'upload', file: { id: 'f3', format: 'pdf x" onmouseover="alert(1)' } }), false);
    await check('F1 Purchase own: request dengan receipts palsu DITOLAK', setDoc(doc(PO2, 'purchaseRequests', 'pr_o9'), { id: 'pr_o9', title: 'y', status: 'submitted', createdByUid: 'prO', receipts: [{ id: 'r', items: [{ itemId: 'i', qty: '<img src=x onerror=alert(1)>' }] }] }), false);
    await check('F1 Purchase own: request baru dengan receipts kosong diterima', setDoc(doc(PO2, 'purchaseRequests', 'pr_o8'), { id: 'pr_o8', title: 'y', status: 'draft', createdByUid: 'prO', receipts: [] }), true);

    await env.cleanup();
    let pass = 0;
    T.forEach(x => { if (x.pass) pass++; else console.log('FAIL', x.name, '\n   ', x.err || ''); });
    console.log(`${pass}/${T.length} lulus`);
    process.exit(pass === T.length ? 0 : 1);
})().catch(e => { console.error(e); process.exit(1); });
