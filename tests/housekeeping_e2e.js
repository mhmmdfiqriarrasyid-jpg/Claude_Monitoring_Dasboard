// 2.19.0 — functions/housekeeping.js against the Firestore + Storage emulators
// (firebase-admin from functions/node_modules). Not part of npm test:
//   npx firebase emulators:exec --only firestore,storage --project demo-ot "node tests/housekeeping_e2e.js"
process.env.FIRESTORE_EMULATOR_HOST = process.env.FIRESTORE_EMULATOR_HOST || '127.0.0.1:8181';
process.env.FIREBASE_STORAGE_EMULATOR_HOST = process.env.FIREBASE_STORAGE_EMULATOR_HOST || '127.0.0.1:9199';
const path = require('path');
const admin = require(path.join(__dirname, '..', 'functions', 'node_modules', 'firebase-admin'));
const { housekeepingRun } = require('../functions/housekeeping');
admin.initializeApp({ projectId: 'demo-ot', storageBucket: 'demo-ot.appspot.com' });
const db = admin.firestore(), bucket = admin.storage().bucket();
const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
(async () => {
    const now = new Date(2026, 10, 3, 3, 0);
    const day = 86400000;
    const old1 = new Date(2024, 0, 10).getTime(), old2 = new Date(2024, 0, 20).getTime(), old3 = new Date(2024, 1, 5).getTime();
    const recent = now.getTime() - 100 * day;
    await Promise.all([
        db.doc('history/h1').set({ id: 'h1', timestamp: old1, action: 'update' }),
        db.doc('history/h2').set({ id: 'h2', timestamp: old2, action: 'create' }),
        db.doc('history/h3').set({ id: 'h3', timestamp: old3, action: 'delete' }),
        db.doc('history/h4').set({ id: 'h4', timestamp: recent, action: 'update' }),
        db.doc('clientErrors/e1').set({ message: 'old', at: now.getTime() - 40 * day }),
        db.doc('clientErrors/e2').set({ message: 'new', at: now.getTime() - 2 * day }),
        // 2.52.1: day counters of the error log, and sign-ups nobody acted on
        db.doc('errorQuota/u_1').set({ count: 3, last: 'e9', day: Math.floor(now.getTime() / day) - 10 }),
        db.doc('errorQuota/u_2').set({ count: 1, last: 'e8', day: Math.floor(now.getTime() / day) }),
        db.doc('users/pOld').set({ uid: 'pOld', status: 'pending', role: 'viewer', createdAt: now.getTime() - 31 * day }),
        db.doc('users/pGoneAuth').set({ uid: 'pGoneAuth', status: 'pending', role: 'viewer', createdAt: now.getTime() - 40 * day }),
        db.doc('users/pFail').set({ uid: 'pFail', status: 'pending', role: 'viewer', createdAt: now.getTime() - 40 * day }),
        db.doc('users/pNew').set({ uid: 'pNew', status: 'pending', role: 'viewer', createdAt: now.getTime() - 5 * day }),
        db.doc('users/pNoDate').set({ uid: 'pNoDate', status: 'pending', role: 'viewer' }),
        db.doc('users/aOld').set({ uid: 'aOld', status: 'active', role: 'staff', createdAt: now.getTime() - 400 * day })
    ]);
    const authDeleted = [];
    const fakeAuth = { async deleteUser(uid) {
        if (uid === 'pGoneAuth') { const e = new Error('gone'); e.code = 'auth/user-not-found'; throw e; }
        if (uid === 'pFail') throw new Error('network');
        authDeleted.push(uid);
    } };
    // a month file that already exists keeps its rows
    await bucket.file('archives/history/2024-01.json').save(JSON.stringify([{ id: 'h0', timestamp: new Date(2024, 0, 2).getTime() }]), { contentType: 'application/json' });
    const r = await housekeepingRun(db, bucket, now, fakeAuth);
    t('ringkasan', r.reason, 'errors -1, history archived 3, pending removed 2');
    t('penghitung error lama dihapus, hari ini tetap', (await db.collection('errorQuota').get()).docs.map(d => d.id), ['u_2']);
    t('akun sign-in pendaftar > 30 hari dihapus', authDeleted, ['pOld']);
    t('pendaftar baru, tanpa tanggal, gagal hapus, dan akun aktif tetap',
        (await db.collection('users').get()).docs.map(d => d.id).sort(), ['aOld', 'pFail', 'pNew', 'pNoDate']);
    const ml = (await db.collection('mailLog').where('kind', '==', 'pendingExpired').get()).docs.map(d => d.data());
    t('dicatat di mailLog', ml.map(m => [m.items, m.uids.slice().sort()]), [[2, ['pGoneAuth', 'pOld']]]);
    const left = (await db.collection('history').get()).docs.map(d => d.id).sort();
    t('history baru tetap di Firestore, lama dipindah', left, ['h4']);
    const jan = JSON.parse((await bucket.file('archives/history/2024-01.json').download())[0].toString());
    t('file Januari: isi lama + baru, urut waktu', jan.map(x => x.id), ['h0', 'h1', 'h2']);
    const feb = JSON.parse((await bucket.file('archives/history/2024-02.json').download())[0].toString());
    t('file Februari', feb.map(x => x.id), ['h3']);
    t('error log > 30 hari dihapus', (await db.collection('clientErrors').get()).docs.map(d => d.id), ['e2']);
    const again = await housekeepingRun(db, bucket, now);
    t('dijalankan lagi: tidak ada yang dobel', [again.reason, JSON.parse((await bucket.file('archives/history/2024-01.json').download())[0].toString()).length], ['errors -0, history archived 0, pending removed 0', 3]);
    // 2.52.1: a month file that exists but cannot be read is left alone —
    // not overwritten, and its rows stay in Firestore for the next run.
    const bad = '{"broken": tr';
    await bucket.file('archives/history/2024-03.json').save(bad, { contentType: 'application/json' });
    await db.doc('history/h5').set({ id: 'h5', timestamp: new Date(2024, 2, 7).getTime(), action: 'update' });
    const r3 = await housekeepingRun(db, bucket, now);
    t('arsip rusak: dilaporkan', r3.reason, 'errors -0, history archived 0, pending removed 0, archive unreadable (left for next run): 2024-03');
    t('arsip rusak: file tidak ditimpa', (await bucket.file('archives/history/2024-03.json').download())[0].toString(), bad);
    t('arsip rusak: baris tetap di Firestore', (await db.doc('history/h5').get()).exists, true);
    let pass = 0;
    T.forEach(x => { if (x.pass) pass++; console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}${x.pass ? '' : `\n        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`}`); });
    console.log(`\n${pass}/${T.length} lulus`);
    process.exit(pass === T.length ? 0 : 1);
})().catch(e => { console.error(e); process.exit(1); });
