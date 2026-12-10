// Housekeeping (2.19.0) — kept apart from index.js so it can be run against
// the emulators (tests/housekeeping_e2e.js). db: a firebase-admin Firestore,
// bucket: a firebase-admin Storage bucket, auth: firebase-admin Auth (2.52.1;
// without it, pending sign-ups are left alone).
'use strict';
const ERROR_KEEP_MS = 30 * 86400000;
const HISTORY_KEEP_MS = 730 * 86400000;
// 2.52.1: a sign-up nobody approved or rejected in 30 days is removed — its
// dashboard record and its sign-in account. The person can sign up again.
// Only status 'pending' with a known createdAt; never an owner.
const PENDING_KEEP_MS = 30 * 86400000;

async function removeStalePending(db, auth, now) {
    if (!auth) return [];
    const snap = await db.collection('users').where('status', '==', 'pending').limit(300).get();
    const stale = snap.docs.filter(d => {
        const u = d.data();
        return u.role !== 'owner' && typeof u.createdAt === 'number' && u.createdAt < now.getTime() - PENDING_KEEP_MS;
    }).slice(0, 100);
    const gone = [];
    for (const d of stale) {
        // The sign-in account first: if that fails, the record stays and the next run tries again.
        try { await auth.deleteUser(d.id); } catch (err) { if (!(err && err.code === 'auth/user-not-found')) continue; }
        await d.ref.delete();
        gone.push(d.id);
    }
    return gone;
}

async function housekeepingRun(db, bucket, now, auth) {
    // Up to 5000 a night (2.52.1; was 500), so a burst of errors cannot outgrow the cleanup.
    let errGone = 0;
    for (let round = 0; round < 10; round++) {
        const oldErr = await db.collection('clientErrors').where('at', '<', now.getTime() - ERROR_KEEP_MS).limit(500).get();
        await Promise.all(oldErr.docs.map(d => d.ref.delete()));
        errGone += oldErr.size;
        if (oldErr.size < 500) break;
    }
    // The error log's day counters (2.52.1): only today's and yesterday's matter.
    const oldQuota = await db.collection('errorQuota').where('day', '<', Math.floor(now.getTime() / 86400000) - 2).limit(500).get();
    await Promise.all(oldQuota.docs.map(d => d.ref.delete()));
    const pendingGone = await removeStalePending(db, auth, now);
    if (pendingGone.length) {
        await db.collection('mailLog').add({ kind: 'pendingExpired', uids: pendingGone, items: pendingGone.length, at: now });
    }
    const old = await db.collection('history').where('timestamp', '<', now.getTime() - HISTORY_KEEP_MS)
        .orderBy('timestamp').limit(2000).get();
    let archived = 0;
    const skipped = [];
    if (!old.empty) {
        const byMonth = new Map();
        old.docs.forEach(d => {
            const r = { ...d.data(), id: d.id };
            const t = new Date(Number(r.timestamp) || 0);
            const ym = `${t.getFullYear()}-${String(t.getMonth() + 1).padStart(2, '0')}`;
            byMonth.set(ym, (byMonth.get(ym) || []).concat(r));
        });
        for (const [ym, rows] of byMonth) {
            const file = bucket.file(`archives/history/${ym}.json`);
            // 2.52.1: a month file that exists but cannot be read (a Storage
            // hiccup, a timeout, a damaged file) used to count as empty: it was
            // then overwritten with tonight's rows only, and what it held was
            // lost. Now only a missing file starts empty; any other failure
            // leaves that month alone (no save, no delete) for the next night.
            let have = [];
            try {
                const [exists] = await file.exists();
                if (exists) {
                    have = JSON.parse((await file.download())[0].toString('utf8'));
                    if (!Array.isArray(have)) throw new Error('not a list');
                }
            } catch (err) {
                skipped.push(ym);
                continue;
            }
            const ids = new Set(have.map(r => r.id));
            const all = have.concat(rows.filter(r => !ids.has(r.id))).sort((a, b) => (a.timestamp || 0) - (b.timestamp || 0));
            await file.save(JSON.stringify(all), { contentType: 'application/json', resumable: false });
            // Only once the month's file is written do its rows leave Firestore.
            for (let i = 0; i < rows.length; i += 400) {
                const batch = db.batch();
                rows.slice(i, i + 400).forEach(r => batch.delete(db.doc(`history/${r.id}`)));
                await batch.commit();
            }
            archived += rows.length;
        }
    }
    return { sent: false, reason: `errors -${errGone}, history archived ${archived}, pending removed ${pendingGone.length}`
        + (skipped.length ? `, archive unreadable (left for next run): ${skipped.join(' ')}` : '') };
}


module.exports = { housekeepingRun, ERROR_KEEP_MS, HISTORY_KEEP_MS, PENDING_KEEP_MS };
