// Operation Technology Dashboard — Cloud Functions (Blaze).
//
//   notificationTick     every 10 minutes (WIT). Sends, as chosen in Admin →
//                        Notifications (settings/email):
//                          · the License Alert report, once a day at its hour
//                          · the Daily Report reminder, once a day at its hour
//                          · a Breakdown / damage alert for each new damage record
//                          · the Monthly Report on the 1st, at its hour (2.18.0)
//                          · the manager's Daily Report (2.39.0): yesterday on the
//                            company template, PowerPoint + PDF attached, daily at its hour
//                          · push notifications to phones (2.18.0): new damage,
//                            and Daily Reports / leave / inspections to approve
//                          · housekeeping at 03:00 (2.19.0): error log > 30 days
//                            deleted, history > 2 years archived to Storage;
//                            2.52.1: sign-ups pending > 30 days removed
//                            (record + sign-in account), old error counters
//   dailyMaintenance     02:00 WIT every day (2.35.0): the whole database
//                        backed up to Storage (backups/<date>/, kept 30 days
//                        and the 1st of each month for a year), then the
//                        photo thumbnails still missing are made.
//   serverBackups        the owner's Server backups window: list, details,
//                        back up now, restore the missing records (callable).
//   sendLicenseAlert     the "Send now" / Email Report button (callable; 2.45.0:
//                        limited — licenseReport.manualSendCheck).
//   sendNotificationNow  "Send test" (breakdown) / "Send now" (reminder) in
//                        Notification Settings — owner only (callable, 2.15.1).
//   deleteSignInAccount  removes the Firebase sign-in account of someone the
//                        owner has just removed or rejected (callable, 2.15.0).
//
// Mail goes out through Gmail with an App Password, kept in Secret Manager
// (GMAIL_USER, GMAIL_APP_PASSWORD). Deploy from Cloud Shell: functions/README.md.
'use strict';

process.env.TZ = 'Asia/Jayapura';   // "today" and every hour below are WIT, like the field teams

const { onSchedule } = require('firebase-functions/v2/scheduler');
const { onCall, HttpsError } = require('firebase-functions/v2/https');
const { defineSecret } = require('firebase-functions/params');
const logger = require('firebase-functions/logger');
const admin = require('firebase-admin');
const nodemailer = require('nodemailer');
const { composeEmail, manualSendCheck } = require('./licenseReport');
const { missingReports, composeReminder, composeDamage, shiftDates, REMINDER_HOURS } = require('./teamNotices');
const { buildMonthly, composeMonthly } = require('./monthlyReport');
const { recipientsFor, composePush, tokensByAccount, pushBatches } = require('./pushNotices');
const { readSchedule, isDue } = require('./schedule');

admin.initializeApp();
const db = admin.firestore();

const GMAIL_USER = defineSecret('GMAIL_USER');
const GMAIL_APP_PASSWORD = defineSecret('GMAIL_APP_PASSWORD');
const SECRETS = [GMAIL_USER, GMAIL_APP_PASSWORD];
const REGION = 'asia-southeast2';   // Jakarta
const OWNER_UIDS = ['vWZZ3jz1LTdzrU5c5Q1Gzco8nh72'];
const EMAIL_RE = /^[^\s@<>"',;]+@[^\s@<>"',;]+\.[^\s@<>"',;]+$/;

// Gmail refusing the sign-in (wrong App Password) is the one failure the owner
// can fix, so it gets its own code; everything else is 'internal'.
function mailError(err) {
    if (err && (err.code === 'EAUTH' || err.responseCode === 535))
        return new HttpsError('failed-precondition', 'gmail-auth');
    return new HttpsError('internal', 'The email could not be sent');
}
const cleanList = v => (Array.isArray(v) ? v : []).map(r => String(r || '').trim()).filter(r => EMAIL_RE.test(r)).slice(0, 10);
const cleanHour = (v, dflt) => { const h = Number(v); return Number.isInteger(h) && h >= 0 && h <= 23 ? h : dflt; };

async function emailSettings() {
    const snap = await db.doc('settings/email').get();
    const s = snap.exists ? snap.data() : {};
    return {
        recipients: cleanList(s.recipients),
        dailyEnabled: !!s.dailyEnabled,
        sendHour: cleanHour(s.sendHour, 7),
        reminderEnabled: !!s.reminderEnabled,
        reminderHour: cleanHour(s.reminderHour, 17),
        reminderRecipients: cleanList(s.reminderRecipients),
        damageEnabled: !!s.damageEnabled,
        damageRecipients: cleanList(s.damageRecipients),
        monthlyEnabled: !!s.monthlyEnabled,
        monthlyHour: cleanHour(s.monthlyHour, 7),
        monthlyRecipients: cleanList(s.monthlyRecipients),
        // 2.20.0: each scheduled notice daily / weekly (day) / monthly (date), at an hour
        licenseSched: readSchedule(s, 'send', { freq: 'daily', hour: 7 }),
        reminderSched: readSchedule(s, 'reminder', { freq: 'daily', hour: 17 }),
        summarySched: readSchedule(s, 'monthly', { freq: 'monthly', hour: 7, monthday: 1 }),
        mgrEnabled: !!s.mgrEnabled,
        mgrHour: cleanHour(s.mgrHour, 7),
        mgrRecipients: cleanList(s.mgrRecipients),
        pushDamage: s.pushDamage !== false,
        pushApprovals: s.pushApprovals !== false,
        pushTickets: s.pushTickets !== false
    };
}

async function mail(to, m, log) {
    const user = GMAIL_USER.value().trim();
    const transport = nodemailer.createTransport({
        service: 'gmail',
        // Spaces (also the non-breaking ones a copy from Google's page brings)
        // and a stray newline are not part of an App Password.
        auth: { user, pass: GMAIL_APP_PASSWORD.value().replace(/\s+/g, '') }
    });
    await transport.sendMail({ from: `"OT Dashboard" <${user}>`, to: to.join(', '), subject: m.subject, text: m.text, html: m.html,
        ...(m.attachments ? { attachments: m.attachments } : {}) })
        .catch(err => { if (err && typeof err === 'object') err.notSent = true; throw err; });   // 2.45.1: nothing went out
    await db.collection('mailLog').add({ ...log, recipients: to, subject: m.subject, at: admin.firestore.FieldValue.serverTimestamp() });
}

// ---- License Alert ----
// gate: run just before the mail goes (2.45.0: the limit of the hand-sent report), so a press
// that has nothing to send does not use up a turn.
async function sendReport(trigger, by, gate) {
    const { recipients } = await emailSettings();
    if (!recipients.length) return { sent: false, reason: 'no-recipients' };
    const [units, stock] = await Promise.all([db.collection('units').get(), db.collection('licenseStock').get()]);
    const m = composeEmail(units.docs.map(d => d.data()), stock.docs.map(d => d.data()), { timeZone: 'Asia/Jayapura' });
    if (!m) return { sent: false, reason: 'nothing-to-report' };
    const giveBack = gate ? await gate() : null;
    try {
        await mail(recipients, m, { kind: 'licenseAlert', trigger, by: by || '', items: m.report.total });
    } catch (err) {
        // 2.45.1: the mail did not go — the turn goes back, so a retry is not refused with
        // "sent less than 10 minutes ago" (a failed mailLog write after sending keeps it).
        if (giveBack && err && err.notSent) await giveBack().catch(e => logger.warn('license turn not given back', e));
        throw err;
    }
    return { sent: true, recipients: recipients.length, items: m.report.total };
}

// ---- Daily Report reminder ----
async function sendReminder(s, now, trigger, by) {
    if (!s.reminderRecipients.length) return { sent: false, reason: 'no-recipients' };
    // 2.48.0: every shift that ended since the last run of this schedule (a night shift started the
    // day before), so the Afternoon shift and weekly / monthly reminders are covered too.
    const freq = (s.reminderSched && s.reminderSched.freq) || 'daily';
    let hours = REMINDER_HOURS[freq] || 24;
    if (freq === 'monthly') { const p = new Date(now); p.setMonth(p.getMonth() - 1); hours = Math.round((new Date(now).getTime() - p.getTime()) / 3600000); }
    const from = shiftDates(new Date(new Date(now).getTime() - (hours + 24) * 3600000)).today;
    const [shifts, logs, members, leaves] = await Promise.all([
        db.collection('shifts').where('date', '>=', from).get(),
        db.collection('workLogs').where('date', '>=', from).get(),
        db.collection('teamMembers').get(),
        db.collection('leaveRequests').where('approval', '==', 'approved').get()
    ]);
    const list = missingReports({ shifts: shifts.docs.map(d => d.data()), workLogs: logs.docs.map(d => d.data()),
        members: members.docs.map(d => ({ ...d.data(), id: d.id })), leaves: leaves.docs.map(d => d.data()), now, hours });
    const m = composeReminder(list);
    if (!m) return { sent: false, reason: 'all-sent' };
    await mail(s.reminderRecipients, m, { kind: 'reportReminder', trigger: trigger || 'daily', by: by || '', items: list.length });
    return { sent: true, items: list.length };
}

// ---- Push notifications (2.18.0) ----
// Sent to the device tokens (pushTokens) of the accounts a notice is for.
// Tokens the push service no longer knows are removed.
// 2.45.0: an account's newest few tokens only (the older ones are removed), each token once,
// in batches of 500 that fail on their own — see pushNotices.tokensByAccount.
let _pushCtx = null;   // { users, tokensByUid } for one tick
async function pushContext() {
    if (_pushCtx) return _pushCtx;
    const tokens = await db.collection('pushTokens').get();
    const docs = tokens.docs.map(d => { const v = d.data() || {}; return { id: d.id, uid: v.uid, createdAt: v.createdAt }; });
    let tokensByUid, extra;
    // 2.45.1: an extra token is removed only after 30 days without its device opening the app.
    try { ({ byUid: tokensByUid, extra } = tokensByAccount(docs, Date.now() - 30 * 86400000, Date.now())); }
    catch (err) {   // one odd doc must not stop every notice: fall back to the tokens without their dates, nothing removed
        logger.error('push tokens: grouping failed', err);
        ({ byUid: tokensByUid } = tokensByAccount(docs.map(d => ({ id: d.id, uid: d.uid }))));
        extra = [];
    }
    if (extra.length) {
        const b = db.batch();
        extra.slice(0, 450).forEach(t => b.delete(db.doc(`pushTokens/${t}`)));
        await b.commit().catch(err => logger.warn('old push tokens not removed', err));
    }
    const users = tokensByUid.size ? (await db.collection('users').get()).docs.map(d => ({ ...d.data(), uid: d.id })) : [];
    _pushCtx = { users, tokensByUid };
    return _pushCtx;
}
async function sendPush(kind, id, rec) {
    const ctx = await pushContext();
    if (!ctx.tokensByUid.size) return 0;
    const msg = composePush(kind, id, rec);
    if (!msg) return 0;
    let sent = 0;
    for (const tokens of pushBatches(recipientsFor(kind, rec, ctx.users), ctx.tokensByUid)) {
        try {
            const res = await admin.messaging().sendEachForMulticast({ tokens, data: msg, webpush: { headers: { Urgency: 'high', TTL: '86400' } } });
            const dead = res.responses.map((r, i) => (!r.success && r.error && /registration-token-not-registered|invalid-registration-token|invalid-argument/.test(r.error.code || '') ? tokens[i] : null)).filter(Boolean);
            await Promise.all(dead.map(t => db.doc(`pushTokens/${t}`).delete().catch(() => {})));
            sent += res.successCount;
        } catch (err) { logger.error('push batch failed', { kind, id, tokens: tokens.length, err: String(err && err.message || err) }); }
    }
    return sent;
}
// New items waiting for a decision since the last tick: Daily Reports and
// leave (teamLogApprove), inspections (inspectionApprove). First run only
// takes note of what is already waiting.
async function scanApprovals(now) {
    const state = db.doc('mailState/approvals');
    const prev = await state.get();
    const seen = new Set(prev.exists ? (prev.data().ids || []) : []);
    const cols = [['workLogs', 'workLog'], ['leaveRequests', 'leave'], ['inspections', 'inspection']];
    const snaps = await Promise.all(cols.map(([c]) => db.collection(c).where('approval', '==', 'pending').get()));
    const fresh = [];
    snaps.forEach((snap, i) => snap.docs.forEach(d => { const key = `${cols[i][0]}/${d.id}`; if (!seen.has(key)) fresh.push({ key, kind: cols[i][1], id: d.id, rec: d.data() }); }));
    if (!fresh.length && prev.exists) return 0;
    let n = 0;
    if (prev.exists) for (const f of fresh) {
        const at = [f.rec.submittedAt, f.rec.updatedAt].find(v => typeof v === 'number' && isFinite(v)) || 0;
        if (at < now.getTime() - DAMAGE_WINDOW_MS) continue;
        n += await sendPush(f.kind, f.id, f.rec).catch(err => { logger.error('push failed', err); return 0; });
    }
    fresh.forEach(f => seen.add(f.key));
    await state.set({ ids: [...seen].slice(-1500), at: admin.firestore.FieldValue.serverTimestamp() });
    return n;
}

// ---- Tickets (2.30.0): new, assigned, status changed — since the last tick ----
const { ticketPushes, ticketSlaPushes } = require('./ticketNotices');
async function scanTickets(now) {
    const state = db.doc('mailState/tickets');
    const prev = await state.get();
    const snap = await db.collection('tickets').where('updatedAt', '>=', now.getTime() - 7 * 86400000).get();
    const { out, next } = ticketPushes(prev.exists ? (prev.data().seen || {}) : null, snap.docs.map(d => ({ ...d.data(), id: d.id })), now.getTime());
    let n = 0;
    for (const p of out) n += await sendPush(p.kind, p.id, p.rec).catch(err => { logger.error('ticket push failed', err); return 0; });
    await state.set({ seen: next, at: admin.firestore.FieldValue.serverTimestamp() });
    return n;
}

// ---- Ticket SLA (2.35.0): due soon, overdue, and overdue again every 24 h ----
async function scanTicketSla(now) {
    const state = db.doc('mailState/ticketSla');
    const prev = await state.get();
    const snap = await db.collection('tickets').where('status', 'in', ['open', 'assigned', 'progress']).get();
    // 2.45.0: the SLA clock of a push starts no earlier than 3 days before the server got the
    // ticket. A ticket written with an older reportedAt (the rules allow 30 days back) used to be
    // overdue at once and push the OT team every 24 h. 2.45.1: a phone offline for up to 3 days
    // keeps its real time, the same as the dashboard shows (the clock used to start at sync).
    const OFFLINE_MS = 3 * 86400000;
    const list = snap.docs.map(d => {
        const v = d.data(), made = d.createTime ? d.createTime.toMillis() : 0;
        const at = typeof v.reportedAt === 'number' && isFinite(v.reportedAt) ? v.reportedAt : 0;
        return { ...v, id: d.id, reportedAt: made && at ? Math.max(at, made - OFFLINE_MS) : at };
    });
    const { out, next } = ticketSlaPushes(prev.exists ? (prev.data().seen || {}) : null, list, now.getTime());
    let n = 0;
    for (const p of out) n += await sendPush(p.kind, p.id, p.rec).catch(err => { logger.error('ticket SLA push failed', err); return 0; });
    await state.set({ seen: next, at: admin.firestore.FieldValue.serverTimestamp() });
    return n;
}

// ---- Housekeeping (2.19.0), once a day at 03:00 WIT ----
//   · error log entries older than 30 days are deleted
//   · history older than 2 years moves to Storage, archives/history/YYYY-MM.json
//     (merged with what that month's file already holds), then leaves Firestore
const { housekeepingRun } = require('./housekeeping');
const housekeeping = now => housekeepingRun(db, admin.storage().bucket(), now, admin.auth());

// ---- Daily backup + thumbnails (2.35.0), 02:00 WIT ----
const { backupRun, backupList, backupManifest, restoreMissing } = require('./backup');
const { composeDaily } = require('./dailySend');
const { yesterday } = require('./dailyCore');

// 2.39.0: the manager's Daily Report — yesterday, with the PowerPoint and PDF.
async function sendMgrDaily(s, now, trigger, by) {
    if (!s.mgrRecipients.length) return { sent: false, reason: 'no-recipients' };
    const date = yesterday(now.getTime());
    const r = await composeDaily({ db, bucket: admin.storage().bucket(), sharp: require('sharp'), date, now: now.getTime() });
    // 2.45.0: a part left out (a record that could not be read) or files that could not be made — the email still goes.
    if (r.D.failed.length) logger.warn('daily report: parts left out', { date, failed: r.D.failed, errors: r.D.errors, fileError: r.fileError });
    await mail(s.mgrRecipients, r.m, { kind: 'mgrDaily', trigger: trigger || 'auto', by: by || '', items: r.D.team.reports, date, photos: r.photos });
    return { sent: true, recipients: s.mgrRecipients.length, date, photos: r.photos };
}
const { thumbsBackfill } = require('./thumbs');
exports.dailyMaintenance = onSchedule({
    schedule: '0 2 * * *', timeZone: 'Asia/Jayapura', region: REGION, retryCount: 1, timeoutSeconds: 540, memory: '1GiB'
}, async () => {
    const now = new Date(), started = Date.now();
    const bucket = admin.storage().bucket();
    try {
        logger.info('backup', await backupRun(db, bucket, now));
    } catch (err) {
        logger.error('backup failed', err);
        await db.doc('mailState/backup').set({ result: 'failed', failedAt: now.getTime(), error: String(err && err.message || err).slice(0, 300) }, { merge: true }).catch(() => {});
    }
    try {
        logger.info('thumbnails', await thumbsBackfill(bucket, require('sharp'), { limit: 800, deadline: started + 420000 }));
    } catch (err) { logger.error('thumbnails failed', err); }
});

// ---- Monthly report (2.18.0): the month before, on the 1st ----
async function sendMonthly(s, now, trigger, by) {
    if (!s.monthlyRecipients.length) return { sent: false, reason: 'no-recipients' };
    const [units, damages, logs, stock] = await Promise.all([
        db.collection('units').get(), db.collection('damageRecords').get(),
        db.collection('workLogs').get(), db.collection('licenseStock').get()]);
    const r = buildMonthly({ units: units.docs.map(d => ({ ...d.data(), id: d.id })), damages: damages.docs.map(d => d.data()),
        workLogs: logs.docs.map(d => d.data()), licenseStock: stock.docs.map(d => d.data()), now: now.getTime(), freq: s.summarySched.freq });
    const m = composeMonthly(r);
    await mail(s.monthlyRecipients, m, { kind: 'monthlyReport', trigger: trigger || 'auto', by: by || '', items: r.damage.total });
    return { sent: true, recipients: s.monthlyRecipients.length };
}

// ---- Damage / Breakdown alerts ----
// Every tick looks at damage records changed in the last 3 days and mails
// the ones not mailed before (their ids are kept in mailState/damage). A
// record written offline and synced hours later is still caught. The very
// first run only takes note of what already exists.
const DAMAGE_WINDOW_MS = 3 * 86400000;
async function scanDamage(s, now) {
    const state = db.doc('mailState/damage');
    const prev = await state.get();
    const seen = new Set(prev.exists ? (prev.data().ids || []) : []);
    const snap = await db.collection('damageRecords').where('updatedAt', '>', now.getTime() - DAMAGE_WINDOW_MS).get();
    const fresh = snap.docs.filter(d => !seen.has(d.id));
    if (!fresh.length && prev.exists) return 0;
    let sent = 0;
    if (prev.exists) {
        for (const d of fresh) {
            const rec = d.data();
            // New records only: an old record edited today is not news.
            if (!rec.createdAt || rec.createdAt < now.getTime() - DAMAGE_WINDOW_MS || rec.resolved) continue;
            if (s.pushDamage) await sendPush('damage', d.id, rec).catch(err => logger.error('push failed', err));
            if (!s.damageEnabled || !s.damageRecipients.length) continue;
            const m = composeDamage(rec);
            if (!m) continue;
            await mail(s.damageRecipients, m, { kind: 'damageAlert', trigger: 'auto', by: '', items: 1, recordId: d.id });
            sent++;
        }
    }
    fresh.forEach(d => seen.add(d.id));
    await state.set({ ids: [...seen].slice(-800), at: admin.firestore.FieldValue.serverTimestamp() });
    return sent;
}

// Once a day per kind: mailState/<kind>.date is the WIT date it last ran.
async function oncePerDay(kind, today, fn) {
    const ref = db.doc(`mailState/${kind}`);
    const prev = await ref.get();
    if (prev.exists && prev.data().date === today) return;
    const r = await fn();
    await ref.set({ date: today, result: r.sent ? 'sent' : (r.reason || 'skipped'), at: admin.firestore.FieldValue.serverTimestamp() });
    logger.info(`${kind}`, r);
}

exports.notificationTick = onSchedule({
    schedule: '*/10 * * * *', timeZone: 'Asia/Jayapura', region: REGION, secrets: SECRETS, retryCount: 0,
    memory: '1GiB', timeoutSeconds: 300   // 2.39.0: the daily deck (photos, PowerPoint, PDF)
}, async () => {
    const now = new Date();
    _pushCtx = null;
    const s = await emailSettings();
    const today = shiftDates(now).today;
    const hour = now.getHours();
    const jobs = [];
    if (s.dailyEnabled && isDue(s.licenseSched, now)) jobs.push(oncePerDay('daily', today, () => sendReport('daily', '')));
    if (s.reminderEnabled && isDue(s.reminderSched, now)) jobs.push(oncePerDay('reminder', today, () => sendReminder(s, now)));
    if (s.monthlyEnabled && isDue(s.summarySched, now)) jobs.push(oncePerDay('monthly', today, () => sendMonthly(s, now)));
    if (s.mgrEnabled && hour === s.mgrHour) jobs.push(oncePerDay('mgrDaily', today, () => sendMgrDaily(s, now)));
    if (hour === 3) jobs.push(oncePerDay('housekeeping', today, () => housekeeping(now)));
    jobs.push(scanDamage(s, now).then(n => { if (n) logger.info('damage alerts sent', { n }); }));
    if (s.pushApprovals) jobs.push(scanApprovals(now).then(n => { if (n) logger.info('approval pushes sent', { n }); }));
    if (s.pushTickets) jobs.push(scanTickets(now).then(n => { if (n) logger.info('ticket pushes sent', { n }); }));
    if (s.pushTickets) jobs.push(scanTicketSla(now).then(n => { if (n) logger.info('ticket SLA pushes sent', { n }); }));
    const results = await Promise.allSettled(jobs);
    results.filter(r => r.status === 'rejected').forEach(r => logger.error('notification job failed', r.reason));
});

// ---- Who may do what (same rules as firestore.rules) ----
async function userDoc(uid) {
    const snap = await db.doc(`users/${uid}`).get();
    return snap.exists ? snap.data() : null;
}
function isOwnerDoc(uid, d) { return OWNER_UIDS.includes(uid) || (!!d && d.status === 'active' && d.role === 'owner'); }
function mayEmail(uid, d) {
    if (isOwnerDoc(uid, d)) return true;
    if (!d || d.status !== 'active') return false;
    const access = d.access && typeof d.access === 'object' ? d.access : {};
    const scope = access.unitScope == null ? 'all' : access.unitScope;
    if (!['all', 'tractor'].includes(scope)) return false;
    const lvl = access.licenseStock != null ? access.licenseStock : (d.role === 'team' ? 'edit' : 'none');
    return lvl === 'view' || lvl === 'edit';
}

// 2.45.0: a turn of the hand-sent License Alert (licenseReport.manualSendCheck), taken in a
// transaction so presses at the same moment cannot all slip through.
// Returns a function that gives the turn back (2.45.1: when the mail then could not be sent).
async function takeLicenseTurn(uid, owner) {
    const ref = db.doc('mailState/licenseManual');
    // 2.45.2: the day's turns are listed ({ at, uid }), so a turn given back takes the 10-minute
    // wait back to the newest turn still standing — not to one that was itself given back.
    let next = null;
    await db.runTransaction(async tx => {
        const snap = await tx.get(ref);
        const prev = snap.exists ? snap.data() : null;
        const r = manualSendCheck(prev, uid, Date.now(), owner);
        if (!r.ok) throw new HttpsError('resource-exhausted', r.message);
        const sameDay = !!prev && prev.day === r.next.day;
        const turns = (sameDay && Array.isArray(prev.turns) ? prev.turns : []).concat([{ at: r.next.lastAt, uid }]).slice(-50);
        // A state written before the list existed (same day, no turns): its lastAt starts the day's floor.
        const dayStartLastAt = sameDay && Array.isArray(prev.turns) ? (Number(prev.dayStartLastAt) || 0) : (Number(prev && prev.lastAt) || 0);
        next = { ...r.next, turns, dayStartLastAt };
        tx.set(ref, next);
    });
    return () => db.runTransaction(async tx => {
        const snap = await tx.get(ref);
        const cur = snap.exists ? snap.data() : null;
        if (!cur || cur.day !== next.day) return;   // a new day has started meanwhile: nothing to give back
        const byUid = Object.assign({}, cur.byUid && typeof cur.byUid === 'object' ? cur.byUid : {});
        byUid[uid] = Math.max(0, (Number(byUid[uid]) || 0) - 1);
        let gone = false;
        const turns = (Array.isArray(cur.turns) ? cur.turns : []).filter(t => {
            if (!gone && t && t.at === next.lastAt && t.uid === uid) { gone = true; return false; }
            return true;
        });
        const lastAt = turns.length ? Math.max(...turns.map(t => Number(t && t.at) || 0)) : (Number(cur.dayStartLastAt) || 0);
        tx.set(ref, { ...cur, total: Math.max(0, (Number(cur.total) || 0) - 1), byUid, turns, lastAt });
    });
}

exports.sendLicenseAlert = onCall({ region: REGION, secrets: SECRETS, enforceAppCheck: false }, async req => {
    if (!req.auth) throw new HttpsError('unauthenticated', 'Sign in first');
    const me = await userDoc(req.auth.uid);
    if (!mayEmail(req.auth.uid, me)) throw new HttpsError('permission-denied', 'No access to License Stock');
    const owner = isOwnerDoc(req.auth.uid, me);
    // A quick look first (one read, nothing written): a press that would be refused stops
    // here, before the units and License Stock are read. The transaction still decides.
    if (!owner) {
        const st = await db.doc('mailState/licenseManual').get();
        const r = manualSendCheck(st.exists ? st.data() : null, req.auth.uid, Date.now(), false);
        if (!r.ok) throw new HttpsError('resource-exhausted', r.message);
    }
    try {
        return await sendReport('manual', req.auth.token.email || req.auth.uid, () => takeLicenseTurn(req.auth.uid, owner));
    } catch (err) {
        if (err instanceof HttpsError) throw err;
        // Presses at the same moment that ran out of transaction retries: the same answer as a refusal.
        if (err && (err.code === 10 || err.code === 'aborted' || /ABORTED/.test(String(err.message || '')))) {
            throw new HttpsError('resource-exhausted', 'Someone is sending the License Alert right now — try again in a few minutes');
        }
        logger.error('license alert failed', err);
        throw mailError(err);
    }
});

// 2.15.1: the per-section buttons in Notification Settings.
//   damage   — the newest damage record, as the alert would look, marked [Test]
//   reminder — who has not sent the report of an ended shift, right now
exports.sendNotificationNow = onCall({ region: REGION, secrets: SECRETS, enforceAppCheck: false, memory: '1GiB', timeoutSeconds: 300 }, async req => {
    if (!req.auth) throw new HttpsError('unauthenticated', 'Sign in first');
    if (!isOwnerDoc(req.auth.uid, await userDoc(req.auth.uid))) throw new HttpsError('permission-denied', 'Only the Super Admin');
    const kind = req.data && req.data.kind;
    const s = await emailSettings();
    const by = req.auth.token.email || req.auth.uid;
    try {
        if (kind === 'damage') {
            if (!s.damageRecipients.length) return { sent: false, reason: 'no-recipients' };
            const snap = await db.collection('damageRecords').orderBy('createdAt', 'desc').limit(1).get();
            if (snap.empty) return { sent: false, reason: 'no-records' };
            const m = composeDamage({ ...snap.docs[0].data(), resolved: false });
            m.subject = `[Test] ${m.subject}`;
            await mail(s.damageRecipients, m, { kind: 'damageAlert', trigger: 'manual', by, items: 1, recordId: snap.docs[0].id });
            return { sent: true, recipients: s.damageRecipients.length };
        }
        if (kind === 'monthly') return await sendMonthly(s, new Date(), 'manual', by);
        if (kind === 'mgrDaily') return await sendMgrDaily(s, new Date(), 'manual', by);
        if (kind === 'reminder') {
            const r = await sendReminder(s, new Date(), 'manual', by);
            return r.sent ? { ...r, recipients: s.reminderRecipients.length } : r;
        }
    } catch (err) {
        logger.error('send now failed', err);
        throw mailError(err);
    }
    throw new HttpsError('invalid-argument', 'Unknown notification');
});

// 2.35.0: Server backups — owner only. action: 'list' | 'detail' | 'now' | 'restore'.
exports.serverBackups = onCall({ region: REGION, enforceAppCheck: false, timeoutSeconds: 540, memory: '1GiB' }, async req => {
    if (!req.auth) throw new HttpsError('unauthenticated', 'Sign in first');
    if (!isOwnerDoc(req.auth.uid, await userDoc(req.auth.uid))) throw new HttpsError('permission-denied', 'Only the Super Admin');
    const d = req.data || {}, bucket = admin.storage().bucket();
    const by = req.auth.token.email || req.auth.uid;
    try {
        if (d.action === 'list') return await backupList(db, bucket);
        if (d.action === 'detail') return { manifest: await backupManifest(bucket, String(d.date || '')) };
        if (d.action === 'now') {
            const r = await backupRun(db, bucket, new Date(), { trigger: 'manual' });
            await db.collection('mailLog').add({ kind: 'backup', trigger: 'manual', by, items: r.docs, at: admin.firestore.FieldValue.serverTimestamp() });
            return r;
        }
        if (d.action === 'restore') {
            const r = await restoreMissing(db, bucket, String(d.date || ''), String(d.collection || ''), admin.firestore.Timestamp);
            await db.collection('mailLog').add({ kind: 'backupRestore', by, date: d.date, collection: d.collection, items: r.added, at: admin.firestore.FieldValue.serverTimestamp() });
            logger.info('backup restore', { by, date: d.date, collection: d.collection, ...r });
            return r;
        }
    } catch (err) {
        if (err instanceof HttpsError) throw err;
        const code = String(err && err.message || '');
        if (code === 'not-restorable') throw new HttpsError('failed-precondition', 'not-restorable');
        if (code === 'not-found' || code === 'bad-date' || code === 'bad-request') throw new HttpsError('not-found', code);
        logger.error('server backups failed', err);
        throw new HttpsError('internal', 'The backup could not be read or written');
    }
    throw new HttpsError('invalid-argument', 'Unknown action');
});

// 2.15.0: the owner removed or rejected someone — their dashboard record is
// already gone; this deletes the sign-in account too. Refused while the
// person still has a record (remove them first), and never for an owner.
exports.deleteSignInAccount = onCall({ region: REGION, enforceAppCheck: false }, async req => {
    if (!req.auth) throw new HttpsError('unauthenticated', 'Sign in first');
    const me = await userDoc(req.auth.uid);
    if (!isOwnerDoc(req.auth.uid, me)) throw new HttpsError('permission-denied', 'Only the Super Admin');
    const uid = String((req.data && req.data.uid) || '');
    if (!/^[A-Za-z0-9]{10,128}$/.test(uid)) throw new HttpsError('invalid-argument', 'No account given');
    if (OWNER_UIDS.includes(uid) || uid === req.auth.uid) throw new HttpsError('failed-precondition', 'The owner account cannot be deleted');
    if (await userDoc(uid)) throw new HttpsError('failed-precondition', 'Remove the person from the dashboard first');
    try {
        await admin.auth().deleteUser(uid);
    } catch (err) {
        if (err && err.code === 'auth/user-not-found') return { deleted: false, reason: 'not-found' };
        logger.error('delete sign-in account failed', err);
        throw new HttpsError('internal', 'The account could not be deleted');
    }
    await db.collection('mailLog').add({ kind: 'accountDeleted', by: req.auth.token.email || req.auth.uid, uid, at: admin.firestore.FieldValue.serverTimestamp() });
    logger.info('sign-in account deleted', { uid });
    return { deleted: true };
});
