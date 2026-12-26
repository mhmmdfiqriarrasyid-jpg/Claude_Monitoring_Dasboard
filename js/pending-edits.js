// @part pending-edits — Tickets, projects, jobs, purchase requests, paddocks, checks: an edit changes the server's record, it never replaces it
// ============================================================
// EDITS THAT DO NOT OVERWRITE OTHERS (2.55.2)
// ------------------------------------------------------------
// A ticket or a project used to be saved whole: a phone that had been offline
// sent its old copy along with its one change, and what others had done
// meanwhile (a resolution, a unit ticked done) was gone. Now an edit is kept
// as "before → after", and in one server transaction only that difference is
// put on the record as it is on the server NOW (mergeRecord, firebase-init.js).
// Firestore cannot run a transaction offline, so an edit waits in localStorage
// until the server has taken it — it survives closing the app. Until then the
// lists show it on top of what the server last sent.
// New records are still written whole (setDoc): nobody else has them yet.
// ============================================================
const PENDING_EDITS_KEY = 'ot.pendingEdits';
const _peWaiting = new Map();   // edit id -> { resolve, reject }
const _peRaw = {};              // kind -> the last list the server (or Firestore's cache) gave
let _peBusy = false, _peAgain = false, _peTimer = null, _peSeq = 0;

// ---- Merge ----
const _peObj = v => !!v && typeof v === 'object' && !Array.isArray(v);
const _peEmpty = v => v == null || v === '' || v === false || v === 0 || (Array.isArray(v) && !v.length);
// Not an edit: same value, or both empty (a missing field and the form's ''). A typed 0 over '' is an edit.
const _peUntouched = (a, b) => _peSame(a, b) || (_peEmpty(a) && _peEmpty(b) && !(a === '' && b === 0) && !(a === 0 && b === ''));
function _peSame(a, b) {
    if (a === b) return true;
    if (Array.isArray(a) && Array.isArray(b)) return a.length === b.length && a.every((x, i) => _peSame(x, b[i]));
    if (_peObj(a) && _peObj(b)) return [...new Set([...Object.keys(a), ...Object.keys(b)])].every(k => _peSame(a[k], b[k]));
    return a == null && b == null;
}
// What makes a list entry the same one on two devices; null = cannot be told.
function _peKey(x) {
    if (typeof x === 'string') return 's:' + x;
    if (!_peObj(x)) return null;
    if (x.id) return 'i:' + x.id;
    if (x.at && (x.type || x.status)) return `e:${x.at}|${x.type || x.status}|${x.byUid || x.by || ''}`;
    if (x.pid) return 'p:' + x.pid;   // a paddock
    const n = x.sn || x.name || x.label;
    return n ? 'n:' + n : null;
}
function _peIndex(list) {
    const m = new Map();
    for (const x of list) { const k = _peKey(x); if (k === null || m.has(k)) return null; m.set(k, x); }
    return m;
}
function _peMergeList(base, next, server) {
    const b = _peIndex(base), n = _peIndex(next), s = _peIndex(server);
    if (!b || !n || !s) return next;   // entries that cannot be told apart: the edit's list, as before
    const out = new Map();
    s.forEach((x, k) => {
        if (!n.has(k)) { if (!b.has(k)) out.set(k, x); return; }   // added by someone else stays; taken out here goes
        out.set(k, mergeEdit(b.has(k) ? b.get(k) : x, n.get(k), x));
    });
    // Added here. One that was in the list before and is gone from the server was removed by someone else.
    n.forEach((x, k) => { if (!s.has(k) && !b.has(k)) out.set(k, x); });
    // The order of the edit when it holds every entry, else the server's with the new ones last.
    return [...n.keys()].filter(k => out.has(k)).length === out.size ? [...n.keys()].filter(k => out.has(k)).map(k => out.get(k)) : [...out.values()];
}
// The server's value with what changed from base to next.
function mergeEdit(base, next, server) {
    if (_peUntouched(base, next)) return server === undefined ? next : server;
    if (Array.isArray(next) && Array.isArray(server) && (base == null || Array.isArray(base))) return _peMergeList(base || [], next, server);
    if (_peObj(next) && _peObj(server) && (base == null || _peObj(base))) {
        const b = base || {}, out = { ...server };
        new Set([...Object.keys(b), ...Object.keys(next)]).forEach(k => {
            const v = mergeEdit(b[k], next[k], server[k]);
            if (v === undefined) delete out[k]; else out[k] = v;
        });
        return out;
    }
    return next;
}

// ---- What a plain merge cannot know, per kind ----
const _PE_TK_ORDER = ['open', 'assigned', 'progress'];
// The fields a check may touch (firestore.rules approvalKeys), and the inline photos that are moved out of old reports.
const _PE_CHECK = ['approval', 'approvedBy', 'approvedByEmail', 'approvedAt', 'revisionNote', 'reviewedBy', 'reviewedAt', 'updatedAt', 'photos'];
// Approve / send back (2.55.3 Daily Report, 2.55.4 leave and inspections). Not merged into a
// record that changed since: nobody approves what they have not read. Then it is refused, with a message.
function _peCheckKind(shape, apply, name, alsoFree = []) {
    const free = new Set(_PE_CHECK.concat(alsoFree)), st = r => r.approval || 'pending';
    return { shape, apply, name,
        sent: (next, server) => next.approval === server.approval
            && (next.approval === 'approved' ? next.approvedAt === server.approvedAt : next.reviewedAt === server.reviewedAt),
        fix(base, next, server) {
            const same = [...new Set([...Object.keys(base), ...Object.keys(server)])].every(k => free.has(k) || _peSame(base[k], server[k]));
            const open = st(server) === 'pending' || (next.approval === 'revision' && st(server) === 'approved');
            if (!same || !open) throw _peChanged();
        } };
}
const _peChanged = () => Object.assign(new Error('the record changed'), { code: 'changed-meanwhile' });
const PENDING_KINDS = {
    tickets: { shape: 'ticket', name: n => `A change to ticket ${n.no || ''}`, log: 'events', max: 300, apply: () => applyTicketsSnapshot, fix(base, next, server, out) {
        // Both moved the status: work already finished (or reopened) by someone else is not undone
        // by an edit made before that was known. The edit's note stays in the timeline.
        if (server.status === base.status || next.status === base.status || server.status === next.status && !TK_DONE.includes(next.status)) return;
        const was = TK_DONE.includes(base.status), now = TK_DONE.includes(server.status), to = TK_DONE.includes(next.status);
        if (!now && !to) { if (_PE_TK_ORDER.indexOf(server.status) > _PE_TK_ORDER.indexOf(next.status)) out.status = server.status; return; }
        if ((!was && now) || (was && !now && to)) ['status', 'resolution', 'resolvedAt', 'closedAt'].forEach(k => { if (server[k] === undefined) delete out[k]; else out[k] = server[k]; });
    } },
    projects: { shape: 'project', name: n => `A change to project "${n.name || ''}"`, log: 'updates', max: 300, apply: () => applyProjectsSnapshot, fix(base, next, server, out) {
        const b = base.target || {}, n = next.target || {}, s = server.target || {}, o = out.target;
        if (b.mode !== n.mode) { out.target = n; return; }   // measured another way now: the new target as it is
        // "Done so far" is a count: what this edit added goes on top of what others added,
        // except units somebody else ticked too — those are counted already.
        if (!o || o.mode !== 'count' || (Number(b.done) || 0) === (Number(n.done) || 0)) return;
        let add = (Number(n.done) || 0) - (Number(b.done) || 0);
        const bu = _peIndex(b.units || []), su = _peIndex(s.units || []);
        if (bu && su) (n.units || []).forEach(u => { const k = _peKey(u), was = !!(bu.get(k) || {}).done;
            if (su.has(k) && !!u.done !== was && !!su.get(k).done === !!u.done) add -= u.done ? 1 : -1; });
        o.done = Math.max(0, Math.min(Number(o.count) || 0, (Number(s.done) || 0) + add));
    } },
    workLogs: _peCheckKind('workLog', () => applyCloudWorkLogsSnapshot, n => `Your check of the Daily Report of ${n.memberName || ''} (${n.date || ''})`),
    leaveRequests: _peCheckKind('', () => applyCloudLeaveSnapshot, n => `Your check of the leave request of ${n.memberName || ''} (${n.dateFrom || ''})`),
    inspections: _peCheckKind('', () => list => applyCloudInspectionsSnapshot(list, [...insQueuedIds]), n => `Your check of the inspection of ${n.unitName || ''} (${n.date || ''})`,
        ['appliedAt', 'appliedBy', 'appliedDamageIds', 'appliedKeys']),
    inspectionPlans: { apply: () => applyCloudInspectionPlansSnapshot, name: n => `A change to the inspection schedule of ${n.date || ''}` },
    otJobs: { shape: 'job', apply: () => applyOtJobsSnapshot, name: n => `A change to the job "${n.description || ''}" (${n.date || ''})` },
    paddocks: { apply: () => applyPaddocksSnapshot, name: n => `A change to the paddocks of ${n.company || ''}`,
        tidy: r => ({ ...r, items: _normPaddockItems(r.items) }) },
    purchaseRequests: { apply: () => applyCloudPurchaseSnapshot, name: n => `A change to purchase request ${n.prNo || n.title || ''}`, log: 'statusHistory', max: 50,
        fix(base, next, server, out) {
            const moved = next.status !== base.status, theyMoved = server.status !== base.status;
            // Nobody approves (or rejects) a request that is not the one they read.
            if (moved && base.status === 'submitted' && _PE_PR_READ.some(k => !_peSame(base[k], server[k]))) throw _peChanged();
            const receipts = !_peSame(base.receipts || [], next.receipts || []);
            if (moved && !receipts && theyMoved && server.status !== next.status) throw _peChanged();
            const others = !_peSame(base.receipts || [], server.receipts || []) || !_peSame(base.items || [], server.items || []);
            if (!receipts || !(others || theyMoved)) return;
            // Goods booked in on two devices: what was received is the sum of all receipts, the status follows from it.
            out.items = (out.items || []).map(it => ({ ...it, receivedQty: (out.receipts || []).reduce((n, rc) => n + (Number(((rc.items || []).find(x => x.itemId === it.id) || {}).qty) || 0), 0) }));
            out.status = ['cancelled', 'rejected'].includes(server.status) ? server.status
                : out.items.length && out.items.every(it => it.receivedQty >= (Number(it.qty) || 0)) ? 'received'
                : out.items.some(it => it.receivedQty > 0) ? 'partial' : (out.poNo || out.poDate ? 'po' : 'approved');
            const last = (out.statusHistory || [])[(out.statusHistory || []).length - 1] || {};
            if (last.status !== out.status) out.statusHistory = (out.statusHistory || []).concat([{ status: out.status, at: (Number(next.updatedAt) || 0) + 1, by: last.by || '', note: '' }]);
        } }
};
const _PE_PR_READ = ['title', 'company', 'requestType', 'budgetType', 'prDate', 'notes', 'items', 'photoIds'];
// One edit { base, next } on the server's record. An edit whose log entry is
// there already was sent before (the answer got lost): it changes nothing.
function applyPendingEdit(kind, edit, server) {
    const K = PENDING_KINDS[kind], { base, next } = edit;
    if (K.sent && K.sent(next, server)) return server;
    const had = new Set((base[K.log] || []).map(_peKey)), there = new Set((server[K.log] || []).map(_peKey));
    const added = (next[K.log] || []).map(_peKey).filter(k => k && !had.has(k));
    if (added.length && added.every(k => there.has(k))) return server;
    const out = mergeEdit(base, next, server);
    if (K.fix) K.fix(base, next, server, out);
    if (Array.isArray(out[K.log])) out[K.log] = out[K.log].slice(-K.max);
    out.updatedAt = Math.max(Number(server.updatedAt) || 0, Number(next.updatedAt) || 0);
    return out;
}

// ---- The edits waiting on this device ----
function _peAll() {
    try { const l = JSON.parse(localStorage.getItem(PENDING_EDITS_KEY) || '[]'); return Array.isArray(l) ? l.filter(e => e && PENDING_KINDS[e.kind] && e.base && e.next) : []; }
    catch (_) { return []; }
}
function _peStore(list) {
    try { if (list.length) localStorage.setItem(PENDING_EDITS_KEY, JSON.stringify(list)); else localStorage.removeItem(PENDING_EDITS_KEY); return true; }
    catch (_) { return false; }   // storage full or blocked
}
const _peMine = kind => _peAll().filter(e => e.uid === myUid() && (!kind || e.kind === kind));
function pendingEditIds(kind) { return _peMine(kind).map(e => e.recId); }

// A list as it came in, with this device's waiting edits on top.
function withPendingEdits(kind, list) {
    _peRaw[kind] = list;
    const edits = _peMine(kind);
    if (!edits.length) return list;
    _peSoon();
    return list.map(r => edits.filter(e => e.recId === r.id).reduce((cur, e) => {
        try { return applyPendingEdit(kind, e, cur); } catch (_) { return cur; }   // will be refused: the server's record as it is
    }, r));
}
// Shows the list again with the edits just made (Firestore gives no snapshot for them until they are sent).
function showPendingEdits(kind) { if (_peRaw[kind] && _peMine(kind).length) PENDING_KINDS[kind].apply()(_peRaw[kind]); }
// Changes a record that exists: base = the record the edit started from, next =
// that record edited, current = what the list shows now. Returns the record to
// show and a promise that settles when the server has answered.
function saveEdit(kind, base, next, current, wholeSave) {
    base = JSON.parse(JSON.stringify(base)); next = JSON.parse(JSON.stringify(next));
    const id = `${Date.now().toString(36)}-${++_peSeq}-${Math.random().toString(36).slice(2, 7)}`;
    const edit = { id, kind, recId: next.id, uid: myUid(), base, next };
    let rec;
    try { rec = applyPendingEdit(kind, edit, current || base); } catch (err) { return { rec: current || base, promise: Promise.reject(err) }; }   // changed while it was open here
    // An older firebase-init.js, or no room to keep the edit: the whole record, as before.
    if (typeof (window.cloud && window.cloud.mergeRecord) !== 'function' || !_peStore(_peAll().concat([edit]))) return { rec, promise: cloudCall(wholeSave, rec) };
    const promise = new Promise((resolve, reject) => _peWaiting.set(id, { resolve, reject }));
    refreshQueued(kind);
    flushPendingEdits();
    return { rec, promise };
}
// A check (approve / send back) of a record that has an approval.
function sendCheck(kind, read, rec, wholeSave) {
    const { promise } = saveEdit(kind, read, rec, read, wholeSave);
    showPendingEdits(kind);
    return promise;
}
// Why an edit could not be put on the record, or '' when it was refused for another reason.
function pendingEditRefusal(err) {
    return err && ['changed-meanwhile', 'record-gone', 'not-found'].includes(err.code) ? `Not saved — ${pendingEditError(err)}` : '';
}
// What a form changed, put on the record as it is now (the form may have been open for a while).
function mergeFormEdit(base, form, current) { return mergeEdit(base, { ...base, ...form }, current); }
// Devices and implements: only the fields that differ go out (Firestore queues them itself
// when offline). maps = fields that are a map with one entry per site.
function saveChangedFields(kind, pairs, wholeSave, maps = []) {
    if (typeof (window.cloud && window.cloud.updateRecordFields) !== 'function')
        return Promise.all(pairs.map(([, after]) => cloudCall(wholeSave, after)));   // an older firebase-init.js
    const items = pairs.map(([before, after, always = []]) => {
        const it = { id: after.id, fields: { updatedAt: after.updatedAt || Date.now() }, maps: {} };
        Object.keys(after).forEach(k => {
            if (k === 'id' || after[k] === undefined || (!always.includes(k) && _peUntouched(before[k], after[k]))) return;
            if (!maps.includes(k)) { it.fields[k] = after[k]; return; }
            const b = before[k] || {}, a = after[k] || {}, m = {};
            new Set([...Object.keys(b), ...Object.keys(a)]).forEach(e => { if (!_peSame(b[e], a[e])) m[e] = a[e] === undefined ? null : a[e]; });
            if (Object.keys(m).length) it.maps[k] = m;
        });
        return it;
    });
    return cloudCall('updateRecordFields', kind, items);
}
function dropPendingEdits(kind, recId) {
    _peStore(_peAll().filter(e => !(e.kind === kind && e.recId === recId && e.uid === myUid())));
    refreshQueued(kind);
}

// ---- Sending ----
function _peSoon(ms) {
    clearTimeout(_peTimer);
    _peTimer = setTimeout(flushPendingEdits, ms || 0);
}
// Refused for good; anything else (no signal, a busy record) is tried again.
const _PE_FINAL = ['permission-denied', 'invalid-argument', 'record-gone', 'not-found', 'failed-merge', 'changed-meanwhile'];
async function _peSend(e) {
    const merge = server => {
        const K = PENDING_KINDS[e.kind];
        const raw = K.tidy ? K.tidy(server) : K.shape && window.DailyCore && DailyCore.tidy ? DailyCore.tidy(server, DailyCore.SHAPES[K.shape]) : server;
        try { return applyPendingEdit(e.kind, e, raw); } catch (err) { throw Object.assign(err, { code: err.code || 'failed-merge' }); }
    };
    for (let i = 0; ; i++) {
        try { return await window.cloud.mergeRecord(e.kind, e.recId, merge); }
        catch (err) {
            if (!err || err.code !== 'record-missing') throw err;
            // Not on the server: made on this device and still on its way, or deleted by someone.
            if (await cloudHasPendingWrites()) throw Object.assign(new Error('the new record is still being sent'), { code: 'unavailable' });
            if (i) throw Object.assign(new Error('deleted'), { code: 'record-gone' });
        }
    }
}
async function _peFlush() {
    for (;;) {
        const e = _peMine()[0];
        if (!e || !currentUser || !navigator.onLine) return;
        let rec = null, error = null;
        try { rec = await _peSend(e); } catch (err) { error = err || new Error('failed'); }
        if (error && !_PE_FINAL.includes(error.code)) { console.warn('[edits] not sent yet:', error.code || error.message); _peSoon(20000); return; }
        _peStore(_peAll().filter(x => x.id !== e.id));
        if (myUid() !== e.uid) return;
        const w = _peWaiting.get(e.id);
        _peWaiting.delete(e.id);
        if (rec && _peRaw[e.kind]) _peRaw[e.kind] = _peRaw[e.kind].map(r => r.id === e.recId ? rec : r);
        refreshQueued(e.kind);
        if (_peRaw[e.kind]) PENDING_KINDS[e.kind].apply()(_peRaw[e.kind]);
        if (!error) { if (w) w.resolve(rec); continue; }
        // Made before the app was reopened: nobody is waiting for the answer, so say it here.
        if (w) w.reject(error);
        else showToast(`${PENDING_KINDS[e.kind].name(e.next)} could not be saved — ${pendingEditError(error)}`, 'error');
    }
}
function pendingEditError(err) {
    if (err && err.code === 'changed-meanwhile') return 'it was changed or checked meanwhile — open it again';
    return err && (err.code === 'record-gone' || err.code === 'not-found') ? 'it was deleted meanwhile' : plainSaveError(err);
}
async function flushPendingEdits() {
    if (_peBusy) { _peAgain = true; return; }
    if (!window.cloud || !window.cloud.isReady || typeof window.cloud.mergeRecord !== 'function' || !currentUser) return;
    _peBusy = true;
    try {
        // One open tab sends at a time, so an edit is not put on the record twice.
        if (navigator.locks) await navigator.locks.request('ot-pending-edits', _peFlush); else await _peFlush();
        // Sent by another tab: its answer is ours too.
        const left = new Set(_peAll().map(e => e.id));
        _peWaiting.forEach((w, id) => { if (!left.has(id)) { _peWaiting.delete(id); w.resolve(); } });
    } catch (err) { console.error('[edits] sending failed:', err); _peSoon(20000); }
    finally { _peBusy = false; if (_peAgain) { _peAgain = false; _peSoon(); } }
}
function resetPendingEdits() { clearTimeout(_peTimer); Object.keys(_peRaw).forEach(k => delete _peRaw[k]); _peWaiting.clear(); }
window.addEventListener('online', () => _peSoon(500));

__otPartLoaded('pending-edits');
