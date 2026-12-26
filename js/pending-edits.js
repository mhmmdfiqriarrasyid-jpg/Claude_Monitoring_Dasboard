// @part pending-edits — Tickets, projects and Daily Report checks: an edit changes the server's record, it never replaces it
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
    if (x.at && x.type) return `e:${x.at}|${x.type}|${x.byUid || x.by || ''}`;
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
    if (_peSame(base, next) || (_peEmpty(base) && _peEmpty(next))) return server === undefined ? next : server;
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
const _PE_WL_CHECK = ['approval', 'approvedBy', 'approvedByEmail', 'approvedAt', 'revisionNote', 'reviewedBy', 'reviewedAt', 'updatedAt', 'photos'];
const PENDING_KINDS = {
    tickets: { shape: 'ticket', log: 'events', max: 300, apply: () => applyTicketsSnapshot, fix(base, next, server, out) {
        // Both moved the status: work already finished (or reopened) by someone else is not undone
        // by an edit made before that was known. The edit's note stays in the timeline.
        if (server.status === base.status || next.status === base.status || server.status === next.status && !TK_DONE.includes(next.status)) return;
        const was = TK_DONE.includes(base.status), now = TK_DONE.includes(server.status), to = TK_DONE.includes(next.status);
        if (!now && !to) { if (_PE_TK_ORDER.indexOf(server.status) > _PE_TK_ORDER.indexOf(next.status)) out.status = server.status; return; }
        if ((!was && now) || (was && !now && to)) ['status', 'resolution', 'resolvedAt', 'closedAt'].forEach(k => { if (server[k] === undefined) delete out[k]; else out[k] = server[k]; });
    } },
    projects: { shape: 'project', log: 'updates', max: 300, apply: () => applyProjectsSnapshot, fix(base, next, server, out) {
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
    // 2.55.3: approve / send back a Daily Report. Not merged into a report that changed
    // since: nobody approves what they have not read. Then it is refused, with a message.
    workLogs: { shape: 'workLog', apply: () => applyCloudWorkLogsSnapshot, sent: (next, server) => next.approval === server.approval
            && (next.approval === 'approved' ? next.approvedAt === server.approvedAt : next.reviewedAt === server.reviewedAt),
        fix(base, next, server) {
            const st = r => r.approval || 'pending', skip = new Set(_PE_WL_CHECK);
            const same = [...new Set([...Object.keys(base), ...Object.keys(server)])].every(k => skip.has(k) || _peSame(base[k], server[k]));
            const open = st(server) === 'pending' || (next.approval === 'revision' && st(server) === 'approved');
            if (!same || !open) throw Object.assign(new Error('the report changed'), { code: 'changed-meanwhile' });
        } }
};
// One edit { base, next } on the server's record. An edit whose log entry is
// there already was sent before (the answer got lost): it changes nothing.
function applyPendingEdit(kind, edit, server) {
    const K = PENDING_KINDS[kind], { base, next } = edit;
    if (K.sent && K.sent(next, server)) return server;
    const had = new Set((base[K.log] || []).map(_peKey)), there = new Set((server[K.log] || []).map(_peKey));
    const added = (next[K.log] || []).map(_peKey).filter(k => k && !had.has(k));
    if (added.length && added.every(k => there.has(k))) return server;
    const out = mergeEdit(base, next, server);
    K.fix(base, next, server, out);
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
    const rec = applyPendingEdit(kind, edit, current || base);
    // An older firebase-init.js, or no room to keep the edit: the whole record, as before.
    if (typeof (window.cloud && window.cloud.mergeRecord) !== 'function' || !_peStore(_peAll().concat([edit]))) return { rec, promise: cloudCall(wholeSave, rec) };
    const promise = new Promise((resolve, reject) => _peWaiting.set(id, { resolve, reject }));
    refreshQueued(kind);
    flushPendingEdits();
    return { rec, promise };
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
        const raw = window.DailyCore && DailyCore.tidy ? DailyCore.tidy(server, DailyCore.SHAPES[PENDING_KINDS[e.kind].shape]) : server;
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
        else showToast(`${{ tickets: `A change to ticket ${e.next.no || ''}`, projects: `A change to project "${e.next.name || ''}"`,
            workLogs: `Your check of the Daily Report of ${e.next.memberName || ''} (${e.next.date || ''})` }[e.kind]} could not be saved — ${pendingEditError(error)}`, 'error');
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
