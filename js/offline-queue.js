// @part offline-queue — Not saved / waiting to send: what was typed offline or refused by the server
// ============================================================
// NOT SAVED — keep what was typed when the server refuses a save
// ------------------------------------------------------------
// Forms close the moment Save is pressed: offline, the write is queued and
// that IS saved. But when the server later REFUSES the write, the form was
// long gone — the report, its photos, everything typed in the field — and
// all that was left was a 4-second toast, sometimes in developer words. Now
// the form's contents are kept, and a notice that stays until it is dealt
// with offers to open the form again exactly as it was.
// ============================================================
const _unsent = new Map();   // key -> { label, reason, reopen }
let _unsentSeq = 0;

// Every field of a form, by id — enough to put it back as it was.
function captureFormState(formId) {
    const vals = {};
    document.querySelectorAll(`#${formId} input, #${formId} select, #${formId} textarea`).forEach(el => {
        if (!el.id || el.type === 'file') return;
        vals[el.id] = (el.type === 'checkbox' || el.type === 'radio') ? el.checked : el.value;
    });
    return vals;
}
function applyFormState(vals) {
    Object.keys(vals || {}).forEach(id => {
        const el = document.getElementById(id);
        if (!el) return;
        if (el.type === 'checkbox' || el.type === 'radio') el.checked = !!vals[id];
        else el.value = vals[id];
    });
}

// Why a save did not land, in words for the person holding the phone. The
// rules hint is for the one account that can act on it.
function plainSaveError(err) {
    const code = err && err.code;
    if (code === 'stale-client') return 'an old version of the app is still running — reload the page, then open it again';
    if (code === 'permission-denied') return isOwner()
        ? 'the server refused it — check this account\'s access, or re-publish firestore.rules'
        : 'the server refused it — your access may not allow this, or it was checked or locked in the meantime';
    if (code === 'unavailable' || code === 'deadline-exceeded') return 'the server could not be reached';
    return 'the server refused it';
}

function rememberUnsent(label, err, reopen) {
    const key = 'u' + (++_unsentSeq);
    _unsent.set(key, { label, reason: plainSaveError(err), reopen });
    renderUnsentNotice();
    return key;
}
function reopenUnsent(key) {
    const u = _unsent.get(key);
    if (!u) return;
    // false: the form did not open (no edit access any more, the vehicle was
    // retired, or the user kept a form they were typing in) — keep the entry.
    if (u.reopen() === false) return;
    _unsent.delete(key);
    renderUnsentNotice();
}
function dismissUnsent(key) {
    if (!_unsent.has(key)) return;
    if (!confirm('Discard this unsaved entry? What was typed — and any photos — will be lost.')) return;
    _unsent.delete(key);
    renderUnsentNotice();
}
function renderUnsentNotice() {
    let box = document.getElementById('unsentNotice');
    if (!_unsent.size) { if (box) box.remove(); return; }
    if (!box) {
        box = document.createElement('div');
        box.id = 'unsentNotice';
        box.className = 'unsent-notice';
        box.setAttribute('role', 'alert');
        document.body.appendChild(box);
    }
    box.innerHTML = [..._unsent.entries()].map(([k, u]) => `<div class="unsent-notice__row">
        <i class="fas fa-triangle-exclamation"></i>
        <span class="unsent-notice__text"><strong>Not saved:</strong> ${escapeHtml(u.label)} — ${escapeHtml(u.reason)}. What you typed is kept.</span>
        <span class="unsent-notice__acts">
            <button type="button" class="btn btn-primary btn-sm" onclick="reopenUnsent(${jsArg(k)})">Open it again</button>
            <button type="button" class="btn btn-secondary btn-sm" onclick="dismissUnsent(${jsArg(k)})">Discard</button>
        </span></div>`).join('');
}
function clearUnsent() { _unsent.clear(); renderUnsentNotice(); }

// ---- per form: what to keep, and how to open it again ----
function _snapWorkLog() {
    return { vals: captureFormState('workLogForm'), jobs: JSON.parse(JSON.stringify(_wlJobs)),
             photos: _wlPhotosDirty ? _wlPhotos.slice() : null };
}
function _reopenWorkLog(snap) {
    const id = snap.vals.editWorkLogId;
    const w = id && workLogs.find(x => x.id === id);
    if (w && !snap.photos && canEditTeamRecord(w)) editWorkLog(id); else showAddWorkLogForm();
    applyFormState(snap.vals);
    ensureMemberOption('wlMember', snap.vals.wlMember);
    _wlJobs = JSON.parse(JSON.stringify(snap.jobs || []));
    if (snap.photos) { _wlPhotosGen++; _wlPhotos = snap.photos.slice(); _wlPhotosDirty = true; _wlPhotosLoading = false; }
    renderWorkLogJobs();
    renderWorkLogPhotos();
    // What it holds was never saved — when it did open (it may be refused).
    const opened = document.getElementById('workLogModal').classList.contains('open');
    if (opened) _formReopened.add('workLogForm');
    return opened;
}
function _snapLeave() {
    return { vals: captureFormState('leaveForm'), docs: _lvDocsDirty ? _lvDocs.slice() : null };
}
function _reopenLeave(snap) {
    const id = snap.vals.editLeaveId;
    const r = id && leaveRequests.find(x => x.id === id);
    if (r && !snap.docs && canEditTeamRecord(r)) editLeave(id); else showAddLeaveForm();
    applyFormState(snap.vals);
    ensureMemberOption('lvMember', snap.vals.lvMember);
    if (snap.docs) { _lvDocsGen++; _lvDocs = snap.docs.slice(); _lvDocsDirty = true; _lvDocsLoading = false; }
    renderLeaveDocs();
    const opened = document.getElementById('leaveModal').classList.contains('open');
    if (opened) _formReopened.add('leaveForm');
    return opened;
}
function _snapInspection(rec) {
    return { rec: { ...rec }, vals: captureFormState('inspectionForm'), results: { ..._insResults },
             photos: _insPhotosDirty ? { ..._insPhotos } : null };
}
function _reopenInspection(snap) {
    _openInspectionModal(snap.rec, snap.rec.unitId, snap.rec.planId);
    applyFormState(snap.vals);
    _insResults = { ...snap.results };
    if (snap.photos) { _insGen++; _insPhotos = { ...snap.photos }; _insPhotosDirty = true; _insPhotosLoading = false; _insPhotosFailed = false; }
    renderInspectionComponents(snap.rec);
    inspectionComponents().forEach(c => renderInspectionPhoto(c.key));
    const opened = document.getElementById('inspectionModal').classList.contains('open');
    if (opened) _formReopened.add('inspectionForm');
    return opened;
}
function _snapDamage() {
    return { vals: captureFormState('damageForm'), photo: _dmgPhotoDirty ? _dmgPhotoData : null, photoDirty: _dmgPhotoDirty,
             after: _dmgAfterDirty ? _dmgAfterData : null, afterDirty: _dmgAfterDirty };
}
function _reopenDamage(snap) {
    const id = snap.vals.editDamageId;
    if (id && globalDamages.some(d => d.id === id)) editDamage(id); else showAddDamageForm();
    applyFormState(snap.vals);
    if (!id) onDamageAlreadyRepairedChange();
    if (snap.photoDirty) { _dmgPhotoData = snap.photo || ''; _dmgPhotoDirty = true; _dmgPhotoLoading = false; setDamagePhotoPreview('before'); }
    if (snap.afterDirty) { _dmgAfterData = snap.after || ''; _dmgAfterDirty = true; _dmgAfterLoading = false; setDamagePhotoPreview('after'); }
    const opened = document.getElementById('damageModal').classList.contains('open');
    if (opened) _formReopened.add('damageForm');
    return opened;
}

// ============================================================
// WAITING TO SEND — everything written offline, not just inspections
// ------------------------------------------------------------
// Daily reports, leave requests and damage records written with no signal
// sit in Firestore's queue on this phone until it reaches the server. Only
// inspections used to show it; the rest showed "Pending" like any sent report
// — and signing out of a shared crew phone held them back unseen until the
// same person signed in on it again. Now each list marks its rows, the top
// bar counts them, and sign-out names them.
// 2.45.0: tickets, projects, jobs and purchase requests too — their lists
// reported what was waiting, but setQueued dropped kinds missing here, so
// "Sign out & erase" and the automatic device erase deleted them unannounced.
// ============================================================
const _queued = { workLogs: new Set(), leaveRequests: new Set(), damages: new Set(),
    tickets: new Set(), projects: new Set(), otJobs: new Set(), purchaseRequests: new Set(),
    inspections: new Set(), inspectionPlans: new Set(), paddocks: new Set() };   // these three: only edits that wait (pending-edits.js)
const QUEUED_NOUN = { workLogs: 'daily report', leaveRequests: 'leave / sick request', damages: 'damage record',
    tickets: 'ticket', projects: 'project', otJobs: 'job', purchaseRequests: 'purchase request',
    inspections: 'inspection check', inspectionPlans: 'inspection schedule', paddocks: 'paddock list change' };
let _queuedLast = 0;

const _queuedDocs = {};   // kind -> ids Firestore still holds
function setQueued(kind, ids) {
    if (!_queued[kind]) return;
    _queuedDocs[kind] = ids || [];
    refreshQueued(kind);
}
// With the edits that wait beside it (pending-edits.js).
function refreshQueued(kind) {
    _queued[kind] = new Set([...(_queuedDocs[kind] || []), ...pendingEditIds(kind)]);
    renderQueuedPill();
}

function queuedTag(kind, id) {
    return _queued[kind] && _queued[kind].has(id)
        ? '<span class="ins-tag ins-tag--queued q-tag" title="Saved on this device, not yet on the server"><i class="fas fa-cloud-arrow-up"></i> Waiting to send</span>'
        : '';
}

// ["2 daily reports", "1 inspection report", …] — only what is waiting.
function queuedSummary(insCount) {
    const out = [];
    Object.keys(_queued).forEach(k => { const n = _queued[k].size; if (n) out.push(`${n} ${QUEUED_NOUN[k]}${n === 1 ? '' : 's'}`); });
    const ins = insCount == null ? insQueuedIds.size : insCount;
    if (ins) out.push(`${ins} inspection report${ins === 1 ? '' : 's'}`);
    return out;
}

function renderQueuedPill() {
    const parts = queuedSummary();
    const total = Object.values(_queued).reduce((n, s) => n + s.size, 0) + insQueuedIds.size;
    let pill = document.getElementById('queuedPill');
    if (!pill) {
        const host = document.querySelector('.header__status');
        if (!host) return;
        pill = document.createElement('span');
        pill.id = 'queuedPill';
        pill.className = 'queued-pill';
        pill.setAttribute('role', 'status');
        host.appendChild(pill);
    }
    pill.style.display = total ? '' : 'none';
    pill.innerHTML = total ? `<i class="fas fa-cloud-arrow-up"></i> ${total} waiting to send` : '';
    pill.title = total ? `Saved on this device, sent when the signal returns: ${parts.join(', ')}` : '';
    // Inspections say so themselves (applyCloudInspectionsSnapshot).
    const others = total - insQueuedIds.size;
    if (_queuedLast > 0 && total === 0 && _queuedLastOthers > 0) showToast('Everything saved offline has now been sent', 'success');
    _queuedLast = total;
    _queuedLastOthers = others;
}
let _queuedLastOthers = 0;

__otPartLoaded('offline-queue');
