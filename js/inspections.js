// @part inspections — Pengecekan alat berat: heavy-equipment checks
// ============================================================
// PENGECEKAN ALAT BERAT — heavy-equipment checks
// ------------------------------------------------------------
// A technician checks a heavy unit's four components (Camera AI, Telematic
// Box, Switch Limiter, Rotary Lamp), one photo each, and files a report that
// goes through the same Draf → Kirim → Menunggu → Disetujui / Perlu Revisi
// flow as the daily report — on its own two grants (inspection /
// inspectionApprove), enforced in firestore.rules.
//
// The next check is due INSPECTION_INTERVAL_DAYS after the ACTUAL check date
// of the unit's latest sent report — not the scheduled date — so a check
// done three days late moves the next one with it. A schedule (inspectionPlans)
// lists the units to check on a day; a unit can always be checked outside it.
//
// Components found broken reach the damage log only once a report is
// approved, and only through someone allowed to write it (see
// applyInspectionFindings).
// ============================================================
const INS_AREAS = { edit: 'inspection', approve: 'inspectionApprove' };
const INSPECTION_INTERVAL_DAYS = 14;
const INSPECTION_SOON_DAYS = 3;
// Four photos share one document under Firestore's 1 MB cap.
const INS_PHOTO_OPTS = { maxDim: 1024, maxBytes: 200 * 1024, quality: 0.7 };
const INS_RESULT = { good: 'Good', bad: 'Damaged' };
const _insPhotoCache = new Map();   // report id -> { componentKey: dataURL }
let inspectionTab = 'status';

function inspectionComponents() { return UNIT_GROUPS.heavy.components; }

function inspectableUnits() {
    return globalData.filter(u => isHeavy(u))
        .sort((a, b) => String(a.name || '').localeCompare(String(b.name || '')));
}

function generateInspectionId() {
    return 'ins_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}
function generateInspectionPlanId() {
    return 'inp_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

function daysFromTo(fromIso, toIso) {
    const a = parseLocalDate(fromIso), b = parseLocalDate(toIso);
    if (!a || !b) return 0;
    return Math.round((b - a) / 86400000);
}

function canPlanInspections() {
    return hasAccess('inspection', 'edit') || hasAccess('inspectionApprove', 'edit');
}

function inspectionUnitLabel(rec) {
    const live = liveUnitFor({ unitId: rec.unitId, sn: rec.sn });
    return (live && live.name) || rec.unitName || rec.sn || '(unit)';
}

// A sent report counts as the unit having been checked — waiting, approved,
// or sent back to have the REPORT fixed (the check itself happened). A draft
// does not: nothing has been handed in.
function lastInspectionFor(unitId) {
    let best = null;
    inspections.forEach(r => {
        if (r.unitId !== unitId || !isSubmitted(r) || !r.date) return;
        if (!best || r.date > best.date || (r.date === best.date && (r.submittedAt || 0) > (best.submittedAt || 0))) best = r;
    });
    return best;
}

function inspectionStatusFor(unit, today) {
    today = today || toISODate();
    const last = lastInspectionFor(unit.id);
    if (!last) return { key: 'never', label: 'Never checked', last: null, next: '', days: null };
    const next = addDaysISO(last.date, INSPECTION_INTERVAL_DAYS);
    const days = daysFromTo(today, next);
    if (days < 0) return { key: 'overdue', label: `${-days} days overdue`, last, next, days };
    if (days <= INSPECTION_SOON_DAYS) return { key: 'soon', label: days === 0 ? 'Today' : `in ${days} days`, last, next, days };
    return { key: 'ok', label: `in ${days} days`, last, next, days };
}

function inspectionBadBits(rec) {
    return inspectionComponents().filter(c => (rec.results || {})[c.key] === 'bad');
}

function inspectionResultSummary(rec) {
    const bad = inspectionBadBits(rec);
    if (!bad.length) return { tone: 'good', text: 'All good' };
    return { tone: 'bad', text: `${bad.length} damaged: ${bad.map(c => c.label).join(', ')}` };
}

// Done for a plan: a sent report linked to it, or any sent report of that
// unit on or after the plan date (checked "outside" the plan still counts).
function planUnitDone(plan, unitId) {
    return inspections.some(r => r.unitId === unitId && isSubmitted(r)
        && (r.planId === plan.id || (r.date && r.date >= plan.date)));
}

function planProgress(plan) {
    // A unit deleted since the schedule was made can no longer be checked;
    // left in, it held the plan at "x/y · overdue" for good. One already
    // checked still counts — its report exists.
    const known = globalData.length ? new Set(globalData.map(u => u.id)) : null;
    const ids = (plan.unitIds || []).filter(id => !known || known.has(id) || planUnitDone(plan, id));
    const done = ids.filter(id => planUnitDone(plan, id)).length;
    return { done, total: ids.length };
}

// The open plan a check of this unit belongs to: the earliest one that lists
// it and is not yet done for it.
function openPlanFor(unitId) {
    return inspectionPlans
        .filter(p => (p.unitIds || []).includes(unitId) && !planUnitDone(p, unitId))
        .sort((a, b) => String(a.date).localeCompare(String(b.date)))[0] || null;
}

// ---- Snapshots ----
// Reports filed on this device that the server has not acknowledged yet —
// a check done where there is no signal. Firestore keeps them in its
// on-device queue (it survives closing the app) and sends them by itself.
let insQueuedIds = new Set();

function applyCloudInspectionsSnapshot(list, queuedIds) {
    _markLoaded('inspections');
    const before = insQueuedIds.size;
    insQueuedIds = new Set(queuedIds || []);
    if (before && !insQueuedIds.size) showToast('All inspection reports have been sent', 'success');
    renderQueuedPill();
    inspections = withPendingEdits('inspections', (list || []).slice()).sort((a, b) =>
        String(b.date || '').localeCompare(String(a.date || '')) || ((b.createdAt || 0) - (a.createdAt || 0)));
    if (currentView === 'inspection') renderInspectionView();
    if (currentView === 'editUnits') renderEditTable();
    scheduleDecisionRefresh();
}

function applyCloudInspectionPlansSnapshot(list) {
    _markLoaded('inspectionPlans');
    inspectionPlans = withPendingEdits('inspectionPlans', (list || []).slice()).sort((a, b) => String(b.date || '').localeCompare(String(a.date || '')));
    if (currentView === 'inspection') renderInspectionView();
    scheduleDecisionRefresh();
}

// ---- View ----
function switchInspectionTab(tab) {
    inspectionTab = ['status', 'plans', 'reports'].includes(tab) ? tab : 'status';
    renderInspectionView();
}

function renderInspectionView() {
    const panels = { status: 'insStatusPanel', plans: 'insPlansPanel', reports: 'insReportsPanel' };
    document.querySelectorAll('#viewInspection .ins-tab').forEach(btn => {
        const on = btn.dataset.tab === inspectionTab;
        btn.classList.toggle('active', on);
        btn.setAttribute('aria-selected', on ? 'true' : 'false');
    });
    Object.entries(panels).forEach(([k, id]) => {
        const el = document.getElementById(id);
        if (el) el.style.display = k === inspectionTab ? '' : 'none';
    });
    document.querySelectorAll('#viewInspection .insplan-edit').forEach(b => { b.style.display = canPlanInspections() ? '' : 'none'; });

    const today = toISODate();
    const st = inspectableUnits().map(u => inspectionStatusFor(u, today));
    const setText = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    setText('insKpiOverdue', st.filter(s => s.key === 'overdue').length);
    setText('insKpiSoon', st.filter(s => s.key === 'soon').length);
    setText('insKpiNever', st.filter(s => s.key === 'never').length);
    const pending = inspections.filter(r => workLogApproval(r) === 'pending').length;
    setText('insKpiPending', pending);
    // Tab pills: reports waiting for a decision, schedules with units left.
    const pill = (id, n) => { const el = document.getElementById(id); if (el) { el.textContent = n; el.hidden = !n; } };
    pill('insPendingCount', pending);
    pill('insPlanOpenCount', inspectionPlans.filter(p => { const pr = planProgress(p); return pr.done < pr.total; }).length);

    if (inspectionTab === 'status') renderInspectionStatus();
    else if (inspectionTab === 'plans') renderInspectionPlans();
    else renderInspectionReports();
    renderInspectionSyncNotice();
    updateMyTeamNotices();
}

// A unit snapshot moves units in and out of the list, and an access change
// decides who sees "Log check" and "Review": redraw the open page.
document.addEventListener('ot:data', () => { if (currentView === 'inspection') renderInspectionView(); });
document.addEventListener('ot:gating', () => { if (currentView === 'inspection') renderInspectionView(); });

function renderInspectionSyncNotice() {
    const el = document.getElementById('insSyncNotice');
    if (el) {
        const n = inspections.filter(r => insQueuedIds.has(r.id)).length;
        const offline = !navigator.onLine;
        // Without the persistent cache the queue lives only in this tab.
        const volatile = !!(window.cloud && window.cloud.cacheMode && window.cloud.cacheMode !== 'persistent-multitab');
        let html = '';
        if (n) {
            html = `<i class="fas fa-cloud-arrow-up"></i><strong>${n} ${n === 1 ? 'report is' : 'reports are'} waiting to be sent.</strong> ${
                offline ? 'They are saved on this device and will be sent automatically when the signal returns.'
                        : 'Sending now…'} ${
                volatile ? 'Keep this tab open until they are sent.' : 'You can close the app — they will be sent the next time it is opened with a signal.'}`;
        } else if (offline) {
            html = '<i class="fas fa-wifi"></i>No signal — you can still fill in check reports. They are saved on this device and sent when the signal returns.';
        }
        el.innerHTML = html;
        el.className = 'ins-sync' + (n ? '' : ' ins-sync--offline');
        el.style.display = html ? '' : 'none';
    }
    const m = document.getElementById('insModalOffline');
    if (m) m.style.display = navigator.onLine ? 'none' : '';
}

const INS_STATUS_ORDER = { overdue: 0, soon: 1, never: 2, ok: 3 };

function insStatusBadge(s) {
    return `<span class="ins-st ins-st--${s.key}" title="${escapeHtml(s.next ? 'Next check ' + s.next : 'No check report submitted yet')}">${escapeHtml(s.label)}</span>`;
}

// "5 Oct" — with the year when it is not this year. Tables keep the ISO date
// in the cell's title.
function fpShortDate(iso) {
    const d = parseLocalDate(iso);
    if (!d) return iso || '';
    const opts = { day: 'numeric', month: 'short' };
    if (d.getFullYear() !== new Date().getFullYear()) opts.year = 'numeric';
    return d.toLocaleDateString('en-GB', opts);
}

// Status chips above the table. #insStatusFilter (hidden) keeps the choice.
const INS_STATUS_CHIPS = [['', 'All'], ['overdue', 'Overdue'], ['soon', 'Due soon'], ['never', 'Never checked'], ['ok', 'OK']];

function setInspectionStatusFilter(key) {
    const sel = document.getElementById('insStatusFilter');
    if (sel) sel.value = key || '';
    renderInspectionStatus();
}

function renderInspectionStatusChips(all, filter) {
    const box = document.getElementById('insStatusChips');
    if (!box) return;
    // Redrawn on every click: keep the keyboard on the chip just pressed.
    const hadFocus = box.contains(document.activeElement);
    box.innerHTML = INS_STATUS_CHIPS.map(([k, label]) => {
        const n = k ? all.filter(x => x.s.key === k).length : all.length;
        return `<button type="button" class="fp-chip-btn" aria-pressed="${filter === k}" onclick="setInspectionStatusFilter(${jsArg(k)})">${escapeHtml(label)} · ${n}</button>`;
    }).join('');
    if (hadFocus) box.querySelector('[aria-pressed="true"]')?.focus();
}

const FP_ICON_EXCAVATOR = '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="2" y="16" width="12" height="4.5" rx="2.25"></rect><path d="M3.5 16v-3.5h8.5V16"></path><path d="M5.5 12.5V9h4l1.5 3.5"></path><path d="M12 12.5l4.5-7 3.5 3"></path><path d="M20 8.5l1.5 5.5h-4"></path></svg>';

// Next check: the due date as a chip, and the schedule the unit is on.
function insNextCell(u, s) {
    const plan = openPlanFor(u.id);
    const planned = plan ? `Planned ${fpShortDate(plan.date)}` : '';
    if (s.key === 'never') {
        return plan ? `<span class="ins-st ins-st--planned" title="${escapeHtml('Schedule ' + plan.date)}">${escapeHtml(planned)}</span>`
                    : '<span class="ins-st ins-st--never" title="No check report submitted yet">Not planned</span>';
    }
    const text = s.key === 'overdue' ? s.label : s.key === 'soon' ? `${fpShortDate(s.next)} · ${s.label}` : fpShortDate(s.next);
    const sub = [s.key === 'overdue' ? `Was due ${fpShortDate(s.next)}` : '', planned].filter(Boolean).join(' · ');
    return `<span class="ins-st ins-st--${s.key}" title="${escapeHtml('Next check ' + s.next + (s.key === 'ok' ? ' · ' + s.label : ''))}">${escapeHtml(text)}</span>${
        sub ? `<span class="fp-sub">${escapeHtml(sub)}</span>` : ''}`;
}

function renderInspectionStatus() {
    const tbody = document.getElementById('insStatusBody');
    if (!tbody) return;
    const filter = document.getElementById('insStatusFilter')?.value || '';
    const q = (document.getElementById('insStatusSearch')?.value || '').toLowerCase().trim();
    const today = toISODate();
    const canCheck = hasAccess('inspection', 'edit');
    const canPlan = canPlanInspections();
    const all = inspectableUnits().map(u => ({ u, s: inspectionStatusFor(u, today) }));
    renderInspectionStatusChips(all, filter);
    const rows = all
        .filter(({ u, s }) => (!filter || s.key === filter)
            && (!q || `${u.name} ${u.sn} ${u.assetCode || ''} ${u.machineType || ''} ${u.site || ''}`.toLowerCase().includes(q)))
        .sort((a, b) => (INS_STATUS_ORDER[a.s.key] - INS_STATUS_ORDER[b.s.key])
            || ((a.s.days == null ? 0 : a.s.days) - (b.s.days == null ? 0 : b.s.days))
            || String(a.u.name || '').localeCompare(String(b.u.name || '')));
    const count = document.getElementById('insStatusCount');
    if (count) count.textContent = rows.length === all.length ? '' : `${rows.length} of ${all.length} units`;
    if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="5" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            all.length ? 'No units match the filter' : 'No Heavy Equipment units in the Unit Database yet.'}</td></tr>`;
        return;
    }
    tbody.innerHTML = rows.map(({ u, s }) => {
        const name = u.name || u.sn || '-';
        const last = s.last;
        const appr = last ? workLogApproval(last) : '';
        const res = last ? inspectionResultSummary(last) : null;
        // A report still waiting is reviewed in Reports, by whoever may approve
        // it; a unit never checked and on no schedule is planned first.
        const review = last && appr === 'pending' && canApproveThisLog(last, INS_AREAS);
        const plan = !last && canPlan && !openPlanFor(u.id);
        const main = review
            ? `<button type="button" class="btn btn-secondary btn-sm" aria-label="Review the check report of ${escapeHtml(name)}" onclick="showInspectionHistory(${jsArg(u.id)})">Review</button>`
            : plan
            ? `<button type="button" class="btn btn-secondary btn-sm" aria-label="Plan a check for ${escapeHtml(name)}" onclick="planInspectionFor(${jsArg(u.id)})">Plan check</button>`
            : canCheck
            ? `<button type="button" class="btn ${s.key === 'overdue' ? 'btn-primary' : 'btn-secondary'} btn-sm" aria-label="Log a check for ${escapeHtml(name)}" onclick="showInspectionForm(${jsArg(u.id)})">Log check</button>`
            : '';
        return `<tr>
            <td data-label="Unit"><div class="fp-unit">
                <span class="fp-unit__icon" aria-hidden="true">${FP_ICON_EXCAVATOR}</span>
                <span class="fp-unit__text"><strong>${escapeHtml(name)}</strong><span class="fp-sub">${escapeHtml([u.machineType, u.assetCode].filter(Boolean).join(' · ') || '—')}</span></span>
            </div></td>
            <td data-label="Site" class="fp-muted">${escapeHtml(u.site || '—')}</td>
            <td data-label="Last check">${last ? `<div class="fp-stack">
                <span title="${escapeHtml(last.date)}">${escapeHtml(fpShortDate(last.date))}</span>
                <span class="fp-sub fp-sub--${res.tone}" title="${escapeHtml(res.text)}">${escapeHtml(res.text)}</span>
                ${appr !== 'approved' ? `<span class="fp-sub fp-sub--${appr}">${escapeHtml(appr === 'pending' ? 'Waiting for approval' : APPROVAL_STATES[appr].label)}</span>` : ''}
            </div>` : '<span class="fp-muted">Never checked</span>'}</td>
            <td data-label="Next check"><div class="fp-stack">${insNextCell(u, s)}</div></td>
            <td class="col-actions"><div class="fp-actions">
                ${main}
                <button type="button" class="btn btn-secondary btn-sm fp-icon-btn" title="Check history" aria-label="Check history for ${escapeHtml(name)}" onclick="showInspectionHistory(${jsArg(u.id)})"><i class="fas fa-clock-rotate-left" aria-hidden="true"></i><span class="fp-btn-label">History</span></button>
            </div></td>
        </tr>`;
    }).join('');
}

function showInspectionHistory(unitId) {
    const u = globalData.find(x => x.id === unitId);
    inspectionTab = 'reports';
    const s = document.getElementById('insReportSearch');
    if (s) s.value = u ? (u.name || u.sn || '') : '';
    renderInspectionView();
}

// ---- Schedule ----
function renderInspectionPlans() {
    const tbody = document.getElementById('insPlanBody');
    if (!tbody) return;
    const today = toISODate();
    const canCheck = hasAccess('inspection', 'edit');
    const canPlan = canPlanInspections();
    if (!inspectionPlans.length) {
        tbody.innerHTML = `<tr><td colspan="6" style="text-align:center;padding:24px;color:var(--text-secondary)">No inspection schedules yet.${
            canPlan ? ' Click <strong>Plan a check</strong> to get started.' : ''}</td></tr>`;
        return;
    }
    tbody.innerHTML = inspectionPlans.map((p, i) => {
        const pr = planProgress(p);
        const late = pr.done < pr.total && p.date < today;
        const chips = (p.unitIds || []).map(id => {
            const u = globalData.find(x => x.id === id);
            const done = planUnitDone(p, id);
            const name = u ? (u.name || u.sn) : '(unit deleted)';
            const btn = !done && u && canCheck
                ? ` <button type="button" class="ins-chip__go" title="Check ${escapeHtml(name)}" aria-label="Check ${escapeHtml(name)}" onclick="showInspectionForm(${jsArg(id)}, ${jsArg(p.id)})"><i class="fas fa-clipboard-check"></i></button>` : '';
            return `<span class="ins-chip ${done ? 'ins-chip--done' : ''}">${done ? '<i class="fas fa-check"></i> ' : ''}${escapeHtml(name)}${btn}</span>`;
        }).join('');
        return `<tr>
            <td>${i + 1}</td>
            <td data-label="Date" style="white-space:nowrap">${escapeHtml(p.date || '')}${p.date === today ? ' <span class="ins-st ins-st--soon">Today</span>' : ''}</td>
            <td data-label="Unit"><div class="ins-chips">${chips}</div></td>
            <td data-label="Progress"><span class="ins-st ins-st--${pr.done === pr.total ? 'ok' : late ? 'overdue' : 'soon'}">${pr.done}/${pr.total}${late ? ' · overdue' : pr.done === pr.total ? ' · done' : ''}</span></td>
            <td data-label="Notes" style="font-size:12px;color:var(--text-secondary)">${escapeHtml(p.note || '') || '—'}</td>
            <td class="col-actions">${canPlan ? `<div class="row-actions">
                <button class="btn btn-secondary" title="Edit schedule" aria-label="Edit schedule" onclick="showInspectionPlanForm(${jsArg(p.id)})"><i class="fas fa-pen"></i></button>
                <button class="btn btn-secondary" title="Delete schedule" aria-label="Delete schedule" onclick="deleteInspectionPlan(${jsArg(p.id)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button>
            </div>` : ''}</td>
        </tr>`;
    }).join('');
}

let _insPlanPick = new Set();
let _insPlanFormBase = null;   // the schedule as it was when its form opened

function showInspectionPlanForm(id) {
    if (!canPlanInspections()) { showToast('You do not have access to create inspection schedules', 'warning'); return; }
    const p = id ? inspectionPlans.find(x => x.id === id) : null;
    _insPlanFormBase = p;
    document.getElementById('editInspectionPlanId').value = p ? p.id : '';
    document.getElementById('inspectionPlanTitle').innerHTML = p
        ? '<i class="fas fa-calendar-check"></i> Edit Inspection Schedule'
        : '<i class="fas fa-calendar-plus"></i> Create Inspection Schedule';
    document.getElementById('insPlanDate').value = p ? (p.date || '') : toISODate();
    document.getElementById('insPlanNote').value = p ? (p.note || '') : '';
    document.getElementById('insPlanSearch').value = '';
    _insPlanPick = new Set(p ? (p.unitIds || []) : []);
    renderInspectionPlanPicker();
    document.getElementById('inspectionPlanModal').classList.add('open');
}

// "Plan check" on a unit's row: a new schedule with that unit ticked.
function planInspectionFor(unitId) {
    showInspectionPlanForm();
    if (!document.getElementById('inspectionPlanModal').classList.contains('open')) return;
    _insPlanPick.add(unitId);
    renderInspectionPlanPicker();
}

function closeInspectionPlanModal() {
    document.getElementById('inspectionPlanModal').classList.remove('open');
}

function renderInspectionPlanPicker() {
    const wrap = document.getElementById('insPlanPick');
    if (!wrap) return;
    const q = (document.getElementById('insPlanSearch')?.value || '').toLowerCase().trim();
    const today = toISODate();
    const units = inspectableUnits()
        .map(u => ({ u, s: inspectionStatusFor(u, today) }))
        .filter(({ u }) => !q || `${u.name} ${u.sn} ${u.assetCode || ''} ${u.site || ''}`.toLowerCase().includes(q))
        .sort((a, b) => INS_STATUS_ORDER[a.s.key] - INS_STATUS_ORDER[b.s.key] || String(a.u.name || '').localeCompare(String(b.u.name || '')));
    wrap.innerHTML = units.length ? units.map(({ u, s }) => `
        <label class="ins-pick">
            <input type="checkbox" data-id="${escapeHtml(u.id)}" ${_insPlanPick.has(u.id) ? 'checked' : ''}
                   onchange="toggleInspectionPlanUnit(this.dataset.id, this.checked)">
            <span class="ins-pick__name">${escapeHtml(u.name || u.sn || '-')}<span class="ins-sub">${escapeHtml([u.machineType, u.site].filter(Boolean).join(' · '))}</span></span>
            ${insStatusBadge(s)}
        </label>`).join('')
        : '<p class="ins-sub" style="padding:8px 0">No matching Heavy Equipment units.</p>';
    const c = document.getElementById('insPlanPickCount');
    if (c) c.textContent = `(${_insPlanPick.size} selected)`;
}

function toggleInspectionPlanUnit(id, on) {
    if (on) _insPlanPick.add(id); else _insPlanPick.delete(id);
    const c = document.getElementById('insPlanPickCount');
    if (c) c.textContent = `(${_insPlanPick.size} selected)`;
}

function selectDueInspectionUnits() {
    const today = toISODate();
    let n = 0;
    inspectableUnits().forEach(u => {
        const k = inspectionStatusFor(u, today).key;
        if ((k === 'overdue' || k === 'soon' || k === 'never') && !_insPlanPick.has(u.id)) { _insPlanPick.add(u.id); n++; }
    });
    renderInspectionPlanPicker();
    showToast(n ? `${n} due unit(s) added` : 'No unselected units are due', 'info');
}

function saveInspectionPlan(event) {
    if (event) event.preventDefault();
    if (!canPlanInspections()) return;
    const id = document.getElementById('editInspectionPlanId').value;
    const date = document.getElementById('insPlanDate').value;
    if (!isoDistributionDate(date)) { showToast('Schedule date is required', 'warning'); return; }
    const unitIds = [..._insPlanPick].filter(uid => globalData.some(u => u.id === uid && isHeavy(u)));
    if (!unitIds.length) { showToast('Select at least one unit', 'warning'); return; }
    const existing = id ? inspectionPlans.find(p => p.id === id) : null;
    const rec = {
        id: id || generateInspectionPlanId(),
        date, unitIds,
        note: (document.getElementById('insPlanNote').value || '').trim().slice(0, 120),
        createdBy: existing ? (existing.createdBy || '') : ((currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || ''),
        createdByUid: existing ? (existing.createdByUid || '') : myUid(),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now()
    };
    let sent;
    if (existing) {
        sent = saveEdit('inspectionPlans', _insPlanFormBase && _insPlanFormBase.id === id ? _insPlanFormBase : existing, rec, existing, 'saveInspectionPlan').promise;
        showPendingEdits('inspectionPlans');
    } else sent = cloudCall('saveInspectionPlan', rec);
    cloudWrite(
        { action: existing ? 'update' : 'create', unitName: '[Inspection] Schedule', field: `Schedule ${date}`,
          before: existing ? `${(existing.unitIds || []).length} unit` : '', after: `${unitIds.length} unit` },
        sent,
        existing ? 'Schedule updated' : `Schedule ${date} created — ${unitIds.length} unit(s)`,
        err => {
            console.error('[ins] plan save failed:', err);
            showToast(pendingEditRefusal(err) || 'Failed to save schedule' + (err && err.code === 'permission-denied' ? ' — republish firestore.rules' : ''), 'error');
        }
    );
    closeInspectionPlanModal();
}

function deleteInspectionPlan(id) {
    if (!canPlanInspections()) return;
    const p = inspectionPlans.find(x => x.id === id);
    if (!p) return;
    if (!confirm(`Delete schedule ${p.date} (${(p.unitIds || []).length} unit(s))?\n\nInspection reports already filed are kept.`)) return;
    dropPendingEdits('inspectionPlans', id);
    cloudWrite(
        { action: 'delete', unitName: '[Inspection] Schedule', field: `Schedule ${p.date}`, before: `${(p.unitIds || []).length} unit`, after: '' },
        cloudCall('deleteInspectionPlan', id),
        'Schedule deleted',
        err => { console.error('[ins] plan delete failed:', err); showToast('Failed to delete schedule', 'error'); }
    );
}

// ---- Reports table ----
function getFilteredInspections() {
    const approval = document.getElementById('insApprovalFilter')?.value || '';
    const mine = !!document.getElementById('insMineFilter')?.checked;
    const q = (document.getElementById('insReportSearch')?.value || '').toLowerCase().trim();
    return inspections.filter(r => {
        if (!visibleToMe(r)) return false;
        if (mine && !isMyRecord(r)) return false;
        if (approval && workLogApproval(r) !== approval) return false;
        if (q) {
            const u = liveUnitFor({ unitId: r.unitId, sn: r.sn }) || {};
            const hay = [inspectionUnitLabel(r), r.sn, u.assetCode, r.createdBy, r.note,
                         ...Object.values(r.notes || {})].join(' ').toLowerCase();
            if (!hay.includes(q)) return false;
        }
        return true;
    });
}

// 2.45.0: the damaged components not yet in the Damage log. A report sent back
// after approval and approved again logs what its corrected version newly finds,
// never a second record for a component already logged from it (appliedAt alone
// stayed set through the reopen, so the corrections were never logged).
// appliedKeys names what was logged; a stamp from before 2.45.0 names nothing and
// covered the whole report, unless it was approved again since. The damage records
// made from it count too, so a stamp that never landed cannot log them twice.
// A component with a record from this report counts as logged, open or resolved: a
// corrected version of the same check (approved again) is no new finding. Only when
// the corrected report's check date comes after the component's repair (all its
// records from this report resolved, the newest on an earlier day) is it logged anew.
function inspectionUnappliedBits(r) {
    const left = inspectionBadBits(r);
    if (!left.length) return left;
    const again = Number(r.approvedAt) > Number(r.appliedAt || 0);
    const stamped = Array.isArray(r.appliedKeys) ? r.appliedKeys
        : (r.appliedAt && !again ? left.map(c => c.key) : []);
    const ids = new Set(Array.isArray(r.appliedDamageIds) ? r.appliedDamageIds : []);
    const recs = globalDamages.filter(d => d && (d.fromInspection === r.id || ids.has(d.id)));
    const open = new Set(recs.filter(d => !d.resolved).map(d => d.component));
    const fixedOn = new Map();   // component -> the day its newest record from this report was resolved
    recs.filter(d => d.resolved).forEach(d => {
        const day = /^\d{4}-\d{2}-\d{2}$/.test(String(d.resolvedAt || '')) ? String(d.resolvedAt) : '9999-12-31';   // unknown day: never re-logged
        if (!fixedOn.has(d.component) || day > fixedOn.get(d.component)) fixedOn.set(d.component, day);
    });
    return left.filter(c => open.has(c.label) ? false
        : fixedOn.has(c.label) ? (again && String(r.date || '') > fixedOn.get(c.label))
        : !stamped.includes(c.key));
}

function inspectionNeedsApply(r) {
    return workLogApproval(r) === 'approved' && inspectionUnappliedBits(r).length > 0;
}

function renderInspectionReports() {
    const tbody = document.getElementById('insReportBody');
    if (!tbody) return;
    const rows = getFilteredInspections();
    const count = document.getElementById('insReportCount');
    if (count) count.textContent = `${rows.length} ${rows.length === 1 ? 'report' : 'reports'}`;
    const canEdit = hasAccess('inspection', 'edit');
    if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="9" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            inspections.length ? 'No reports match the filter' : 'No inspection reports yet.'}</td></tr>`;
        return;
    }
    tbody.innerHTML = rows.map((r, i) => {
        const plan = r.planId ? inspectionPlans.find(p => p.id === r.planId) : null;
        const res = inspectionComponents().map(c => {
            const v = (r.results || {})[c.key];
            return `<span class="ins-res ins-res--${v === 'bad' ? 'bad' : v === 'good' ? 'good' : 'none'}" title="${escapeHtml(((r.notes || {})[c.key]) || '')}">${escapeHtml(c.label)}: ${escapeHtml(INS_RESULT[v] || '—')}</span>`;
        }).join('');
        const photos = Number(r.photoCount) || 0;
        const apply = inspectionNeedsApply(r) && hasAccess('damage', 'edit')
            ? `<button class="btn btn-secondary btn-sm ins-apply" title="Log damaged components in the Damage menu" onclick="applyInspectionFindings(${jsArg(r.id)})"><i class="fas fa-screwdriver-wrench"></i> To Damage</button>` : '';
        return `<tr>
            <td>${i + 1}</td>
            <td data-label="Check Date" style="white-space:nowrap">${escapeHtml(r.date || '')}</td>
            <td data-label="Unit"><strong>${escapeHtml(inspectionUnitLabel(r))}</strong></td>
            <td data-label="Component Results"><div class="ins-res-list">${res}</div>${r.note ? `<div class="ins-sub" title="${escapeHtml(r.note)}">${escapeHtml(r.note.slice(0, 60))}</div>` : ''}</td>
            <td data-label="Schedule">${plan ? `<span class="ins-tag">Schedule ${escapeHtml(plan.date)}</span>` : r.planId ? '<span class="ins-tag">Schedule deleted</span>' : '<span class="ins-tag ins-tag--adhoc">Unscheduled</span>'}</td>
            <td data-label="Inspector" style="font-size:12px">${escapeHtml(r.createdBy || '—')}</td>
            <td data-label="Approval">${insQueuedIds.has(r.id) ? '<span class="ins-tag ins-tag--queued" title="Saved on this device, not yet on the server"><i class="fas fa-cloud-arrow-up"></i> Waiting to send</span> ' : ''}${approvalCell(r, 'check report', 'approveInspection', 'reviseInspection', INS_AREAS)}${
                r.appliedAt && !inspectionNeedsApply(r) ? '<div class="ins-sub"><i class="fas fa-check"></i> Logged in Damage</div>' : ''}</td>
            <td data-label="Photo">${photos
                ? `<button type="button" class="wl-photo-btn" title="View ${photos} photo(s)" aria-label="View ${photos} photo(s)" onclick="openInspectionPhotos(${jsArg(r.id)}, this)"><i class="fas fa-image"></i> ${photos}</button>`
                : '<span style="color:var(--text-light)">—</span>'}</td>
            <td class="col-actions">${apply}${canEdit ? rowActionsFor(r, 'Inspection report', 'editInspection', 'deleteInspection', 'withdrawInspection', INS_AREAS) : ''}</td>
        </tr>`;
    }).join('');
}

async function loadInspectionPhotos(id) {
    if (_insPhotoCache.has(id)) return _insPhotoCache.get(id);
    const fn = window.cloud && window.cloud.getInspectionPhotos;
    if (!fn) return {};
    const photos = await window.cloud.getInspectionPhotos(id);
    if (!Object.values(photos || {}).some(_isWaitingPh)) _insPhotoCache.set(id, photos || {});
    return photos || {};
}

async function openInspectionPhotos(id, btn) {
    const old = btn ? btn.innerHTML : '';
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i>'; }
    try {
        const photos = await loadInspectionPhotos(id);
        const list = inspectionComponents().map(c => safeImageSrc(photos[c.key])).filter(Boolean);
        if (!list.length) { showToast('Photo not found', 'warning'); return; }
        openPhotoLightbox(list, 0);
    } catch (err) {
        console.error('[ins] photos load failed:', err);
        showToast(navigator.onLine ? 'Failed to load photo' : 'Photos need a signal to load', 'warning');
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = old; }
    }
}

// ---- Form ----
let _insPhotos = {};          // componentKey -> dataURL
let _insPhotosDirty = false;
let _insPhotosLoading = false;
let _insPhotosFailed = false;
let _insGen = 0;
let _insResults = {};         // componentKey -> 'good' | 'bad'

function populateInspectionUnitSelect(selectedId) {
    const sel = document.getElementById('insUnit');
    if (!sel) return;
    const units = inspectableUnits();
    sel.innerHTML = '<option value="">— Select heavy equipment unit —</option>' + units.map(u =>
        `<option value="${escapeHtml(u.id)}">${escapeHtml(u.name || u.sn)}${u.assetCode ? ' · ' + escapeHtml(u.assetCode) : ''}</option>`).join('');
    if (selectedId) {
        if (![...sel.options].some(o => o.value === selectedId)) {
            const u = globalData.find(x => x.id === selectedId);
            const opt = document.createElement('option');
            opt.value = selectedId;
            opt.textContent = u ? (u.name || u.sn) : '(unit deleted)';
            sel.appendChild(opt);
        }
        sel.value = selectedId;
    }
    sel.onchange = () => updateInspectionPlanTag();
}

// Which schedule this check belongs to — shown, and recalculated when the unit
// changes on a new report. An edited report keeps the plan it was filed under.
function updateInspectionPlanTag() {
    const tag = document.getElementById('insPlanTag');
    const planInput = document.getElementById('insPlanId');
    if (!tag || !planInput) return;
    if (!document.getElementById('editInspectionId').value) {
        const unitId = document.getElementById('insUnit').value;
        const forced = planInput.dataset.forced || '';
        const plan = forced && inspectionPlans.find(p => p.id === forced && (p.unitIds || []).includes(unitId))
            || (unitId ? openPlanFor(unitId) : null);
        planInput.value = plan ? plan.id : '';
    }
    const plan = planInput.value ? inspectionPlans.find(p => p.id === planInput.value) : null;
    tag.style.display = document.getElementById('insUnit').value ? '' : 'none';
    tag.className = 'ins-plan-tag' + (plan ? '' : ' ins-plan-tag--adhoc');
    tag.textContent = plan ? `Part of schedule ${plan.date}` : 'Unscheduled — still resets the next check date';
}

function renderInspectionComponents(rec) {
    const wrap = document.getElementById('insComponents');
    if (!wrap) return;
    wrap.innerHTML = inspectionComponents().map(c => {
        const v = _insResults[c.key] || '';
        const note = rec && rec.notes ? (rec.notes[c.key] || '') : '';
        return `<div class="ins-comp" data-key="${escapeHtml(c.key)}">
            <div class="ins-comp__head">
                <strong>${escapeHtml(c.label)}</strong>
                <div class="ins-seg" role="radiogroup" aria-label="Condition of ${escapeHtml(c.label)}">
                    <label class="ins-seg__opt ins-seg__opt--good"><input type="radio" name="insRes_${escapeHtml(c.key)}" value="good" ${v === 'good' ? 'checked' : ''}
                        onchange="setInspectionResult(${jsArg(c.key)}, 'good')"> Good</label>
                    <label class="ins-seg__opt ins-seg__opt--bad"><input type="radio" name="insRes_${escapeHtml(c.key)}" value="bad" ${v === 'bad' ? 'checked' : ''}
                        onchange="setInspectionResult(${jsArg(c.key)}, 'bad')"> Damaged</label>
                </div>
            </div>
            <div class="ins-comp__body">
                <div class="ins-photo" id="insPhoto_${escapeHtml(c.key)}"></div>
                <input type="text" class="form-input ins-comp__note" id="insNote_${escapeHtml(c.key)}" maxlength="200"
                       placeholder="${v === 'bad' ? 'Required: describe the damage' : 'Notes (optional)'}" value="${escapeHtml(note)}">
            </div>
        </div>`;
    }).join('');
    inspectionComponents().forEach(c => renderInspectionPhoto(c.key));
}

function setInspectionResult(key, v) {
    _insResults[key] = v;
    const note = document.getElementById('insNote_' + key);
    if (note) note.placeholder = v === 'bad' ? 'Required: describe the damage' : 'Notes (optional)';
}

function renderInspectionPhoto(key) {
    const box = document.getElementById('insPhoto_' + key);
    if (!box) return;
    const src = safeImageSrc(_insPhotos[key]);
    const off = _insPhotosLoading || _insPhotosFailed;
    if (_insPhotosLoading && !src) {
        box.innerHTML = '<span class="ins-photo__empty"><i class="fas fa-spinner fa-spin"></i></span>';
        return;
    }
    box.innerHTML = src
        ? `<img src="${src}" alt="Photo ${escapeHtml(key)}" onclick="openPhotoLightbox(safeImageSrc(_insPhotos[${jsArg(key)}]))">
           ${off ? '' : `<button type="button" class="ins-photo__x" aria-label="Delete photo" title="Delete photo" onclick="removeInspectionPhoto(${jsArg(key)})">&times;</button>`}`
        : `<label class="ins-photo__add ${off ? 'is-off' : ''}" title="${_insPhotosFailed ? 'Old photo failed to load' : 'Take / choose photo'}">
               <i class="fas fa-camera"></i><span>Photo</span>
               <input type="file" accept="image/*" capture="environment" ${off ? 'disabled' : ''} style="display:none"
                      onchange="handleInspectionPhoto(${jsArg(key)}, event)">
           </label>`;
}

async function handleInspectionPhoto(key, event) {
    const file = event.target.files && event.target.files[0];
    event.target.value = '';
    if (!file || _insPhotosLoading || _insPhotosFailed) return;
    if (!file.type.startsWith('image/')) { showToast('File must be an image (photo)', 'warning'); return; }
    const gen = _insGen;
    try {
        const data = await compressImageToDataURL(file, INS_PHOTO_OPTS);
        if (gen !== _insGen) return;
        _insPhotos[key] = data;
        _insPhotosDirty = true;
        renderInspectionPhoto(key);
    } catch (err) {
        showToast(err.message || 'Failed to process photo', 'error');
    }
}

function removeInspectionPhoto(key) {
    delete _insPhotos[key];
    _insPhotosDirty = true;
    renderInspectionPhoto(key);
}

function _openInspectionModal(rec, unitId, planId) {
    _insGen++;
    _insPhotos = {}; _insPhotosDirty = false; _insPhotosFailed = false;
    _insPhotosLoading = !!(rec && Number(rec.photoCount) > 0);
    _insResults = rec ? { ...(rec.results || {}) } : {};
    document.getElementById('inspectionForm').reset();
    document.getElementById('editInspectionId').value = rec ? rec.id : '';
    const planInput = document.getElementById('insPlanId');
    planInput.value = rec ? (rec.planId || '') : '';
    planInput.dataset.forced = rec ? '' : (planId || '');
    document.getElementById('inspectionModalTitle').innerHTML = !rec
        ? '<i class="fas fa-clipboard-check"></i> Inspection Report'
        : workLogApproval(rec) === 'revision'
            ? '<i class="fas fa-clipboard-check"></i> Revise Inspection Report'
            : '<i class="fas fa-clipboard-check"></i> Edit Inspection Report';
    populateInspectionUnitSelect(rec ? rec.unitId : (unitId || ''));
    // A report's unit is what its photos and its 14-day clock are about.
    document.getElementById('insUnit').disabled = !!rec;
    const plan = planId ? inspectionPlans.find(p => p.id === planId) : null;
    const today = toISODate();
    document.getElementById('insDate').value = rec ? (rec.date || '') : (plan && plan.date < today ? plan.date : today);
    document.getElementById('insDate').max = today;
    document.getElementById('insNote').value = rec ? (rec.note || '') : '';
    showRevisionNote('insRevisionNote', rec);
    renderInspectionComponents(rec);
    updateInspectionPlanTag();
    renderInspectionSyncNotice();
    document.getElementById('inspectionModal').classList.add('open');

    if (_insPhotosLoading) {
        const gen = _insGen;
        _insPhotoCache.delete(rec.id);   // the server's copy for an edit — see editWorkLog
        loadInspectionPhotos(rec.id).then(photos => {
            if (gen !== _insGen) return;
            _insPhotos = { ...(photos || {}) };
            _insPhotosLoading = false;
            inspectionComponents().forEach(c => renderInspectionPhoto(c.key));
        }).catch(err => {
            console.error('[ins] photos load failed:', err);
            if (gen !== _insGen) return;
            _insPhotosLoading = false;
            _insPhotosFailed = true;
            inspectionComponents().forEach(c => renderInspectionPhoto(c.key));
            showToast('Existing photos failed to load — they are still saved. Close and reopen to change them.', 'warning');
        });
    }
}

function showInspectionForm(unitId, planId) {
    if (!requireEdit('inspection')) return;
    if (!inspectableUnits().length) { showToast('No Heavy Equipment units in the Unit Database yet', 'warning'); return; }
    if (currentView !== 'inspection' && canViewView('inspection')) navigateTo('inspection');
    _openInspectionModal(null, unitId, planId);
}

function editInspection(id) {
    if (!requireEdit('inspection')) return;
    const r = inspections.find(x => x.id === id);
    if (!r) return;
    if (!canEditTeamRecord(r, INS_AREAS)) { showToast(lockedReason(r, 'Inspection report', INS_AREAS), 'warning'); return; }
    _openInspectionModal(r);
}

function closeInspectionModal(force) {
    if (!force && _insPhotosDirty && Object.keys(_insPhotos).length) {
        if (!confirm(`${Object.keys(_insPhotos).length} photo(s) not saved yet and will be lost. Close anyway?`)) return;
    } else if (!force && !okToDiscardTyping('inspectionForm')) {
        return;
    }
    _insGen++;
    _insPhotosDirty = false;
    document.getElementById('inspectionModal').classList.remove('open');
}

function saveInspection(event, mode) {
    if (event) event.preventDefault();
    if (!requireEdit('inspection')) return;
    const asDraft = mode === 'draft';
    const id = document.getElementById('editInspectionId').value;
    const existing = id ? inspections.find(x => x.id === id) : null;
    if (existing && !canEditTeamRecord(existing, INS_AREAS)) {
        showToast(lockedReason(existing, 'Inspection report', INS_AREAS), 'warning');
        return;
    }
    const unitId = existing ? existing.unitId : document.getElementById('insUnit').value;
    const unit = globalData.find(u => u.id === unitId);
    if (!unit && !existing) { showToast('Select a heavy equipment unit first', 'warning'); return; }
    if (unit && !isHeavy(unit)) { showToast('This inspection is for Heavy Equipment units only', 'warning'); return; }
    const date = document.getElementById('insDate').value;
    if (!isoDistributionDate(date)) { showToast('Check date is required', 'warning'); return; }
    if (date > toISODate()) { showToast('Check date cannot be in the future', 'warning'); return; }
    if (_insPhotosLoading) { showToast('Wait for the existing photos to finish loading', 'warning'); return; }

    const notes = {};
    inspectionComponents().forEach(c => {
        notes[c.key] = (document.getElementById('insNote_' + c.key)?.value || '').trim().slice(0, 200);
    });
    const results = {};
    inspectionComponents().forEach(c => { if (_insResults[c.key]) results[c.key] = _insResults[c.key]; });

    // Sent for checking: every component has a verdict and a photo, and a
    // broken one says what is wrong. A draft may be half-done.
    if (!asDraft) {
        // 2.34.0: a component the unit does not have fitted needs no verdict or photo.
        const fitted = inspectionComponents().filter(c => !(unit && isNotInstalled(unit[c.key])));
        const missing = fitted.filter(c => !results[c.key]).map(c => c.label);
        if (missing.length) { showToast(`Choose Good/Damaged for: ${missing.join(', ')}`, 'warning'); return; }
        const noPhoto = _insPhotosFailed ? [] : fitted.filter(c => !_insPhotos[c.key]).map(c => c.label);
        if (noPhoto.length) { showToast(`Photo required for: ${noPhoto.join(', ')}`, 'warning'); return; }
        const noNote = inspectionComponents().filter(c => results[c.key] === 'bad' && !notes[c.key]).map(c => c.label);
        if (noNote.length) { showToast(`Describe the damage: ${noNote.join(', ')}`, 'warning'); return; }
    }

    const photoKeys = _insPhotosDirty
        ? inspectionComponents().map(c => c.key).filter(k => _insPhotos[k])
        : (existing ? (existing.photoKeys || []) : []);
    const rec = {
        id: id || generateInspectionId(),
        unitId,
        unitName: unit ? (unit.name || '') : (existing.unitName || ''),
        sn: unit ? (unit.sn || '') : (existing.sn || ''),
        date,
        planId: document.getElementById('insPlanId').value || '',
        results, notes,
        note: (document.getElementById('insNote').value || '').trim().slice(0, 500),
        photoKeys,
        photoCount: photoKeys.length,
        approval: asDraft ? 'draft' : 'pending',
        approvedBy: '', approvedByEmail: '', approvedAt: 0,
        revisionNote: asDraft && existing ? (existing.revisionNote || '') : '',
        submittedAt: asDraft ? (existing ? (existing.submittedAt || 0) : 0) : Date.now(),
        submittedByUid: submittedByFor(existing, asDraft),
        createdBy: existing ? (existing.createdBy || '') : ((currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || ''),
        createdByUid: existing ? (existing.createdByUid || '') : myUid(),
        createdByEmail: existing ? (existing.createdByEmail || '') : ((currentUser && currentUser.email) || ''),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now()
    };

    // Photos FIRST, while the report is still open — firestore.rules locks the
    // photo document once its report is sent. See saveWorkLog.
    if (_insPhotosDirty) {
        const photos = {};
        photoKeys.forEach(k => { photos[k] = _insPhotos[k]; });
        if (Object.values(photos).some(_isWaitingPh)) _insPhotoCache.delete(rec.id); else _insPhotoCache.set(rec.id, photos);
        const fn = photoKeys.length ? cloudFn('saveInspectionPhotos') : cloudFn('deleteInspectionPhotos');
        if (fn) {
            (photoKeys.length ? fn(rec.id, photos) : fn(rec.id)).catch(err => {
                console.error('[ins] photos save failed:', err);
                showToast('Report saved, but the photos failed to upload', 'error');
            });
        }
    }

    const bad = inspectionBadBits(rec);
    const snap = _snapInspection(rec);
    cloudWrite(
        { action: existing ? 'update' : 'create', unitId,
          unitName: `[Inspection] ${rec.unitName}`,
          field: `Check ${date}${asDraft ? ' (draft)' : ''}`,
          before: existing ? inspectionResultSummary(existing).text : '',
          after: bad.length ? `${bad.length} damaged: ${bad.map(c => c.label).join(', ')}` : (Object.keys(results).length === inspectionComponents().length ? 'All good' : 'Incomplete') },
        cloudCall('saveInspection', rec),
        asDraft ? 'Inspection report draft saved — not submitted yet'
            : `Inspection report submitted — next check ${addDaysISO(date, INSPECTION_INTERVAL_DAYS)}`,
        err => {
            console.error('[ins] save failed:', err);
            rememberUnsent(`inspection report — ${rec.unitName || rec.unitId}, ${date}`, err, () => _reopenInspection(snap));
        }
    );
    closeInspectionModal(true);
}

function withdrawInspection(id) {
    const r = inspections.find(x => x.id === id);
    if (!r) return;
    if (!canWithdrawTeamRecord(r, INS_AREAS)) { showToast('This inspection report cannot be withdrawn', 'warning'); return; }
    if (!confirm(`Withdraw the inspection report for ${inspectionUnitLabel(r)} (${r.date}) back to draft?`)) return;
    cloudWrite(
        { action: 'update', unitId: r.unitId, unitName: `[Inspection] ${inspectionUnitLabel(r)}`,
          field: `Approval ${r.date}`, before: 'Pending', after: 'Draft (withdrawn)' },
        cloudCall('saveInspection', { id: r.id, approval: 'draft', updatedAt: Date.now() }),
        'Inspection report withdrawn to draft',
        err => { console.error('[ins] withdraw failed:', err); showToast('Failed to withdraw — it may already have been reviewed', 'error'); }
    );
}

function deleteInspection(id) {
    if (!requireEdit('inspection')) return;
    const r = inspections.find(x => x.id === id);
    if (!r) return;
    if (!canEditTeamRecord(r, INS_AREAS)) { showToast(lockedReason(r, 'Inspection report', INS_AREAS), 'warning'); return; }
    if (!confirm(`Delete the inspection report for ${inspectionUnitLabel(r)} dated ${r.date}?`)) return;
    if (Number(r.photoCount) > 0 && window.cloud && window.cloud.deleteInspectionPhotos) {
        _insPhotoCache.delete(id);
        window.cloud.deleteInspectionPhotos(id).catch(err => console.error('[ins] photos delete failed:', err));
    }
    cloudWrite(
        { action: 'delete', unitId: r.unitId, unitName: `[Inspection] ${inspectionUnitLabel(r)}`,
          field: `Check ${r.date}`, before: inspectionResultSummary(r).text, after: '' },
        cloudCall('deleteInspection', id),
        'Inspection report deleted',
        err => { console.error('[ins] delete failed:', err); showToast('Failed to delete inspection report', 'error'); }
    );
}

function approveInspection(id) {
    const r = inspections.find(x => x.id === id);
    if (!r) return;
    if (!canApproveWorkLogs(INS_AREAS)) { showToast('You do not have the right to approve inspection reports', 'warning'); return; }
    if (!canApproveThisLog(r, INS_AREAS)) { showToast(selfCheckMessage(r, 'inspection report', 'approve'), 'warning'); return; }
    if (workLogApproval(r) !== 'pending') { showToast('Only submitted reports can be approved', 'warning'); return; }
    const rec = {
        ...r,
        approval: 'approved',
        approvedBy: (currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || '',
        approvedByEmail: (currentUser && currentUser.email) || '',
        approvedAt: Date.now(),
        revisionNote: '',
        updatedAt: Date.now()
    };
    // 2.45.0: only what is not logged yet (a report approved again after a reopen).
    const bad = inspectionUnappliedBits(rec);
    const badLabels = inspectionBadBits(rec).map(c => c.label);
    cloudWrite(
        { action: 'approve', unitId: r.unitId, unitName: `[Inspection] ${inspectionUnitLabel(r)}`,
          field: `Approval ${r.date}`, before: APPROVAL_STATES[workLogApproval(r)].label, after: APPROVAL_STATES.approved.label },
        sendCheck('inspections', r, rec, 'saveInspection'),
        'Inspection report approved',
        err => { console.error('[ins] approve failed:', err); showToast(pendingEditRefusal(err) || 'Failed to approve inspection report', 'error'); return false; }
    ).then(ok => {
        if (ok === false) return;
        // 2.45.0: a record an earlier version of this report logged for a component it
        // now calls Good stays open — said here, left to the Damage team to close.
        const stale = [...new Set(globalDamages.filter(d => d && d.fromInspection === id && !d.resolved
            && !badLabels.includes(d.component)).map(d => d.component))];
        if (stale.length) showToast(`Still open in Damage from an earlier version of this report: ${stale.join(', ')} — resolve it there if it no longer applies`, 'info');
        // Broken components go to the damage log once approved — by whoever
        // is allowed to write it. Anyone else leaves it to the inbox.
        if (!bad.length) return;
        const idx = inspections.findIndex(x => x.id === id);
        if (idx !== -1) inspections[idx] = { ...inspections[idx], ...rec };
        if (hasAccess('damage', 'edit')) applyInspectionFindings(id);
        else showToast(`${bad.length} damaged component(s) not yet logged in Damage — needs an account with Damage access`, 'info');
    });
}

function reviseInspection(id) {
    const r = inspections.find(x => x.id === id);
    if (!r) return;
    if (!canApproveWorkLogs(INS_AREAS)) { showToast('You do not have the right to review this inspection report', 'warning'); return; }
    if (!canApproveThisLog(r, INS_AREAS)) { showToast(selfCheckMessage(r, 'inspection report', 'review'), 'warning'); return; }
    const st = workLogApproval(r);
    if (st !== 'pending' && st !== 'approved') { showToast('This inspection report has not been submitted or was already sent back', 'warning'); return; }
    const note = prompt(`What needs fixing in the inspection report for ${inspectionUnitLabel(r)} (${r.date})?`, r.revisionNote || '');
    if (note === null) return;
    if (!note.trim()) { showToast('Write the reason so it can be fixed', 'warning'); return; }
    const rec = {
        ...r,
        approval: 'revision',
        revisionNote: note.trim(),
        approvedBy: '', approvedByEmail: '', approvedAt: 0,
        reviewedBy: (currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || '',
        reviewedAt: Date.now(),
        updatedAt: Date.now()
    };
    cloudWrite(
        { action: 'reject', unitId: r.unitId, unitName: `[Inspection] ${inspectionUnitLabel(r)}`,
          field: `Approval ${r.date}`, before: APPROVAL_STATES[st].label, after: `${APPROVAL_STATES.revision.label} — ${rec.revisionNote}` },
        sendCheck('inspections', r, rec, 'saveInspection'),
        'Inspection report sent back for revision',
        err => { console.error('[ins] revise failed:', err); showToast(pendingEditRefusal(err) || 'Failed to send revision request', 'error'); }
    );
}

// Approved findings → the damage log: one record per broken component, with
// that component's photo, and — for whoever may edit units — the component
// put into Breakdown so the dashboard shows it. Stamped on the report so it
// happens once.
const _insApplying = new Set();
async function applyInspectionFindings(id) {
    const r = inspections.find(x => x.id === id);
    if (!r || !inspectionNeedsApply(r) || _insApplying.has(id)) return;
    if (!hasAccess('damage', 'edit')) { showToast('Damage edit access required', 'warning'); return; }
    const unit = liveUnitFor({ unitId: r.unitId, sn: r.sn });
    if (!unit) { showToast('The unit is no longer in the Unit Database', 'warning'); return; }
    _insApplying.add(id);
    try {
        // 2.45.0: the pictures themselves (inline), each saved as the damage record's own
        // copy under photos/damagePhotos/<record>/. A download URL saved back made the
        // damage photo the inspection's Storage object: unreadable without Inspection
        // access, and gone with the report or its photo.
        // Only the photos of the components about to be logged (each download has a time limit).
        const todo = inspectionUnappliedBits(r);
        let photos = {};
        try { photos = (await window.cloud.getInspectionPhotos(id, { inline: true, keys: todo.map(c => c.key) })) || {}; } catch (_) { photos = {}; }
        // 2.45.1: a picture that did not come down in time (weak signal) is not left out: its
        // download URL goes instead — saving it copies the picture when it can, else keeps the
        // inspection's object as before 2.45.0.
        const slow = todo.filter(c => !String(photos[c.key] || '').startsWith('data:')).map(c => c.key);
        let urls = {};
        if (slow.length) { try { urls = (await window.cloud.getInspectionPhotos(id, { keys: slow })) || {}; } catch (_) { urls = {}; } }
        const ids = [];
        let unsent = 0;
        // 2.45.2: the report held a photo for it (its photoKeys; older reports: a key in what came back).
        const hadPhoto = k => Array.isArray(r.photoKeys) ? r.photoKeys.includes(k) : (k in photos || k in urls);
        for (const c of todo) {
            // 2.43.2: a photo still on the technician's phone is not copied (its placeholder would become the damage photo).
            const inl = safeImageSrc(photos[c.key]);
            const src = inl.startsWith('data:') ? inl : safeImageSrc(urls[c.key]);
            const photo = !src || _isWaitingPh(src) || !/^(data:|https:)/.test(src) ? '' : src;
            if (!photo && hadPhoto(c.key)) unsent++;
            const note = (r.notes || {})[c.key] || '';
            const rec = {
                id: generateDamageId(),
                date: r.date, unitId: unit.id, unitName: unit.name || '', sn: unit.sn || '', site: unit.site || '',
                damageType: 'Device Precision', component: c.label,
                description: `Inspection finding ${r.date}: ${note}`.slice(0, 500),
                hasPhoto: !!photo, unitGroup: 'heavy', fromInspection: r.id,
                resolved: false, resolvedAt: '', createdAt: Date.now(), updatedAt: Date.now(), drove: ''
            };
            // Device Precision on a heavy component: that component goes into
            // Breakdown (the unit status does not), held until the record is done.
            const plan = planDamageHold(rec, unit);
            rec.drove = plan.field;
            globalDamages.push(rec);
            cloudPushDamage(rec);
            if (plan.fields && !_applyDamageLink(unit.id, plan.fields, _unlinkOnRefused(rec.id, plan.field, unit.name || unit.sn))) {
                rec.drove = ''; cloudPushDamage(rec);
            }
            if (photo && window.cloud && window.cloud.saveDamagePhoto) {
                _dmgPhotoCache.set(rec.id, photo);
                window.cloud.saveDamagePhoto(rec.id, photo).catch(err => console.error('[ins] damage photo failed:', err));
            }
            logEvent({ action: 'add', unitId: unit.id, unitName: `[Damage] ${unit.name || ''}`,
                       field: `Device Precision / ${c.label}`, after: `${r.date} (from inspection)` });
            ids.push(rec.id);
        }
        saveDamages();
        // 2.45.0: what is logged so far, added to — a later re-approval logs only the rest.
        // Built on the newest copy of the report (the photos took a while; another Damage
        // editor's stamp may have landed meanwhile).
        // The keys added are those of the version processed (r): findings that came with a newer
        // approval meanwhile stay unlogged, and that approval (later than appliedAt) logs them.
        const cur = inspections.find(x => x.id === id) || r;
        // appliedAt after approvedAt even when this device's clock runs behind the approver's
        // (inspectionUnappliedBits reads 'approved again since' from the two).
        const stamp = { ...cur, appliedAt: Math.max(Date.now(), (Number(r.approvedAt) || 0) + 1),
                        appliedBy: (currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || '',
                        appliedDamageIds: [...new Set([...(Array.isArray(cur.appliedDamageIds) ? cur.appliedDamageIds : []), ...ids])],
                        appliedKeys: [...new Set([...(Array.isArray(cur.appliedKeys) ? cur.appliedKeys : []), ...inspectionBadBits(r).map(c => c.key)])],
                        updatedAt: Date.now() };
        const idx = inspections.findIndex(x => x.id === id);
        if (idx !== -1) inspections[idx] = stamp;
        cloudCall('saveInspection', { id, appliedAt: stamp.appliedAt, appliedBy: stamp.appliedBy, appliedDamageIds: stamp.appliedDamageIds,
            appliedKeys: stamp.appliedKeys, updatedAt: stamp.updatedAt }).catch(err => console.error('[ins] apply stamp failed:', err));
        showToast(`${ids.length} Damage record(s) created from the inspection report for ${inspectionUnitLabel(r)}`, 'success');
        if (unsent) showToast(`${unsent} inspection photo(s) could not be loaded — add them to the Damage record(s) by hand`, 'warning');
        if (currentView === 'inspection') renderInspectionView();
        if (currentView === 'damage') renderDamageTable();
        scheduleDecisionRefresh();
    } finally {
        _insApplying.delete(id);
    }
}

async function exportInspectionCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredInspections();
    if (!rows.length) { showToast('No inspection reports to export', 'warning'); return; }
    const comps = inspectionComponents();
    const headers = ['No', 'Check Date', 'Unit', 'Serial Number', 'Asset Code',
        ...comps.flatMap(c => [c.label, `${c.label} Notes`]), 'General Notes', 'Schedule', 'Next Check',
        'Inspector', 'Approval', 'Approved By', 'Revision Notes'];
    const body = rows.map((r, i) => {
        const u = liveUnitFor({ unitId: r.unitId, sn: r.sn }) || {};
        const plan = r.planId ? inspectionPlans.find(p => p.id === r.planId) : null;
        return [i + 1, r.date || '', inspectionUnitLabel(r), r.sn || '', u.assetCode || '',
            ...comps.flatMap(c => [INS_RESULT[(r.results || {})[c.key]] || '', (r.notes || {})[c.key] || '']),
            r.note || '', plan ? plan.date : (r.planId ? 'deleted' : 'Unscheduled'),
            isSubmitted(r) ? addDaysISO(r.date, INSPECTION_INTERVAL_DAYS) : '',
            r.createdBy || '', APPROVAL_STATES[workLogApproval(r)].label, r.approvedBy || '', r.revisionNote || ''];
    });
    const filtered = filtersActive(['insApprovalFilter', 'insMineFilter', 'insReportSearch']);
    if (!await exportXlsx(otFileName('Inspection', { filtered }), headers, body, 'Inspections', { area: 'Inspection', filtered })) return;
    showToast(`Exported ${rows.length} inspection reports to Excel`, 'success');
}

// The chip under a heavy unit's name in Unit Database.
function inspectionChipFor(unit) {
    if (!isHeavy(unit) || !['inspection', 'inspectionApprove', 'leader'].some(a => hasAccess(a, 'view'))) return '';
    const s = inspectionStatusFor(unit);
    return `<button type="button" class="ins-st ins-st--${s.key} ins-st--chip" title="${escapeHtml(s.next ? 'Next check ' + s.next : 'Never checked')} — open Inspection"
        onclick="goInspectionFor(${jsArg(unit.id)})"><i class="fas fa-clipboard-check"></i> ${escapeHtml(s.key === 'never' ? 'Not checked' : 'Check: ' + s.label)}</button>`;
}

function goInspectionFor(unitId) {
    navigateTo('inspection');
    if (currentView !== 'inspection') return;
    const u = globalData.find(x => x.id === unitId);
    inspectionTab = 'status';
    const s = document.getElementById('insStatusSearch');
    if (s) s.value = u ? (u.name || u.sn || '') : '';
    const f = document.getElementById('insStatusFilter');
    if (f) f.value = '';
    renderInspectionView();
}

// Sidebar badge: units overdue or due within three days, for whoever checks,
// plus this account's own reports sent back.
function updateInspectionBadge() {
    const el = document.getElementById('inspectionBadge');
    if (!el) return;
    if (!canViewView('inspection')) { el.style.display = 'none'; return; }
    const today = toISODate();
    const due = hasAccess('inspection', 'edit')
        ? inspectableUnits().filter(u => ['overdue', 'soon'].includes(inspectionStatusFor(u, today).key)).length : 0;
    const mine = inspections.filter(r => isMyRecord(r) && workLogApproval(r) === 'revision').length;
    // And, for a supervisor, reports waiting for them.
    const waiting = inspections.filter(r => workLogApproval(r) === 'pending' && canApproveThisLog(r, INS_AREAS)).length;
    const n = due + mine + waiting;
    el.textContent = n > 99 ? '99+' : String(n);
    el.style.display = n ? '' : 'none';
    updateMenuButtonLabel();
}

__otPartLoaded('inspections');
