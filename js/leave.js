// @part leave — Izin / sakit: leave and sick-day requests
// ============================================================
// IZIN / SAKIT — leave and sick-day requests
// ------------------------------------------------------------
// A third team record, alongside the shift schedule and the daily report.
// It exists because the schedule's 'libur' cell cannot answer the questions
// that matter here: it has no date range, no scanned letter, no note and no
// approval — it is one enum value on one day.
//
// Access rides on the SAME two areas as the daily report: teamLog to file one,
// teamLogApprove to approve one. The people are the same people and the
// approver is the same approver, so there is no new permission to hand out.
//
// Scanned letters go to the workLogPhotos collection (see the getTeamDocs
// aliases in firebase-init.js) — same shape, same area, and no fourth path
// waiting on a rules publish.
// ============================================================

// Stored as KEYS, never as the label. Translating or rewording a label must
// not rewrite what is in the database — the Good/Breakdown values elsewhere in
// this app are the cautionary example.
const LEAVE_TYPES = [
    { key: 'izin',  label: 'Leave',                  tone: 'info',    needsDoc: true  },
    { key: 'sakit', label: 'Sick',                   tone: 'warning', needsDoc: true  },
    { key: 'alpa',  label: 'Absent (no notice)',     tone: 'danger', needsDoc: false }
];
const LEAVE_LABEL = LEAVE_TYPES.reduce((m, t) => { m[t.key] = t.label; return m; }, {});
const LEAVE_DOC_MAX = 4;                       // lembar surat per pengajuan
const LEAVE_LONG_DAYS = 30;                    // di atas ini, minta konfirmasi

function generateLeaveId() {
    return 'lv_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

function leaveTypeLabel(rec) {
    return LEAVE_LABEL[rec && rec.type] || (rec && rec.type) || '-';
}

function leaveTypeTone(rec) {
    const t = LEAVE_TYPES.find(x => x.key === (rec && rec.type));
    return t ? t.tone : 'info';
}

// Both ends inclusive: a request for the 5th to the 5th is one day, not zero.
function leaveDays(from, to) {
    const a = parseLocalDate(from);
    const b = parseLocalDate(to || from);
    if (!a || !b) return 0;
    const n = Math.round((b - a) / 86400000) + 1;
    return n > 0 ? n : 0;
}

function leaveCovers(rec, date) {
    if (!rec || !rec.dateFrom || !date) return false;
    return date >= rec.dateFrom && date <= (rec.dateTo || rec.dateFrom);
}

// Only APPROVED requests count as being away. A pending one is a claim, not a
// fact, and letting it mark the schedule would let anyone empty the roster by
// filing a request nobody has looked at yet.
function leaveOn(memberId, date) {
    return leaveRequests.find(r =>
        r.memberId === memberId &&
        workLogApproval(r) === 'approved' &&
        leaveCovers(r, date)) || null;
}

function membersOnLeave(date) {
    const d = date || toISODate();
    return new Set(leaveRequests
        .filter(r => workLogApproval(r) === 'approved' && leaveCovers(r, d))
        .map(r => r.memberId));
}

// Anything not yet refused still occupies the days it claims. A request sent
// back for revision is excluded: it is not standing.
function overlappingLeave(memberId, from, to, exceptId) {
    const a = from;
    const b = to || from;
    return leaveRequests.filter(r =>
        r.memberId === memberId &&
        r.id !== exceptId &&
        isSubmitted(r) &&
        workLogApproval(r) !== 'revision' &&
        a <= (r.dateTo || r.dateFrom) && b >= r.dateFrom);
}

function leaveDocCount(rec) {
    return Number(rec && rec.docCount) || 0;
}

const _leaveDocCache = new Map();              // leaveId -> data URLs

// Fetched one document at a time, only when someone opens it. The collection
// this reads is never subscribed; see firebase-init.js.
async function loadLeaveDocs(id) {
    if (_leaveDocCache.has(id)) return _leaveDocCache.get(id);
    const fn = window.cloud && (window.cloud.getTeamDocs || window.cloud.getWorkLogPhotos);
    if (!fn) return [];
    const expect = leaveDocCount(leaveRequests.find(r => r.id === id));
    const pages = await fn.call(window.cloud, id, expect ? { recover: true, expect } : undefined);
    const list = Array.isArray(pages) ? pages : [];
    if (!list.some(_isWaitingPh)) _leaveDocCache.set(id, list);   // 2.45.4: a placeholder is read again next time
    return list;
}

function applyCloudLeaveSnapshot(list) {
    _markLoaded('leaveRequests');
    leaveRequests = withPendingEdits('leaveRequests', (list || []).slice()).sort((a, b) =>
        String(b.dateFrom || '').localeCompare(String(a.dateFrom || '')) ||
        ((b.createdAt || 0) - (a.createdAt || 0)));
    if (currentView === 'team') {
        populateLeaveFilters();
        if (teamTab === 'leave') renderLeaveTable();
        // An approved request marks the schedule, so the grid has to redraw.
        if (teamTab === 'shift') renderShiftGrid();
    }
    // Without this the pending count never reaches the sidebar badge.
    scheduleDecisionRefresh();
}

function populateLeaveFilters() {
    const memberSel = document.getElementById('lvMemberFilter');
    if (memberSel) {
        const keep = memberSel.value;
        memberSel.innerHTML = '<option value="">All Members</option>'
            + teamMembers.map(m => `<option value="${escapeHtml(m.id)}">${escapeHtml(m.name)}</option>`).join('');
        if (keep && memberSel.querySelector(`option[value="${CSS.escape(keep)}"]`)) memberSel.value = keep;
    }
    const formSel = document.getElementById('lvMember');
    if (formSel) {
        const keep = formSel.value;
        formSel.innerHTML = '<option value="">— Select member —</option>'
            + activeMembers().map(m => `<option value="${escapeHtml(m.id)}">${escapeHtml(m.name)}</option>`).join('');
        if (keep && formSel.querySelector(`option[value="${CSS.escape(keep)}"]`)) formSel.value = keep;
        // A form open on an inactive member's record keeps that member.
        else if (keep && document.getElementById('leaveModal').classList.contains('open')) ensureMemberOption('lvMember', keep);
    }
    const compSel = document.getElementById('lvCompanyFilter');
    if (compSel) {
        const keep = compSel.value;
        const companies = allCompanies();
        compSel.innerHTML = '<option value="">All Companies</option>'
            + companies.map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('')
            + `<option value="__none__">${escapeHtml(NO_COMPANY)}</option>`;
        if (keep && compSel.querySelector(`option[value="${CSS.escape(keep)}"]`)) compSel.value = keep;
    }
}

// A request OVERLAPPING the from/to window counts, unlike the work log where a
// record sits on a single day. Someone filtering "September" wants the sick
// leave that started in August and ran into it.
function getFilteredLeave() {
    const from = (document.getElementById('lvFrom')?.value || '').trim();
    const to = (document.getElementById('lvTo')?.value || '').trim();
    const member = (document.getElementById('lvMemberFilter')?.value || '');
    const company = (document.getElementById('lvCompanyFilter')?.value || '');
    const approval = (document.getElementById('lvApprovalFilter')?.value || '');
    const type = (document.getElementById('lvTypeFilter')?.value || '');
    const mine = !!document.getElementById('lvMineFilter')?.checked;
    const q = (document.getElementById('lvSearch')?.value || '').toLowerCase().trim();

    return leaveRequests.filter(r => {
        if (!visibleToMe(r)) return false;
        if (mine && !isMyRecord(r)) return false;
        const a = String(r.dateFrom || '');
        const b = String(r.dateTo || r.dateFrom || '');
        if (from && b < from) return false;
        if (to && a > to) return false;
        if (member && r.memberId !== member) return false;
        if (type && r.type !== type) return false;
        if (company) {
            const c = companyOfRecord(r);
            if (company === '__none__' ? !!c : c !== company) return false;
        }
        if (approval && workLogApproval(r) !== approval) return false;
        if (q) {
            const hay = [memberNameOf(r), companyOfRecord(r), leaveTypeLabel(r), r.reason]
                .join(' ').toLowerCase();
            if (!hay.includes(q)) return false;
        }
        return true;
    });
}

function clearLeaveFilter() {
    ['lvFrom', 'lvTo', 'lvMemberFilter', 'lvCompanyFilter', 'lvApprovalFilter', 'lvTypeFilter', 'lvSearch']
        .forEach(id => { const el = document.getElementById(id); if (el) el.value = ''; });
    const mine = document.getElementById('lvMineFilter');
    if (mine) mine.checked = false;
    renderLeaveTable();
}

function leaveRangeLabel(r) {
    const a = r.dateFrom || '-';
    const b = r.dateTo || r.dateFrom || '';
    return (!b || b === a) ? a : `${a} → ${b}`;
}

function renderLeaveTable() {
    const rows = getFilteredLeave();
    const tbody = document.getElementById('leaveBody');
    if (!tbody) return;

    const setText = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    setText('lvKpiCount', rows.length);
    setText('lvKpiDays', rows.reduce((a, r) => a + (Number(r.days) || leaveDays(r.dateFrom, r.dateTo)), 0));
    // Pending is counted over EVERY request, not the filtered slice: a filter
    // must not be able to make the backlog look empty.
    setText('lvKpiPending', leaveRequests.filter(r => workLogApproval(r) === 'pending').length);
    setText('lvKpiToday', membersOnLeave().size);

    const counter = document.getElementById('leaveCount');
    if (counter) counter.textContent = `${rows.length} ${rows.length === 1 ? 'request' : 'requests'}`;

    const canEdit = hasAccess('teamLog', 'edit');
    const filterOn = ['lvFrom', 'lvTo', 'lvMemberFilter', 'lvCompanyFilter',
                      'lvApprovalFilter', 'lvTypeFilter', 'lvSearch']
        .some(id => (document.getElementById(id)?.value || '') !== '')
        || !!document.getElementById('lvMineFilter')?.checked;

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="10" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            filterOn
                ? `No requests match the filter.
                   <button class="btn btn-secondary btn-sm" style="margin-left:8px" onclick="clearLeaveFilter()">
                       <i class="fas fa-filter-circle-xmark"></i> Clear filter</button>`
                : 'No leave or sick requests yet.'
        }</td></tr>`;
        return;
    }

    // Every <td> carries data-label except No and col-actions: style.css hides
    // an unlabelled cell entirely on a phone, so a forgotten label does not
    // look broken, the column just disappears on the device the team uses.
    tbody.innerHTML = rows.map((r, i) => {
        const docs = leaveDocCount(r);
        const days = Number(r.days) || leaveDays(r.dateFrom, r.dateTo);
        return `
        <tr>
            <td>${i + 1}</td>
            <td data-label="Type"><span class="lv-type lv-type--${escapeHtml(r.type || 'izin')}">${escapeHtml(leaveTypeLabel(r))}</span></td>
            <td data-label="Member"><strong>${escapeHtml(memberNameOf(r))}</strong></td>
            <td data-label="Company">${escapeHtml(companyOfRecord(r) || '—')}</td>
            <td data-label="Date">${escapeHtml(leaveRangeLabel(r))}</td>
            <td data-label="Days">${days}</td>
            <td data-label="Notes" style="max-width:220px;font-size:12px;color:var(--text-secondary)"
                title="${escapeHtml(r.reason || '')}">${escapeHtml((r.reason || '').slice(0, 60)) || '—'}</td>
            <td data-label="Letter">${docs
                ? `<button type="button" class="wl-photo-btn" title="View ${docs} letter page(s)"
                        aria-label="View ${docs} letter page(s)"
                        onclick="openLeaveDocs(${jsArg(r.id)}, this)"><i class="fas fa-file-image"></i> ${docs}</button>`
                : '<span style="color:var(--text-light)">—</span>'}</td>
            <td data-label="Approval">${queuedTag('leaveRequests', r.id)}${approvalCell(r, 'request', 'approveLeave', 'reviseLeave')}</td>
            <td class="col-actions">
                ${canEdit ? rowActionsFor(r, 'Request', 'editLeave', 'deleteLeave', 'withdrawLeave') : ''}
            </td>
        </tr>`;
    }).join('');
}

// ---- Form ----
let _lvDocs = [];
let _lvDocsDirty = false;
let _lvDocsLoading = false;
let _lvDocsFailed = false;   // the stored letters never arrived — see setPhotoAddState
let _lvDocsGen = 0;          // bumped each time the form opens or closes

function renderLeaveDocs() {
    const count = document.getElementById('lvDocCount');
    if (count) count.textContent = `${_lvDocs.length}/${LEAVE_DOC_MAX}`;
    setPhotoAddState('lvDocAddBtn', _lvDocsLoading, _lvDocsFailed, 'Letters');
    const wrap = document.getElementById('lvDocPreviews');
    if (!wrap) return;
    if (_lvDocsLoading && !_lvDocs.length) {
        wrap.innerHTML = '<span class="wl-photo__loading"><i class="fas fa-spinner fa-spin"></i> Loading letters…</span>';
        return;
    }
    if (_lvDocsFailed) {
        wrap.innerHTML = '<span class="wl-photo__loading"><i class="fas fa-triangle-exclamation"></i> '
            + 'Existing letters failed to load and are still saved. Close and reopen to change them.</span>';
        return;
    }
    wrap.innerHTML = _lvDocs.map((src, i) => `
        <div class="wl-photo">
            <img src="${escapeHtml(safeImageSrc(src))}" alt="Letter page ${i + 1}" onclick="openPhotoLightbox(_lvDocs, ${i})">
            <button type="button" class="wl-photo__x" aria-label="Delete letter page ${i + 1}"
                    title="Delete this page" onclick="removeLeaveDoc(${i})">&times;</button>
        </div>`).join('');
}

async function handleLeaveDocChange(event) {
    const files = [...(event.target.files || [])];
    event.target.value = '';
    if (_lvDocsLoading || _lvDocsFailed) return;
    const gen = _lvDocsGen;
    for (const file of files) {
        if (_lvDocs.length >= LEAVE_DOC_MAX) {
            showToast(`Maximum ${LEAVE_DOC_MAX} letter pages`, 'warning');
            break;
        }
        // Nothing in this app reads PDFs, so say that rather than failing
        // silently on a file someone scanned straight from a printer.
        if (!file.type.startsWith('image/')) {
            showToast(`"${file.name}" skipped — the letter must be a photo or scanned image, not a PDF`, 'warning');
            continue;
        }
        try {
            const data = await compressImageToDataURL(file, WORKLOG_PHOTO_OPTS);
            // Closed, or reopened on another request, while compressing.
            if (gen !== _lvDocsGen) return;
            const total = _lvDocs.reduce((a, d) => a + d.length, 0) + data.length;
            if (total > WORKLOG_PHOTOS_TOTAL_BYTES) {
                showToast('Letter is too large — reduce the number of pages', 'warning');
                break;
            }
            _lvDocs.push(data);
            _lvDocsDirty = true;
        } catch (err) {
            showToast(String(err && err.message ? err.message : err), 'error');
        }
    }
    renderLeaveDocs();
}

function removeLeaveDoc(index) {
    _lvDocs.splice(index, 1);
    _lvDocsDirty = true;
    renderLeaveDocs();
}

async function openLeaveDocs(id, btn) {
    const old = btn ? btn.innerHTML : '';
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i>'; }
    try {
        const pages = await loadLeaveDocs(id);
        if (!pages.length) { showToast('Letter not found', 'warning'); return; }
        openPhotoLightbox(pages, 0);
    } catch (err) {
        console.error('[izin] gagal memuat surat:', err);
        showToast(navigator.onLine
            ? 'Failed to load letter'
            : 'The letter needs a signal to load', 'warning');
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = old; }
    }
}

function showAddLeaveForm() {
    if (!requireEdit('teamLog')) return;
    populateLeaveFilters();
    document.getElementById('leaveForm').reset();
    document.getElementById('editLeaveId').value = '';
    document.getElementById('leaveModalTitle').innerHTML =
        '<i class="fas fa-user-clock"></i> Add Leave / Sick Request';
    document.getElementById('lvDateFrom').value = toISODate();
    document.getElementById('lvType').value = 'izin';
    _lvDocsGen++;
    _lvDocs = []; _lvDocsDirty = false; _lvDocsLoading = false; _lvDocsFailed = false;
    renderLeaveDocs();
    showRevisionNote('lvRevisionNote', null);
    rememberFocus();
    document.getElementById('leaveModal').classList.add('open');
}

function editLeave(id) {
    if (!requireEdit('teamLog')) return;
    const r = leaveRequests.find(x => x.id === id);
    if (!r) return;
    if (!canEditTeamRecord(r)) { showToast(lockedReason(r, 'Request'), 'warning'); return; }
    populateLeaveFilters();
    document.getElementById('editLeaveId').value = r.id;
    document.getElementById('leaveModalTitle').innerHTML = workLogApproval(r) === 'revision'
        ? '<i class="fas fa-user-clock"></i> Revise Leave / Sick Request'
        : '<i class="fas fa-user-clock"></i> Edit Leave / Sick Request';
    showRevisionNote('lvRevisionNote', r);
    document.getElementById('lvMember').value = r.memberId || '';
    ensureMemberOption('lvMember', r.memberId);
    document.getElementById('lvType').value = r.type || 'izin';
    document.getElementById('lvDateFrom').value = r.dateFrom || '';
    document.getElementById('lvDateTo').value = r.dateTo || '';
    document.getElementById('lvReason').value = r.reason || '';

    const gen = ++_lvDocsGen;
    _lvDocs = []; _lvDocsDirty = false; _lvDocsFailed = false;
    _lvDocsLoading = leaveDocCount(r) > 0;
    renderLeaveDocs();
    rememberFocus();
    document.getElementById('leaveModal').classList.add('open');
    if (_lvDocsLoading) {
        _leaveDocCache.delete(r.id);   // fresh copy for an edit — see editWorkLog
        loadLeaveDocs(r.id).then(pages => {
            // The form may have been closed, or reopened on another request,
            // while the fetch was in flight — only fill the one it was for.
            if (gen !== _lvDocsGen) return;
            _lvDocs = pages.slice();
            _lvDocsLoading = false;
            renderLeaveDocs();
        }).catch(err => {
            if (gen !== _lvDocsGen) return;
            console.error('[izin] gagal memuat surat:', err);
            _lvDocsLoading = false;
            _lvDocsFailed = true;
            renderLeaveDocs();
            showToast('Existing letters failed to load — they are still saved, and saving now will not change them', 'warning');
        });
    }
}

function closeLeaveModal(force) {
    if (!force && _lvDocsDirty && _lvDocs.length) {
        if (!confirm(`${_lvDocs.length} letter page(s) not saved yet and will be lost. Close anyway?`)) return;
    } else if (!force && !okToDiscardTyping('leaveForm')) {
        return;
    }
    _lvDocsGen++;
    _lvDocsDirty = false;
    document.getElementById('leaveModal').classList.remove('open');
}

// Rejects with a toast, warns-but-allows with confirm() — the same split the
// work log validation uses. Refusing too much costs as much as accepting too
// much: an extended illness and a corrected date really do overlap.
function checkLeaveRange(memberId, type, from, to, exceptId, docCount) {
    if (!memberId) { showToast('Select a member first', 'warning'); return false; }
    if (!from) { showToast('Start date is required', 'warning'); return false; }
    const end = to || from;
    if (end < from) {
        showToast('End date is earlier than the start date', 'warning');
        return false;
    }
    const days = leaveDays(from, end);
    if (days > LEAVE_LONG_DAYS) {
        if (!confirm(`This request is ${days} days (${from} to ${end}).\n\n`
            + 'If it really is that long, press OK. If a date was mistyped, press Cancel and fix it.')) {
            return false;
        }
    }
    const clash = overlappingLeave(memberId, from, end, exceptId);
    if (clash.length) {
        const list = clash.slice(0, 3)
            .map(c => `· ${leaveTypeLabel(c)} ${leaveRangeLabel(c)} (${APPROVAL_STATES[workLogApproval(c)].label})`)
            .join('\n');
        if (!confirm(`These dates overlap an existing request:\n\n${list}\n\n`
            + 'If this is an intentional extension, press OK.')) {
            return false;
        }
    }
    if (type === 'alpa' && docCount > 0) {
        if (!confirm('Absent means away WITHOUT notice, but a letter is attached.\n\n'
            + 'If there really is a letter, the type may be Leave or Sick. Save as Absent anyway?')) {
            return false;
        }
    }
    return true;
}

function saveLeave(event, mode) {
    if (event) event.preventDefault();
    if (!requireEdit('teamLog')) return;
    const asDraft = mode === 'draft';

    const id = document.getElementById('editLeaveId').value;
    const existing = id ? leaveRequests.find(x => x.id === id) : null;
    if (existing && !canEditTeamRecord(existing)) {
        showToast(lockedReason(existing, 'Request'), 'warning');
        return;
    }
    const memberId = document.getElementById('lvMember').value;
    const type = document.getElementById('lvType').value;
    const from = document.getElementById('lvDateFrom').value;
    const to = document.getElementById('lvDateTo').value || from;
    const reason = document.getElementById('lvReason').value.trim();

    const docCount = _lvDocsDirty ? _lvDocs.length : leaveDocCount(existing);
    if (!checkLeaveRange(memberId, type, from, to, id || null, docCount)) return;

    const member = memberById(memberId);
    if (!member) { showToast('Member not found', 'warning'); return; }

    const rec = {
        id: id || generateLeaveId(),
        memberId,
        memberName: member.name,
        company: member.company || '',
        type,
        dateFrom: from,
        dateTo: to,
        days: leaveDays(from, to),
        reason,
        docCount,
        // Saving never keeps an approval. Without this, someone could get
        // three days approved and then change which three days.
        approval: asDraft ? 'draft' : 'pending',
        approvedBy: '', approvedByEmail: '', approvedAt: 0,
        revisionNote: asDraft && existing ? (existing.revisionNote || '') : '',
        submittedAt: asDraft ? (existing ? (existing.submittedAt || 0) : 0) : Date.now(),
        submittedByUid: submittedByFor(existing, asDraft),
        createdBy: existing ? (existing.createdBy || '') : ((currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || ''),
        createdByUid: existing ? (existing.createdByUid || '') : ((currentUser && currentUser.uid) || ''),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now()
    };

    const wasApproved = existing && workLogApproval(existing) === 'approved';

    // Letters FIRST, while the request is still open — see saveWorkLog.
    if (_lvDocsDirty) {
        const pages = _lvDocs.slice();
        if (pages.some(_isWaitingPh)) _leaveDocCache.delete(rec.id); else _leaveDocCache.set(rec.id, pages);
        const save = cloudFn('saveTeamDocs') && cloudFn('deleteTeamDocs');
        if (save) {
            const write = pages.length
                ? window.cloud.saveTeamDocs(rec.id, pages)
                : window.cloud.deleteTeamDocs(rec.id);
            write.catch(err => {
                console.error('[izin] surat save failed:', err);
                if (err && err.code === 'permission-denied') showTeamRulesBanner();
                showToast('Request saved, but the letter failed to send', 'error');
            });
        }
    }

    const snap = _snapLeave();
    cloudWrite(
        {
            action: existing ? 'update' : 'create',
            unitId: '',
            unitName: `[Leave] ${member.name}`,
            field: `${leaveTypeLabel(rec)} ${leaveRangeLabel(rec)}${asDraft ? ' (draft)' : ''}`,
            before: existing ? `${leaveTypeLabel(existing)} ${leaveRangeLabel(existing)}` : '',
            after: `${rec.days} day(s)${reason ? ' — ' + reason : ''}`
        },
        cloudCall('saveLeaveRequest', rec),
        asDraft ? 'Draft request saved — not submitted yet'
            : wasApproved ? 'Request resubmitted — needs review again'
            : 'Request submitted — pending approval',
        err => {
            console.error('[izin] save failed:', err);
            if (err && err.code === 'permission-denied' && isOwner()) showTeamRulesBanner();
            rememberUnsent(`${leaveTypeLabel(rec).toLowerCase()} request — ${member.name}, ${leaveRangeLabel(rec)}`, err, () => _reopenLeave(snap));
        }
    );

    closeLeaveModal(true);
}

function withdrawLeave(id) {
    const r = leaveRequests.find(x => x.id === id);
    if (!r) return;
    if (!canWithdrawTeamRecord(r)) { showToast('This request cannot be withdrawn', 'warning'); return; }
    if (!confirm(`Withdraw the ${leaveTypeLabel(r)} request for ${memberNameOf(r)} (${leaveRangeLabel(r)}) to a draft?`)) return;
    cloudWrite(
        { action: 'update', unitId: '',
          unitName: `[Leave] ${memberNameOf(r)}`,
          field: `Approval ${leaveRangeLabel(r)}`, before: 'Pending', after: 'Draft (withdrawn)' },
        cloudCall('saveLeaveRequest', { id: r.id, approval: 'draft', updatedAt: Date.now() }),
        'Request withdrawn to draft',
        err => {
            console.error('[izin] withdraw failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to withdraw — it may already have been reviewed', 'error');
        }
    );
}

function deleteLeave(id) {
    if (!requireEdit('teamLog')) return;
    const r = leaveRequests.find(x => x.id === id);
    if (!r) return;
    if (!canEditTeamRecord(r)) { showToast(lockedReason(r, 'Request'), 'warning'); return; }
    if (!confirm(`Delete the ${leaveTypeLabel(r)} request for ${memberNameOf(r)} (${leaveRangeLabel(r)})?`)) return;
    // Otherwise the letter document is orphaned: invisible, still billed for.
    if (leaveDocCount(r) > 0 && window.cloud.deleteTeamDocs) {
        _leaveDocCache.delete(id);
        window.cloud.deleteTeamDocs(id).catch(err =>
            console.error('[izin] surat delete failed:', err));
    }
    cloudWrite(
        { action: 'delete', unitId: '',
          unitName: `[Leave] ${memberNameOf(r)}`,
          field: `${leaveTypeLabel(r)} ${leaveRangeLabel(r)}`,
          before: `${r.days || 0} day(s)`, after: '' },
        cloudCall('deleteLeaveRequest', id),
        'Request deleted',
        err => {
            console.error('[izin] delete failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to delete request', 'error');
        }
    );
}

// ---- Approval ----
// Reuses workLogApproval / APPROVAL_STATES / canApproveThisLog wholesale,
// including the rule that you cannot approve a request you filed yourself
// unless you are the owner.
function approveLeave(id) {
    const r = leaveRequests.find(x => x.id === id);
    if (!r) return;
    if (!canApproveWorkLogs()) {
        showToast('You do not have the right to approve requests', 'warning');
        return;
    }
    if (!canApproveThisLog(r)) {
        showToast(selfCheckMessage(r, 'request', 'approve'), 'warning');
        return;
    }
    if (workLogApproval(r) !== 'pending') {
        showToast('Only submitted requests can be approved', 'warning');
        return;
    }

    const rec = {
        ...r,
        approval: 'approved',
        approvedBy: (currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || '',
        approvedByEmail: (currentUser && currentUser.email) || '',
        approvedAt: Date.now(),
        revisionNote: '',
        updatedAt: Date.now()
    };
    cloudWrite(
        { action: 'approve', unitId: '',
          unitName: `[Leave] ${memberNameOf(rec)}`,
          field: `Approval ${leaveRangeLabel(rec)}`,
          before: APPROVAL_STATES[workLogApproval(r)].label,
          after: APPROVAL_STATES.approved.label },
        sendCheck('leaveRequests', r, rec, 'saveLeaveRequest'),
        'Request approved',
        err => {
            console.error('[izin] approve failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast(pendingEditRefusal(err) || 'Failed to approve request', 'error');
        }
    );
}

function reviseLeave(id) {
    const r = leaveRequests.find(x => x.id === id);
    if (!r) return;
    if (!canApproveWorkLogs()) {
        showToast('You do not have the right to review this request', 'warning');
        return;
    }
    if (!canApproveThisLog(r)) {
        showToast(selfCheckMessage(r, 'request', 'review'), 'warning');
        return;
    }
    const stNow = workLogApproval(r);
    if (stNow !== 'pending' && stNow !== 'approved') {
        showToast('This request has not been submitted or has already been sent back', 'warning');
        return;
    }
    const note = prompt('What needs to be fixed?', r.revisionNote || '');
    if (note === null) return;
    if (!note.trim()) {
        showToast('Write what needs to be fixed first', 'warning');
        return;
    }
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
        { action: 'reject', unitId: '',
          unitName: `[Leave] ${memberNameOf(rec)}`,
          field: `Approval ${leaveRangeLabel(rec)}`,
          before: APPROVAL_STATES[workLogApproval(r)].label,
          after: `${APPROVAL_STATES.revision.label} — ${note.trim()}` },
        sendCheck('leaveRequests', r, rec, 'saveLeaveRequest'),
        'Request sent back for revision',
        err => {
            console.error('[izin] revise failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast(pendingEditRefusal(err) || 'Failed to send revision request', 'error');
        }
    );
}

async function exportLeaveCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredLeave();
    if (rows.length === 0) { showToast('No requests to export', 'warning'); return; }
    const headers = ['No', 'Type', 'Member', 'Company', 'Start Date', 'End Date',
                     'Days', 'Remarks', 'Letter Pages', 'Approval', 'Approved By',
                     'Revision Notes', 'Recorded By'];
    const body = rows.map((r, i) => [
        i + 1,
        leaveTypeLabel(r),
        memberNameOf(r),
        companyOfRecord(r) || '',
        r.dateFrom || '',
        r.dateTo || r.dateFrom || '',
        Number(r.days) || leaveDays(r.dateFrom, r.dateTo),
        r.reason || '',
        leaveDocCount(r),
        APPROVAL_STATES[workLogApproval(r)].label,
        r.approvedBy || '',
        r.revisionNote || '',
        r.createdBy || ''
    ]);
    const filtered = filtersActive(['lvFrom', 'lvTo', 'lvMemberFilter', 'lvCompanyFilter', 'lvApprovalFilter', 'lvTypeFilter', 'lvMineFilter', 'lvSearch']);
    if (!await exportXlsx(otFileName('Team-Leave-Sick', { filtered }), headers, body, 'Leave & Sick', { area: 'Team - Leave & Sick', filtered })) return;
    showToast(`Exported ${rows.length} request(s) to Excel`, 'success');
}

__otPartLoaded('leave');
