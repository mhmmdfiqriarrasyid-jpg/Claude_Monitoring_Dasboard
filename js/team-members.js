// @part team-members — Team members: master list, may include people without an account
// ============================================================
// TEAM MEMBERS (master list — may include people without an account)
// ============================================================

function openTeamMembersModal() {
    if (isOwner()) ensureUsersSubscription();   // the login-account picker lists them
    renderTeamMembersList();
    document.getElementById('teamMembersModal').classList.add('open');
}

function closeTeamMembersModal() {
    document.getElementById('teamMembersModal').classList.remove('open');
}

function renderTeamMembersList() {
    const list = document.getElementById('teamMembersList');
    if (!list) return;
    const canEdit = hasAccess('teamMembers', 'edit');
    // Keep the shared company suggestions current — a company typed on one row
    // should be offered on the next.
    const dl = document.getElementById('companyList');
    if (dl) dl.innerHTML = companySuggestions().map(c => `<option value="${escapeHtml(c)}"></option>`).join('');
    if (teamMembers.length === 0) {
        list.innerHTML = `<li class="category-empty">No team members yet.</li>`;
        return;
    }
    list.innerHTML = teamMembers.map(m => `
        <li class="category-item member-item${m.active === false ? ' is-inactive' : ''}">
            <span class="category-item__name member-item__info">
                <strong>${escapeHtml(m.name)}</strong>
                ${(m.jobTitle || m.active === false) ? `<span class="member-item__meta">
                    ${m.jobTitle ? `<span class="member-item__job" title="${escapeHtml(m.jobTitle)}">${escapeHtml(m.jobTitle)}</span>` : ''}
                    ${m.active === false ? '<span class="member-item__off">Inactive</span>' : ''}
                </span>` : ''}
                ${canEdit
                    ? `<input class="form-input member-item__company" list="companyList"
                              value="${escapeHtml(companyOf(m))}" placeholder="Company…" maxlength="80"
                              aria-label="Company of ${escapeHtml(m.name)}"
                              onchange="setMemberCompany(${jsArg(m.id)}, this.value)">`
                    : `<span class="member-item__job">${escapeHtml(companyOf(m) || NO_COMPANY)}</span>`}
                ${memberAccountCell(m)}
            </span>
            ${canEdit ? `<span class="row-actions row-actions--labeled">
                <button class="btn btn-secondary btn-sm" onclick="toggleTeamMember(${jsArg(m.id)})">
                    ${m.active === false ? 'Activate' : 'Deactivate'}
                </button>
                <button class="btn btn-secondary btn-sm row-actions__icon" title="Delete member" aria-label="Delete ${escapeHtml(m.name)}"
                        onclick="deleteTeamMember(${jsArg(m.id)})">
                    <i class="fas fa-trash" style="color:var(--danger)"></i>
                </button>
            </span>` : ''}
        </li>`).join('');
}

// ---- 2.16.0: member ↔ sign-in account ----
// The owner links each member to the account that person signs in with; that
// account then files Daily Reports as that member only (an 'own' account is
// locked to it, firestore.rules memberMine). One account per member.
function memberOfAccount(uid) {
    return uid ? teamMembers.find(m => m.accountUid === uid) || null : null;
}
function myTeamMember() { return memberOfAccount(currentUser && currentUser.uid); }
function memberAccountCell(m) {
    if (isOwner()) {
        const users = (allUsers || []).filter(u => u.status === 'active');
        const taken = new Map(teamMembers.filter(x => x.accountUid && x.id !== m.id).map(x => [x.accountUid, x.name]));
        const opts = users.map(u => {
            const other = taken.get(u.uid);
            const label = `${u.displayName ? u.displayName + ' — ' : ''}${u.email || u.uid}${other ? ` (linked to ${other})` : ''}`;
            return `<option value="${escapeHtml(u.uid)}"${u.uid === m.accountUid ? ' selected' : ''}>${escapeHtml(label)}</option>`;
        });
        if (m.accountUid && !users.some(u => u.uid === m.accountUid))
            opts.push(`<option value="${escapeHtml(m.accountUid)}" selected>${escapeHtml(m.accountEmail || m.accountUid)} (not active)</option>`);
        return `<select class="form-select member-item__account" aria-label="Login account of ${escapeHtml(m.name)}"
                    onchange="setMemberAccount(${jsArg(m.id)}, this.value)">
                    <option value="">— No login account —</option>${opts.join('')}</select>`;
    }
    return m.accountEmail ? `<span class="member-item__job" title="Login account">🔑 ${escapeHtml(m.accountEmail)}</span>` : '';
}
// Changes named fields of members and sends only those (2.55.3): the whole
// record used to go along, and a device with an old copy put back what others
// had changed. A member deleted meanwhile is not brought back (updateDoc).
function _saveMemberFields(m, fields, entry, failMsg) {
    const change = { ...fields, updatedAt: Date.now() };
    const show = f => {
        teamMembers = teamMembers.map(x => (x.id === m.id ? f(x) : x));
        renderTeamMembersList();
        if (currentView === 'team') renderTeamView();
    };
    show(x => ({ ...x, ...change }));
    cloudWrite(
        { action: 'update', unitName: `[Team] ${m.name}`, ...entry },
        // An older firebase-init.js: the single save, which merges fields too.
        typeof (window.cloud && window.cloud.updateTeamMembersFields) === 'function'
            ? cloudCall('updateTeamMembersFields', [{ id: m.id, ...change }]) : cloudCall('saveTeamMember', { id: m.id, ...change }),
        null,
        err => {
            console.error('[team] member save failed:', err);
            // Take back only this change, and only where nothing newer came in.
            show(x => { const o = { ...x }; Object.keys(change).forEach(k => { if (o[k] === change[k]) { if (m[k] === undefined) delete o[k]; else o[k] = m[k]; } }); return o; });
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast(err && err.code === 'not-found' ? `Not saved — ${m.name} was deleted meanwhile` : failMsg, 'error');
        }
    );
}
function setMemberAccount(id, uid) {
    if (!isOwner()) { showToast('Only the Super Admin links login accounts', 'warning'); renderTeamMembersList(); return; }
    const m = memberById(id);
    if (!m) return;
    const user = uid ? (allUsers || []).find(u => u.uid === uid) : null;
    const other = uid ? teamMembers.find(x => x.accountUid === uid && x.id !== id) : null;
    if (other && !confirm(`${user ? user.email : 'This account'} is linked to "${other.name}".\n\nMove the link to "${m.name}"?`)) { renderTeamMembersList(); return; }
    const link = (x, u) => _saveMemberFields(x, { accountUid: u ? u.uid : '', accountEmail: u ? (u.email || '') : '' },
        { field: 'Login account', before: x.accountEmail || '—', after: (u && u.email) || '—' },
        'Failed to link the login account — publish the latest firestore.rules');
    link(m, uid ? (user || { uid }) : null);
    if (other) link(other, null);
}

// Change one member's company from the roster list. Company is the only field
// editable in place — it is the one that has to be set for people who were
// added before companies existed, and retyping a name would orphan their
// shifts, which are keyed by member id.
function setMemberCompany(id, value) {
    if (!requireEdit('teamMembers')) { renderTeamMembersList(); return; }
    const m = memberById(id);
    if (!m) return;
    const rc = checkMasterValue('company', value, companyOf(m));
    if (!rc.ok) {
        showToast(`Company "${rc.value}" ${masterNotInList('company')}`, 'warning');
        renderTeamMembersList();
        return;
    }
    const company = rc.value;
    const before = companyOf(m);
    if (before === company) { renderTeamMembersList(); return; }

    _saveMemberFields(m, { company }, { field: 'Company', before: before || '—', after: company || '—' },
        'Failed to save company — change reverted');
}

function addTeamMember(event) {
    event.preventDefault();
    if (!requireEdit('teamMembers')) return;
    const nameEl = document.getElementById('newMemberName');
    const jobEl = document.getElementById('newMemberJob');
    const compEl = document.getElementById('newMemberCompany');
    const name = (nameEl.value || '').trim();
    const jobTitle = (jobEl.value || '').trim();
    const rc = checkMasterValue('company', (compEl && compEl.value) || '', null);
    if (!rc.ok) { showToast(`Company "${rc.value}" ${masterNotInList('company')}`, 'warning'); if (compEl) compEl.focus(); return; }
    const company = rc.value;
    if (!name) { showToast('Member name cannot be empty', 'warning'); return; }
    if (teamMembers.some(m => (m.name || '').toLowerCase() === name.toLowerCase())) {
        showToast(`Member "${name}" already exists`, 'warning');
        return;
    }
    const rec = { id: generateMemberId(), name, jobTitle, company, active: true, createdAt: Date.now() };
    cloudWrite(
        { action: 'create', unitName: `[Team] ${name}`, field: 'Member', before: '', after: jobTitle || name },
        cloudCall('saveTeamMember', rec),
        `Member "${name}" added`,
        err => {
            console.error('[team] member save failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to save member', 'error');
        }
    );
    nameEl.value = '';
    jobEl.value = '';
    // The company is deliberately kept: several people from the same company
    // are usually added in a row.
    nameEl.focus();
}

function toggleTeamMember(id) {
    if (!requireEdit('teamMembers')) return;
    const m = memberById(id);
    if (!m) return;
    const nextActive = m.active === false;
    _saveMemberFields(m, { active: nextActive },
        { field: 'Member status', before: nextActive ? 'Inactive' : 'Active', after: nextActive ? 'Active' : 'Inactive' },
        'Failed to change member status');
}

function deleteTeamMember(id) {
    if (!requireEdit('teamMembers')) return;
    const m = memberById(id);
    if (!m) return;
    // teamShifts only holds the subscribed window now, so counting it would
    // understate the real number — say what happens instead of a figure that
    // would be wrong. Work logs are still loaded in full, so that count stands.
    const hasShifts = teamShifts.some(s => s.memberId === id);
    const logCount = workLogs.filter(w => w.memberId === id).length;
    const warn = (hasShifts || logCount)
        ? `\n\nTheir shift schedule${logCount ? ` and ${logCount} daily report(s)` : ''} will be kept, but their name will show as "(deleted member)". To simply take them off the schedule, use Deactivate.`
        : '';
    if (!confirm(`Delete member "${m.name}"?${warn}`)) return;

    cloudWrite(
        { action: 'delete', unitName: `[Team] ${m.name}`, field: 'Member', before: m.jobTitle || m.name, after: '' },
        cloudCall('deleteTeamMember', id),
        `Member "${m.name}" deleted`,
        err => {
            console.error('[team] member delete failed:', err);
            showToast('Failed to delete member', 'error');
        }
    );
}

__otPartLoaded('team-members');
