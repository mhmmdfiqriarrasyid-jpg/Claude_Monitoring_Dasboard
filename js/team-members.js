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
function setMemberAccount(id, uid) {
    if (!isOwner()) { showToast('Only the Super Admin links login accounts', 'warning'); renderTeamMembersList(); return; }
    const m = memberById(id);
    if (!m) return;
    const user = uid ? (allUsers || []).find(u => u.uid === uid) : null;
    const other = uid ? teamMembers.find(x => x.accountUid === uid && x.id !== id) : null;
    if (other && !confirm(`${user ? user.email : 'This account'} is linked to "${other.name}".\n\nMove the link to "${m.name}"?`)) { renderTeamMembersList(); return; }
    const recs = [{ ...m, accountUid: uid || '', accountEmail: user ? (user.email || '') : '', updatedAt: Date.now() }];
    if (other) recs.push({ ...other, accountUid: '', accountEmail: '', updatedAt: Date.now() });
    const snapshot = teamMembers.slice();
    teamMembers = teamMembers.map(x => recs.find(r => r.id === x.id) || x);
    renderTeamMembersList();
    recs.forEach(rec => cloudWrite(
        { action: 'update', unitName: `[Team] ${rec.name}`, field: 'Login account',
          before: (snapshot.find(x => x.id === rec.id) || {}).accountEmail || '—', after: rec.accountEmail || '—' },
        cloudCall('saveTeamMember', rec),
        null,
        err => {
            console.error('[team] account link failed:', err);
            teamMembers = snapshot;
            renderTeamMembersList();
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to link the login account — publish the latest firestore.rules', 'error');
        }
    ));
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

    // Optimistic, like setShift: replace the record rather than mutate it, so
    // the rollback snapshot stays a valid earlier state. Without this the grid
    // and the company suggestions would lag until the Firestore snapshot lands,
    // and a second edit would compare against a stale value.
    const snapshot = teamMembers.slice();
    const rec = { ...m, company, updatedAt: Date.now() };
    teamMembers = teamMembers.map(x => (x.id === id ? rec : x));
    renderTeamMembersList();
    if (currentView === 'team') renderTeamView();

    cloudWrite(
        { action: 'update', unitName: `[Team] ${m.name}`, field: 'Company',
          before: before || '—', after: company || '—' },
        cloudCall('saveTeamMember', rec),
        null,
        err => {
            console.error('[team] company save failed:', err);
            teamMembers = snapshot;
            renderTeamMembersList();
            if (currentView === 'team') renderTeamView();
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to save company — change reverted', 'error');
        }
    );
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
    cloudWrite(
        { action: 'update', unitName: `[Team] ${m.name}`, field: 'Member status',
          before: m.active === false ? 'Inactive' : 'Active',
          after: nextActive ? 'Active' : 'Inactive' },
        cloudCall('saveTeamMember', { ...m, active: nextActive, updatedAt: Date.now() }),
        null,
        err => {
            console.error('[team] member toggle failed:', err);
            showToast('Failed to change member status', 'error');
        }
    );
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
