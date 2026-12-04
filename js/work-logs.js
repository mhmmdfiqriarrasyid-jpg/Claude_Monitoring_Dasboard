// @part work-logs — Daily work logs
// ============================================================
// DAILY WORK LOGS
// ============================================================

// "HH:MM" → minutes since midnight, or null when unparseable.
// Guards the two ways the hours on a daily report go wrong in the field.
//
// workLogMinutes wraps a negative difference to +24h so a night shift counts
// correctly — which means typing 08:00–07:00 instead of 07:00–08:00 records
// TWENTY-THREE hours, silently, straight into the "Total Jam Kerja" KPI and the
// monthly per-company recap. And filling only one of the two times records zero
// minutes while the report still looks filed.
//
// A wrap is asked about rather than refused: a real night shift has to stay
// recordable. Returns false when the save should stop.
function checkWorkLogHours(start, end) {
    const s = parseHHMM(start);
    const e = parseHHMM(end);

    if ((s == null) !== (e == null)) {
        showToast('Fill in both the start and end time, or leave both empty', 'warning');
        return false;
    }
    if (s == null) return true;          // both blank — allowed on purpose

    if (s === e) {
        return confirm('The start and end times are the same, so this report counts as 0 hours. Save anyway?');
    }
    const mins = e - s < 0 ? e - s + 24 * 60 : e - s;
    if (e - s < 0 && mins >= WORKLOG_LONG_SHIFT_MIN) {
        return confirm(`Work hours read as ${formatMinutes(mins)} because the end time is earlier than the start time.\n\n`
            + 'If this is a night shift that runs past midnight, press OK.\n'
            + 'If the times are swapped, press Cancel and fix them.');
    }
    return true;
}

function parseHHMM(v) {
    const m = /^(\d{1,2}):(\d{2})$/.exec(String(v || '').trim());
    if (!m) return null;
    const h = +m[1], mi = +m[2];
    if (h > 23 || mi > 59) return null;
    return h * 60 + mi;
}

// Duration in minutes. An end time earlier than the start is read as crossing
// midnight (the night shift runs 23:00–07:00), not as a negative duration.
function workLogMinutes(log) {
    const s = parseHHMM(log && log.start);
    const e = parseHHMM(log && log.end);
    if (s == null || e == null) return 0;
    const diff = e - s;
    return diff < 0 ? diff + 24 * 60 : diff;
}

function formatMinutes(min) {
    if (!min) return '0h';
    const h = Math.floor(min / 60), m = min % 60;
    if (!h) return `${m}m`;
    return m ? `${h}h ${m}m` : `${h}h`;
}

function populateWorkLogFilters() {
    const sel = document.getElementById('wlMemberFilter');
    if (sel) {
        const keep = sel.value;
        sel.innerHTML = '<option value="">All Members</option>' +
            teamMembers.map(m =>
                `<option value="${escapeHtml(m.id)}">${escapeHtml(m.name)}</option>`).join('');
        if (keep && sel.querySelector(`option[value="${CSS.escape(keep)}"]`)) sel.value = keep;
    }
    const formSel = document.getElementById('wlMember');
    if (formSel) {
        const keep = formSel.value;
        formSel.innerHTML = '<option value="">— Select member —</option>' +
            activeMembers().map(m =>
                `<option value="${escapeHtml(m.id)}">${escapeHtml(m.name)}</option>`).join('');
        if (keep && formSel.querySelector(`option[value="${CSS.escape(keep)}"]`)) formSel.value = keep;
        // A form open on an inactive member's record keeps that member.
        else if (keep && document.getElementById('workLogModal').classList.contains('open')) ensureMemberOption('wlMember', keep);
    }
    const list = document.getElementById('wlUnitList');
    if (list) {
        list.innerHTML = [...globalData]
            .sort((a, b) => (a.name || '').localeCompare(b.name || ''))
            .map(u => `<option value="${escapeHtml(damageUnitLabel(u))}"></option>`).join('');
    }
    // Company suggestions, shared by the roster modal and the report filter.
    const comps = allCompanies();
    const dl = document.getElementById('companyList');
    if (dl) dl.innerHTML = companySuggestions().map(c => `<option value="${escapeHtml(c)}"></option>`).join('');
    populatePaddockList(_wlCompany());
    const compFilter = document.getElementById('wlCompanyFilter');
    if (compFilter) {
        const keep = compFilter.value;
        compFilter.innerHTML = '<option value="">All Companies</option>' +
            comps.map(c => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join('') +
            `<option value="__none__">${escapeHtml(NO_COMPANY)}</option>`;
        if (keep && compFilter.querySelector(`option[value="${CSS.escape(keep)}"]`)) compFilter.value = keep;
    }
}

function getFilteredWorkLogs() {
    const from = (document.getElementById('wlFrom')?.value || '').trim();
    const to = (document.getElementById('wlTo')?.value || '').trim();
    const member = (document.getElementById('wlMemberFilter')?.value || '');
    const company = (document.getElementById('wlCompanyFilter')?.value || '');
    const approval = (document.getElementById('wlApprovalFilter')?.value || '');
    const mine = !!document.getElementById('wlMineFilter')?.checked;
    const q = (document.getElementById('wlSearch')?.value || '').toLowerCase().trim();

    return workLogs.filter(w => {
        if (!visibleToMe(w)) return false;
        if (mine && !isMyRecord(w)) return false;
        if (from && String(w.date || '') < from) return false;
        if (to && String(w.date || '') > to) return false;
        if (member && w.memberId !== member) return false;
        if (company) {
            const c = companyOfRecord(w);
            if (company === '__none__' ? !!c : c !== company) return false;
        }
        if (approval && workLogApproval(w) !== approval) return false;
        if (q) {
            const hay = [memberNameOf(w), companyOfRecord(w), w.paddock, ...workLogJobs(w).map(j => j.jobType),
                         ...workLogUnitNames(w), w.task, w.issue]
                .join(' ').toLowerCase();
            if (!hay.includes(q)) return false;
        }
        return true;
    });
}


__otPartLoaded('work-logs');
