// @part report-calendar — Report calendar
// ============================================================
// REPORT CALENDAR (2.11.0)
// ------------------------------------------------------------
// One month of daily reports at a glance: per day, how many of the people
// expected to report did, coloured, with their initials. A day opens a list
// of who reported (and how far their report got) and who did not — without
// the people on approved leave or with the day off, who were never expected.
// Follows the Company filter of the reports table; counts submitted reports
// only, like "Reported today".
// ============================================================
let _rcMonth = '';      // 'YYYY-MM' on screen
let _rcDay = '';        // 'YYYY-MM-DD' opened
const RC_WEEKDAYS = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];

function _rcCompanyMatch(m) {
    const f = document.getElementById('wlCompanyFilter')?.value || '';
    if (!f) return true;
    const c = companyOf(m);
    return f === '__none__' ? !c : _toolNorm(c).toLowerCase() === _toolNorm(f).toLowerCase();
}
function _rcInitials(name) {
    const w = String(name || '?').trim().split(/\s+/).filter(Boolean);
    return ((w[0] || '?')[0] + (w.length > 1 ? w[w.length - 1][0] : '')).toUpperCase();
}
// Who was expected on a day, who reported, and why the rest were not counted.
function reportDayStatus(date) {
    const members = activeMembers().filter(_rcCompanyMatch);
    const away = membersOnLeave(date);
    const anyShift = members.some(m => shiftFor(m.id, date));
    const off = m => away.has(m.id) || (anyShift && (!shiftFor(m.id, date) || shiftFor(m.id, date) === 'libur'));
    const logs = workLogs.filter(w => w.date === date && w.memberId && isSubmitted(w));
    const byMember = new Map();
    logs.forEach(w => { if (!byMember.has(w.memberId)) byMember.set(w.memberId, []); byMember.get(w.memberId).push(w); });
    const reported = members.filter(m => byMember.has(m.id)).map(m => ({ m, logs: byMember.get(m.id) }));
    const expected = members.filter(m => !off(m));
    const missing = expected.filter(m => !byMember.has(m.id));
    const excused = members.filter(m => off(m) && !byMember.has(m.id))
        .map(m => ({ m, why: away.has(m.id) ? 'Leave / sick' : 'Day off' }));
    return { reported, expected, missing, excused };
}

function rcShift(delta) {
    const [y, mo] = (_rcMonth || toISODate().slice(0, 7)).split('-').map(Number);
    const d = new Date(y, mo - 1 + delta, 1);
    _rcMonth = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`;
    _rcDay = '';
    renderReportCalendar();
}
function rcCollapsed() { try { return localStorage.getItem('rcCollapsed') === '1'; } catch (_) { return false; } }
function rcToggle() {
    try { localStorage.setItem('rcCollapsed', rcCollapsed() ? '0' : '1'); } catch (_) {}
    renderReportCalendar();
}
function rcToday() { _rcMonth = toISODate().slice(0, 7); _rcDay = toISODate(); renderReportCalendar(); }
function rcPick(date) { _rcDay = _rcDay === date ? '' : date; renderReportCalendar(); }
// The table below, narrowed to the opened day.
function rcShowInTable(date) {
    const f = document.getElementById('wlFrom'), t = document.getElementById('wlTo');
    if (f) f.value = date;
    if (t) t.value = date;
    const ap = document.getElementById('wlApprovalFilter');
    if (ap) ap.value = '';
    renderWorkLogTable();
    document.getElementById('workLogTable')?.scrollIntoView({ behavior: 'smooth', block: 'start' });
}

function renderReportCalendar() {
    const host = document.getElementById('reportCalendar');
    if (!host) return;
    // Someone who sees only their own reports has no team to look across.
    if (typeof ownTeamOnly === 'function' && ownTeamOnly()) { host.hidden = true; return; }
    host.hidden = false;
    const today = toISODate();
    if (!_rcMonth) _rcMonth = today.slice(0, 7);
    const [y, mo] = _rcMonth.split('-').map(Number);
    const first = new Date(y, mo - 1, 1);
    const days = new Date(y, mo, 0).getDate();
    const lead = (first.getDay() + 6) % 7;            // Monday first
    const iso = d => `${_rcMonth}-${String(d).padStart(2, '0')}`;
    const monthName = first.toLocaleDateString('en-GB', { month: 'long', year: 'numeric' });

    let full = 0, partial = 0, none = 0;
    const cells = [];
    for (let i = 0; i < lead; i++) cells.push('<div class="rc-day rc-day--blank" aria-hidden="true"></div>');
    for (let d = 1; d <= days; d++) {
        const date = iso(d);
        const future = date > today;
        const st = future ? null : reportDayStatus(date);
        const n = st ? st.reported.length : 0, of = st ? st.expected.length : 0;
        const tone = future ? 'future' : !of && !n ? 'off' : n >= of ? 'full' : n ? 'part' : 'none';
        if (tone === 'full') full++; else if (tone === 'part') partial++; else if (tone === 'none') none++;
        const pct = of ? Math.min(100, Math.round(n / of * 100)) : (n ? 100 : 0);
        const faces = st ? st.reported.slice(0, 4).map(r => `<span class="rc-face" title="${escapeHtml(r.m.name)}">${escapeHtml(_rcInitials(r.m.name))}</span>`).join('')
            + (st.reported.length > 4 ? `<span class="rc-face rc-face--more">+${st.reported.length - 4}</span>` : '') : '';
        const label = future ? `${date}: upcoming`
            : `${date}: ${n} of ${of} reported${st.missing.length ? ` — missing ${st.missing.map(m => m.name).join(', ')}` : ''}`;
        cells.push(`<button type="button" class="rc-day rc-day--${tone}${date === today ? ' rc-day--today' : ''}${date === _rcDay ? ' rc-day--open' : ''}"
            ${future ? 'disabled' : `onclick="rcPick(${jsArg(date)})"`} title="${escapeHtml(label)}" aria-label="${escapeHtml(label)}" aria-pressed="${date === _rcDay}">
            <span class="rc-day__top"><span class="rc-day__num">${d}</span>${future ? '' : `<span class="rc-day__count">${n}<small>/${of}</small></span>`}</span>
            ${future ? '' : `<span class="rc-day__bar"><span style="width:${pct}%"></span></span><span class="rc-day__faces">${faces}</span>`}
        </button>`);
    }

    let detail = '';
    if (_rcDay && _rcDay.startsWith(_rcMonth)) {
        const st = reportDayStatus(_rcDay);
        const dayLabel = new Date(_rcDay + 'T00:00:00').toLocaleDateString('en-GB', { weekday: 'long', day: 'numeric', month: 'long' });
        const person = (m, extra) => `<li class="rc-person"><span class="rc-face">${escapeHtml(_rcInitials(m.name))}</span>
            <span class="rc-person__name">${escapeHtml(m.name)}<small>${escapeHtml(companyOf(m) || '')}</small></span>${extra || ''}</li>`;
        detail = `<div class="rc-detail" aria-live="polite">
            <div class="rc-detail__head"><strong>${escapeHtml(dayLabel)}</strong>
                <button type="button" class="btn btn-secondary btn-sm" onclick="rcShowInTable(${jsArg(_rcDay)})">Show these reports</button></div>
            <div class="rc-detail__cols">
                <div><h3 class="rc-detail__title rc-detail__title--ok">Reported (${st.reported.length})</h3>
                    <ul class="rc-list">${st.reported.map(r => person(r.m, `<span class="rc-person__meta">${
                        r.logs.map(w => `<span class="appr appr--${workLogApproval(w)}">${escapeHtml(APPROVAL_STATES[workLogApproval(w)].label)}</span>`).join(' ')}
                        <small>${escapeHtml(formatMinutes(r.logs.reduce((a, w) => a + workLogMinutes(w), 0)))}</small></span>`)).join('')
                        || '<li class="rc-empty">No one</li>'}</ul></div>
                <div><h3 class="rc-detail__title rc-detail__title--bad">Not reported (${st.missing.length})</h3>
                    <ul class="rc-list">${st.missing.map(m => person(m)).join('') || '<li class="rc-empty">Everyone expected reported</li>'}</ul>
                    ${st.excused.length ? `<h3 class="rc-detail__title">Not expected (${st.excused.length})</h3>
                    <ul class="rc-list">${st.excused.map(x => person(x.m, `<span class="rc-person__meta"><small>${escapeHtml(x.why)}</small></span>`)).join('')}</ul>` : ''}</div>
            </div>
        </div>`;
    }

    const collapsed = rcCollapsed();
    host.innerHTML = `
        <div class="rc-head">
            <div><h2 class="rc-title" id="rcTitle">Report calendar</h2>
                <span class="rc-sub">${full} day${full === 1 ? '' : 's'} complete · ${partial} partly · ${none} with no report</span></div>
            <div class="rc-nav">
                <button type="button" class="btn btn-secondary btn-sm" onclick="rcShift(-1)" aria-label="Previous month">‹</button>
                <span class="rc-month">${escapeHtml(monthName)}</span>
                <button type="button" class="btn btn-secondary btn-sm" onclick="rcShift(1)" aria-label="Next month"${_rcMonth >= today.slice(0, 7) ? ' disabled' : ''}>›</button>
                <button type="button" class="btn btn-secondary btn-sm" onclick="rcToday()">Today</button>
                <button type="button" class="btn btn-secondary btn-sm" onclick="rcToggle()" aria-expanded="${!collapsed}">${collapsed ? 'Show' : 'Hide'}</button>
            </div>
        </div>${collapsed ? '' : `
        <div class="rc-legend" aria-hidden="true"><span class="rc-key rc-key--full"></span>All reported<span class="rc-key rc-key--part"></span>Some<span class="rc-key rc-key--none"></span>None<span class="rc-key rc-key--off"></span>No one expected</div>
        <div class="rc-grid" role="group" aria-label="${escapeHtml(monthName)}">
            ${RC_WEEKDAYS.map(w => `<div class="rc-wd" aria-hidden="true">${w}</div>`).join('')}
            ${cells.join('')}
        </div>
        ${detail}`}`;
}

function renderWorkLogTable() {
    const rows = getFilteredWorkLogs();
    const tbody = document.getElementById('workLogBody');
    if (!tbody) return;

    // KPI strip
    const totalMin = rows.reduce((a, w) => a + workLogMinutes(w), 0);
    const today = toISODate();
    const reportedToday = new Set(
        workLogs.filter(w => w.date === today && w.memberId && isSubmitted(w)).map(w => w.memberId)
    ).size;
    renderReportCalendar();
    const activeCount = activeMembers().length;

    const setText = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    setText('wlKpiCount', rows.length);
    setText('wlKpiHours', formatMinutes(totalMin));
    // Orang yang izin/sakitnya sudah disetujui hari ini dikeluarkan dari
    // penyebutnya. Sebelumnya mereka terbaca sebagai orang yang lalai melapor,
    // padahal ketidakhadirannya justru sudah dicatat dan disetujui.
    const onLeaveToday = [...membersOnLeave(today)]
        .filter(id => activeMembers().some(m => m.id === id)).length;
    const expected = Math.max(0, activeCount - onLeaveToday);
    setText('wlKpiToday', `${reportedToday} / ${expected}`);
    const todaySub = document.getElementById('wlKpiTodaySub');
    if (todaySub) {
        todaySub.textContent = onLeaveToday
            ? `Active members who reported · ${onLeaveToday} on leave/sick`
            : 'Active members who reported';
    }
    // Counts the whole log, not the filtered slice: a backlog you have filtered
    // out of sight is exactly the backlog worth showing.
    setText('wlKpiPending', workLogs.filter(w => workLogApproval(w) === 'pending').length);
    setText('workLogCount', `${rows.length} ${rows.length === 1 ? 'report' : 'reports'}`);

    const canEdit = hasAccess('teamLog', 'edit');
    const hasFilter = (document.getElementById('wlFrom')?.value || '') ||
                      (document.getElementById('wlTo')?.value || '') ||
                      (document.getElementById('wlMemberFilter')?.value || '') ||
                      (document.getElementById('wlCompanyFilter')?.value || '') ||
                      (document.getElementById('wlApprovalFilter')?.value || '') ||
                      document.getElementById('wlMineFilter')?.checked ||
                      (document.getElementById('wlSearch')?.value || '');

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="12" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            hasFilter ? 'No reports match the filter'
                      : 'No daily reports yet. Click <strong>Add Report</strong> to get started.'
        }</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((w, i) => {
        const names = workLogUnitNames(w);
        const photoCount = workLogPhotoCount(w);
        const task = w.task || '';
        const taskShort = task.length > 60 ? task.slice(0, 60) + '…' : task;
        const issue = w.issue || '';
        const issueShort = issue.length > 40 ? issue.slice(0, 40) + '…' : issue;
        const jam = (w.start || w.end) ? `${escapeHtml(w.start || '?')}–${escapeHtml(w.end || '?')}` : '—';
        return `
        <tr class="wl-row" onclick="if (!event.target.closest('button, a, input, select')) showWorkLogDetail(${jsArg(w.id)})" title="Click to view the full report">
            <td>${i + 1}</td>
            <td data-label="Date" style="white-space:nowrap">${escapeHtml(w.date || '')}${queuedTag('workLogs', w.id)}</td>
            <td data-label="Member"><strong>${escapeHtml(memberNameOf(w))}</strong></td>
            <td data-label="Company" style="font-size:12px">${(() => {
                const c = companyOfRecord(w);
                return c ? escapeHtml(c) : '<span style="color:var(--text-light)">—</span>';
            })()}</td>
            <td data-label="Work Hours" style="white-space:nowrap;font-variant-numeric:tabular-nums">
                ${jam}<span class="wl-duration">${escapeHtml(formatMinutes(workLogMinutes(w)))}</span></td>
            <td data-label="Unit">${names.length
                ? names.map(n => `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(n)}</span>`).join(' ')
                : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="Paddock" class="wl-paddock-col">${(() => {
                // One paddock per line. Older reports typed several into one
                // field ("A, B" / "A dan B"); those are split the same way.
                const js = workLogJobs(w).filter(j => j.paddock || j.jobType).flatMap(j => j.jobType ? [j]
                    : String(j.paddock).split(/\s*(?:,|;|\/|&|\bdan\b|\band\b)\s*/i).filter(Boolean).map(p => ({ paddock: p, jobType: '' })));
                if (w.place === 'office') return '<span class="wl-job-type wl-office">Office</span>';
                return js.length ? js.map(j => `<div class="wl-job-cell">${escapeHtml(j.paddock || '—')}${j.jobType
                    ? ` <span class="wl-job-type">${escapeHtml(j.jobType)}</span>` : ''}</div>`).join('')
                    : '<span style="color:var(--text-light)">—</span>';
            })()}</td>
            <td data-label="Work Description" style="max-width:150px;font-size:12px" title="${escapeHtml(task)}">${escapeHtml(taskShort)}</td>
            <td data-label="Issues" style="max-width:110px;font-size:12px;color:var(--text-secondary)" title="${escapeHtml(issue)}">${
                issueShort ? escapeHtml(issueShort) : '<span style="color:var(--text-light)">—</span>'}</td>
            <td data-label="Approval">${(() => {
                return approvalCell(w, 'report', 'approveWorkLog', 'reviseWorkLog');
            })()}</td>
            <td data-label="Photos">${photoCount
                ? `<button type="button" class="wl-photo-btn" title="View ${photoCount} photo(s)"
                        aria-label="View ${photoCount} photo(s)"
                        onclick="openWorkLogPhotos(${jsArg(w.id)}, this)"><i class="fas fa-image"></i> ${photoCount}</button>`
                : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td class="col-actions"><div class="wl-actions">
                <button class="btn btn-secondary wl-view-btn" title="View" aria-label="View report of ${escapeHtml(memberNameOf(w))}, ${escapeHtml(w.date || '')}" onclick="showWorkLogDetail(${jsArg(w.id)})"><i class="fas fa-eye"></i></button>
                ${canEdit ? rowActionsFor(w, 'Report', 'editWorkLog', 'deleteWorkLog', 'withdrawWorkLog') : ''}
            </div></td>
        </tr>`;
    }).join('');
}

// ---- Viewing a report (2.29.4) ----
// Everything a report holds, read-only: hours, each paddock line with its
// units, description and photos, the issue, and where it stands — with the
// checker's buttons, so a report can be read and approved without Edit.
let _wlDetailGen = 0;
function showWorkLogDetail(id) {
    const w = workLogs.find(x => x.id === id);
    if (!w) return;
    const gen = ++_wlDetailGen;
    const modal = document.getElementById('wlDetailModal');
    modal.dataset.id = id;
    modal.dataset.seen = String(w.updatedAt || 0);
    const st = workLogApproval(w);
    const office = w.place === 'office';
    const jobs = office ? [] : workLogJobs(w);
    const nPhotos = workLogPhotoCount(w);
    document.getElementById('wlDetailTitle').textContent = `${memberNameOf(w)} — ${w.date || ''}`;
    const row = (label, html) => `<div class="profile-row"><span class="profile-row__label">${label}</span><span>${html || '<span class="adm-muted">—</span>'}</span></div>`;
    const photoSlot = key => nPhotos ? `<div class="wl-detail__photos" data-wl-photos="${key}"><span class="wl-photo__loading"><i class="fas fa-spinner fa-spin"></i> Loading photos…</span></div>` : '';
    const meta = st === 'approved' ? `Approved by ${escapeHtml(w.approvedBy || '-')}${w.approvedAt ? ' · ' + escapeHtml(formatUserTime(w.approvedAt)) : ''}`
        : st === 'revision' ? `Sent back${w.reviewedBy ? ' by ' + escapeHtml(w.reviewedBy) : ''}` : st === 'draft' ? 'Not submitted yet' : 'Waiting for approval';
    document.getElementById('wlDetailBody').innerHTML = `
        <div class="wl-detail__head"><span class="appr appr--${st}">${escapeHtml(APPROVAL_STATES[st].label)}</span>
            <span class="adm-sub" style="display:inline">${meta}</span></div>
        ${st === 'revision' && w.revisionNote ? `<div class="wl-detail__note"><b>Revision note:</b> ${escapeHtml(w.revisionNote)}</div>` : ''}
        <div class="profile-section">
            ${row('Member', `<b>${escapeHtml(memberNameOf(w))}</b>`)}
            ${row('Company', escapeHtml(companyOfRecord(w) || ''))}
            ${row('Date', escapeHtml(w.date || ''))}
            ${row('Work hours', (w.start || w.end) ? `${escapeHtml(w.start || '?')}–${escapeHtml(w.end || '?')} <span class="adm-sub" style="display:inline">(${escapeHtml(formatMinutes(workLogMinutes(w)))})</span>` : '')}
            ${row('Work place', office ? 'Office' : 'Field')}
            ${w.issue ? row('Issues', `<span class="wl-detail__issue">${escapeHtml(w.issue)}</span>`) : ''}
            ${row('Filed by', escapeHtml(w.createdByEmail ? shortActor(w.createdByEmail) : ''))}
            ${w.submittedAt ? row('Submitted', escapeHtml(formatUserTime(w.submittedAt))) : ''}
        </div>
        ${office ? `<div class="pr-section-title">Office work</div>
            <div class="wl-detail__job"><div class="wl-detail__desc">${escapeHtml(w.task || '')}</div>${photoSlot('general')}</div>`
        : `<div class="pr-section-title">Paddock &amp; job (${jobs.length})</div>
            ${jobs.map((j, i) => `<div class="wl-detail__job">
                <div class="wl-detail__jobhead"><b>${escapeHtml(j.paddock || 'Paddock ' + (i + 1))}</b>
                    ${j.jobType ? `<span class="wl-job-type">${escapeHtml(j.jobType)}</span>` : ''}</div>
                ${(j.units || []).length ? `<div class="wl-detail__units">${j.units.map(u => `<span class="badge badge-cat">${escapeHtml(workLogUnitName(u) || '')}</span>`).join(' ')}</div>` : ''}
                <div class="wl-detail__desc">${escapeHtml(j.desc || (i === 0 && !jobs.some(x => x.desc) ? (w.task || '') : '') || '—')}</div>
                ${nPhotos ? `<div class="wl-detail__photos" data-wl-photos="job${i}"></div>` : ''}
            </div>`).join('') || '<p class="adm-muted">No paddock lines.</p>'}
            ${nPhotos ? `<div class="wl-detail__other" hidden><div class="pr-section-title">Other photos</div>${photoSlot('general')}</div>` : ''}`}`;
    const acts = [];
    const idArg = jsArg(w.id);
    if (canApproveThisLog(w) && (st === 'pending' || st === 'approved')) {
        if (st === 'pending') acts.push(`<button type="button" class="btn btn-primary" onclick="approveWorkLog(${idArg}); _wlDetailRefresh(${idArg})"><i class="fas fa-check"></i> Approve</button>`);
        acts.push(`<button type="button" class="btn btn-secondary" onclick="reviseWorkLog(${idArg}); _wlDetailRefresh(${idArg})"><i class="fas fa-rotate-left"></i> ${st === 'approved' ? 'Reopen' : 'Send back'}</button>`);
    }
    if (canEditTeamRecord(w)) acts.push(`<button type="button" class="btn btn-secondary" onclick="closeWorkLogDetail(); editWorkLog(${idArg})"><i class="fas fa-pen"></i> Edit</button>`);
    acts.push('<button type="button" class="btn btn-primary" onclick="closeWorkLogDetail()">Close</button>');
    document.getElementById('wlDetailActions').innerHTML = acts.join('');
    modal.classList.add('open');
    if (!nPhotos) return;
    loadWorkLogPhotos(id).then(photos => {
        if (gen !== _wlDetailGen || !modal.classList.contains('open')) return;
        const split = workLogPhotoSplit(w, photos);
        const all = [...split.jobs.flat(), ...split.general];
        const caps = [];
        split.jobs.forEach((part, i) => part.forEach((_, k) => caps.push(`${(jobs[i] && jobs[i].paddock) || 'Paddock ' + (i + 1)}${jobs[i] && jobs[i].jobType ? ' · ' + jobs[i].jobType : ''} — photo ${k + 1} of ${part.length}`)));
        split.general.forEach((_, k) => caps.push(`Photo ${k + 1} of ${split.general.length}`));
        let at = 0;
        const thumbs = list => list.map(src => { const i = at++; return src
            ? `<button type="button" class="wl-detail__thumb" onclick="openPhotoLightbox(window._wlDetailPhotos, ${i}, { captions: window._wlDetailCaps })"><img ${thumbAttrs(src)} alt="${escapeHtml(caps[i] || 'Photo')}"></button>`
            : '<span class="wl-detail__thumb wl-detail__thumb--missing">Not found</span>'; }).join('');
        window._wlDetailPhotos = all; window._wlDetailCaps = caps;
        split.jobs.forEach((part, i) => { const el = modal.querySelector(`[data-wl-photos="job${i}"]`); if (el) el.innerHTML = thumbs(part); });
        const genEl = modal.querySelector('[data-wl-photos="general"]');
        if (genEl) genEl.innerHTML = split.general.length ? thumbs(split.general) : '';
        const other = modal.querySelector('.wl-detail__other');
        if (other) other.hidden = !split.general.length;
        if (!all.length) modal.querySelectorAll('[data-wl-photos]').forEach(el => { el.innerHTML = '<span class="adm-muted">Photos not found.</span>'; });
        // 2.29.5: fewer photos here than the report counts — say where the rest are.
        const got = all.filter(Boolean).length;
        if (got < nPhotos) {
            const warn = document.createElement('div');
            warn.className = 'wl-detail__note';
            warn.textContent = `${got} of ${nPhotos} photos have arrived. The rest did not reach the server from the sender's phone: since 2.29.5 they wait on that phone and upload by themselves when it opens the dashboard with a signal. Reports sent before that cannot get them back — ask the sender to add them again if needed.`;
            document.getElementById('wlDetailBody').prepend(warn);
        }
    }).catch(() => {
        if (gen !== _wlDetailGen) return;
        modal.querySelectorAll('[data-wl-photos]').forEach(el => { el.innerHTML = `<span class="adm-muted">${navigator.onLine ? 'Photos could not be loaded.' : 'Photos need a signal to load.'}</span>`; });
    });
}
function _wlDetailRefresh(id) {
    setTimeout(() => {
        const modal = document.getElementById('wlDetailModal');
        if (!modal.classList.contains('open')) return;
        if (workLogs.some(x => x.id === id)) showWorkLogDetail(id); else closeWorkLogDetail();
    }, 60);
}
function closeWorkLogDetail() { _wlDetailGen++; document.getElementById('wlDetailModal').classList.remove('open'); }

// The Persetujuan cell, shared by reports and leave. The checker approves only
// what was actually sent, and may send back what is waiting or reopen what
// was already approved — the one way an approved record becomes editable.
function approvalCell(rec, noun, approveFn, reviseFn, areas = TEAM_AREAS) {
    const st = workLogApproval(rec);
    const meta = st === 'approved'
        ? `Approved by ${rec.approvedBy || '-'}${rec.approvedAt ? ' · ' + formatUserTime(rec.approvedAt) : ''}`
        : st === 'revision' ? (rec.revisionNote || 'Needs revision')
        : st === 'draft' ? 'Not submitted' : 'Not reviewed yet';
    // One block, one width: the badge on top and the buttons sharing the same
    // width beneath it, so every row lines up whatever its state.
    let html = `<span class="appr appr--${st}" title="${escapeHtml(meta)}">${escapeHtml(APPROVAL_STATES[st].label)}</span>`;
    if (st === 'revision' && rec.revisionNote) {
        html += `<span class="appr-note" title="${escapeHtml(rec.revisionNote)}">${escapeHtml(rec.revisionNote.slice(0, 60))}</span>`;
    }
    if (canApproveThisLog(rec, areas) && (st === 'pending' || st === 'approved')) {
        html += `<span class="appr-actions">
            ${st === 'pending' ? `<button class="btn appr-btn appr-btn--ok" title="Approve ${noun}" aria-label="Approve ${noun}" onclick="${approveFn}(${jsArg(rec.id)})"><i class="fas fa-check"></i></button>` : ''}
            <button class="btn appr-btn appr-btn--rev" title="${st === 'approved' ? 'Reopen — request revision' : 'Request revision'}" aria-label="Request revision for ${noun}" onclick="${reviseFn}(${jsArg(rec.id)})"><i class="fas fa-rotate-left"></i>${st === 'approved' ? ' Reopen' : ''}</button>
        </span>`;
    }
    return `<div class="appr-cell">${html}</div>`;
}

// Edit / delete while the record is open; a padlock (and, for the sender, a
// withdraw button) while it is with the checker or approved.
function rowActionsFor(rec, noun, editFn, deleteFn, withdrawFn, areas = TEAM_AREAS) {
    if (canEditTeamRecord(rec, areas)) {
        return `<div class="row-actions">
            <button class="btn btn-secondary" title="Edit" aria-label="Edit" onclick="${editFn}(${jsArg(rec.id)})"><i class="fas fa-pen"></i></button>
            <button class="btn btn-secondary" title="Delete" aria-label="Delete" onclick="${deleteFn}(${jsArg(rec.id)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button>
        </div>`;
    }
    const why = lockedReason(rec, noun, areas);
    return `<div class="row-actions">
        ${canWithdrawTeamRecord(rec, areas) ? `<button class="btn btn-secondary" title="Withdraw to draft" aria-label="Withdraw to draft" onclick="${withdrawFn}(${jsArg(rec.id)})"><i class="fas fa-arrow-rotate-left"></i></button>` : ''}
        <span class="row-lock" title="${escapeHtml(why)}" aria-label="${escapeHtml(why)}"><i class="fas fa-lock"></i></span>
    </div>`;
}

function clearWorkLogFilter() {
    ['wlFrom', 'wlTo', 'wlSearch'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.value = '';
    });
    ['wlMemberFilter', 'wlCompanyFilter', 'wlApprovalFilter'].forEach(id => {
        const sel = document.getElementById(id);
        if (sel) sel.value = '';
    });
    const mine = document.getElementById('wlMineFilter');
    if (mine) mine.checked = false;
    renderWorkLogTable();
}

// ---- Work log form: unit chips + documentation photos ----
// Held outside the DOM while the modal is open, like _dmgPhotoData.
let _wlJobs = [];    // [{ paddock, jobType, units: [{ id, name, sn }] }] — 2.10.0
let _wlPhotos = [];  // data URLs
// Set only when a photo is actually added or removed. saveWorkLog writes the
// photo document only then — so editing just the description never rewrites
// (or, worse, wipes) photos that may not even have finished loading yet.
let _wlPhotosDirty = false;
let _wlPhotosLoading = false;
let _wlPhotosFailed = false;   // the stored photos never arrived — see setPhotoAddState
let _wlPhotosGen = 0;          // bumped each time the form opens or closes

// Stored photos and letters arrive after the form opens. Saving a changed set
// REPLACES the stored one, so adding a page before the old ones are on screen
// — or after they failed to arrive — would silently throw the old ones away.
// The add button therefore waits for them, and stays shut if they never come.
// Removing needs no guard: until they arrive there is nothing to remove.
function setPhotoAddState(btnId, loading, failed, what) {
    // The input too: its <label> opens the picker even with the button off.
    const input = document.getElementById(btnId === 'lvDocAddBtn' ? 'lvDocInput' : 'wlPhotoInput');
    if (input) input.disabled = !!(loading || failed);
    const btn = document.getElementById(btnId);
    if (!btn) return;
    btn.disabled = !!(loading || failed);
    btn.title = loading ? `Wait for the existing ${what.toLowerCase()} to finish loading`
        : failed ? `Existing ${what.toLowerCase()} failed to load — close and reopen to change them` : '';
}

// pics: this line's photos in the form; had: how many it has stored (known
// before they load); slot: its place in the stored report, so photos that
// arrive late still find their line after another line was added or removed.
function _wlNewJob() { return { paddock: '', jobType: '', units: [], desc: '', pics: [], had: 0 }; }
let _wlGeneralHad = 0;   // the report's own stored photos (not on a line)
// 2.16.0: Field (paddock lines, each with its own description) or Office
// (one description and at least one photo).
function _wlPlace() { return document.querySelector('input[name="wlPlace"]:checked')?.value === 'office' ? 'office' : 'field'; }
function syncWorkLogPlace() {
    const office = _wlPlace() === 'office';
    document.getElementById('wlFieldGroup').style.display = office ? 'none' : '';
    document.getElementById('wlOfficeGroup').style.display = office ? '' : 'none';
    document.getElementById('wlPhotoTitle').textContent = office ? 'Photos' : 'Other photos';
    document.getElementById('wlPhotoNeed').textContent = office ? 'at least 1' : 'optional';
    _wlSyncGeneralPhotos();
}
// Field photos sit on each paddock line; the report-wide box shows on a Field
// report only for photos it already holds (older reports), to view or delete.
function _wlSyncGeneralPhotos() {
    const office = _wlPlace() === 'office';
    const group = document.getElementById('wlPhotoGroup');
    if (group) group.style.display = office || _wlPhotos.length || (_wlPhotosLoading && _wlGeneralHad) || _wlPhotosFailed && _wlGeneralHad ? '' : 'none';
    const row = document.getElementById('wlPhotoAddRow');
    if (row) row.style.display = office ? '' : 'none';
}
function _wlSetPlace(place) {
    const r = document.querySelector(`input[name="wlPlace"][value="${place === 'office' ? 'office' : 'field'}"]`);
    if (r) r.checked = true;
    syncWorkLogPlace();
}
// The member box: an 'own' account files as the member linked to it, and
// cannot pick anyone else; others start on their own member, if linked.
function _wlApplyMemberLock(currentId) {
    const sel = document.getElementById('wlMember');
    const mine = myTeamMember();
    const lock = ownTeamOnly();
    if (mine) {
        ensureMemberOption('wlMember', mine.id);
        if (lock || !currentId) sel.value = mine.id;
    }
    sel.disabled = lock && !!mine;
    populatePaddockList(_wlCompany());
}
function _wlCompany() {
    const m = memberById(document.getElementById('wlMember')?.value || '');
    return m ? companyOf(m) : '';
}
// One card per paddock: the paddock (from the company's list), what was done
// there, and the tractors that did it.
function renderWorkLogJobs() {
    const box = document.getElementById('wlJobs');
    if (!box) return;
    if (!_wlJobs.length) _wlJobs.push(_wlNewJob());
    populatePaddockList(_wlCompany());
    const types = jobTypeChoices();
    box.innerHTML = _wlJobs.map((j, i) => {
        const opts = types.includes(j.jobType) || !j.jobType ? types : types.concat([j.jobType]);
        return `<div class="wl-job">
            <div class="wl-job__head">
                <span class="wl-job__no">Paddock ${i + 1}</span>
                ${_wlJobs.length > 1 ? `<button type="button" class="wl-job__x" aria-label="Remove paddock ${i + 1}" title="Remove this paddock"
                    onclick="removeWorkLogJob(${i})"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 6h18"></path><path d="M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6"></path><path d="M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2"></path><path d="M10 11v6"></path><path d="M14 11v6"></path></svg>Remove</button>` : ''}
            </div>
            <div class="wl-job__grid">
                <label class="form-group"><span class="form-label">Paddock Area</span>
                    <input class="form-input" id="wlJobPaddock_${i}" list="paddockList" autocomplete="off" maxlength="60"
                        placeholder="${paddockLists.length ? 'Pick a paddock, e.g. JAGF-1-A-001' : 'Paddock / block name…'}"
                        value="${escapeHtml(j.paddock)}" oninput="_wlJobs[${i}].paddock = this.value" onchange="tidyWorkLogPaddock(${i}, this)"></label>
                <label class="form-group"><span class="form-label">Type Job</span>
                    <select class="form-select" id="wlJobType_${i}" onchange="_wlJobs[${i}].jobType = this.value">
                        <option value="">— Select job —</option>
                        ${opts.map(t => `<option value="${escapeHtml(t)}"${t === j.jobType ? ' selected' : ''}>${escapeHtml(t)}</option>`).join('')}
                    </select></label>
            </div>
            <label class="form-group"><span class="form-label">Work Description</span>
                <textarea class="form-input form-textarea" id="wlJobDesc_${i}" rows="2" maxlength="2000"
                    placeholder="What was done on this paddock…" oninput="_wlJobs[${i}].desc = this.value">${escapeHtml(j.desc || '')}</textarea></label>
            <div class="form-group">
                <span class="form-label">Units</span>
                <div class="wl-unit-add">
                    <input class="form-input" id="wlJobUnit_${i}" list="wlUnitList" autocomplete="off" aria-label="Unit for paddock ${i + 1}"
                        placeholder="Type unit name or SN, then Add…"
                        onkeydown="if(event.key==='Enter'){event.preventDefault();addWorkLogJobUnit(${i});}">
                    <button type="button" class="btn btn-secondary btn-sm" onclick="addWorkLogJobUnit(${i})"><i class="fas fa-plus" aria-hidden="true"></i> Add</button>
                </div>
                <div class="unit-chips">${j.units.length ? j.units.map((u, k) => `
                    <span class="unit-chip">${escapeHtml(workLogUnitName(u) || '(unit)')}
                        <button type="button" class="unit-chip__x" aria-label="Remove ${escapeHtml(workLogUnitName(u))}" title="Remove from list"
                            onclick="removeWorkLogJobUnit(${i}, ${k})">&times;</button></span>`).join('')
                    : '<span class="unit-chip__empty">No units selected</span>'}</div>
            </div>
            ${_wlJobPhotosHtml(j, i)}
        </div>`;
    }).join('');
}
function _wlJobPhotosHtml(j, i) {
    const pics = j.pics || [];
    const waiting = (_wlPhotosLoading || _wlPhotosFailed) && j.had > 0;
    const shown = waiting ? j.had : pics.length;
    const blocked = _wlPhotosLoading || _wlPhotosFailed;
    let body;
    if (_wlPhotosLoading && j.had > 0) body = '<span class="wl-photo__loading"><i class="fas fa-spinner fa-spin"></i> Loading photos…</span>';
    else if (_wlPhotosFailed && j.had > 0) body = '<span class="wl-photo__loading"><i class="fas fa-triangle-exclamation"></i> Photos failed to load and are still saved. Close and reopen to change them.</span>';
    else body = pics.map((src, k) => `
                <div class="wl-photo">
                    <img ${thumbAttrs(src)} alt="Paddock ${i + 1} photo ${k + 1}" onclick="openPhotoLightbox(_wlJobs[${i}].pics, ${k})">
                    <button type="button" class="wl-photo__x" aria-label="Delete photo ${k + 1} of paddock ${i + 1}"
                            title="Delete photo" onclick="removeWorkLogJobPhoto(${i}, ${k})">&times;</button>
                </div>`).join('') + (pics.length < WORKLOG_JOB_PHOTO_MAX ? `
                <button type="button" class="wl-photo-add" onclick="addWorkLogJobPhotos(${i})"${blocked ? ' disabled' : ''}
                        aria-label="Add photos to paddock ${i + 1}"><i class="fas fa-camera" aria-hidden="true"></i><span>Add</span></button>` : '');
    return `<div class="form-group wl-job__photos">
                <span class="form-label">Photos <span class="form-optional">(optional · ${shown}/${WORKLOG_JOB_PHOTO_MAX})</span></span>
                <div class="wl-photos">${body}</div>
            </div>`;
}
let _wlPhotoJob = -1;
function addWorkLogJobPhotos(i) {
    if (!_wlJobs[i] || _wlPhotosLoading || _wlPhotosFailed) return;
    _wlPhotoJob = i;
    document.getElementById('wlJobPhotoInput')?.click();
}
async function handleWorkLogJobPhotoChange(event) {
    const files = [...(event.target.files || [])];
    event.target.value = '';
    const j = _wlJobs[_wlPhotoJob];
    if (!files.length || !j) return;
    if (!j.pics) j.pics = [];
    if (await _wlCompressInto(files, j.pics, WORKLOG_JOB_PHOTO_MAX, `Maximum ${WORKLOG_JOB_PHOTO_MAX} photos per paddock`)) renderWorkLogJobs();
}
function removeWorkLogJobPhoto(i, k) {
    const j = _wlJobs[i];
    if (!j || !j.pics) return;
    j.pics.splice(k, 1);
    _wlPhotosDirty = true;
    renderWorkLogJobs();
}
// Compresses picked files into list (up to max). False when the form was
// closed or reopened meanwhile, so the caller does not redraw a stale form.
async function _wlCompressInto(files, list, max, tooMany) {
    if (_wlPhotosLoading || _wlPhotosFailed) return false;
    const gen = _wlPhotosGen;
    for (const file of files) {
        if (list.length >= max) { showToast(tooMany, 'warning'); break; }
        if (!file.type.startsWith('image/')) {
            showToast(`"${file.name}" is not an image — skipped`, 'warning');
            continue;
        }
        try {
            const data = await compressImageToDataURL(file, WORKLOG_PHOTO_OPTS);
            if (gen !== _wlPhotosGen) return false;
            list.push(data);
            _wlPhotosDirty = true;
        } catch (err) {
            showToast(err.message || `Failed to process "${file.name}"`, 'error');
        }
    }
    return gen === _wlPhotosGen;
}
// Every photo the form holds: the lines' in order, then the report's own.
function _wlAllPhotos(jobs) {
    return [...(jobs || _wlJobs).flatMap(j => j.pics || []), ..._wlPhotos];
}
// A paddock typed in another case ("jagf-1-a-001") becomes the list's spelling.
function tidyWorkLogPaddock(i, input) {
    const hit = findPaddock(input.value, _wlCompany());
    if (hit) { input.value = hit.pid; _wlJobs[i].paddock = hit.pid; }
}
function addWorkLogJob() {
    _wlJobs.push(_wlNewJob());
    renderWorkLogJobs();
    document.getElementById(`wlJobPaddock_${_wlJobs.length - 1}`)?.focus();
}
function removeWorkLogJob(i) {
    const j = _wlJobs[i];
    // Its stored photos are not on screen yet: removing the line now would
    // leave them in the report under no line.
    if (j && j.had > 0 && (_wlPhotosLoading || _wlPhotosFailed)) {
        showToast('Wait for the photos to finish loading before removing this paddock', 'warning');
        return;
    }
    const pics = (j && j.pics) ? j.pics.length : 0;
    if (j && (j.paddock || j.units.length || (j.desc || '').trim() || pics) && !confirm(`Remove paddock ${i + 1}${j.paddock ? ` (${j.paddock})` : ''}${pics ? ` and its ${pics} photo(s)` : ''} from the report?`)) return;
    if (pics) _wlPhotosDirty = true;
    _wlJobs.splice(i, 1);
    renderWorkLogJobs();
}
function addWorkLogJobUnit(i) {
    const input = document.getElementById(`wlJobUnit_${i}`);
    if (!input || !_wlJobs[i]) return;
    const raw = (input.value || '').trim();
    if (!raw) return;
    const unit = resolveDamageUnit(raw);
    if (!unit) { showToast(`Unit "${raw}" not found — pick one from the list`, 'warning'); return; }
    if (_wlJobs[i].units.some(u => u.id === unit.id)) {
        showToast(`${unit.name || unit.sn} is already on this paddock`, 'warning');
        input.value = '';
        return;
    }
    _wlJobs[i].units.push({ id: unit.id, name: unit.name || '', sn: unit.sn || '' });
    renderWorkLogJobs();
    document.getElementById(`wlJobUnit_${i}`)?.focus();
}
function removeWorkLogJobUnit(i, k) {
    if (!_wlJobs[i]) return;
    _wlJobs[i].units.splice(k, 1);
    renderWorkLogJobs();
}

function renderWorkLogPhotos() {
    const wrap = document.getElementById('wlPhotoPreviews');
    const count = document.getElementById('wlPhotoCount');
    if (count) count.textContent = `${_wlPhotos.length}/${WORKLOG_PHOTO_MAX}`;
    setPhotoAddState('wlPhotoAddBtn', _wlPhotosLoading, _wlPhotosFailed, 'Photos');
    if (!wrap) return;
    _wlSyncGeneralPhotos();
    if (_wlPhotosLoading && !_wlPhotos.length) {
        wrap.innerHTML = '<span class="wl-photo__loading"><i class="fas fa-spinner fa-spin"></i> Loading photos…</span>';
        return;
    }
    if (_wlPhotosFailed) {
        wrap.innerHTML = '<span class="wl-photo__loading"><i class="fas fa-triangle-exclamation"></i> '
            + 'Existing photos failed to load and are still saved. Close and reopen to change them.</span>';
        return;
    }
    _wlSyncGeneralPhotos();
    wrap.innerHTML = _wlPhotos.map((src, i) => `
        <div class="wl-photo">
            <img ${thumbAttrs(src)} alt="Photo ${i + 1}" onclick="openPhotoLightbox(_wlPhotos, ${i})">
            <button type="button" class="wl-photo__x" aria-label="Delete photo ${i + 1}"
                    title="Delete photo" onclick="removeWorkLogPhoto(${i})">&times;</button>
        </div>`).join('');
}

async function handleWorkLogPhotoChange(event) {
    const files = [...(event.target.files || [])];
    event.target.value = '';
    if (!files.length) return;
    if (await _wlCompressInto(files, _wlPhotos, WORKLOG_PHOTO_MAX, `Maximum ${WORKLOG_PHOTO_MAX} photos per report`)) renderWorkLogPhotos();
}

function removeWorkLogPhoto(index) {
    _wlPhotos.splice(index, 1);
    _wlPhotosDirty = true;
    renderWorkLogPhotos();
}

// ---- Opening documentation from the table ----
// One fetch per report, then cached for the session. Offline against a report
// whose photos were never cached, this fails — and says so plainly instead of
// leaving a button spinning forever.
async function openWorkLogPhotos(id, btn) {
    const original = btn ? btn.innerHTML : '';
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i>'; }
    try {
        const photos = await loadWorkLogPhotos(id);
        if (!photos.length) { showToast('Photos not found', 'warning'); return; }
        // Each photo captioned with its paddock line (2.25.0).
        const rec = workLogs.find(w => w.id === id);
        const split = workLogPhotoSplit(rec, photos);
        const jobs = rec && rec.place !== 'office' ? workLogJobs(rec) : [];
        const captions = [];
        split.jobs.forEach((part, i) => part.forEach((_, k) => captions.push(
            `${jobs[i].paddock || 'Paddock ' + (i + 1)}${jobs[i].jobType ? ' · ' + jobs[i].jobType : ''} — photo ${k + 1} of ${part.length}`)));
        split.general.forEach((_, k) => captions.push(split.general.length > 1 ? `Photo ${k + 1} of ${split.general.length}` : ''));
        openPhotoLightbox([...split.jobs.flat(), ...split.general], 0, { captions });
    } catch (err) {
        console.error('[team] work log photos load failed:', err);
        showToast(navigator.onLine
            ? 'Failed to load documentation photos'
            : 'Photos need a signal to load', 'error');
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = original; }
    }
}

function showAddWorkLogForm() {
    if (!requireEdit('teamLog')) return;
    if (activeMembers().length === 0) {
        showToast('Add team members first via Manage Members', 'warning');
        return;
    }
    document.getElementById('workLogModalTitle').textContent = 'Add Daily Report';
    document.getElementById('editWorkLogId').value = '';
    document.getElementById('workLogForm').reset();
    _wlJobs = [_wlNewJob()];
    _wlGeneralHad = 0;
    _wlPhotosGen++;
    _wlPhotos = [];
    _wlPhotosDirty = false;
    _wlPhotosLoading = false;
    _wlPhotosFailed = false;
    populateWorkLogFilters();
    if (ownTeamOnly() && !myTeamMember()) {
        showToast('Your login is not linked to a team member yet — ask the Super Admin (Team → Manage Members)', 'warning');
        return;
    }
    _wlApplyMemberLock('');
    _wlSetPlace('field');
    renderWorkLogJobs();
    renderWorkLogPhotos();
    document.getElementById('wlDate').value = toISODate();
    showRevisionNote('wlRevisionNote', null);
    document.getElementById('workLogModal').classList.add('open');
}

// The checker's note, shown inside the form the author fixes it in — so the
// request does not have to be remembered from a table cell.
function showRevisionNote(elId, rec) {
    const el = document.getElementById(elId);
    if (!el) return;
    const st = rec ? workLogApproval(rec) : '';
    const note = rec && rec.revisionNote;
    if (!note || (st !== 'revision' && st !== 'draft')) { el.style.display = 'none'; el.textContent = ''; return; }
    el.innerHTML = '';
    const head = document.createElement('strong');
    head.textContent = `Revision requested${rec.reviewedBy ? ' by ' + rec.reviewedBy : ''}: `;
    el.appendChild(head);
    el.appendChild(document.createTextNode(note));
    el.style.display = '';
}

function editWorkLog(id) {
    if (!requireEdit('teamLog')) return;
    const w = workLogs.find(x => x.id === id);
    if (!w) return;
    if (!canEditTeamRecord(w)) { showToast(lockedReason(w, 'Report'), 'warning'); return; }
    document.getElementById('workLogModalTitle').textContent =
        workLogApproval(w) === 'revision' ? 'Revise Daily Report' : 'Edit Daily Report';
    showRevisionNote('wlRevisionNote', w);
    document.getElementById('editWorkLogId').value = w.id;
    populateWorkLogFilters();
    document.getElementById('wlDate').value = w.date || '';
    document.getElementById('wlMember').value = w.memberId || '';
    ensureMemberOption('wlMember', w.memberId);
    document.getElementById('wlStart').value = w.start || '';
    document.getElementById('wlEnd').value = w.end || '';
    // Copies, so cancelling the modal leaves the stored record untouched.
    _wlApplyMemberLock(w.memberId);
    const office = w.place === 'office';
    _wlJobs = office ? [] : workLogJobs(w).map((j, slot) => ({ paddock: j.paddock || '', jobType: j.jobType || '', units: (j.units || []).map(u => ({ ...u })), desc: j.desc || '',
        pics: [], had: Math.max(0, Math.floor(Number(j.photoCount) || 0)), slot }));
    {
        const lineHad = _wlJobs.reduce((n, j) => n + j.had, 0);
        // Counts that do not add up are all read as the report's own (workLogPhotoSplit).
        if (lineHad > workLogPhotoCount(w)) _wlJobs.forEach(j => { j.had = 0; });
        _wlGeneralHad = workLogPhotoCount(w) - _wlJobs.reduce((n, j) => n + j.had, 0);
    }
    // Older reports had one description for the whole day: it goes on the
    // first paddock line, so nothing written is lost on the next save.
    if (!office && _wlJobs.length && !_wlJobs.some(j => j.desc) && w.task) _wlJobs[0].desc = w.task;
    _wlSetPlace(office ? 'office' : 'field');
    const gen = ++_wlPhotosGen;
    _wlPhotos = [];
    _wlPhotosDirty = false;
    _wlPhotosFailed = false;
    // Photos arrive separately; until they do the strip shows a placeholder.
    // Nothing is lost if they never arrive — see _wlPhotosDirty in saveWorkLog.
    _wlPhotosLoading = workLogPhotoCount(w) > 0;
    renderWorkLogJobs();
    renderWorkLogPhotos();
    document.getElementById('wlTask').value = office ? (w.task || '') : '';
    document.getElementById('wlIssue').value = w.issue || '';
    document.getElementById('workLogModal').classList.add('open');

    if (_wlPhotosLoading) {
        // Always the server's copy for an EDIT: saving replaces the stored
        // set, and a session cache from before another device added a photo
        // would quietly drop it.
        _wlPhotoCache.delete(id);
        loadWorkLogPhotos(id).then(photos => {
            // The modal may have been closed or reopened on another report
            // while the fetch was in flight — only fill what still applies.
            if (gen !== _wlPhotosGen) return;
            // Copies: the session cache must not see edits.
            const split = workLogPhotoSplit(w, photos);
            _wlJobs.forEach(j => { j.pics = j.slot != null && split.jobs[j.slot] ? split.jobs[j.slot].slice() : (j.pics || []); });
            _wlPhotos = split.general.slice();
            _wlPhotosLoading = false;
            renderWorkLogJobs();
            renderWorkLogPhotos();
        }).catch(err => {
            console.error('[team] work log photos load failed:', err);
            if (gen !== _wlPhotosGen) return;
            _wlPhotosLoading = false;
            _wlPhotosFailed = true;
            renderWorkLogJobs();
            renderWorkLogPhotos();
            showToast(navigator.onLine
                ? 'Existing photos failed to load — they are still saved'
                : 'Existing photos need a signal to load — they are still saved', 'warning');
        });
    }
}

function closeWorkLogModal(force) {
    // Photos are compressed on the device and exist nowhere else until the
    // report is saved, so closing after shooting four of them in the field is
    // the most expensive discard in the app. saveWorkLog passes force.
    const unsaved = _wlAllPhotos().length;
    if (!force && _wlPhotosDirty && unsaved) {
        if (!confirm(`${unsaved} photo(s) not saved yet and will be lost. Close anyway?`)) return;
    } else if (!force && !okToDiscardTyping('workLogForm')) {
        return;
    }
    _wlPhotosGen++;
    _wlPhotosDirty = false;
    document.getElementById('workLogModal').classList.remove('open');
}

// mode 'draft' keeps it with the author; anything else sends it for checking.
function saveWorkLog(event, mode) {
    if (event) event.preventDefault();
    if (!requireEdit('teamLog')) return;
    const asDraft = mode === 'draft';

    const id = document.getElementById('editWorkLogId').value;
    const memberId = document.getElementById('wlMember').value;
    const member = memberById(memberId);
    if (!member) { showToast('Select a team member first', 'warning'); return; }

    const mine = myTeamMember();
    if (ownTeamOnly() && (!mine || memberId !== mine.id)) {
        showToast('You can only file Daily Reports as yourself — your login must be linked to your team member', 'warning');
        return;
    }
    const date = document.getElementById('wlDate').value;
    const start = document.getElementById('wlStart').value;
    const end = document.getElementById('wlEnd').value;
    const place = _wlPlace();
    // An Office report has no paddock lines, so their photos go with them.
    if (place === 'office' && _wlJobs.some(j => (j.pics || []).length || j.had)) {
        if (_wlPhotosLoading || _wlPhotosFailed) { showToast('Wait for the photos to finish loading before saving as Office', 'warning'); return; }
        if (!confirm('The paddock photos are removed when the report is saved as Office. Continue?')) return;
        _wlJobs.forEach(j => { j.pics = []; j.had = 0; });
        _wlPhotosDirty = true;
    }
    const officeTask = (document.getElementById('wlTask').value || '').trim();
    // A draft may be half-written; what is sent for checking may not.
    if (place === 'office' && !asDraft) {
        if (!officeTask) { showToast('Work description cannot be empty', 'warning'); return; }
        const photos = _wlPhotosDirty ? _wlPhotos.length : workLogPhotoCount(id ? workLogs.find(w => w.id === id) : null);
        if (!photos) { showToast('Add at least one photo of the office work', 'warning'); return; }
    }
    if (!checkWorkLogHours(start, end)) return;
    // The native max= is the first line of defence, but a report filed decades
    // out skews the monthly recap badly enough to be worth a second one.
    if (date && date > toISODate()) {
        showToast('Report date cannot be in the future — check the year', 'warning');
        return;
    }

    // A unit left typed but not added is an easy mistake to make, so fold it in
    // rather than dropping it silently.
    for (let i = 0; place === 'field' && i < _wlJobs.length; i++) {
        const el = document.getElementById(`wlJobUnit_${i}`);
        if (el && (el.value || '').trim()) {
            addWorkLogJobUnit(i);
            const again = document.getElementById(`wlJobUnit_${i}`);
            if (again && (again.value || '').trim()) return; // unresolved
        }
    }
    // Paddock lines: the paddock in the list's spelling; empty lines dropped.
    const company = companyOf(member);
    const lines = place === 'office' ? [] : _wlJobs.map(j => {
        const hit = findPaddock(j.paddock, company);
        const pics = j.pics || [];
        return { pics, rec: { paddock: hit ? hit.pid : _toolNorm(j.paddock), jobType: j.jobType || '', units: j.units.map(u => ({ ...u })), desc: (j.desc || '').trim(),
            photoCount: _wlPhotosDirty ? pics.length : (j.had || 0) } };
    }).filter(l => l.rec.paddock || l.rec.jobType || l.rec.units.length || l.rec.desc || l.rec.photoCount);
    const jobs = lines.map(l => l.rec);
    const allPhotos = _wlPhotosDirty ? [...lines.flatMap(l => l.pics), ..._wlPhotos] : null;
    // Without a signal the photos are kept inside the document (no upload),
    // and Firestore refuses a document over 1MB — so say it now.
    // 2.29.5: with the photo outbox (IndexedDB) they wait on the phone instead.
    if (allPhotos && typeof navigator !== 'undefined' && navigator.onLine === false && typeof indexedDB === 'undefined') {
        const bytes = allPhotos.filter(p => typeof p === 'string' && p.startsWith('data:')).reduce((n, p) => n + p.length, 0);
        if (bytes > WORKLOG_PHOTOS_TOTAL_BYTES) {
            showToast('Too many new photos to send without a signal — save again when online, or remove some', 'warning');
            return;
        }
    }
    // What is sent for checking names a paddock, a job, a unit and what was
    // done on every line.
    if (!asDraft && place === 'field') {
        if (!jobs.length) { showToast('Fill in the paddock area', 'warning'); return; }
        for (let i = 0; i < jobs.length; i++) {
            const j = jobs[i], at = jobs.length > 1 ? ` (paddock ${i + 1})` : '';
            if (!j.paddock) { showToast(`Fill in the paddock area${at}`, 'warning'); return; }
            if (paddockLists.length && !findPaddock(j.paddock, company)) {
                const own = paddockListFor(company);
                showToast(`Paddock "${j.paddock}" is not in the paddock list${own ? ' of ' + own.company : ''} — pick one from the list`, 'warning');
                return;
            }
            if (!j.jobType) { showToast(`Select the type of job${at}`, 'warning'); return; }
            if (!j.units.length) { showToast(`Add the unit worked on${at}`, 'warning'); return; }
            if (!j.desc) { showToast(`Fill in the work description${at}`, 'warning'); return; }
        }
    }
    // The day's description, as older views and exports read it: the office
    // text, or each paddock's description on its own line.
    const task = place === 'office' ? officeTask
        : jobs.filter(j => j.desc).map(j => (j.paddock ? `${j.paddock}: ` : '') + j.desc).join('\n');
    // Every unit once, in order — the report-level list older views read.
    const units = [];
    jobs.forEach(j => j.units.forEach(u => { if (!units.some(x => x.id === u.id)) units.push({ ...u }); }));

    const existing = id ? workLogs.find(w => w.id === id) : null;
    // Sent or approved while the form was open (another device, or the
    // checker): the server would refuse the write, so say why here instead.
    if (existing && !canEditTeamRecord(existing)) {
        showToast(lockedReason(existing, 'Report'), 'warning');
        return;
    }
    const rec = {
        id: id || generateWorkLogId(),
        date,
        memberId,
        memberName: member.name,
        company: companyOf(member),
        start, end,
        units,
        // First unit mirrored into the old single-unit fields so anything still
        // reading them — the unit profile cross-link, older exports — keeps working.
        unitId: units.length ? units[0].id : '',
        unitName: units.length ? (units[0].name || '') : '',
        sn: units.length ? (units[0].sn || '') : '',
        jobs,
        place,
        paddock: [...new Set(jobs.map(j => j.paddock).filter(Boolean))].join(', '),
        // Only the count lives on the report; the images go to workLogPhotos.
        photoCount: allPhotos ? allPhotos.length : workLogPhotoCount(existing),
        task,
        issue: (document.getElementById('wlIssue').value || '').trim(),
        createdAt: existing ? (existing.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now(),
        // Who filed it — needed so an approver cannot sign off their own work.
        createdByUid: existing ? (existing.createdByUid || '') : ((currentUser && currentUser.uid) || ''),
        createdByEmail: existing ? (existing.createdByEmail || '') : ((currentUser && currentUser.email) || ''),
        // Saving never keeps an approval: an approved report changed by the
        // owner goes back for checking like any other. The checker's note
        // stays on a draft, so it is still there when the fix is finished.
        approval: asDraft ? 'draft' : 'pending',
        approvedBy: '', approvedByEmail: '', approvedAt: 0,
        revisionNote: asDraft && existing ? (existing.revisionNote || '') : '',
        submittedAt: asDraft ? (existing ? (existing.submittedAt || 0) : 0) : Date.now(),
        submittedByUid: submittedByFor(existing, asDraft)
    };
    // Untouched photos are left exactly as they are — not re-read, not
    // rewritten, not cleared. That is what makes it safe to save while the
    // photos are still loading, and it keeps a description fix from costing a
    // 800KB write. The inline copy on an older report is cleared only when the
    // user actually changes the photos, or by migrateWorkLogPhotos().
    if (_wlPhotosDirty) rec.photos = [];

    const wasApproved = existing && workLogApproval(existing) === 'approved';

    // Photos FIRST. firestore.rules lets a photo document change only while
    // its report is a draft or sent back, and writes from one device reach
    // the server in order — so the photos have to land before the report
    // that locks them.
    if (_wlPhotosDirty) {
        const photos = allPhotos.slice();
        // 2.45.4: a placeholder (waiting photo, or one that could not load) is never cached.
        if (photos.some(_isWaitingPh)) _wlPhotoCache.delete(rec.id); else _wlPhotoCache.set(rec.id, photos);
        // Offline, the service worker can still be serving a firebase-init.js
        // from before this collection existed. Say so rather than throwing
        // halfway through a save that otherwise looks like it worked.
        if (!window.cloud.saveWorkLogPhotos) {
            showToast('Reload the page — an old version is still active, photos not sent', 'warning');
        } else {
            const write = photos.length
                ? window.cloud.saveWorkLogPhotos(rec.id, photos)
                : window.cloud.deleteWorkLogPhotos(rec.id);
            write.catch(err => {
                console.error('[team] work log photos save failed:', err);
                if (err && err.code === 'permission-denied') showTeamRulesBanner();
                showToast('Report saved, but the photos failed to send', 'error');
            });
        }
    }

    const snap = _snapWorkLog();
    cloudWrite(
        {
            action: existing ? 'update' : 'create',
            unitId: rec.unitId,
            unitName: `[Daily Report] ${member.name}`,
            field: `Report ${rec.date}${asDraft ? ' (draft)' : ''}`,
            before: existing ? (existing.task || '') : '',
            after: rec.task
        },
        cloudCall('saveWorkLog', rec),
        asDraft ? 'Draft report saved — not submitted yet'
            : wasApproved ? 'Report resubmitted — needs review again'
            : 'Report submitted — pending approval',
        err => {
            console.error('[team] work log save failed:', err);
            if (err && err.code === 'permission-denied' && isOwner()) showTeamRulesBanner();
            rememberUnsent(`daily report — ${member.name}, ${rec.date}`, err, () => _reopenWorkLog(snap));
        }
    );

    closeWorkLogModal(true);
}

// Tarik kembali: a sent record comes back to its author as a draft, before
// anyone has checked it. Nothing else on it changes.
function withdrawWorkLog(id) {
    const w = workLogs.find(x => x.id === id);
    if (!w) return;
    if (!canWithdrawTeamRecord(w)) { showToast('This report cannot be withdrawn', 'warning'); return; }
    if (!confirm(`Withdraw the report for ${memberNameOf(w)} (${w.date}) to a draft?\n\nThe report can then be changed and submitted again.`)) return;
    cloudWrite(
        { action: 'update', unitId: w.unitId || '',
          unitName: `[Daily Report] ${memberNameOf(w)}`,
          field: `Approval ${w.date}`, before: 'Pending', after: 'Draft (withdrawn)' },
        cloudCall('saveWorkLog', { id: w.id, approval: 'draft', updatedAt: Date.now() }),   // only the state, not this device's copy
        'Report withdrawn to draft',
        err => {
            console.error('[team] withdraw failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to withdraw — it may already have been reviewed', 'error');
        }
    );
}

function deleteWorkLog(id) {
    if (!requireEdit('teamLog')) return;
    const w = workLogs.find(x => x.id === id);
    if (!w) return;
    if (!canEditTeamRecord(w)) { showToast(lockedReason(w, 'Report'), 'warning'); return; }
    if (!confirm(`Delete the report for ${memberNameOf(w)} on ${w.date}?`)) return;
    // Otherwise the photo document is orphaned: invisible, but still billed for
    // and still downloaded by anyone who happens to request that id.
    if (workLogPhotoCount(w) > 0 && window.cloud.deleteWorkLogPhotos) {
        _wlPhotoCache.delete(id);
        window.cloud.deleteWorkLogPhotos(id).catch(err =>
            console.error('[team] work log photos delete failed:', err));
    }
    cloudWrite(
        { action: 'delete', unitId: w.unitId || '',
          unitName: `[Daily Report] ${memberNameOf(w)}`,
          field: `Report ${w.date}`, before: w.task || '', after: '' },
        cloudCall('deleteWorkLog', id),
        'Report deleted',
        err => {
            console.error('[team] work log delete failed:', err);
            showToast('Failed to delete report', 'error');
        }
    );
}

// 2.55.3: a check is put on the report as the server has it, and only when that
// is still the report the checker read (PENDING_KINDS.workLogs). It used to
// send this device's whole copy, undoing what the author had changed since.
function _sendReportCheck(w, rec) {
    const { promise } = saveEdit('workLogs', w, rec, w, 'saveWorkLog');
    showPendingEdits('workLogs');
    return promise;
}
function _reportCheckError(err) {
    return err && ['changed-meanwhile', 'record-gone', 'not-found'].includes(err.code) ? `Not saved — ${pendingEditError(err)}` : '';
}

function approveWorkLog(id) {
    const w = workLogs.find(x => x.id === id);
    if (!w) return;
    if (!canApproveWorkLogs()) {
        showToast('You do not have the right to approve reports', 'warning');
        return;
    }
    if (!canApproveThisLog(w)) {
        showToast(selfCheckMessage(w, 'report', 'approve'), 'warning');
        return;
    }
    if (workLogApproval(w) !== 'pending') {
        showToast('Only submitted reports can be approved', 'warning');
        return;
    }

    const rec = {
        ...w,
        approval: 'approved',
        approvedBy: (currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || '',
        approvedByEmail: (currentUser && currentUser.email) || '',
        approvedAt: Date.now(),
        revisionNote: '',
        updatedAt: Date.now()
    };
    cloudWrite(
        { action: 'update', unitId: rec.unitId || '',
          unitName: `[Daily Report] ${memberNameOf(rec)}`,
          field: `Approval ${rec.date}`,
          before: APPROVAL_STATES[workLogApproval(w)].label,
          after: APPROVAL_STATES.approved.label },
        _sendReportCheck(w, rec),
        'Report approved',
        err => {
            console.error('[team] approve failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast(_reportCheckError(err) || 'Failed to approve report', 'error');
        }
    );
}

function reviseWorkLog(id) {
    const w = workLogs.find(x => x.id === id);
    if (!w) return;
    if (!canApproveWorkLogs()) {
        showToast('You do not have the right to approve reports', 'warning');
        return;
    }
    if (!canApproveThisLog(w)) {
        showToast(selfCheckMessage(w, 'report', 'review'), 'warning');
        return;
    }
    const stNow = workLogApproval(w);
    if (stNow !== 'pending' && stNow !== 'approved') {
        showToast('This report has not been submitted or has already been sent back', 'warning');
        return;
    }
    // The note is the whole point of this state — without it the person is
    // told "wrong" and nothing else.
    const note = prompt(`What needs fixing in the report for ${memberNameOf(w)} (${w.date})?`,
        w.revisionNote || '');
    if (note === null) return;
    if (!note.trim()) { showToast('Write the reason so it can be fixed', 'warning'); return; }

    const rec = {
        ...w,
        approval: 'revision',
        revisionNote: note.trim(),
        approvedBy: '', approvedByEmail: '', approvedAt: 0,
        reviewedBy: (currentUserDoc && currentUserDoc.displayName) || (currentUser && currentUser.email) || '',
        reviewedAt: Date.now(),
        updatedAt: Date.now()
    };
    cloudWrite(
        { action: 'update', unitId: rec.unitId || '',
          unitName: `[Daily Report] ${memberNameOf(rec)}`,
          field: `Approval ${rec.date}`,
          before: APPROVAL_STATES[workLogApproval(w)].label,
          after: `${APPROVAL_STATES.revision.label} — ${rec.revisionNote}` },
        _sendReportCheck(w, rec),
        'Report marked as needing revision',
        err => {
            console.error('[team] revise failed:', err);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast(_reportCheckError(err) || 'Failed to mark report', 'error');
        }
    );
}

async function exportWorkLogCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredWorkLogs();
    if (rows.length === 0) { showToast('No reports to export', 'warning'); return; }
    const headers = ['No', 'Date', 'Company', 'Member', 'Job Title', 'Start', 'End', 'Duration (hours)',
                     'Paddock Area', 'Job Type', 'Paddock Lines', 'Unit', 'Serial Number', 'Photo Count', 'Work Description', 'Issues',
                     'Approval', 'Approved By', 'Revision Notes', 'Work Place'];
    const dataRows = rows.map((w, i) => {
        const m = w.memberId ? memberById(w.memberId) : null;
        const us = workLogUnits(w);
        return [
            i + 1, w.date || '', companyOfRecord(w), memberNameOf(w), m ? (m.jobTitle || '') : '',
            w.start || '', w.end || '',
            Math.round(workLogMinutes(w) / 60 * 100) / 100,
            w.paddock || '',
            [...new Set(workLogJobs(w).map(j => j.jobType).filter(Boolean))].join(' | '),
            // "JAGF-1-A-001 Tillage: TR-01, TR-02 | …" — which unit did what where.
            workLogJobs(w).map(j => `${j.paddock || '-'}${j.jobType ? ' ' + j.jobType : ''}: ${(j.units || []).map(workLogUnitName).join(', ') || '-'}`).join(' | '),
            // Several units share one cell, separated so the column stays readable.
            workLogUnitNames(w).join(' | '),
            us.map(u => u.sn || '').filter(Boolean).join(' | '),
            workLogPhotoCount(w),
            w.task || '', w.issue || '',
            APPROVAL_STATES[workLogApproval(w)].label,
            w.approvedBy || '', w.revisionNote || '',
            w.place === 'office' ? 'Office' : 'Field'
        ];
    });
    const filtered = filtersActive(['wlFrom', 'wlTo', 'wlMemberFilter', 'wlCompanyFilter', 'wlApprovalFilter', 'wlMineFilter', 'wlSearch']);
    if (!await exportXlsx(otFileName('Team-Daily-Report', { filtered }), headers, dataRows, 'Daily Reports', { area: 'Team - Daily Report', filtered })) return;
    showToast(`Exported ${rows.length} report(s) to Excel`, 'success');
}

// Work logs attached to one unit, newest first — used by the unit profile so
// "who has worked on this machine" is answerable from the unit's own page.
function workLogsForUnit(unitId, sn) {
    const snLc = (sn || '').toLowerCase();
    // A report can list several units, so match any of them — not just the
    // first one mirrored into the legacy unitId field.
    return workLogs.filter(w => isSubmitted(w) && workLogUnits(w).some(u =>
        (unitId && u.id === unitId) || (snLc && (u.sn || '').toLowerCase() === snLc)
    ));
}

__otPartLoaded('report-calendar');
