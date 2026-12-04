// @part shifts — Shift schedule
// ============================================================
// SHIFT SCHEDULE
// ============================================================

function shiftFor(memberId, date) {
    const rec = teamShifts.find(s => s.id === `${date}_${memberId}`);
    // Only a known shift key: the value becomes part of a class name, and a
    // stored "pagi\"><img onerror=…>" would otherwise break out of it.
    return rec && Object.prototype.hasOwnProperty.call(SHIFT_LABEL, rec.shift) ? rec.shift : '';
}

// "Diisi Budi · 14 Sep 09:12" for the cell tooltip. Two people can edit the
// same cell and the last one wins, so who set it is worth being able to see
// without opening History.
function shiftSetByLabel(memberId, date) {
    const rec = teamShifts.find(s => s.id === `${date}_${memberId}`);
    if (!rec || !rec.updatedBy) return '';
    const when = rec.updatedAt ? new Date(rec.updatedAt).toLocaleString('en-GB',
        { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }) : '';
    return `Set by ${rec.updatedBy}${when ? ' · ' + when : ''}`;
}

// ---- Shift subscription window ----
// One document per person per day, forever: eight people make ~2,900 a year,
// ~8,800 by year three, and every one of them was pulled down to draw a single
// week. The listener now covers a rolling window instead, and widens itself if
// somebody pages back past the edge — so the schedule still works however far
// back they go, it just fetches that range when they ask for it.
const SHIFT_WINDOW_DAYS = 120;   // roughly four months back
let _shiftWindowStart = '';

function shiftWindowFor(weekStart) {
    const byToday = addDaysISO(toISODate(), -SHIFT_WINDOW_DAYS);
    const byWeek = addDaysISO(weekStart || toISODate(), -28);
    return byWeek < byToday ? byWeek : byToday;
}

function startShiftsSubscription(weekStart) {
    if (!window.cloud || !window.cloud.subscribeShifts) return;
    _shiftWindowStart = shiftWindowFor(weekStart || teamWeekStart);
    if (cloudShiftsUnsub) { try { cloudShiftsUnsub(); } catch (_) {} cloudShiftsUnsub = null; }
    cloudShiftsUnsub = window.cloud.subscribeShifts(
        applyCloudShiftsSnapshot,
        err => {
            console.warn('[cloud] shifts offline:', err && err.code);
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
        },
        _shiftWindowStart
    );
}

// Called before rendering a week: if it falls outside what the listener
// covers, widen and resubscribe. Without this the grid would quietly render
// an empty week that actually has shifts in it.
function ensureShiftWindowCovers(weekStart) {
    if (!_shiftWindowStart || !weekStart) return;
    if (weekStart >= _shiftWindowStart) return;
    console.log(`[shifts] widening window back to cover ${weekStart}`);
    startShiftsSubscription(weekStart);
}

function shiftWeekShift(delta) {
    if (!teamWeekStart) teamWeekStart = startOfWeekISO(toISODate());
    teamWeekStart = addDaysISO(teamWeekStart, delta * 7);
    ensureShiftWindowCovers(teamWeekStart);
    renderShiftGrid();
}

function shiftWeekToday() {
    teamWeekStart = startOfWeekISO(toISODate());
    renderShiftGrid();
}

function renderShiftGrid() {
    if (!teamWeekStart) teamWeekStart = startOfWeekISO(toISODate());
    const dates = weekDates(teamWeekStart);
    const today = toISODate();
    const canEdit = hasAccess('teamShift', 'edit');

    const label = document.getElementById('shiftWeekLabel');
    if (label) label.textContent = weekRangeLabel(teamWeekStart);
    // "This week" reads as a chip while the current week is on screen, and
    // as the way back to it otherwise.
    const thisWeek = document.getElementById('shiftThisWeek');
    if (thisWeek) {
        const on = teamWeekStart === startOfWeekISO(today);
        thisWeek.classList.toggle('is-current', on);
        thisWeek.title = on ? 'Showing this week' : 'Back to this week';
    }
    renderShiftLegend();

    const head = document.getElementById('shiftHead');
    if (head) {
        head.innerHTML = `<tr><th class="shift-grid__member">Member</th>${
            dates.map(d => `<th class="${d === today ? 'is-today' : ''}">${escapeHtml(dayLabel(d))}${
                d === today ? '<span class="shift-today-tag"> · today</span>' : ''}</th>`).join('')
        }</tr>`;
    }
    renderTeamCounts();

    const body = document.getElementById('shiftBody');
    const foot = document.getElementById('shiftFoot');
    if (!body) return;

    const members = activeMembers();
    if (members.length === 0) {
        body.innerHTML = `<tr><td colspan="8" style="text-align:center;padding:24px;color:var(--text-secondary)">
            No active team members yet. Click <strong>Members</strong> to add some.
        </td></tr>`;
        if (foot) foot.innerHTML = '';
        return;
    }

    // Per-day duty counts for a set of members; 'libur' is time off, not duty.
    const dutyCells = (list, extraClass) => dates.map(d => {
        // Someone on APPROVED leave is not on duty, whatever the schedule says
        // — the same rule weekStats().onDuty already follows.
        const counts = SHIFT_TYPES.filter(s => s.key !== 'libur')
            .map(s => ({ s, n: list.filter(m => shiftFor(m.id, d) === s.key && !leaveOn(m.id, d)).length }));
        const working = counts.reduce((a, c) => a + c.n, 0);
        const detail = counts.map(c => `${c.s.label} ${c.n}`).join(' · ');
        // On screen only the shifts somebody is on; the tooltip keeps all.
        const shown = counts.filter(c => c.n).map(c => `${c.s.label} ${c.n}`).join(' · ');
        return `<td class="${extraClass}${d === today ? ' is-today' : ''}" title="${escapeHtml(detail)}">
            <strong>${working}</strong> <span class="shift-foot__detail">${escapeHtml(shown)}</span>
        </td>`;
    }).join('');

    const memberRow = m => {
        const cells = dates.map(d => {
            const cur = shiftFor(m.id, d);
            const cls = `shift-cell${cur ? ' shift-cell--' + cur : ''}${d === today ? ' is-today' : ''}`;
            const by = shiftSetByLabel(m.id, d);
            // Izin/sakit yang sudah disetujui ditandai DI SAMPING pilihan
            // shift, tidak menggantikannya. Menulis otomatis ke koleksi shifts
            // akan menimpa jadwal yang sudah diisi — dan koleksi itu berjendela
            // 120 hari, jadi izin yang lebih lama tidak punya sel untuk ditulisi
            // sama sekali. Jadwalnya tetap milik penyusun jadwal.
            const lv = leaveOn(m.id, d);
            const lvBadge = lv
                ? `<span class="shift-leave shift-leave--${escapeHtml(lv.type || 'izin')}">${escapeHtml(leaveTypeLabel(lv))}</span>`
                : '';
            const lvNote = lv
                ? `${leaveTypeLabel(lv)} ${leaveRangeLabel(lv)}${lv.reason ? ' — ' + lv.reason : ''}`
                : '';
            const tip = [by, lvNote].filter(Boolean).join(' · ');
            const byAttr = tip ? ` title="${escapeHtml(tip)}"` : '';
            if (!canEdit) {
                return `<td class="${cls}"${byAttr}>${lvBadge}${cur
                    ? `<span class="shift-badge shift-badge--${cur}">${escapeHtml(SHIFT_LABEL[cur] || cur)}</span>`
                    : '<span class="shift-empty">—</span>'}</td>`;
            }
            const opts = ['<option value="">—</option>'].concat(
                SHIFT_TYPES.map(s =>
                    `<option value="${s.key}"${s.key === cur ? ' selected' : ''}>${escapeHtml(s.label)}</option>`)
            ).join('');
            return `<td class="${cls}"${byAttr}>${lvBadge}
                <select class="shift-select shift-select--${cur || 'none'}"
                        aria-label="Shift ${escapeHtml(m.name)} on ${escapeHtml(d)}"
                        onchange="setShift(${jsArg(m.id)},${jsArg(d)},this.value)">${opts}</select>
            </td>`;
        }).join('');
        const fill = canEdit ? `<select class="shift-fill" aria-label="Fill the week for ${escapeHtml(m.name)}"
                title="Fill the whole week in one click" onchange="quickFillShiftRow(${jsArg(m.id)}, this.value); this.value=''">
                <option value="">Fill week…</option>
                ${SHIFT_FILL_PATTERNS.map(p => `<option value="${p.key}">${escapeHtml(p.label)}</option>`).join('')}
            </select>` : '';
        return `<tr>
            <th scope="row" class="shift-grid__member">
                <strong>${escapeHtml(m.name)}</strong>
                ${m.jobTitle ? `<span class="shift-grid__job" title="${escapeHtml(m.jobTitle)}">${escapeHtml(m.jobTitle)}</span>` : ''}
                ${fill}
            </th>${cells}
        </tr>`;
    };

    // One block per company: a heading row carrying that company's own duty
    // counts, then its members.
    body.innerHTML = membersByCompany().map(([company, list]) => `
        <tr class="shift-group">
            <th scope="row" class="shift-grid__member shift-group__name">
                ${escapeHtml(company)}
                <span class="shift-group__count">${list.length} people</span>
            </th>${dutyCells(list, 'shift-group__cell')}
        </tr>
        ${list.map(memberRow).join('')}`).join('');

    if (foot) {
        foot.innerHTML = `<tr><th scope="row" class="shift-grid__member">Total on duty</th>${
            dutyCells(members, '')
        }</tr>`;
    }
}

// The key above the grid, from SHIFT_TYPES so it cannot drift from the
// cells: "Morning 07–15", …, then leave and days off.
function renderShiftLegend() {
    const el = document.getElementById('shiftLegend');
    if (!el) return;
    const item = (cls, text) => `<span class="shift-legend__item"><span class="shift-legend__swatch shift-legend__swatch--${cls}" aria-hidden="true"></span>${escapeHtml(text)}</span>`;
    el.innerHTML = SHIFT_TYPES.filter(s => s.key !== 'libur')
        .map(s => item(s.key, `${s.label} ${String(s.hours).replace(/:00/g, '')}`)).join('')
        + item('leave', 'Leave / sick') + item('libur', SHIFT_LABEL.libur);
}

// Cells this device has written and not yet seen confirmed. See setShift.
const _shiftPendingWrites = new Map();
const SHIFT_CLAIM_MS = 60000;

function shiftActorName() {
    if (!currentUser) return '';
    return (currentUserDoc && currentUserDoc.displayName)
        || currentUser.displayName
        || (currentUser.email || '').split('@')[0]
        || '';
}

// Compare the snapshot against what we just wrote. Anything that came back
// different, from somebody else, is an overwrite the person needs to be told
// about — silently flipping the grid under them is how a supervisor ends up
// believing a shift is set when it is not.
function reportShiftOverwrites(list) {
    if (_shiftPendingWrites.size === 0) return;
    const now = Date.now();
    const byId = new Map((list || []).map(s => [s.id, s]));
    const myUid = (currentUser && currentUser.uid) || '';
    _shiftPendingWrites.forEach((mine, id) => {
        if (now - mine.at > SHIFT_CLAIM_MS) { _shiftPendingWrites.delete(id); return; }
        if (!byId.has(id) && mine.shift === '') { _shiftPendingWrites.delete(id); return; }
        const server = byId.get(id);
        const serverShift = server ? (server.shift || '') : '';
        if (serverShift === mine.shift) { _shiftPendingWrites.delete(id); return; }
        // Different value — but only shout if somebody else put it there.
        // Our own pending write simply has not landed yet.
        if (server && server.updatedByUid && server.updatedByUid !== myUid) {
            const who = server.updatedBy || 'someone else';
            const label = serverShift ? (SHIFT_LABEL[serverShift] || serverShift) : 'empty';
            showToast(`${who} just changed the schedule for ${mine.memberName} on ${mine.date} to ${label}`, 'warning');
            _shiftPendingWrites.delete(id);
        }
    });
}

function setShift(memberId, date, shiftKey) {
    if (!requireEdit('teamShift')) { renderShiftGrid(); return; }
    const m = memberById(memberId);
    if (!m) return;

    const id = `${date}_${memberId}`;
    const prev = teamShifts.find(s => s.id === id) || null;
    if ((prev ? prev.shift : '') === (shiftKey || '')) return;

    const before = prev ? (SHIFT_LABEL[prev.shift] || prev.shift) : '—';
    const after = shiftKey ? (SHIFT_LABEL[shiftKey] || shiftKey) : '—';

    // Optimistic update so the grid responds instantly. Replace rather than
    // mutate, so the rollback snapshot stays a valid earlier state.
    const snapshot = teamShifts.slice();
    teamShifts = teamShifts.filter(s => s.id !== id);
    const rec = shiftKey ? {
        id, date, memberId,
        memberName: m.name,
        shift: shiftKey,
        createdAt: prev ? (prev.createdAt || Date.now()) : Date.now(),
        updatedAt: Date.now(),
        // Who last touched this cell. The shift document id is deterministic
        // (`${date}_${memberId}`), so two supervisors editing the same person
        // on the same day write the same document and the later one wins with
        // no warning to either. A real merge needs transactions and is bigger
        // than the problem; knowing you were overwritten is what was missing.
        updatedBy: shiftActorName(),
        updatedByUid: (currentUser && currentUser.uid) || ''
    } : null;
    if (rec) teamShifts.push(rec);
    // Remember what we just sent, so the snapshot coming back can be compared
    // against it. Cleared as soon as it is checked, or after SHIFT_CLAIM_MS.
    _shiftPendingWrites.set(id, {
        shift: shiftKey || '', at: Date.now(),
        memberName: m.name, date
    });
    renderShiftGrid();

    if (!window.cloud || !window.cloud.saveShift) {
        showToast('Cloud not ready — shift change not saved', 'warning');
        teamShifts = snapshot;
        renderShiftGrid();
        return;
    }

    cloudWrite(
        { action: 'update', unitName: `[Team] ${m.name}`, field: `Shift ${date}`, before, after },
        rec ? cloudCall('saveShift', rec) : cloudCall('deleteShift', id),
        null,
        err => {
            console.error('[team] shift save failed:', err);
            _shiftPendingWrites.delete(id);
            teamShifts = snapshot;
            renderShiftGrid();
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to save shift — change reverted', 'error');
        }
    );
}

// ---- Quick fill ----
// Filling a week cell by cell is 7 clicks per person. A row can be filled
// with one pattern, and the whole week copied from the week before. Each is
// ONE batch write and ONE history row, not one per cell.
const SHIFT_FILL_PATTERNS = [
    { key: 'pagi',  label: 'Morning Mon–Sat · Sun Off' },
    { key: 'siang', label: 'Afternoon Mon–Sat · Sun Off' },
    { key: 'malam', label: 'Night Mon–Sat · Sun Off' },
    { key: 'pagi7',  label: 'Morning every day' },
    { key: 'malam7', label: 'Night every day' },
    { key: 'copy',  label: 'Same as last week' },
    { key: 'clear', label: 'Clear this week' }
];

// changes: [{ memberId, date, shift }] — shift '' clears the cell.
function applyShiftChanges(changes, what) {
    if (!requireEdit('teamShift')) { renderShiftGrid(); return 0; }
    const real = [];
    changes.forEach(c => {
        const m = memberById(c.memberId);
        if (!m) return;
        const id = `${c.date}_${c.memberId}`;
        const prev = teamShifts.find(s => s.id === id) || null;
        if ((prev ? prev.shift : '') === (c.shift || '')) return;
        real.push({ ...c, id, m, prev });
    });
    if (!real.length) { showToast('Nothing to change — the week already looks like that', 'info'); return 0; }

    const snapshot = teamShifts.slice();
    const ids = new Set(real.map(c => c.id));
    teamShifts = teamShifts.filter(s => !ids.has(s.id));
    const sets = [], dels = [];
    const now = Date.now();
    real.forEach(c => {
        if (c.shift) {
            const rec = { id: c.id, date: c.date, memberId: c.memberId, memberName: c.m.name, shift: c.shift,
                createdAt: c.prev ? (c.prev.createdAt || now) : now, updatedAt: now,
                updatedBy: shiftActorName(), updatedByUid: (currentUser && currentUser.uid) || '' };
            teamShifts.push(rec);
            sets.push(rec);
        } else {
            dels.push(c.id);
        }
        _shiftPendingWrites.set(c.id, { shift: c.shift || '', at: now, memberName: c.m.name, date: c.date });
    });
    renderShiftGrid();

    const people = new Set(real.map(c => c.m.name));
    cloudWrite(
        { action: 'update', unitName: people.size === 1 ? `[Team] ${[...people][0]}` : '[Team] Shift schedule',
          field: `Shift ${weekRangeLabel(teamWeekStart)}`, before: '', after: `${what} — ${real.length} cell(s)` },
        cloudCall('saveShiftChanges', sets, dels),
        `${real.length} shift cell(s) saved`,
        err => {
            console.error('[team] shift batch failed:', err);
            real.forEach(c => _shiftPendingWrites.delete(c.id));
            teamShifts = snapshot;
            renderShiftGrid();
            if (err && err.code === 'permission-denied') showTeamRulesBanner();
            showToast('Failed to save the shifts — changes reverted', 'error');
        }
    );
    return real.length;
}

function _lastWeekChanges(members) {
    const dates = weekDates(teamWeekStart);
    const out = [];
    members.forEach(m => dates.forEach(d => {
        const prev = shiftFor(m.id, addDaysISO(d, -7));
        if (prev) out.push({ memberId: m.id, date: d, shift: prev });
    }));
    return out;
}

function quickFillShiftRow(memberId, key) {
    if (!key) return;
    const m = memberById(memberId);
    if (!m) return;
    if (!teamWeekStart) teamWeekStart = startOfWeekISO(toISODate());
    const dates = weekDates(teamWeekStart);
    let changes;
    if (key === 'copy') {
        ensureShiftWindowCovers(addDaysISO(teamWeekStart, -7));
        changes = _lastWeekChanges([m]);
        if (!changes.length) { showToast(`${m.name} has no shifts last week to copy`, 'warning'); renderShiftGrid(); return; }
    } else if (key === 'clear') {
        if (!dates.some(d => shiftFor(m.id, d))) { renderShiftGrid(); return; }
        if (!confirm(`Clear every shift of ${m.name} for ${weekRangeLabel(teamWeekStart)}?`)) { renderShiftGrid(); return; }
        changes = dates.map(d => ({ memberId: m.id, date: d, shift: '' }));
    } else {
        const every = key.endsWith('7');
        const shift = every ? key.slice(0, -1) : key;
        const sunday = d => { const x = parseLocalDate(d); return !!x && x.getDay() === 0; };
        changes = dates.map(d => ({ memberId: m.id, date: d, shift: !every && sunday(d) ? 'libur' : shift }));
    }
    const pat = SHIFT_FILL_PATTERNS.find(p => p.key === key);
    applyShiftChanges(changes, pat ? pat.label : key);
}

function copyLastWeekShifts() {
    if (!requireEdit('teamShift')) return;
    if (!teamWeekStart) teamWeekStart = startOfWeekISO(toISODate());
    ensureShiftWindowCovers(addDaysISO(teamWeekStart, -7));
    const members = activeMembers();
    const changes = _lastWeekChanges(members);
    if (!changes.length) { showToast('Last week has no shifts to copy', 'warning'); return; }
    const differ = changes.filter(c => shiftFor(c.memberId, c.date) !== c.shift);
    if (!differ.length) { showToast('This week already matches last week', 'info'); return; }
    const replaced = differ.filter(c => shiftFor(c.memberId, c.date)).length;
    if (!confirm(`Copy last week's schedule into ${weekRangeLabel(teamWeekStart)}?\n\n`
        + `${differ.length} cell(s) will be filled`
        + (replaced ? `, ${replaced} of them replacing a shift already set this week.` : '.')
        + `\nCells that were empty last week are left as they are.`)) return;
    applyShiftChanges(differ, 'Copied from last week');
}

function exportShiftCSV() {
    if (!canCsv('export')) return;
    const members = activeMembers();
    if (members.length === 0) { showToast('No team members to export yet', 'warning'); return; }
    const dates = weekDates(teamWeekStart || startOfWeekISO(toISODate()));
    const headers = ['Company', 'Member', 'Job Title', ...dates.map(d => `${dayLabel(d)} (${d})`)];
    // Exported in the same company order the grid shows, so the file reads the
    // same way as the screen.
    const rows = membersByCompany().flatMap(([company, list]) => list.map(m => [
        company === NO_COMPANY ? '' : company,
        m.name || '', m.jobTitle || '',
        ...dates.map(d => {
            const s = shiftFor(m.id, d);
            return s ? (SHIFT_LABEL[s] || s) : '';
        })
    ]));
    const csv = toCSV(headers, rows);
    const blob = new Blob(['﻿' + csv], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `shift_schedule_${dates[0]}_to_${dates[6]}.csv`;
    a.click();
    URL.revokeObjectURL(url);
    showToast(`Exported shift schedule for ${members.length} member(s) to CSV`, 'success');
}

__otPartLoaded('shifts');
