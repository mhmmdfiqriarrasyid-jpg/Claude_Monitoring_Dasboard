// @part decisions — Kotak keputusan: everything waiting on the person in charge, and the sender's side of approval
// ============================================================
// KOTAK KEPUTUSAN — everything waiting on the person in charge
// ------------------------------------------------------------
// Nothing here is newly computed: the licence alerts, the low-stock lists and
// the downtime clocks already existed, each on its own page. What was missing
// was one place that answers "what needs me today", so a backlog on a page
// nobody opened stayed invisible.
//
// Every group is gated by the area it reads from, so this page never becomes a
// way around the access model.
// ============================================================

const LEADER_BREAKDOWN_DAYS = 3;   // a unit down longer than this needs a call

function _daysSince(ms) {
    if (!ms) return 0;
    return Math.floor((Date.now() - ms) / 86400000);
}

// "22 Oct" — inbox rows are short, and the year is nearly always this one.
function _shortDay(iso) {
    const d = parseLocalDate(iso);
    return d ? `${d.getDate()} ${MONTH_NAMES[d.getMonth()]}` : (iso || '-');
}

// "23–24 Oct", "30 Oct – 2 Nov", or a single day.
function _shortRange(from, to) {
    const a = parseLocalDate(from), b = parseLocalDate(to || from);
    if (!a || !b || +a === +b) return _shortDay(from);
    return a.getMonth() === b.getMonth() && a.getFullYear() === b.getFullYear()
        ? `${a.getDate()}–${b.getDate()} ${MONTH_NAMES[b.getMonth()]}`
        : `${_shortDay(from)} – ${_shortDay(to)}`;
}

// When the oldest record in a list started waiting, for the summary line
// ("oldest is 3 days old"). Records that do not say are left out, not guessed:
// only a plain epoch-ms number between 2000 and now counts, so a stray string
// or a server timestamp object cannot turn into "oldest is 20000 days old".
function _oldestMs(list, at) {
    const floor = 946684800000, now = Date.now();
    return list.reduce((m, x) => {
        const v = at(x);
        return typeof v === 'number' && v >= floor && v <= now && (!m || v < m) ? v : m;
    }, 0);
}

// Returns [{ key, title, icon, tone, total, items:[{text, sub, id?}], goto, since? }]
// `since` is when the group's oldest item started waiting (ms), where the
// records say so. Only non-empty groups come back — an empty inbox should
// look empty.
function decisionGroups() {
    const groups = [];
    const add = g => { if (g.total > 0) groups.push(g); };

    // ---- Laporan harian menunggu diperiksa ----
    if (hasAccess('teamLog', 'view') || hasAccess('teamLogApprove', 'edit')) {
        const pending = workLogs.filter(w => workLogApproval(w) === 'pending');
        add({
            key: 'approval', icon: 'clipboard-check', tone: 'warning',
            title: 'Daily reports to review',
            total: pending.length,
            // "Andi · 22 Oct · 8h 30m" over "GGTR-014 · paddock B-12 · task".
            items: pending.slice(0, 6).map(w => {
                const min = workLogMinutes(w);
                return {
                    text: `${memberNameOf(w)} · ${_shortDay(w.date)}${min ? ' · ' + formatMinutes(min) : ''}`,
                    sub: [workLogUnitNames(w).join(', '), w.paddock ? `paddock ${w.paddock}` : '', w.task || '']
                        .filter(Boolean).join(' · ').slice(0, 90)
                };
            }),
            goto: 'approval',
            since: _oldestMs(pending, w => w.submittedAt || w.createdAt)
        });

        const revision = workLogs.filter(w => workLogApproval(w) === 'revision');
        add({
            key: 'revision', icon: 'rotate-left', tone: 'danger',
            title: 'Reports sent back for revision, not yet fixed',
            total: revision.length,
            items: revision.slice(0, 6).map(w => ({
                text: `${memberNameOf(w)} · ${_shortDay(w.date)}`,
                sub: w.revisionNote || ''
            })),
            goto: 'revision',
            since: _oldestMs(revision, w => w.reviewedAt || w.updatedAt)
        });

        // Izin / sakit menunggu persetujuan. Digerbang sama dengan laporan,
        // karena areanya memang sama.
        const izin = leaveRequests.filter(r => workLogApproval(r) === 'pending');
        add({
            key: 'leave', icon: 'user-clock', tone: 'warning',
            title: 'Leave & sick requests',
            total: izin.length,
            // The id lets the inbox approve or send back a request in place —
            // the row already says everything there is to decide on.
            items: izin.slice(0, 6).map(r => {
                const days = Number(r.days) || leaveDays(r.dateFrom, r.dateTo);
                return {
                    id: r.id,
                    text: `${memberNameOf(r)} · ${leaveTypeLabel(r)}`,
                    sub: [_shortRange(r.dateFrom, r.dateTo), `${days} day${days === 1 ? '' : 's'}`,
                          leaveDocCount(r) ? 'letter attached' : ''].filter(Boolean).join(' · ')
                };
            }),
            goto: 'leave',
            since: _oldestMs(izin, r => r.submittedAt || r.createdAt)
        });
    }

    // ---- Pengecekan alat berat ----
    if (['inspection', 'inspectionApprove', 'leader'].some(x => hasAccess(x, 'view'))) {
        const today = toISODate();
        const st = inspectableUnits().map(u => ({ u, s: inspectionStatusFor(u, today) }));
        const late = st.filter(x => x.s.key === 'overdue').sort((a, b) => a.s.days - b.s.days);
        add({
            key: 'insOverdue', icon: 'clipboard-check', tone: 'danger',
            title: 'Heavy equipment overdue for inspection',
            total: late.length,
            items: late.slice(0, 6).map(x => ({ text: x.u.name || x.u.sn || '-', sub: `${x.s.label} · last checked ${x.s.last.date}` })),
            goto: 'inspection:overdue'
        });
        const soon = st.filter(x => x.s.key === 'soon').sort((a, b) => a.s.days - b.s.days);
        add({
            key: 'insSoon', icon: 'calendar-check', tone: 'warning',
            title: `Heavy equipment inspection due (≤${INSPECTION_SOON_DAYS} days)`,
            total: soon.length,
            items: soon.slice(0, 6).map(x => ({ text: x.u.name || x.u.sn || '-', sub: `${x.s.label} · ${x.s.next}` })),
            goto: 'inspection:soon'
        });
        const waiting = inspections.filter(r => workLogApproval(r) === 'pending');
        add({
            key: 'insPending', icon: 'clipboard-list', tone: 'warning',
            title: 'Check reports pending approval',
            total: waiting.length,
            items: waiting.slice(0, 6).map(r => ({ text: `${inspectionUnitLabel(r)} · ${r.date}`, sub: inspectionResultSummary(r).text })),
            goto: 'inspection:pending',
            since: _oldestMs(waiting, r => r.submittedAt || r.createdAt)
        });
        if (hasAccess('damage', 'edit')) {
            const unapplied = inspections.filter(inspectionNeedsApply);
            add({
                key: 'insApply', icon: 'screwdriver-wrench', tone: 'danger',
                title: 'Approved check findings not yet logged in Damage',
                total: unapplied.length,
                items: unapplied.slice(0, 6).map(r => ({ text: `${inspectionUnitLabel(r)} · ${r.date}`, sub: inspectionResultSummary(r).text })),
                goto: 'inspection:approved',
                since: _oldestMs(unapplied, r => r.approvedAt)
            });
        }
    }

    // ---- Lisensi habis / segera habis ----
    if (hasAccess('editUnits', 'view')) {
        const alerts = _buildAlertList(undefined, { notRenewed: false });
        add({
            key: 'license', icon: 'key', tone: alerts.expiredCount ? 'danger' : 'warning',
            title: alerts.expiredCount
                ? `Expired licenses (${alerts.expiredCount}) and expiring soon (${alerts.soonCount})`
                : 'Licenses expiring soon',
            total: alerts.total,
            // _buildAlertList already sorts soonest-first and formats each line.
            items: alerts.lines.slice(0, 6).map(line => {
                const p = line.split(' | ');
                return { text: `${p[1] || '-'} · ${p[4] || '-'}`, sub: `${p[6] || ''} — ${p[7] || ''}` };
            }),
            // Licences are agricultural-only.
            goto: hasHeavyUnits() ? 'editUnits:tractor' : 'editUnits'
        });

        // ---- Unit breakdown terlalu lama ----
        const stuck = globalData
            .filter(u => !isGood(u.status) && u.breakdownStartedAt && _daysSince(u.breakdownStartedAt) >= LEADER_BREAKDOWN_DAYS)
            .sort((a, b) => a.breakdownStartedAt - b.breakdownStartedAt);
        add({
            key: 'breakdown', icon: 'triangle-exclamation', tone: 'danger',
            title: `Units in breakdown over ${LEADER_BREAKDOWN_DAYS} days`,
            total: stuck.length,
            // `open`: an onclick, built only with jsArg (already attribute-safe).
            items: stuck.map(u => ({
                open: `showUnitProfile(${jsArg(u.id)})`,
                text: u.name || u.sn || '(no name)',
                sub: `${_daysSince(u.breakdownStartedAt)} day(s) · ${u.site || '-'}${u.breakdownReason ? ' · ' + u.breakdownReason : ''}${isHeavy(u) ? ' · ' + UNIT_GROUPS.heavy.shortLabel : ''}`
            })),
            // With a heavy unit in the list, open the dashboard on "Semua" so
            // the unit is actually on screen when the link lands.
            goto: dashTargetFor(stuck),
            since: _oldestMs(stuck, u => u.breakdownStartedAt)
        });
    }

    // ---- Stok lisensi menipis ----
    if (hasAccess('licenseStock', 'view')) {
        const low = _lowStockList();
        add({
            key: 'licenseStock', icon: 'layer-group', tone: 'warning',
            title: 'License stock running low',
            total: low.length,
            items: low.slice(0, 6).map(l => ({ text: l.type, sub: `${l.sisa} left` })),
            goto: 'licenseStock'
        });
    }

    // ---- Gudang: barang habis, dan perangkat yang tidak sehat ----
    if (hasAccess('warehouse', 'view')) {
        const low = stockSummary('').filter(s => s.qty <= STOCK_LOW_THRESHOLD);
        add({
            key: 'stock', icon: 'boxes-stacked',
            tone: low.some(s => s.qty <= 0) ? 'danger' : 'warning',
            title: 'Items out of stock or running low',
            total: low.length,
            items: low.slice(0, 6).map(s => ({
                text: s.name,
                sub: s.qty <= 0 ? 'out of stock' : `${s.qty} left`
            })),
            goto: 'warehouseStock'
        });

        const unwell = warehouseDevices.filter(d => d.status === 'damaged' || d.status === 'repair');
        add({
            key: 'devices', icon: 'microchip', tone: 'warning',
            title: 'Devices damaged or in repair',
            total: unwell.length,
            items: unwell.slice(0, 6).map(d => ({
                text: `${d.type || 'Device'} · ${d.sn || ''}`,
                sub: `${DEVICE_STATUS_LABEL[d.status] || d.status}${d.note ? ' · ' + d.note.slice(0, 40) : ''}`
            })),
            goto: 'warehouseDevices'
        });

        // Fuel records whose odometer or consumption looks wrong, last 60 days.
        const since = toISODate(new Date(Date.now() - 60 * 86400000));
        const odd = [];
        vehicles.forEach(v => fuelHistory(v.id).forEach(x => {
            if (x.flags.length && String(x.rec.date || '') >= since) odd.push({ v, x });
        }));
        odd.sort((a, b) => String(b.x.rec.date || '').localeCompare(String(a.x.rec.date || '')));
        add({
            key: 'fuel', icon: 'gas-pump', tone: 'warning',
            title: 'Fuel records to check',
            total: odd.length,
            items: odd.slice(0, 6).map(({ v, x }) => ({
                text: `${v.plate} · ${x.rec.date || ''} · ${fmtKm(x.km)}`,
                sub: x.flags.map(f => FUEL_FLAG_TEXT[f] || f).join(' · ')
            })),
            goto: 'warehouseVehicles'
        });
    }

    // ---- Purchase requests waiting on someone ----
    { const g = purchaseDecisionGroup(); if (g) add(g); }
    // ---- Tickets: new ones and those past their due time (2.30.0) ----
    { const g = typeof ticketDecisionGroup === 'function' ? ticketDecisionGroup() : null; if (g) add(g); }

    // ---- Pendaftar menunggu disetujui ----
    if (isOwner()) {
        const pendingUsers = allUsers.filter(u => u.status !== 'active');
        add({
            key: 'users', icon: 'user-plus', tone: 'info',
            title: 'Registrations pending approval',
            total: pendingUsers.length,
            items: pendingUsers.slice(0, 6).map(u => ({
                text: u.displayName || u.email || '(no name)',
                sub: u.email || ''
            })),
            goto: 'users',
            since: _oldestMs(pendingUsers, u => u.createdAt)
        });

        // An approved account with no area granted cannot do anything; that is
        // a half-finished action, so it belongs here too.
        const noAccess = allUsers.filter(u =>
            u.status === 'active' && u.role !== 'owner' &&
            ACCESS_AREAS.every(a => effectiveAccess(a.key, u) === 'none'));
        add({
            key: 'noaccess', icon: 'user-lock', tone: 'warning',
            title: 'Active accounts without access',
            total: noAccess.length,
            items: noAccess.slice(0, 6).map(u => ({
                text: u.displayName || u.email || '(no name)',
                sub: `${roleLabel(u.role)} — cannot open anything yet`
            })),
            goto: 'users'
        });
    }

    return groups;
}

function decisionTotal() {
    return decisionGroups().reduce((n, g) => n + g.total, 0);
}

// Each group knows where its work actually lives; landing on the right tab with
// the right filter already applied is the difference between a list and a tool.
function goDecision(target) {
    // Group-aware links. They switch the group for this session only — a link
    // must not change the device's saved default — and do nothing when
    // navigateTo refused the view for lack of access.
    if (typeof target === 'string' && target.startsWith('editUnits:')) {
        navigateTo('editUnits');
        if (currentView === 'editUnits') switchEditUnitsGroup(target.slice(10), { persist: false });
        return;
    }
    if (typeof target === 'string' && target.startsWith('missing:')) {
        const [, g, f] = target.split(':');
        navigateTo('editUnits');
        if (currentView !== 'editUnits') return;
        switchEditUnitsGroup(g, { persist: false });
        setEditMissingFilter(f, true);
        return;
    }
    if (typeof target === 'string' && target.startsWith('inspection:')) {
        navigateTo('inspection');
        if (currentView !== 'inspection') return;
        const what = target.slice(11);
        if (what === 'overdue' || what === 'soon') {
            inspectionTab = 'status';
            const f = document.getElementById('insStatusFilter');
            if (f) f.value = what;
        } else {
            inspectionTab = 'reports';
            const f = document.getElementById('insApprovalFilter');
            if (f) f.value = what;
        }
        renderInspectionView();
        return;
    }
    if (typeof target === 'string' && target.startsWith('damage:')) {
        const [, g, ...q] = target.split(':');
        navigateTo('damage');
        if (currentView !== 'damage') return;
        const byUnit = q[0] === 'unit';
        damageUnitFilter = byUnit ? q.slice(1).join(':') : '';
        const search = document.getElementById('damageSearch');
        if (search) search.value = byUnit ? '' : q.join(':');
        const type = document.getElementById('damageTypeFilter');
        if (type) type.value = '';
        setDamageGroup(g);
        renderDamageTable();
        return;
    }
    if (typeof target === 'string' && target.startsWith('dashboard:')) {
        navigateTo('dashboard');
        if (currentView === 'dashboard') setDashGroup(target.slice(10), { persist: false });
        return;
    }
    switch (target) {
        case 'tickets': {
            navigateTo('tickets');
            const f = document.getElementById('tkStatusFilter');
            if (f && currentView === 'tickets') { f.value = 'active'; renderTicketsView(); }
            break;
        }
        case 'purchase': {
            navigateTo('purchase');
            const f = document.getElementById('prStatusFilter');
            if (f && currentView === 'purchase') { f.value = 'open'; renderPurchaseView(); }
            break;
        }
        case 'leave': {
            navigateTo('team');
            switchTeamTab('leave');
            const f = document.getElementById('lvApprovalFilter');
            if (f) { f.value = 'pending'; renderLeaveTable(); }
            break;
        }
        case 'approval':
        case 'revision': {
            navigateTo('team');
            switchTeamTab('worklog');
            const f = document.getElementById('wlApprovalFilter');
            if (f) { f.value = target === 'approval' ? 'pending' : 'revision'; renderWorkLogTable(); }
            break;
        }
        case 'teamLog':
            navigateTo('team');
            switchTeamTab('worklog');
            break;
        case 'warehouseStock':
            navigateTo('warehouse');
            switchWarehouseTab('stock');
            break;
        case 'warehouseDevices':
            navigateTo('warehouse');
            switchWarehouseTab('devices');
            break;
        case 'warehouseVehicles':
            // A filter left from earlier could hide the record to check.
            ['fuelVehicleFilter', 'fuelMonthFilter'].forEach(id => { const el = document.getElementById(id); if (el) el.value = ''; });
            navigateTo('warehouse');
            switchWarehouseTab('vehicles');
            break;
        default:
            navigateTo(target);
    }
}

// Design F: each section gets a tinted icon tile. Stroke icons from the F set
// where one fits; the rest keep their Font Awesome icon from decisionGroups.
const DECISION_SVG = {
    approval: '<rect x="8" y="2" width="8" height="4" rx="1"></rect><path d="M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2"></path><path d="M9 12h6"></path><path d="M9 16h4"></path>',
    revision: '<path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8"></path><path d="M3 3v5h5"></path>',
    leave: '<rect x="3" y="4" width="18" height="18" rx="2"></rect><path d="M16 2v4"></path><path d="M8 2v4"></path><path d="M3 10h18"></path>',
    insOverdue: '<rect x="8" y="2" width="8" height="4" rx="1"></rect><path d="M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2"></path><path d="m9 14 2 2 4-4"></path>',
    insSoon: '<path d="M21 10.5V6a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h5.5"></path><path d="M16 2v4"></path><path d="M8 2v4"></path><path d="M3 10h8"></path><circle cx="17.5" cy="17.5" r="4.5"></circle><path d="M17.5 15.5v2l1.5 1"></path>',
    insPending: '<rect x="8" y="2" width="8" height="4" rx="1"></rect><path d="M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2"></path><path d="M9 12h6"></path><path d="M9 16h4"></path>',
    insApply: '<path d="M14.7 6.3a1 1 0 0 0 0 1.4l1.6 1.6a1 1 0 0 0 1.4 0l3.77-3.77a6 6 0 0 1-7.94 7.94l-6.91 6.91a2.12 2.12 0 0 1-3-3l6.91-6.91a6 6 0 0 1 7.94-7.94l-3.76 3.76z"></path>',
    license: '<circle cx="7.5" cy="15.5" r="5.5"></circle><path d="m21 2-9.6 9.6"></path><path d="m15.5 7.5 3 3L22 7l-3-3"></path>',
    breakdown: '<polygon points="7.86 2 16.14 2 22 7.86 22 16.14 16.14 22 7.86 22 2 16.14 2 7.86 7.86 2"></polygon><path d="m15 9-6 6"></path><path d="m9 9 6 6"></path>',
    stock: '<path d="M22 8.35V20a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V8.35A2 2 0 0 1 3.26 6.5l8-3.2a2 2 0 0 1 1.48 0l8 3.2A2 2 0 0 1 22 8.35Z"></path><path d="M6 18h12"></path><path d="M6 14h12"></path><rect x="6" y="10" width="12" height="12"></rect>',
    devices: '<rect x="3" y="4" width="18" height="12" rx="2"></rect><path d="M8 20h8"></path><path d="M12 16v4"></path>',
    users: '<circle cx="9" cy="7" r="4"></circle><path d="M2 21v-1a6 6 0 0 1 9.5-4.9"></path><circle cx="18" cy="17" r="2.5"></circle><path d="M18 12.5V14"></path><path d="M18 20v1.5"></path><path d="M13.5 17H15"></path><path d="M21 17h1.5"></path>'
};

// What the footer link of each section says, instead of one "Handle" for all.
const DECISION_ACTION = {
    approval: 'Review reports', revision: 'Open reports', leave: 'Open leave list',
    insOverdue: 'Open inspection status', insSoon: 'Open inspection status',
    insPending: 'Review check reports', insApply: 'Open approved checks',
    license: 'Go to licenses', breakdown: 'Show on the dashboard',
    licenseStock: 'Go to license stock', stock: 'Open warehouse stock',
    devices: 'Open devices', fuel: 'Check fuel records',
    users: 'Review registrations', noaccess: 'Set access'
};

// Approve / Send back in the row itself, where the row already carries
// everything there is to decide on (a leave or sick request: who, which
// days, whether a letter came with it). Reports and check reports open their
// own page instead — those are read before they are approved. The same
// approveLeave / reviseLeave run as on the Team page, guards included.
function decisionRowActions(g, it) {
    if (g.key !== 'leave' || !it.id) return '';
    const r = leaveRequests.find(x => x.id === it.id);
    if (!r || workLogApproval(r) !== 'pending' || !canApproveThisLog(r)) return '';
    const who = escapeHtml(it.text);
    return `<span class="decision-list__acts">
        <button type="button" class="btn btn-secondary btn-sm decision-act decision-act--back"
                aria-label="Send back: ${who}" onclick="reviseLeave(${jsArg(r.id)})">Send back</button>
        <button type="button" class="btn btn-sm decision-act decision-act--ok"
                aria-label="Approve: ${who}" onclick="approveLeave(${jsArg(r.id)})">Approve</button>
    </span>`;
}

// The count on the Decisions tab follows the inbox.
function updateLeaderTabCount(total) {
    const el = document.getElementById('leaderTabCount');
    if (!el) return;
    el.innerHTML = total ? `${total > 99 ? '99+' : total}<span class="it-sr"> waiting</span>` : '';
    el.style.display = total ? '' : 'none';
}

const DECISION_ROWS = 6;
const _decisionExpanded = new Set();
function toggleDecisionGroup(key) {
    if (_decisionExpanded.has(key)) _decisionExpanded.delete(key); else _decisionExpanded.add(key);
    renderDecisionInbox();
}

function renderDecisionInbox() {
    const wrap = document.getElementById('decisionGroups');
    if (!wrap) return;
    const groups = decisionGroups();
    const total = groups.reduce((n, g) => n + g.total, 0);
    // Handling something here changes the count, so the badge has to follow —
    // otherwise it keeps advertising work that is already done.
    updateDecisionBadge();
    updateLeaderTabCount(total);

    const stamp = document.getElementById('printStamp');
    if (stamp) stamp.textContent = `Printed ${formatUserTime(Date.now())}`;

    const countEl = document.getElementById('decisionTotal');
    if (countEl) countEl.textContent = total;
    const subEl = document.getElementById('decisionTotalSub');
    if (subEl) {
        // Age of the oldest item that says when it started waiting.
        const oldest = groups.reduce((m, g) => g.since && (!m || g.since < m) ? g.since : m, 0);
        const age = oldest ? _daysSince(oldest) : -1;
        const ageText = age < 0 ? '' : age === 0 ? ' · oldest is from today'
            : ` · oldest is ${age} day${age === 1 ? '' : 's'} old`;
        subEl.textContent = total === 0
            ? 'Nothing awaiting your decision'
            : `Across ${groups.length} section${groups.length === 1 ? '' : 's'}${ageText}`;
    }

    if (groups.length === 0) {
        wrap.innerHTML = `<div class="decision-clear">
            <i class="fas fa-circle-check" aria-hidden="true"></i>
            <div>
                <strong>Nothing pending.</strong>
                <p>All reports have been reviewed, no license or stock needs action,
                and no unit has been down too long.</p>
            </div>
        </div>`;
        return;
    }

    wrap.innerHTML = groups.map(g => {
        // Six rows per card; a section that hands over its whole list can be
        // opened up with "…and N more".
        const open = _decisionExpanded.has(g.key);
        const shownItems = open ? g.items : g.items.slice(0, DECISION_ROWS);
        const rows = shownItems.map(it => ({ it, acts: decisionRowActions(g, it) }));
        const hasActs = rows.some(r => r.acts);
        const icon = DECISION_SVG[g.key]
            ? `<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round">${DECISION_SVG[g.key]}</svg>`
            : `<i class="fas fa-${g.icon}"></i>`;
        return `
        <section class="decision-card decision-card--${g.tone}" aria-labelledby="dg-${g.key}">
            <div class="decision-card__head">
                <span class="decision-card__icon" aria-hidden="true">${icon}</span>
                <h2 class="decision-card__title" id="dg-${g.key}">${escapeHtml(g.title)}</h2>
                <span class="decision-card__count">${g.total}</span>
            </div>
            <ul class="decision-list">
                ${rows.map(({ it, acts }) => {
                    const body = `<span class="decision-list__text">${escapeHtml(it.text)}</span>
                            ${it.sub ? `<span class="decision-list__sub">${escapeHtml(it.sub)}</span>` : ''}`;
                    return it.open && !acts
                        ? `<li class="is-open"><button type="button" class="decision-list__open" onclick="${it.open}"><span class="decision-list__body">${body}</span>
                            <svg class="decision-list__chev" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m9 18 6-6-6-6"></path></svg></button></li>`
                        : `<li${acts ? ' class="has-acts"' : ''}><span class="decision-list__body">${body}</span>${acts}</li>`;
                }).join('')}
                ${g.items.length > shownItems.length
                    ? `<li class="decision-list__more"><button type="button" class="decision-list__morebtn" onclick="toggleDecisionGroup(${jsArg(g.key)})">…and ${g.total - shownItems.length} more</button></li>`
                    : open && g.items.length > DECISION_ROWS
                    ? `<li class="decision-list__more"><button type="button" class="decision-list__morebtn" onclick="toggleDecisionGroup(${jsArg(g.key)})">Show fewer</button></li>`
                    : g.total > shownItems.length
                    ? `<li class="decision-list__more">…and ${g.total - shownItems.length} more</li>`
                    : ''}
            </ul>
            <div class="decision-card__foot">
                <button type="button" class="btn ${hasActs ? 'btn-secondary' : 'btn-primary'} decision-card__go" onclick="goDecision(${jsArg(g.goto)})">
                    ${escapeHtml(DECISION_ACTION[g.key] || 'Handle')}
                    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12h14"></path><path d="m12 5 7 7-7 7"></path></svg>
                </button>
            </div>
        </section>`;
    }).join('');
}

// Snapshots arrive in bursts at sign-in, and the inbox reads every collection,
// so recomputing per snapshot would be wasteful. One pass once the dust
// settles is enough.
let _decisionTimer = null;
function scheduleDecisionRefresh() {
    if (_decisionTimer) return;
    _decisionTimer = setTimeout(() => {
        _decisionTimer = null;
        updateDecisionBadge();
        // Every leader tab, not only the inbox: Rekap Perusahaan and
        // Ringkasan Mingguan used to stay at "Belum ada laporan" after the
        // reports arrived — on the page people print for invoicing.
        if (currentView === 'leader') renderLeaderView();
    }, 250);
}

// The sidebar badge is what makes this page get opened at all.
function updateDecisionBadge() {
    updateMyTeamNotices();
    updateInspectionBadge();
    const el = document.getElementById('decisionBadge');
    if (!el) return;
    if (!canViewView('leader')) { el.style.display = 'none'; return; }
    const n = decisionTotal();
    el.textContent = n > 99 ? '99+' : String(n);
    el.style.display = n > 0 ? '' : 'none';
    updateMenuButtonLabel();
}

// On a phone the counts live in the closed menu; the menu button carries a
// dot (style.css) and says what is waiting. The bell in the top bar and Inbox
// in the phone's bottom bar carry the decisions; More carries the counts that
// sit inside the menu.
function updateMenuButtonLabel() {
    const shown = id => { const b = document.getElementById(id); return b && b.style.display !== 'none' && b.textContent.trim() ? b.textContent.trim() : ''; };
    const dec = shown('decisionBadge'), ins = shown('inspectionBadge'), team = shown('teamBadge');
    const inMenu = [ins && `${ins} check reports`, team && `${team} reports to revise`].filter(Boolean);
    const parts = (dec ? [`${dec} decisions waiting`] : []).concat(inMenu);
    const btn = document.querySelector('.topbar__burger');
    if (btn) {
        btn.setAttribute('aria-label', parts.length ? `Menu — ${parts.join(', ')}` : 'Menu');
        btn.classList.toggle('has-pending', parts.length > 0);
    }
    const bell = document.getElementById('topbarBell');
    if (bell) {
        bell.hidden = !canViewView('leader');
        bell.classList.toggle('has-pending', !!dec);
        bell.setAttribute('aria-label', dec ? `Decision inbox, ${dec} waiting` : 'Decision inbox');
    }
    const count = document.getElementById('bottomNavInboxCount');
    if (count) { count.textContent = dec; count.hidden = !dec; }
    const inbox = document.getElementById('bottomNavInbox');
    if (inbox) inbox.setAttribute('aria-label', dec ? `Inbox, ${dec} waiting` : 'Inbox');
    const more = document.querySelector('.bottom-nav__more');
    if (more) {
        more.classList.toggle('has-pending', inMenu.length > 0);
        more.setAttribute('aria-label', inMenu.length ? `More pages — ${inMenu.join(', ')}` : 'More pages');
    }
}

// ============================================================
// THE SENDER'S SIDE OF APPROVAL
// ------------------------------------------------------------
// Kotak Keputusan tells the checker what is waiting. This tells the person
// who sent it what came back: a badge on Tim and on the tab, a "Perlu
// direvisi" box above the table with the checker's note and a fix button,
// and a toast when something is sent back or approved — once when the app
// opens, then as it happens.
// ============================================================
const _myNotice = { uid: '', primed: new Set(), revision: new Set() };
const TEAM_NOTICE_KINDS = {
    worklog: { part: 'workLogs',      noun: 'report',   list: () => workLogs,      edit: 'editWorkLog',
               box: 'wlMyNotice', tab: 'wlTabBadge', label: r => `${r.date || '-'} · ${memberNameOf(r)}` },
    leave:   { part: 'leaveRequests', noun: 'request', list: () => leaveRequests, edit: 'editLeave',
               box: 'lvMyNotice', tab: 'lvTabBadge', label: r => `${leaveTypeLabel(r)} ${leaveRangeLabel(r)} · ${memberNameOf(r)}` },
    // Its own menu, so its revisions count on its own badge, not on Tim's.
    inspection: { part: 'inspections', noun: 'inspection report', list: () => inspections, edit: 'editInspection',
               box: 'insMyNotice', tab: 'insTabBadge', area: 'inspection', ownNav: true,
               label: r => `${r.date || '-'} · ${inspectionUnitLabel(r)}` }
};

function approvalSeenKey() { return 'teamApprovalSeen:' + myUid(); }

function updateMyTeamNotices() {
    const uid = myUid();
    if (_myNotice.uid !== uid) {
        _myNotice.uid = uid;
        _myNotice.primed.clear();
        _myNotice.revision.clear();
    }
    let totalRevision = 0;
    Object.entries(TEAM_NOTICE_KINDS).forEach(([kind, k]) => {
        const mine = uid ? k.list().filter(isMyRecord) : [];
        const rev = mine.filter(r => workLogApproval(r) === 'revision');
        if (!k.ownNav) totalRevision += rev.length;
        const tab = document.getElementById(k.tab);
        if (tab) { tab.textContent = String(rev.length); tab.style.display = rev.length ? '' : 'none'; }
        renderMyNoticeBox(kind, mine);
        announceMyChanges(kind, mine, rev);
    });
    const nav = document.getElementById('teamBadge');
    if (nav) {
        nav.textContent = totalRevision > 99 ? '99+' : String(totalRevision);
        nav.style.display = totalRevision ? '' : 'none';
        nav.title = totalRevision ? `${totalRevision} need your revision` : '';
    }
    renderTeamCounts();
    updateMenuButtonLabel();
}

function renderMyNoticeBox(kind, mine) {
    const k = TEAM_NOTICE_KINDS[kind];
    const box = document.getElementById(k.box);
    if (!box) return;
    const rev = mine.filter(r => workLogApproval(r) === 'revision');
    const pending = mine.filter(r => workLogApproval(r) === 'pending').length;
    const drafts = mine.filter(r => workLogApproval(r) === 'draft').length;
    if (!rev.length && !pending && !drafts) { box.style.display = 'none'; box.innerHTML = ''; return; }
    const canFix = hasAccess(k.area || 'teamLog', 'edit');
    const facts = [
        drafts ? `${drafts} draft(s) not yet submitted` : '',
        pending ? `${pending} ${k.noun}(s) pending approval` : ''
    ].filter(Boolean).join(' · ');
    box.innerHTML = `
        ${rev.length ? `<div class="my-notice__head"><i class="fas fa-rotate-left"></i>
            Needs revision (${rev.length}) — your ${escapeHtml(k.noun)}(s) sent back by your supervisor</div>
        <ul class="my-notice__list">${rev.slice(0, 8).map(r => `
            <li><div><strong>${escapeHtml(k.label(r))}</strong>
                <span class="my-notice__note">${escapeHtml(r.revisionNote || 'No notes')}${r.reviewedBy ? ' — ' + escapeHtml(r.reviewedBy) : ''}</span></div>
                ${canFix ? `<button class="btn btn-primary btn-sm" onclick="${k.edit}(${jsArg(r.id)})"><i class="fas fa-pen"></i> Fix</button>` : ''}
            </li>`).join('')}</ul>` : ''}
        ${facts ? `<div class="my-notice__facts"><i class="fas fa-circle-info"></i> ${escapeHtml(facts)}
            <button type="button" class="btn btn-secondary btn-sm" onclick="showMineOnly(${jsArg(kind)})">Show mine</button></div>` : ''}`;
    box.classList.toggle('my-notice--alert', rev.length > 0);
    box.style.display = '';
}

function showMineOnly(kind) {
    const id = { leave: 'lvMineFilter', inspection: 'insMineFilter' }[kind] || 'wlMineFilter';
    const cb = document.getElementById(id);
    if (cb) cb.checked = true;
    if (kind === 'leave') renderLeaveTable();
    else if (kind === 'inspection') { inspectionTab = 'reports'; renderInspectionView(); }
    else renderWorkLogTable();
}

// Waits for the collection to arrive from the server: on the cached copy
// alone, everything would be announced again on every open.
function announceMyChanges(kind, mine, rev) {
    const k = TEAM_NOTICE_KINDS[kind];
    if (!_myNotice.uid || !_loadedParts.has(k.part)) return;
    const first = !_myNotice.primed.has(kind);
    _myNotice.primed.add(kind);

    const fresh = rev.filter(r => !_myNotice.revision.has(kind + ':' + r.id));
    _myNotice.revision.forEach(key => {
        if (key.startsWith(kind + ':') && !rev.some(r => key === kind + ':' + r.id)) _myNotice.revision.delete(key);
    });
    rev.forEach(r => _myNotice.revision.add(kind + ':' + r.id));
    if (fresh.length) {
        showToast(first
            ? `${rev.length} of your ${k.noun}(s) need revision — open Team to fix them`
            : fresh.length === 1
                ? `${k.noun[0].toUpperCase() + k.noun.slice(1)} ${k.label(fresh[0])} needs revision: ${fresh[0].revisionNote || ''}`
                : `${fresh.length} of your ${k.noun}(s) need revision`, 'warning');
    }

    // Approvals since the last one this account was told about. The first
    // time ever there is no mark, and the whole history is not news.
    let seen = 0;
    try { seen = Number(localStorage.getItem(approvalSeenKey() + ':' + kind)) || 0; } catch (_) {}
    const approved = mine.filter(r => workLogApproval(r) === 'approved');
    const newest = approved.reduce((m, r) => Math.max(m, Number(r.approvedAt) || 0), 0);
    if (seen) {
        const news = approved.filter(r => (Number(r.approvedAt) || 0) > seen);
        if (news.length) {
            showToast(news.length === 1
                ? `${k.noun[0].toUpperCase() + k.noun.slice(1)} ${k.label(news[0])} approved${news[0].approvedBy ? ' by ' + news[0].approvedBy : ''}`
                : `${news.length} of your ${k.noun}(s) have been approved`, 'success');
        }
    }
    const mark = Math.max(seen, newest) || Date.now();
    if (mark !== seen) {
        try { localStorage.setItem(approvalSeenKey() + ':' + kind, String(mark)); } catch (_) {}
    }
}


__otPartLoaded('decisions');
