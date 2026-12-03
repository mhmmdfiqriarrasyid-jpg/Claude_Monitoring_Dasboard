// @part recap — Rekap per perusahaan + ringkasan mingguan
// ============================================================
// REKAP PER PERUSAHAAN + RINGKASAN MINGGUAN
// ------------------------------------------------------------
// Both read only what the daily reports already carry. The company recap
// exists because the hours are billable between two PTs and nothing was ever
// adding them up; the weekly summary exists because "how did this week go"
// should not require opening five pages.
// ============================================================

let leaderTab = 'inbox';        // 'inbox' | 'company' | 'week'
let recapMonth = '';            // 'YYYY-MM'
let weekAnchor = '';            // ISO date inside the week being shown

function currentMonthISO() {
    return toISODate().slice(0, 7);
}

function monthLabel(iso) {
    const m = /^(\d{4})-(\d{2})$/.exec(iso || '');
    if (!m) return iso || '';
    return `${MONTH_NAMES[+m[2] - 1]} ${m[1]}`;
}

// ---- B2: per-company recap ----
// One row per company for the chosen month. Reports whose member has no
// company yet are grouped rather than dropped, so the totals always add up to
// the month's real figures.
function companyRecap(monthISO) {
    const rows = new Map();
    workLogs.forEach(w => {
        const d = String(w.date || '');
        if (monthISO && d.slice(0, 7) !== monthISO) return;
        if (!isSubmitted(w)) return;
        const key = companyOfRecord(w) || NO_COMPANY;
        const cur = rows.get(key) || {
            company: key, minutes: 0, reports: 0,
            approved: 0, pending: 0, revision: 0,
            units: new Set(), members: new Set()
        };
        cur.minutes += workLogMinutes(w);
        cur.reports += 1;
        cur[workLogApproval(w)] += 1;
        workLogUnits(w).forEach(u => cur.units.add(u.id || u.sn || ''));
        if (w.memberId) cur.members.add(w.memberId);
        rows.set(key, cur);
    });
    return [...rows.values()]
        .map(r => ({ ...r, units: r.units.size, members: r.members.size }))
        .sort((a, b) => b.minutes - a.minutes);
}

function renderCompanyRecap() {
    if (!recapMonth) recapMonth = currentMonthISO();
    const picker = document.getElementById('recapMonth');
    if (picker && picker.value !== recapMonth) picker.value = recapMonth;
    const label = document.getElementById('recapMonthLabel');
    if (label) label.textContent = monthLabel(recapMonth);

    const rows = companyRecap(recapMonth);
    const tbody = document.getElementById('recapBody');
    if (!tbody) return;

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="8" style="text-align:center;padding:24px;color:var(--text-secondary)">
            No daily reports in ${escapeHtml(monthLabel(recapMonth))}.
        </td></tr>`;
        const f = document.getElementById('recapFoot');
        if (f) f.innerHTML = '';
        return;
    }

    tbody.innerHTML = rows.map((r, i) => `
        <tr>
            <td>${i + 1}</td>
            <td data-label="Company"><strong>${escapeHtml(r.company)}</strong></td>
            <td data-label="Member">${r.members}</td>
            <td data-label="Reports">${r.reports}</td>
            <td data-label="Total Hours" style="white-space:nowrap"><strong>${escapeHtml(formatMinutes(r.minutes))}</strong></td>
            <td data-label="Units Handled">${r.units}</td>
            <td data-label="Approved"><span class="appr appr--approved">${r.approved}</span></td>
            <td data-label="Outstanding">
                ${r.pending ? `<span class="appr appr--pending">${r.pending} pending</span> ` : ''}
                ${r.revision ? `<span class="appr appr--revision">${r.revision} revision</span>` : ''}
                ${(!r.pending && !r.revision) ? '<span style="color:var(--text-light)">—</span>' : ''}
            </td>
        </tr>`).join('');

    // A totals row is what makes this usable for invoicing: the figure at the
    // bottom is the one that goes on the sheet.
    const tot = rows.reduce((a, r) => ({
        members: a.members + r.members, reports: a.reports + r.reports,
        minutes: a.minutes + r.minutes, units: a.units + r.units,
        approved: a.approved + r.approved
    }), { members: 0, reports: 0, minutes: 0, units: 0, approved: 0 });
    const foot = document.getElementById('recapFoot');
    if (foot) {
        foot.innerHTML = `<tr>
            <th scope="row" colspan="2">Total</th>
            <td>${tot.members}</td>
            <td>${tot.reports}</td>
            <td style="white-space:nowrap"><strong>${escapeHtml(formatMinutes(tot.minutes))}</strong></td>
            <td>${tot.units}</td>
            <td>${tot.approved}</td>
            <td></td>
        </tr>`;
    }
}

function shiftRecapMonth(delta) {
    if (!recapMonth) recapMonth = currentMonthISO();
    const [y, m] = recapMonth.split('-').map(Number);
    const d = new Date(y, m - 1 + delta, 1);
    recapMonth = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`;
    renderCompanyRecap();
}

function onRecapMonthChange() {
    const el = document.getElementById('recapMonth');
    if (el && el.value) recapMonth = el.value;
    renderCompanyRecap();
}

function exportRecapCSV() {
    if (!canCsv('export')) return;
    const rows = companyRecap(recapMonth);
    if (rows.length === 0) { showToast('No data to export', 'warning'); return; }
    const headers = ['Company', 'Month', 'Members', 'Reports', 'Total Hours',
                     'Total Hours (decimal)', 'Units Handled', 'Approved', 'Pending', 'Needs Revision'];
    const dataRows = rows.map(r => [
        r.company, monthLabel(recapMonth), r.members, r.reports,
        formatMinutes(r.minutes), (r.minutes / 60).toFixed(2),
        r.units, r.approved, r.pending, r.revision
    ]);
    const csv = toCSV(headers, dataRows);
    const blob = new Blob(['﻿' + csv], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `rekap_perusahaan_${recapMonth}.csv`;
    a.click();
    URL.revokeObjectURL(url);
    showToast(`Exported recap for ${monthLabel(recapMonth)}`, 'success');
}

// ---- B3: this week against last week ----
function weekStats(weekStartISO) {
    const days = weekDates(weekStartISO);
    const inWeek = v => days.includes(String(v || '').slice(0, 10));
    const logs = workLogs.filter(w => inWeek(w.date) && isSubmitted(w));
    return {
        reports: logs.length,
        minutes: logs.reduce((n, w) => n + workLogMinutes(w), 0),
        people: new Set(logs.map(w => w.memberId).filter(Boolean)).size,
        damages: globalDamages.filter(d => inWeek(d.date)).length,
        resolved: globalDamages.filter(d => d.resolved && inWeek(d.resolvedAt)).length,
        // Seseorang yang shiftnya terisi tetapi izin/sakitnya sudah disetujui
        // TIDAK bertugas. Tanpa pengurangan ini, orang yang sakit tetap
        // terhitung masuk — jadwalnya memang tidak dihapus, dan memang tidak
        // boleh dihapus.
        onDuty: teamShifts.filter(s =>
            inWeek(s.date) && s.shift && s.shift !== 'libur' &&
            !leaveOn(s.memberId, s.date)).length,
        onLeave: teamShifts.filter(s => inWeek(s.date) && leaveOn(s.memberId, s.date)).length,
        stockOut: stockLedger
            .filter(r => r.txnType === 'OUT' && inWeek(r.date))
            .reduce((n, r) => n + (Number(r.qty) || 0), 0)
    };
}

function renderWeekSummary() {
    if (!weekAnchor) weekAnchor = startOfWeekISO(toISODate());
    const thisStart = startOfWeekISO(weekAnchor);
    const lastStart = addDaysISO(thisStart, -7);
    const now = weekStats(thisStart);
    const prev = weekStats(lastStart);

    const label = document.getElementById('weekSummaryLabel');
    if (label) label.textContent = weekRangeLabel(thisStart);
    const prevLabel = document.getElementById('weekSummaryPrev');
    if (prevLabel) prevLabel.textContent = `vs ${weekRangeLabel(lastStart)}`;

    // Fewer breakdowns is good, more hours is good — direction is not the same
    // for every row, so each one says which way is better.
    const metrics = [
        { key: 'reports',  label: 'Daily reports',     fmt: v => String(v),        better: 'up' },
        { key: 'minutes',  label: 'Work hours logged', fmt: v => formatMinutes(v), better: 'up' },
        { key: 'people',   label: 'Members reporting',  fmt: v => String(v),        better: 'up' },
        { key: 'onDuty',   label: 'Person-days on duty', fmt: v => String(v),       better: 'up' },
        { key: 'damages',  label: 'New damage',         fmt: v => String(v),        better: 'down' },
        { key: 'resolved', label: 'Damage resolved',    fmt: v => String(v),        better: 'up' },
        { key: 'stockOut', label: 'Items out of warehouse', fmt: v => String(v),      better: 'flat' }
    ];

    const wrap = document.getElementById('weekSummaryGrid');
    if (!wrap) return;
    wrap.innerHTML = metrics.map(m => {
        const a = now[m.key], b = prev[m.key];
        const diff = a - b;
        let tone = 'flat', arrow = '→';
        if (diff !== 0 && m.better !== 'flat') {
            const good = m.better === 'up' ? diff > 0 : diff < 0;
            tone = good ? 'good' : 'bad';
            arrow = diff > 0 ? '▲' : '▼';
        } else if (diff !== 0) {
            arrow = diff > 0 ? '▲' : '▼';
        }
        const deltaText = diff === 0
            ? 'same'
            : `${arrow} ${m.key === 'minutes' ? formatMinutes(Math.abs(diff)) : Math.abs(diff)}`;
        return `
        <div class="week-metric">
            <div class="week-metric__label">${escapeHtml(m.label)}</div>
            <div class="week-metric__value">${escapeHtml(m.fmt(a))}</div>
            <div class="week-metric__delta week-metric__delta--${tone}">
                ${escapeHtml(deltaText)}
                <span class="week-metric__prev">last week ${escapeHtml(m.fmt(b))}</span>
            </div>
        </div>`;
    }).join('');

    // Fleet health has no weekly history to compare against — the app stores
    // current status, not snapshots — so it is shown as a plain "right now"
    // figure rather than a fake trend.
    const good = globalData.filter(u => isGood(u.status)).length;
    const health = document.getElementById('weekHealth');
    if (health) {
        health.innerHTML = globalData.length
            ? `<strong>${pct(good, globalData.length)}%</strong> of units healthy right now
               (${good} of ${globalData.length}) — a current figure, not a weekly comparison`
            : 'No unit data yet.';
    }
}

function shiftSummaryWeek(delta) {
    if (!weekAnchor) weekAnchor = startOfWeekISO(toISODate());
    weekAnchor = addDaysISO(startOfWeekISO(weekAnchor), delta * 7);
    // The summary compares against the week BEFORE the one shown, so the
    // listener has to reach a week further back than the label says.
    ensureShiftWindowCovers(addDaysISO(startOfWeekISO(weekAnchor), -7));
    renderWeekSummary();
}

// ---- tabs ----
__otPartLoaded('recap');
