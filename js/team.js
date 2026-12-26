// @part team — Team operations: members, shift schedule, daily work logs
// ============================================================
// TEAM OPERATIONS — members, shift schedule, daily work logs
// ------------------------------------------------------------
// All three collections are cloud-only (like userCategories and
// damageComponents): there is no legacy local data to migrate, so Firestore
// stays the single source of truth and its IndexedDB persistence covers
// offline reads. Each part is gated by its own access area: teamShift for the
// schedule, teamLog for the daily reports, teamMembers for the roster.
// ============================================================

const SHIFT_TYPES = [
    { key: 'pagi',  label: 'Morning',  hours: '07:00–15:00' },
    { key: 'siang', label: 'Afternoon', hours: '15:00–23:00' },
    { key: 'malam', label: 'Night', hours: '23:00–07:00' },
    { key: 'libur', label: 'Off', hours: '—' }
];
const SHIFT_LABEL = SHIFT_TYPES.reduce((m, s) => { m[s.key] = s.label; return m; }, {});
const DAY_NAMES = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const MONTH_NAMES = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

let teamTab = 'shift';      // 'shift' | 'worklog'
let teamWeekStart = null;   // ISO date of the Monday of the visible week

// ---- Week helpers (all local-date, via parseLocalDate/toISODate) ----
function startOfWeekISO(dateLike) {
    const d = parseLocalDate(dateLike) || new Date();
    d.setDate(d.getDate() - ((d.getDay() + 6) % 7)); // Monday = 0
    return toISODate(d);
}

// An unreadable date gives ''. (There used to be a second copy in the inspections
// code that returned '' and, being declared later, was the one that always ran.)
function addDaysISO(iso, n) {
    const d = parseLocalDate(iso);
    if (!d) return '';
    d.setDate(d.getDate() + n);
    return toISODate(d);
}

function weekDates(startIso) {
    return Array.from({ length: 7 }, (_, i) => addDaysISO(startIso, i));
}

function dayLabel(iso) {
    const d = parseLocalDate(iso);
    return d ? `${DAY_NAMES[d.getDay()]} ${d.getDate()}` : iso;
}

function weekRangeLabel(startIso) {
    const a = parseLocalDate(startIso);
    const b = parseLocalDate(addDaysISO(startIso, 6));
    if (!a || !b) return '';
    const sameMonth = a.getMonth() === b.getMonth() && a.getFullYear() === b.getFullYear();
    return sameMonth
        ? `${a.getDate()} – ${b.getDate()} ${MONTH_NAMES[b.getMonth()]} ${b.getFullYear()}`
        : `${a.getDate()} ${MONTH_NAMES[a.getMonth()]} – ${b.getDate()} ${MONTH_NAMES[b.getMonth()]} ${b.getFullYear()}`;
}

// ---- Member helpers ----
function generateMemberId() {
    return 'tm_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

function generateWorkLogId() {
    return 'wl_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

// ---- Field documentation photos ----
// A work log carries several photos in one Firestore document, so each gets a
// far tighter budget than the single damage photo: 4 × 200KB leaves headroom
// under the 1MB document limit even with a long description alongside.
const WORKLOG_PHOTO_MAX = 4;
// 2.25.0: on a Field report each paddock line has its own photos. They all go
// to the one workLogPhotos document as a single list — the lines' photos in
// line order, then the report's own (Office, or older reports) — and each
// line stores only how many of them are its own (jobs[i].photoCount).
const WORKLOG_JOB_PHOTO_MAX = 8;
const WORKLOG_PHOTO_OPTS = { maxDim: 1024, maxBytes: 200 * 1024, quality: 0.7 };

// Above this, a shift that wraps past midnight is more likely a typo than a
// real night shift, so we ask. Not a hard limit — a genuine long shift must
// still be recordable.
const WORKLOG_LONG_SHIFT_MIN = 16 * 60;
const WORKLOG_PHOTOS_TOTAL_BYTES = 800 * 1024;

// Photos live in their own collection, one document per report, fetched only
// when somebody opens them. They used to sit inside the work log itself — and
// since subscribeWorkLogs streams the whole collection with no limit(), that
// meant every device re-downloaded every photo ever taken, on every app open.
// Measured: one field photo compresses to ~96KB, so an eight-person team was
// pulling roughly 33MB a month back down the wire for nothing.
//
// The report keeps only photoCount, so the table can still show how many there
// are without loading a single byte of image.
const _wlPhotoCache = new Map();   // logId -> data URLs

function workLogPhotoCount(rec) {
    if (!rec) return 0;
    // Reports written before the split still carry their photos inline.
    // An empty array means the inline copy was cleared on migration, so fall
    // through to photoCount rather than reporting zero.
    if (Array.isArray(rec.photos) && rec.photos.length) return rec.photos.length;
    return Number(rec.photoCount) || 0;
}

// Inline (old shape) → cache → one getDoc. Rejects when offline and the
// document was never cached; callers surface that rather than spinning.
async function loadWorkLogPhotos(id) {
    const rec = workLogs.find(w => w.id === id);
    if (rec && Array.isArray(rec.photos) && rec.photos.length) return rec.photos.slice();
    if (_wlPhotoCache.has(id)) return _wlPhotoCache.get(id).slice();
    if (!window.cloud || !window.cloud.getWorkLogPhotos) return [];
    // 2.26.1: a report that counts photos but has no photo document gets them
    // back from Storage (see _recoverPhotos in firebase-init.js).
    const expect = workLogPhotoCount(rec);
    const photos = await window.cloud.getWorkLogPhotos(id, expect ? { recover: true, expect } : undefined);
    if (!photos.some(_isWaitingPh)) _wlPhotoCache.set(id, photos);
    return photos.slice();
}

// The stored list cut back into each paddock line's photos and the report's
// own. Counts that do not add up (never expected) leave every photo general.
function workLogPhotoSplit(rec, photos) {
    const list = Array.isArray(photos) ? photos : [];
    const jobs = rec && rec.place !== 'office' ? workLogJobs(rec) : [];
    const counts = jobs.map(j => Math.max(0, Math.floor(Number(j.photoCount) || 0)));
    const sum = counts.reduce((a, b) => a + b, 0);
    if (!sum || sum > list.length) return { jobs: jobs.map(() => []), general: list.slice() };
    let k = 0;
    const out = counts.map(c => { const part = list.slice(k, k + c); k += c; return part; });
    return { jobs: out, general: list.slice(k) };
}

// ---- Multiple units per report ----
// Reports used to carry one unit (unitId/unitName/sn). They now carry a list,
// and this reads either shape so existing rows keep working.
function workLogUnits(rec) {
    if (rec && Array.isArray(rec.units) && rec.units.length) return rec.units;
    if (rec && rec.unitId) return [{ id: rec.unitId, name: rec.unitName || '', sn: rec.sn || '' }];
    return [];
}

// 2.10.0: a report is a list of paddock lines — paddock, job type, units.
// Older reports had one paddock and one unit list; they read as one line.
function workLogJobs(rec) {
    if (rec && Array.isArray(rec.jobs) && rec.jobs.length) return rec.jobs;
    const units = workLogUnits(rec);
    if (rec && (rec.paddock || units.length)) return [{ paddock: rec.paddock || '', jobType: '', units }];
    return [];
}
function jobTypeChoices() { return masterListActive('jobType') ? masterLists.jobType.slice() : DEFAULT_JOB_TYPES.slice(); }
function workLogUnitName(u) {
    const live = liveUnitFor({ unitId: u.id, sn: u.sn });
    return live ? (live.name || '') : (u.name || u.sn || '');
}

// Display names, preferring the live unit record over the stored copy so a
// renamed unit reads correctly on old reports.
function workLogUnitNames(rec) {
    return workLogUnits(rec).map(u => {
        const live = liveUnitFor({ unitId: u.id, sn: u.sn });
        return live ? (live.name || '') : (u.name || '');
    }).filter(Boolean);
}

// ---- Report approval ----
// Three states, because two would leave a rejected report with nowhere to go:
// the person who filed it would never learn what to fix.
const APPROVAL_STATES = {
    draft:    { label: 'Draft',        tone: 'muted'   },
    pending:  { label: 'Pending',      tone: 'warning' },
    approved: { label: 'Approved',     tone: 'success' },
    revision: { label: 'Needs Revision', tone: 'danger'  }
};

// Reports written before approval existed carry no field; they have genuinely
// never been checked, so they read as pending rather than as approved.
function workLogApproval(w) {
    const a = w && w.approval;
    return APPROVAL_STATES[a] ? a : 'pending';
}

// ---- Submission workflow ----
// Draf → Kirim → Menunggu → Disetujui, or back to the author as Perlu Revisi.
// Only a draft or a record sent back can be changed: a pending record is
// with the checker (the author may withdraw it to a draft first), and an
// approved one stays as approved unless the checker reopens it with a
// revision request. The owner is exempt, as everywhere else. firestore.rules
// enforces the same transitions — these only decide what the screen offers.
function approvalOpen(rec) {
    const st = workLogApproval(rec);
    return st === 'draft' || st === 'revision';
}

function myUid() {
    return (currentUser && currentUser.uid) || '';
}

function isMyRecord(rec) {
    return !!(rec && rec.createdByUid && myUid() && rec.createdByUid === myUid());
}

// A draft has not been handed in: it does not count as a report filed, an
// hour worked or a day off — and it is nobody else's business yet.
function isSubmitted(rec) {
    return workLogApproval(rec) !== 'draft';
}

function visibleToMe(rec) {
    return isSubmitted(rec) || isOwner() || isMyRecord(rec) || !rec.createdByUid;
}

// `areas` names the grants behind a record kind: the daily report and leave
// use teamLog / teamLogApprove, heavy-equipment checks use inspection /
// inspectionApprove. Same flow, same rules, different people.
const TEAM_AREAS = { edit: 'teamLog', approve: 'teamLogApprove' };

// Daily Report at 'own': only this account's own reports and leave.
function ownTeamOnly(areas = TEAM_AREAS) {
    return !isOwner() && effectiveAccess(areas.edit) === 'own';
}

function canEditTeamRecord(rec, areas = TEAM_AREAS) {
    if (!hasAccess(areas.edit, 'edit')) return false;
    if (ownTeamOnly(areas) && !isMyRecord(rec)) return false;
    return isOwner() || approvalOpen(rec);
}

// Withdrawing belongs to whoever sent it. Records from before authors were
// recorded have no sender to match, so any editor may pull those back.
function canWithdrawTeamRecord(rec, areas = TEAM_AREAS) {
    if (!hasAccess(areas.edit, 'edit') || workLogApproval(rec) !== 'pending') return false;
    if (ownTeamOnly(areas)) return isMyRecord(rec);
    return isOwner() || !rec.createdByUid || isMyRecord(rec);
}

// Why the edit button is shut, in the words the person needs.
function lockedReason(rec, noun, areas = TEAM_AREAS) {
    if (ownTeamOnly(areas) && rec && !isMyRecord(rec)) return `This ${noun.toLowerCase()} belongs to someone else`;
    const st = workLogApproval(rec);
    if (st === 'pending') {
        return canWithdrawTeamRecord(rec, areas)
            ? `${noun} is pending approval — withdraw it first to change it`
            : `${noun} is pending approval and cannot be changed yet`;
    }
    if (st === 'approved') return `${noun} is already approved — ask a supervisor to reopen it with Request Revision`;
    return '';
}

function canApproveWorkLogs(areas = TEAM_AREAS) {
    return hasAccess(areas.approve, 'edit');
}

// Checking your own work is not a check. Blocked on the account that filed the
// report AND on the account that sent this version of it: an open record (a
// draft, or one sent back) may be changed by any editor, so the filer alone
// does not say whose words are waiting — someone holding both grants could
// otherwise rewrite a colleague's sent-back report, send it, and approve it.
// Not blocked on the team member it is about — an admin may legitimately file
// on someone else's behalf. Owners are exempt so a one-person setup is not
// deadlocked. firestore.rules holds the same line, and since v149 refuses a
// new record without its author — so a record with none is an old one, from
// before authors were recorded, and stays checkable as it always was.
//
// Returns why the signed-in account may not check `w`, or '' when it may.
function selfCheckBlock(w) {
    const me = myUid();
    if (!w || !me) return 'unknown';
    if (w.createdByUid && w.createdByUid === me) return 'filed';
    if (w.submittedByUid && w.submittedByUid === me) return 'sent';
    return '';
}

function canApproveThisLog(w, areas = TEAM_AREAS) {
    if (!canApproveWorkLogs(areas)) return false;
    if (isOwner()) return true;
    return !selfCheckBlock(w);
}

// The refusal in the words the person needs. `verb` is approve / review.
function selfCheckMessage(w, noun, verb) {
    const why = selfCheckBlock(w);
    if (why === 'unknown') return `You must be signed in to ${verb} this ${noun}`;
    if (why === 'sent') return `You submitted this ${noun} yourself — someone else must ${verb} it`;
    return `You filed this ${noun} yourself — someone else must ${verb} it`;
}

// Who sends a record for checking signs as its sender (firestore.rules checks
// it is the signed-in account). A draft has not been sent, so it keeps
// whatever an earlier round recorded.
function submittedByFor(existing, asDraft) {
    if (!asDraft) return myUid();
    return (existing && existing.submittedByUid) || '';
}

// ---- Paddock area ----
// Free text with suggestions gathered from what has already been entered, the
// same approach as company names.
function allPaddocks() {
    const seen = new Map();
    workLogs.forEach(w => {
        workLogJobs(w).forEach(j => {
            const p = ((j && j.paddock) || '').trim();
            if (p && !seen.has(p.toLowerCase())) seen.set(p.toLowerCase(), p);
        });
    });
    return [...seen.values()].sort((a, b) => a.localeCompare(b));
}

// The form lists active members only, but a record may belong to someone who
// has since left. Without their option the select silently falls back to
// "— Pilih anggota —", and the record cannot be saved at all.
function ensureMemberOption(selId, memberId) {
    const sel = document.getElementById(selId);
    if (!sel || !memberId) return;
    if (![...sel.options].some(o => o.value === memberId)) {
        const m = memberById(memberId);
        if (!m) return;
        const opt = document.createElement('option');
        opt.value = memberId;
        opt.textContent = `${m.name || '(unnamed)'} (inactive)`;
        sel.appendChild(opt);
    }
    sel.value = memberId;
}

function activeMembers() {
    return teamMembers.filter(m => m.active !== false);
}

// ---- Companies ----
// Free text on the member record with suggestions, rather than a fixed list:
// a third company can be added by typing it, without a code change.
const DEFAULT_COMPANIES = ['PT. Global Papua Abadi', 'PT. Murni Nusantara Mandiri'];
const NO_COMPANY = '(No company)';

function companyOf(m) {
    return canonicalCompany((m && m.company) || '');
}

// One spelling per company, whatever the case: "pt. global papua abadi" and
// "PT. Global Papua Abadi" split the recap, the shift grid and the filters
// into two companies, and filtering by one dropped the other's reports.
function canonicalCompany(raw) {
    const c = String(raw || '').trim().replace(/\s+/g, ' ');
    const k = c.toLowerCase();
    if (!k) return '';
    const d = DEFAULT_COMPANIES.find(x => x.toLowerCase() === k);
    if (d) return d;
    const m = teamMembers.find(x => String(x.company || '').trim().replace(/\s+/g, ' ').toLowerCase() === k);
    return m ? String(m.company).trim().replace(/\s+/g, ' ') : c;
}

// The two seeded names plus anything already typed, de-duplicated
// case-insensitively so "PT. Global" and "pt. global" do not split a group.
function allCompanies() {
    const seen = new Map();
    DEFAULT_COMPANIES.forEach(c => seen.set(c.toLowerCase(), c));
    teamMembers.forEach(m => {
        const c = companyOf(m);
        if (c && !seen.has(c.toLowerCase())) seen.set(c.toLowerCase(), c);
    });
    return [...seen.values()].sort((a, b) => a.localeCompare(b));
}

// Active members grouped by company, named companies first (alphabetical) and
// anyone without one collected at the end rather than silently hidden.
function membersByCompany() {
    const groups = new Map();
    activeMembers().forEach(m => {
        const key = companyOf(m) || NO_COMPANY;
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(m);
    });
    return [...groups.entries()].sort((a, b) => {
        if (a[0] === NO_COMPANY) return 1;
        if (b[0] === NO_COMPANY) return -1;
        return a[0].localeCompare(b[0]);
    });
}

// Company for a work log: the member's current one, falling back to the value
// stored on the record so rows survive a member being deleted or moved.
function companyOfRecord(rec) {
    const m = rec && rec.memberId ? memberById(rec.memberId) : null;
    return m ? companyOf(m) : canonicalCompany((rec && rec.company) || '');
}

function memberById(id) {
    return teamMembers.find(m => m.id === id) || null;
}

// Name for display: live member record first, then the name denormalized onto
// the record, so a deleted member still reads correctly in old rows.
function memberNameOf(rec) {
    const m = rec && rec.memberId ? memberById(rec.memberId) : null;
    return m ? m.name : ((rec && rec.memberName) || '(deleted member)');
}

// ---- Cloud snapshots ----
function applyCloudTeamMembersSnapshot(list) {
    _markLoaded('teamMembers');
    teamMembers = (list || []).slice().sort((a, b) =>
        (a.name || '').localeCompare(b.name || ''));
    // Company suggestions and the report filter are derived from the roster,
    // so they have to be rebuilt whenever it changes.
    if (currentView === 'team') { populateWorkLogFilters(); renderTeamView(); }
    const modal = document.getElementById('teamMembersModal');
    if (modal && modal.classList.contains('open')) renderTeamMembersList();
}

function applyCloudShiftsSnapshot(list) {
    _markLoaded('shifts');
    reportShiftOverwrites(list);
    teamShifts = list || [];
    if (currentView === 'team' && teamTab === 'shift') renderShiftGrid();
    scheduleDecisionRefresh();
}

function applyCloudWorkLogsSnapshot(list) {
    _markLoaded('workLogs');
    // 2.45.0: read through DailyCore.tidy like tickets and projects — one report with jobs [null]
    // or a map for a time used to stop the Team page for every manager and approver.
    const tidy = window.DailyCore && DailyCore.tidy ? r => DailyCore.tidy(r, DailyCore.SHAPES.workLog) : r => (r && typeof r === 'object' ? r : null);
    // Checks made on this device that the server does not have yet stay on top (pending-edits.js).
    workLogs = withPendingEdits('workLogs', (list || []).map(tidy).filter(Boolean)).sort((a, b) =>
        String(b.date || '').localeCompare(String(a.date || '')) ||
        ((b.createdAt || 0) - (a.createdAt || 0)));
    if (currentView === 'team') {
        populateWorkLogFilters();
        if (teamTab === 'worklog') renderWorkLogTable();
    }
    scheduleDecisionRefresh();
    migrateWorkLogPhotosIfNeeded();
    // An open report view follows its report (approved elsewhere, edited, deleted).
    const view = document.getElementById('wlDetailModal');
    if (view && view.classList.contains('open') && typeof showWorkLogDetail === 'function') {
        const id = view.dataset.id;
        const now = workLogs.find(x => x.id === id);
        if (!now) closeWorkLogDetail();
        else if ((now.updatedAt || 0) !== Number(view.dataset.seen || 0)) showWorkLogDetail(id);
    }
}

// One-shot migration: move photos that still sit inside a work log out to
// workLogPhotos/{id}. Same shape as applyLicenseDatesIfNeeded() above —
// owner only, guarded by a localStorage flag so it never runs twice.
//
// Order matters: the photo document is written FIRST and the inline copy is
// cleared only after that write is acknowledged. Interrupted halfway, the
// worst case is a report that has its photos in both places — which reads
// correctly either way — never one that has them in neither.
//
// Done now, while the feature is days old and the data is small. Every month
// this waits, the migration gets more expensive and the daily waste gets
// bigger.
let _wlPhotoMigrationRunning = false;
function migrateWorkLogPhotosIfNeeded() {
    if (_wlPhotoMigrationRunning) return;
    if (!isOwner || !isOwner()) return;
    if (localStorage.getItem(WL_PHOTOS_SPLIT_KEY) === '1') return;
    if (!window.cloud || !window.cloud.saveWorkLogPhotos) return;
    if (!Array.isArray(workLogs) || workLogs.length === 0) return;

    const pending = workLogs.filter(w => Array.isArray(w.photos) && w.photos.length);
    if (pending.length === 0) {
        localStorage.setItem(WL_PHOTOS_SPLIT_KEY, '1');
        return;
    }
    if (!navigator.onLine) return;   // retried on the next snapshot

    _wlPhotoMigrationRunning = true;
    console.log(`[wl-photos] moving photos out of ${pending.length} work logs...`);
    (async () => {
        let moved = 0;
        for (const w of pending) {
            const photos = w.photos.slice();
            await window.cloud.saveWorkLogPhotos(w.id, photos);
            _wlPhotoCache.set(w.id, photos);
            await window.cloud.saveWorkLog({ ...w, photos: [], photoCount: photos.length });
            moved++;
        }
        return moved;
    })().then(moved => {
        localStorage.setItem(WL_PHOTOS_SPLIT_KEY, '1');
        try {
            logEvent({
                action: 'migrate',
                unitName: '-',
                field: 'report photos',
                after: `${moved} report(s) moved to the workLogPhotos collection`
            });
        } catch (e) {}
        console.log(`[wl-photos] done — ${moved} work logs migrated`);
    }).catch(err => {
        // No flag set, so the next snapshot tries again from where it stopped.
        console.error('[wl-photos] migration failed:', err);
        if (err && err.code === 'permission-denied') showTeamRulesBanner();
    }).finally(() => {
        _wlPhotoMigrationRunning = false;
    });
}

function showTeamRulesBanner() {
    const slot = document.querySelector('.team-rules-slot');
    if (!slot || slot.querySelector('.category-rules-banner')) return;
    const banner = document.createElement('div');
    banner.className = 'category-rules-banner';
    banner.innerHTML = `
        <strong><i class="fas fa-triangle-exclamation"></i> Firestore rules are blocking Team data.</strong>
        <p>Your project's rules do not yet allow access to the <code>teamMembers</code>,
        <code>shifts</code> and <code>workLogs</code> collections. Republish the
        <code>firestore.rules</code> file from this repo in
        <em>Firebase Console → Firestore → Rules</em>, then reload the page.</p>`;
    slot.appendChild(banner);
}

// ---- View shell ----
// One map instead of the ternary that used to be here. That ternary read
// `tab === 'shift' ? canShift : canLog`, so anything that was not 'shift' fell
// through to canLog — correct by accident for two tabs, and silently wrong for
// the next one.
const TEAM_TABS = {
    shift:   { area: 'teamShift', panel: 'teamShiftPanel',   render: () => renderShiftGrid() },
    worklog: { area: 'teamLog',   panel: 'teamWorkLogPanel', render: () => renderWorkLogTable() },
    leave:   { area: 'teamLog',   panel: 'teamLeavePanel',   render: () => renderLeaveTable() }
};

function switchTeamTab(tab) {
    teamTab = TEAM_TABS[tab] ? tab : 'shift';
    renderTeamView();
}

function renderTeamView() {
    const canTab = key => {
        const t = TEAM_TABS[key];
        if (!t) return false;
        // An approver may hold teamLogApprove WITHOUT teamLog — the rules
        // support exactly that split. Without this the inbox sent them to
        // approve reports and requests on a tab they could not open.
        if (t.area === 'teamLog' && hasAccess('teamLogApprove', 'edit')) return true;
        return hasAccess(t.area, 'view');
    };
    const canMembers = hasAccess('teamMembers', 'view');
    const anyTab = Object.keys(TEAM_TABS).some(canTab);

    // Land on a tab the user can actually open — the page is reachable through
    // any one of the areas, so the stored tab may not be permitted.
    if (!canTab(teamTab)) {
        teamTab = Object.keys(TEAM_TABS).find(canTab) || teamTab;
    }

    // Scoped to this page. Kotak Keputusan and Gudang reuse the .team-tab
    // class for styling, and an unscoped sweep hid every one of their tabs the
    // moment anyone opened Tim — canTab() knows nothing about 'inbox' or
    // 'devices', so it answered false for all of them.
    document.querySelectorAll('#viewTeam .team-tab').forEach(btn => {
        const key = btn.dataset.tab;
        const allowed = canTab(key);
        btn.style.display = allowed ? '' : 'none';
        const on = allowed && key === teamTab;
        btn.classList.toggle('active', on);
        btn.setAttribute('aria-selected', on ? 'true' : 'false');
    });

    const membersBtn = document.getElementById('btnTeamMembers');
    if (membersBtn) membersBtn.style.display = canMembers ? '' : 'none';

    Object.entries(TEAM_TABS).forEach(([key, t]) => {
        const panel = document.getElementById(t.panel);
        if (panel) panel.style.display = (canTab(key) && key === teamTab) ? '' : 'none';
    });

    // Reachable via Daftar Anggota alone — no tab is permitted, so say so
    // instead of showing blank panels.
    const emptyPanel = document.getElementById('teamNoPanel');
    if (emptyPanel) emptyPanel.style.display = anyTab ? 'none' : '';

    // The page head's "Copy last week" belongs to the shift tab (f-theme CSS
    // reads this to show it only there).
    const view = document.getElementById('viewTeam');
    if (view) view.dataset.teamTab = anyTab && canTab(teamTab) ? teamTab : '';

    const active = TEAM_TABS[teamTab];
    if (active && canTab(teamTab)) active.render();
    updateMyTeamNotices();
}

// ---- Tab counts and today's tiles (design F) ----
// The Daily reports and Leave & sick tabs carry how many are waiting for
// approval — for whoever can approve them; the sender keeps the red
// "needs revision" count beside it. Four tiles above the week grid say how
// today looks. All counted from the records already loaded, nothing stored.
function renderTeamCounts() {
    const approver = canApproveWorkLogs();
    const pendingLogs = workLogs.filter(w => workLogApproval(w) === 'pending').length;
    const pendingLeave = leaveRequests.filter(r => workLogApproval(r) === 'pending').length;
    const pill = (id, n) => {
        const el = document.getElementById(id);
        if (!el) return;
        const show = approver && n > 0;
        el.innerHTML = show ? `${n > 99 ? '99+' : n}<span class="it-sr"> waiting for approval</span>` : '';
        el.style.display = show ? '' : 'none';
    };
    pill('wlTabPending', pendingLogs);
    pill('lvTabPending', pendingLeave);
    renderTeamKpis(pendingLogs);
}

function renderTeamKpis(pendingLogs) {
    const box = document.getElementById('teamKpis');
    if (!box) return;
    // Counted from the daily reports and leave: without that area, no tiles.
    const canLog = hasAccess('teamLog', 'view') || hasAccess('teamLogApprove', 'edit');
    box.style.display = canLog ? '' : 'none';
    if (!canLog) return;
    const set = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    const today = toISODate();
    const active = activeMembers();
    const away = membersOnLeave(today);
    const reported = new Set(workLogs
        .filter(w => w.date === today && w.memberId && isSubmitted(w)).map(w => w.memberId));

    // Reported today, out of who is on shift today. With no schedule for
    // today it falls back to everyone active and not away, the way the
    // Daily reports tab counts it.
    const onShift = active.filter(m => {
        const sh = shiftFor(m.id, today);
        return sh && sh !== 'libur' && !away.has(m.id);
    });
    const base = onShift.length ? onShift : active.filter(m => !away.has(m.id));
    set('teamKpiReported', base.filter(m => reported.has(m.id)).length);
    set('teamKpiReportedOf', onShift.length ? `of ${onShift.length} on shift` : `of ${base.length} active`);

    // Submitted reports dated this calendar week (Mon–Sun), as the weekly
    // summary counts them.
    const week = weekDates(startOfWeekISO(today));
    set('teamKpiHours', formatMinutes(workLogs
        .filter(w => week.includes(String(w.date || '')) && isSubmitted(w))
        .reduce((n, w) => n + workLogMinutes(w), 0)));
    set('teamKpiPending', pendingLogs);

    // Absent today: approved requests covering today, by kind ("1 sick").
    const absent = leaveRequests.filter(r => workLogApproval(r) === 'approved'
        && leaveCovers(r, today) && active.some(m => m.id === r.memberId));
    set('teamKpiAbsent', new Set(absent.map(r => r.memberId)).size);
    set('teamKpiAbsentOf', LEAVE_TYPES
        .map(t => ({ t, n: new Set(absent.filter(r => r.type === t.key).map(r => r.memberId)).size }))
        .filter(x => x.n).map(x => `${x.n} ${x.t.label.toLowerCase()}`).join(' · '));
}

__otPartLoaded('team');
