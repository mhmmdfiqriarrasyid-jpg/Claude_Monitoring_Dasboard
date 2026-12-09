/* ============================================================
   Tractor Monitoring Dashboard - Core Application
   ============================================================ */

// ---- State ----
let globalData = [];
let filteredData = [];
let charts = {};
let sortState = { key: null, asc: true };
let currentView = 'dashboard';
let selectedUnitIds = new Set();
let lastDeletedUnits = null;
let undoTimer = null;
let globalImplements = [];
let selectedImplementIds = new Set();
let globalDamages = [];
let selectedDamageIds = new Set();
let _dmgPhotoData = '';   // data URL of the photo for the damage modal currently open
// Set only when a photo is actually added or removed. saveDamage writes the
// photo document only then — so correcting a description never rewrites (or,
// worse, wipes) a photo that may not even have finished loading yet.
let _dmgPhotoDirty = false;
let _dmgPhotoLoading = false;
// The same three for the photo taken after the repair ("After"). The photo
// above is the "Before" one.
let _dmgAfterData = '';
let _dmgAfterDirty = false;
let _dmgAfterLoading = false;
// Bumped every time the damage form opens: a photo still being shrunk when
// the form was closed must not land in the next record's form.
let _dmgFormGen = 0;
let _dmgPhotoBusy = 0;     // photos being shrunk for the open form
let globalLicenseStock = [];
let selectedLicenseIds = new Set();

// ---- Breakdown reason modal state ----
let _pendingBreakdown = null;  // { unitId, fields, isInline, el }

// ---- Edit table sort state ----
let editSortState = { key: null, asc: true };

// ---- Cloud sync state ----
let cloudInitialized = false;
// Collections whose first cloud snapshot has arrived this session. A backup
// taken before that recorded them as genuinely empty.
const _loadedParts = new Set();
function _markLoaded(key) { _loadedParts.add(key); }
let cloudUnitsUnsub = null;
let cloudImplUnsub = null;
let cloudDamageUnsub = null;
let cloudLicenseUnsub = null;
let cloudUsersUnsub = null;
let cloudHistoryUnsub = null;
let cloudHistory = [];               // newest-first, mirrors Firestore `history`
let _historyFlushTimer = null;
const _historyPushQueue = [];
let cloudUserCategoriesUnsub = null;
let userCategories = [];             // [{ id, name, createdAt }] from Firestore
let _firstUserCategoriesSnapshot = true;
let cloudDamageComponentsUnsub = null;
let damageComponents = [];           // [{ id, name, unitField, createdAt }] from Firestore
let _firstDamageComponentsSnapshot = true;

// ---- Team operations (cloud-only, like userCategories/damageComponents) ----
// These three have no legacy local data to migrate, so Firestore is the single
// source of truth; its IndexedDB persistence covers offline reads.
let cloudTeamMembersUnsub = null;
let teamMembers = [];                // [{ id, name, jobTitle, active, createdAt }]
let cloudShiftsUnsub = null;
let teamShifts = [];                 // [{ id:`${date}_${memberId}`, date, memberId, shift }]
let cloudWorkLogsUnsub = null;
let workLogs = [];                   // [{ id, date, memberId, start, end, unitId, task, issue }]
let cloudLeaveUnsub = null;
let leaveRequests = [];              // [{ id, memberId, type, dateFrom, dateTo, days, reason, approval }]
// Heavy-equipment checks — see the PENGECEKAN ALAT BERAT section.
let inspectionPlans = [];            // [{ id, date, unitIds[], note, createdBy… }]
let inspections = [];                // [{ id, unitId, date, planId, results{}, notes{}, approval… }]
let cloudInspectionPlansUnsub = null;
let cloudMasterListsUnsub = null;
let cloudLicenseReqUnsub = null;
// Per implement type: { id, type, gps, display } — see LICENSE PURCHASE PLAN.
let licenseRequirements = [];
const LIC_PAID = ['SF-RTK', 'G5 Advance'];
const LIC_REQ_OPTIONS = { gps: ['', 'SF-1', 'SF-RTK'], display: ['', 'G5 Basic', 'G5 Advance'] };
let licenseTab = 'stock';
// Master lists (Site / Brand / Company). An empty list means "anything goes".
let masterLists = { site: [], brand: [], heavyBrand: [], company: [], damageType: [], jobType: [], implGroup: [], learnCategory: [], deviceType: [], uom: [], jobCategory: [], department: [], ticketCategory: [] };
const MASTER_KINDS = ['site', 'brand', 'heavyBrand', 'company', 'damageType', 'jobType', 'implGroup', 'learnCategory', 'deviceType', 'uom', 'jobCategory', 'department', 'ticketCategory'];
const MASTER_DEF = {
    site:    { label: 'Site',    plural: 'Sites',     edit: ['editUnits'],              view: ['editUnits'],
               hint: 'Used by every unit (both groups).' },
    brand:   { label: 'Implement Brand', plural: 'Implement Brands', edit: ['implements', 'editUnits'], view: ['implements', 'editUnits'],
               hint: 'Brands of agricultural implements, used by the Implements list (Type — Brand).' },
    heavyBrand: { label: 'Heavy Equipment Brand', plural: 'Heavy Equipment Brands', edit: ['editUnits'], view: ['editUnits'],
               hint: 'Brands of Heavy Equipment units (LiuGong, Komatsu, …).' },
    company: { label: 'Company', plural: 'Companies', edit: ['teamMembers'],            view: ['teamMembers'],
               hint: 'Used by team members, their shifts and reports.' },
    // v186: extra damage types next to the three built in ones. Unlike the
    // other lists it never restricts anything — it only adds choices.
    damageType: { label: 'Damage Type', plural: 'Damage Types', edit: ['damage'], view: ['damage'],
               hint: 'Extra types for damage records, next to Mechanical, Software and Device Precision.' },
    // 2.10.0: what was done on each paddock line of a Daily Report. Empty =
    // the four built-in types (DEFAULT_JOB_TYPES).
    // 2.10.7: which group an implement belongs to (Primary Tillage, …).
    implGroup: { label: 'Implement Group', plural: 'Implement Groups', edit: ['implements'], view: ['implements'],
               hint: 'Groups the implements are sorted into, chosen on each implement.' },
    // 2.12.0: Learning Center categories. Empty = the built-in five.
    learnCategory: { label: 'Learning Category', plural: 'Learning Categories', edit: ['learning'], view: ['learning'],
               hint: 'Categories of the Learning Center. While empty: Precision Agriculture, Heavy Equipment, Safety (K3), Dashboard How-to, General.' },
    // 2.12.3: Warehouse device categories (the device's "type" field). Empty =
    // free text with suggestions, as before.
    deviceType: { label: 'Device Category', plural: 'Device Categories', edit: ['warehouse'], view: ['warehouse'],
               hint: 'Categories of Warehouse devices (Basestation, Display, Handy Talky, …). While empty, any category can be typed.' },
    // 2.27.0: units of measure on Purchase Request items (pcs, set, liter, …).
    // Suggestions only — any unit can still be typed. Empty = the built-in nine.
    uom: { label: 'Item Unit', plural: 'Item Units', edit: ['purchase'], view: ['purchase'],
               hint: 'Units chosen for each Purchase Request item (pcs, set, liter, …). While empty: ' + 'pcs, set, unit, box, pack, roll, m, kg, liter' + '. Any other unit can still be typed.' },
    // 2.29.0: Projects & Jobs — what a job is, and the departments a project
    // is shared with. Empty = the built-in choices (OT_JOB_CATEGORIES, OT_DEPARTMENTS).
    ticketCategory: { label: 'Ticket Category', plural: 'Ticket Categories', edit: ['tickets'], view: ['tickets'],
               hint: 'What a ticket is about (GPS / RTK signal, Display, Radio / HT, …). While empty, the built-in list is used.' },
    jobCategory: { label: 'Job Category', plural: 'Job Categories', edit: ['projects'], view: ['projects'],
               hint: 'Kinds of jobs outside the Daily Report (Calibration, Implement install, Meeting, …). While empty, the built-in list is used.' },
    department: { label: 'Department', plural: 'Departments', edit: ['projects'], view: ['projects'],
               hint: 'Departments a project is shared with, and who asked for a job (Workshop, Agronomy, Procurement, …).' },
    jobType: { label: 'Job Type', plural: 'Job Types', edit: ['teamMembers'], view: ['teamMembers'],
               hint: 'Chosen for each paddock in a Daily Report. While the list is empty: Application, Tillage, Harvesting and Planting.' }
};
const DEFAULT_JOB_TYPES = ['Application', 'Tillage', 'Harvesting', 'Planting'];
let paddockLists = [];               // 2.10.0: [{ id, company, items: [{ pid, landuse, ha }] }]
let cloudPaddocksUnsub = null;
// Clean Up Values fields whose target must come from a master list.
const MERGE_MASTER_KIND = { site: 'site', implBrand: 'brand', brand: 'heavyBrand', company: 'company' };
// …and the other way: the Clean Up Values field that rewrites a list's records.
const MASTER_MERGE_FIELD = { site: 'site', heavyBrand: 'brand', company: 'company' };
let cloudInspectionsUnsub = null;

// ---- Warehouse (cloud-only, same pattern as the team collections) ----
let cloudDevicesUnsub = null;
let cloudVehiclesUnsub = null;
let cloudFuelUnsub = null;
let purchaseRequests = [];           // 2.9.0: purchase requests (cloud only)
let cloudPurchaseUnsub = null;
let cloudProjectsUnsub = null, cloudOtJobsUnsub = null;   // 2.29.0
let projects = [], otJobs = [];
let cloudTicketsUnsub = null, cloudTicketStaffUnsub = null, tickets = [], ticketStaff = [];   // 2.30.0
let warehouseDevices = [];           // serial-tracked devices
let cloudStockUnsub = null;
let stockLedger = [];                // IN/OUT rows for quantity-counted items
let suppressCloudWrites = false; // true while applying a cloud snapshot — prevents loops
let _cloudReadyFired = false;
let _localDataLoaded = false;
let _firstUnitsSnapshot = true;
let _firstImplSnapshot = true;
let _firstDamageSnapshot = true;
let _firstLicenseSnapshot = true;

// ---- Auth state ----
let currentUser = null;        // Firebase Auth user object
let currentUserDoc = null;     // Firestore profile doc { email, role, status, ... }
let allUsers = [];             // Mirror of users collection (owner only)
let customRoles = [];          // v175: owner-defined roles [{ id, name, access{}, csv }]
let cloudRolesUnsub = null;
let _rolesLoaded = false;
let authInitialized = false;

// ---- Constants ----
// Build marker, shown in the footer and the account menu. Bumped with the
// service worker's CACHE_NAME on every deploy, so "is this the new version?"
// is answerable by looking at the page instead of guessing at caches.
// MAJOR.MINOR.PATCH (from v186 = 2.8.0). PATCH: a small fix or tweak.
// MINOR: a new feature. MAJOR: a redesign or a change people must relearn.
// Bump it together with CACHE_NAME in service-worker.js.

// ---- Error log (2.19.0) ----
// Errors in this app's own code, on anyone's device, are written to
// clientErrors so they can be read in Admin → Error log and fixed without
// waiting for a screenshot. Extensions, third-party scripts and the same
// error twice are left out; at most 20 per page load.
const _errSeen = new Set();
const _errQueue = [];
let _errCount = 0;
function reportClientError(kind, message, stack, source) {
    try {
        const msg = String(message == null ? '' : message).slice(0, 500);
        if (!msg) return;
        const where = `${source || ''} ${stack || ''}`;
        if (/chrome-extension:|moz-extension:|safari-extension:|ResizeObserver loop|^Script error\.?$/.test(`${msg} ${where}`)) return;
        if (kind === 'error' && source && !/\/(script|firebase-init|service-worker|projects|tickets|bast|weeklyreport|calendar|models3d|models3d-viewer|tables|dailyCore)\.js|\/js\/[\w-]+\.js|\/vendor\//.test(source)) return;
        const key = `${msg}|${String(stack || '').split('\n')[1] || ''}`;
        if (_errSeen.has(key) || _errCount >= 20) return;
        _errSeen.add(key); _errCount++;
        const rec = {
            message: msg, stack: String(stack || '').slice(0, 2000), kind,
            view: typeof currentView === 'string' ? currentView : '', version: APP_VERSION,
            url: (location.pathname + location.search).slice(0, 200), ua: (navigator.userAgent || '').slice(0, 200),
            uid: (typeof currentUser !== 'undefined' && currentUser && currentUser.uid) || '',
            email: (typeof currentUser !== 'undefined' && currentUser && currentUser.email) || '',
            at: Date.now()
        };
        if (window.cloud && window.cloud.logClientError && rec.uid) window.cloud.logClientError(rec).catch(() => {});
        else if (_errQueue.length < 20) _errQueue.push(rec);
    } catch (_) { /* never let logging break the page */ }
}
// 2.51.7: how long each step of a sign-in took, so a slow one can be told
// apart (Firebase Auth, the profile read, the app opening) from the error log
// instead of guessing. Only slow sign-ins (over 15 s, or stopped by the 45 s
// limit) are reported. One that never got through is kept on this device and
// sent with the next sign-in that does.
const SIGNIN_TRACE_KEY = 'ot_signin_trace';
let _signinT0 = 0, _signinSteps = [];
function signinTraceStart() { _signinT0 = Date.now(); _signinSteps = []; signinMark('submit'); }
function signinMark(step) {
    if (!_signinT0) return;
    _signinSteps.push(`${step} ${((Date.now() - _signinT0) / 1000).toFixed(1)}s`);
}
function signinTraceText() {
    const c = navigator.connection || {};
    const net = [c.effectiveType, c.rtt != null ? `rtt ${c.rtt}ms` : '', navigator.onLine ? 'online' : 'offline'].filter(Boolean).join(', ');
    const cache = (window.cloud && window.cloud.cacheMode) || '?';
    const transport = (window.cloud && window.cloud.transport) || '?';
    return `Slow sign-in: ${_signinSteps.join(' → ')} | ${net} | cache ${cache} | ${transport}`;
}
// Stopped by the 45 s limit: keep it until a sign-in gets through.
function signinTraceStall() {
    if (!_signinT0) return;
    signinMark('45s-limit');
    try { localStorage.setItem(SIGNIN_TRACE_KEY, signinTraceText()); } catch (_) {}
}
function signinTraceEnd(step) {
    if (!_signinT0) return;
    signinMark(step);
    const slow = Date.now() - _signinT0 > 15000;
    if (slow) reportClientError('signin', signinTraceText(), '', '');
    _signinT0 = 0; _signinSteps = [];
}
// A stalled sign-in from an earlier visit: queue it; flushClientErrors sends
// it once someone is signed in.
try {
    const prev = localStorage.getItem(SIGNIN_TRACE_KEY);
    if (prev) { localStorage.removeItem(SIGNIN_TRACE_KEY); reportClientError('signin', prev, '', ''); }
} catch (_) { /* private mode */ }

function flushClientErrors() {
    if (!window.cloud || !window.cloud.logClientError || typeof currentUser === 'undefined' || !currentUser) return;
    _errQueue.splice(0).forEach(r => window.cloud.logClientError({ ...r, uid: currentUser.uid, email: currentUser.email || '' }).catch(() => {}));
}
window.addEventListener('error', e => reportClientError('error', e.message, e.error && e.error.stack, e.filename));
window.addEventListener('unhandledrejection', e => {
    const r = e.reason;
    reportClientError('promise', (r && (r.code ? `${r.code}: ${r.message}` : r.message)) || String(r), r && r.stack, '');
});

const STORAGE_KEY = 'tractorUnits';
const IMPLEMENTS_STORAGE_KEY = 'tractorImplements';
const DAMAGE_STORAGE_KEY = 'tractorDamageRecords';
const DAMAGE_TYPES = ['Mekanis', 'Software', 'Device Precision'];
// Display-only names; the stored damageType values above never change.
const DAMAGE_TYPE_LABEL = { Mekanis: 'Mechanical', Lainnya: 'Other' };
function damageTypeLabel(t) { return DAMAGE_TYPE_LABEL[t] || t || ''; }
// Built-in components seeded into the manageable list. `unitField` links a
// component to the unit status column it controls; custom components added
// later have no field, so they flip the whole unit's status instead.
const DAMAGE_COMPONENTS_SEED_KEY = 'tractorDamageComponentsSeeded_v1';
const DEFAULT_DAMAGE_COMPONENTS = [
    { name: 'GPS', unitField: 'gps' },
    { name: 'Display', unitField: 'display' },
    { name: 'JDLink', unitField: 'jdlink' },
    { name: 'Steering Sensor', unitField: 'steering' }
];
// Fallback map for the built-ins (used when the cloud list hasn't loaded yet).
const DAMAGE_COMPONENT_FIELD = { 'GPS': 'gps', 'Display': 'display', 'Steering Sensor': 'steering', 'JDLink': 'jdlink' };

// Which unit status field (if any) a component name controls.
function componentUnitField(name) {
    if (!name) return null;
    const c = damageComponents.find(x => (x.name || '').toLowerCase() === name.toLowerCase());
    if (c) return c.unitField || null;
    return DAMAGE_COMPONENT_FIELD[name] || null;
}
// Matched to WORKLOG_PHOTO_OPTS. The old budget was 1280px / 900KB — 1.5x the
// pixels and 4.5x the bytes of a work-log photo, for no reason anyone recorded,
// and with no cap on how many records could carry one. A field photo of a
// broken part is legible at 1024px, and every byte here used to be re-read by
// every device on every app open.
const DAMAGE_PHOTO_MAX_DIM = 1024;     // longest-side px after resize
const DAMAGE_PHOTO_QUALITY = 0.7;      // initial JPEG quality
const DAMAGE_PHOTO_MAX_BYTES = 200 * 1024;
const DAMAGE_PHOTOS_SPLIT_KEY = 'tractorDamagePhotosSplit';
const LICENSE_STORAGE_KEY = 'tractorLicenseStock';
const LICENSE_TYPE_DEFAULTS = ['SF-RTK', 'SF-1', 'G5 Basic', 'G5 Advance'];
const LICENSE_LOW_STOCK_THRESHOLD = 5; // "sisa" at or below this → dashboard warning
const PENDING_CHANGES_KEY = 'tractorPendingChanges';
const AUDIT_LOG_KEY = 'tractorAuditLog';
const AUDIT_LOG_MAX = 500;
const BACKUP_RING_KEY = 'tractorUnits_autobackup';
const BACKUP_RING_SIZE = 3;
const WL_PHOTOS_SPLIT_KEY = 'tractorWorkLogPhotosSplit';
const LICENSE_DATES_KEY = 'tractorLicenseDatesApplied_v2';
const USER_CATEGORIES_SEED_KEY = 'tractorUserCategoriesSeeded_v1';
const DEFAULT_USER_CATEGORIES = [
    'Land Development',
    'Maintenance and Fertilization',
    'Planting'
];

// One-shot import: license start dates supplied by the owner (serial number → start date).
// Expiration is auto-computed as +1 year. Only applied to units that currently
// have no licenseStartDate — manual edits are preserved.
const LICENSE_DATES_MAP = {
    'IT8C570HKST250056': '2025-08-04',
    '1YR6I50BASU540056': '2025-10-30',
    '1YR6I50BCSU540035': '2026-02-14',
    '1YR6I50BCSU540083': '2025-09-12',
    '1YR6I50BCSU540068': '2025-11-08',
    'IBM7230CVS3001122': '2025-09-14',
    'IBM7230CJS3001134': '2025-09-16',
    'IBM7230CCS3001132': '2025-09-23',
    'IBM7230CCS3001026': '2026-01-03',
    'IBM7230CCS3001047': '2026-01-31',
    'IBM7230CLS3001141': '2026-01-31',
    'IBM7230CHS3001125': '2025-09-19',
    'IBM7230CJS3001139': '2025-09-16',
    'IBM7230CLS3001150': '2026-01-01',
    'IBM7230CLS3001117': '2025-09-12',
    'IBM7230CAS3001137': '2025-09-12',
    'IBM7230CLS3001118': '2025-09-12',
    'IBM7230CCS3001143': '2025-09-13',
    'IBM7230CLS3001149': '2025-09-12',
    'IBM7230CLS3001136': '2025-09-12',
    'IBM7230CTS3001128': '2025-09-24',
    'IBM7230CCS3001080': '2025-09-13',
    'IBM7230CLS3001050': '2026-01-31',
    'IBM7230CCS3001045': '2025-09-17',
    'IBM7230CCS3001065': '2025-09-17',
    'IBM7230CCS3001077': '2025-09-13',
    'IBM7230CCS3001083': '2025-09-24',
    'IBM7230CCS3001063': '2026-01-05',
    'IBM7230CJS3001098': '2025-09-23',
    'IBM7230CCS3001094': '2025-09-11',
    'IBM7230CAS3001090': '2025-09-13',
    'IBM7230CPS3001101': '2025-09-13',
    'IBM7230CLS3001088': '2025-09-16',
    'IBM7230CCS3001102': '2025-09-13',
    'IBM7230CCS3001035': '2025-09-16',
    'IBM7230CCS3001108': '2025-09-13',
    'IBM7230CCS3001112': '2025-09-14',
    'IBM7230CLS3001110': '2025-09-16',
    'IBM7230CJS3001036': '2025-09-24',
    'IBM7230CCS3001057': '2025-09-18',
    'IBM7230CCS3001028': '2025-11-17',
    'IBM7230CCS3001071': '2025-09-14',
    'IBM7230CCS3001068': '2025-07-30',
    'IBM7230CHS3001110': '2025-09-14',
    'IBM7230CCS3001066': '2025-09-11',
    'IBM7230CCS3001075': '2025-09-15',
    'IBM7230CJS3001073': '2025-09-30',
    'IBM7230CCS3001073': '2025-09-23',
    'IBM7230CJS3001053': '2025-09-25',
    'IBM7230CCS3001051': '2025-09-08',
    'IBM7230CCS3001034': '2025-09-12',
    'IBM7230CVS3001069': '2025-09-13',
    'IBM7230CVS3001082': '2025-09-30',
    'IBM7230CVS3001072': '2025-09-12',
    'IBM7230CVS3001074': '2025-09-16',
    'IBM7230CCS3001060': '2025-09-16',
    'IFW8310DLSA260677': '2025-09-23',
    'IFW8310DCSA260876': '2025-09-23',
    'IFW8310DLSA260881': '2026-02-01',
    'IFW8310DLSA260853': '2025-07-26',
    'IFW8310DESA260910': '2025-07-26',
    'IFW8310DESA260912': '2025-07-26',
    'IFW8310DPSA261028': '2025-07-26',
    'IFW8310DPSA261036': '2025-07-26',
    'IFW8310DESB261152': '2025-10-03',
    'IFW8310DPSB260929': '2026-02-01',
    'IFW8310DESB261222': '2026-02-01',
    'IFW8310DPSB260963': '2025-09-18',
    'IFW8310DASB260937': '2025-09-26',
    'IFW8310DPSB261126': '2026-01-31',
    'IFW8310DPSB261205': '2025-09-26',
    'IBM7230CTS3001114': '2025-09-12',
    'IFW8310DHSB261010': '2025-10-03',
    'IFW8310DPSB260946': '2025-09-23',
    'IFW8310DPSB260905': '2025-09-17',
    'IFW8310DCSB261105': '2025-09-17',
    'IFW8310DVSB261096': '2025-09-24',
    'IBM7230CJS3001095': '2025-09-14',
    'INV4025MJS0250247': '2025-09-19',
    'INV4025MPS0250245': '2025-10-10',
    'INV4025MKS0250246': '2025-09-05',
    'INV4025MKS0250249': '2025-10-30',
    'INV4025MVS0250233': '2025-09-20'
};
const COMPONENT_KEYS = ['display', 'gps', 'steering', 'jdlink'];
const COMPONENT_LABELS = { display: 'Display', gps: 'GPS', steering: 'Steering', jdlink: 'JDLink' };
// Chart.js and SVG stroke attributes need a resolved colour string, not a
// var() reference, so read the palette token at draw time. This keeps charts
// in step with style.css instead of drifting into a second, stale palette.
function themeColor(name, fallback) {
    try {
        const v = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
        if (v) return v;
    } catch (e) { /* pre-render / no document */ }
    return fallback;
}
// Keyed to --color-* in style.css; the fallbacks mirror those token values.
const COMPONENT_COLORS = {
    get display()  { return themeColor('--color-display', '#BC8A2E'); },
    get gps()      { return themeColor('--color-gps', '#5A7DA0'); },
    get steering() { return themeColor('--color-steering', '#4F7B58'); },
    get jdlink()   { return themeColor('--color-jdlink', '#403E3A'); },
    get cameraAi()      { return themeColor('--color-camera-ai', '#6E5A8A'); },
    get telematicBox()  { return themeColor('--color-telematic-box', '#3E6F73'); },
    get switchLimiter() { return themeColor('--color-switch-limiter', '#8A5A3C'); },
    get rotaryLamp()    { return themeColor('--color-rotary-lamp', '#A07A2A'); }
};
// Nothing iterates COMPONENT_LABELS; it is a lookup (saveInlineEdit's toast).
// COMPONENT_KEYS stays tractor-only on purpose: renderComponentHealth reads it
// to draw the John Deere rings, and must not grow heavy rings by accident.
Object.assign(COMPONENT_LABELS, {
    cameraAi: 'Camera AI', telematicBox: 'Telematic Box',
    switchLimiter: 'Switch Limiter', rotaryLamp: 'Rotary Lamp'
});

// ============================================================
// UNIT GROUPS — agricultural equipment and heavy equipment
// ------------------------------------------------------------
// Every unit belongs to one group. The original 190 documents had no
// `unitGroup` field: a missing value reads as 'tractor', so no document changes
// meaning. Since v167 every unit and damage record carries the field — new
// ones are stamped when written, older ones by the owner's "Store unit
// groups" on the Users page — because accounts limited to one group can only
// read records the server can see the group of. It never changes afterwards.
//
// Each group owns its own monitored components and its own extra fields. The
// app used to assume every unit had Display/GPS/Steering/JDLink and SF/G5
// licences; a heavy unit read through that assumption looked like four broken
// components, and editing one wrote 'Breakdown' into all four. Anything that
// used to hard-code those four now asks the unit's group instead.
//
// The internal key stays 'tractor' (nothing stores it yet, and it matches the
// existing storage names); the LABEL is what people see. The group actually
// holds tractors, CH570 cane harvesters and sprayers.
// ============================================================
const TRACTOR_ONLY_FIELDS = ['implement', 'display', 'gps', 'steering', 'jdlink',
    'gpsLicense', 'licenseDisplay', 'gpsLicenseStartDate', 'gpsLicenseEndDate',
    'displayLicenseStartDate', 'displayLicenseEndDate', 'licenseStartDate', 'licenseEndDate',
    'gpsLicenseExpiredAt', 'displayLicenseExpiredAt'];
const HEAVY_COMPONENT_KEYS = ['cameraAi', 'telematicBox', 'switchLimiter', 'rotaryLamp'];
const HEAVY_ONLY_FIELDS = ['brand', 'machineType', 'assetCode', 'workTool', ...HEAVY_COMPONENT_KEYS];
const UNIT_GROUPS = {
    tractor: {
        key: 'tractor', label: 'Agricultural Equipment', shortLabel: 'Agricultural', icon: 'fa-tractor',
        hasLicences: true, csvPrefix: 'tractor_monitoring', onlyFields: TRACTOR_ONLY_FIELDS,
        components: COMPONENT_KEYS.map(k => ({ key: k, label: COMPONENT_LABELS[k],
                                               badge: 'badge-' + COMPONENT_LABELS[k].toLowerCase() }))
    },
    heavy: {
        key: 'heavy', label: 'Heavy Equipment', shortLabel: 'Heavy', icon: 'fa-person-digging',
        hasLicences: false, csvPrefix: 'alat_berat_monitoring', onlyFields: HEAVY_ONLY_FIELDS,
        components: [
            { key: 'cameraAi',      label: 'Camera AI',      badge: 'badge-camera-ai' },
            { key: 'telematicBox',  label: 'Telematic Box',  badge: 'badge-telematic-box' },
            { key: 'switchLimiter', label: 'Switch Limiter', badge: 'badge-switch-limiter' },
            { key: 'rotaryLamp',    label: 'Rotary Lamp',    badge: 'badge-rotary-lamp' }
        ]
    }
};
const UNIT_GROUP_KEYS = ['tractor', 'heavy'];
const DASH_GROUP_KEYS = ['tractor', 'heavy', 'all'];
const HEAVY_MACHINE_TYPES = ['Excavator', 'Bulldozer', 'Motor Grader', 'Wheel Loader'];
const HEAVY_WORK_TOOLS = ['Bucket', 'Ripper', 'Blade', 'Breaker', 'Root Plough', 'Root Rake'];
const HEAVY_CSV_UPDATABLE_FIELDS = ['name', 'brand', 'model', 'machineType', 'assetCode', 'workTool', 'status',
    ...HEAVY_COMPONENT_KEYS, 'site', 'yearReceived', 'userCategory', 'remarks', 'breakdownReason'];
// "Alat Kerja", never "Attachment": units already have an "Attachments" file
// column, and the two side by side read as the same thing.
const UNIT_FIELD_LABELS = { brand: 'Brand', machineType: 'Machine Type', assetCode: 'Asset Code', workTool: 'Work Tool' };

function normalizeGroupKey(raw) {
    const v = String(raw == null ? '' : raw).trim().toLowerCase().replace(/\s+/g, ' ');
    if (!v) return '';
    for (const k of UNIT_GROUP_KEYS) {
        const g = UNIT_GROUPS[k];
        if (v === k || v === g.label.toLowerCase() || v === g.shortLabel.toLowerCase()) return k;
    }
    if (['traktor', 'pertanian', 'agricultural', 'agricultural tractor'].includes(v)) return 'tractor';
    if (['alat berat', 'heavy equipment'].includes(v)) return 'heavy';
    return null;
}
function unitGroupOf(u)  { return normalizeGroupKey(u && u.unitGroup) || 'tractor'; }
// The group to store on a unit: a readable value in its canonical spelling, a
// missing one as Agricultural (what it has always meant). An unreadable value
// is left as it is — Data Check asks a person.
function storedUnitGroup(u) {
    const k = normalizeGroupKey(u && u.unitGroup);
    return k === null ? u.unitGroup : (k || 'tractor');
}
// The group to stamp on a damage record: its live unit's, else what it carries.
function damageGroupStamp(d) {
    const u = liveUnitFor(d);
    if (u) return hasUnreadableGroup(u) ? '' : unitGroupOf(u);
    return d && d.unitGroup === 'heavy' ? 'heavy' : 'tractor';
}
// A group value that is set but means nothing to this version — a hand-edited
// backup ('Heavy Equip'), or a group a newer version added. Such a unit READS
// as tractor, but nobody knows that it is one, so nothing may write either
// group's own fields to it until a person says which group it belongs to.
function hasUnreadableGroup(u) {
    return !!u && !sameStoredValue(u.unitGroup, '') && normalizeGroupKey(u.unitGroup) === null;
}
function isHeavy(u)      { return !!u && unitGroupOf(u) === 'heavy'; }
function groupDef(k)     { return UNIT_GROUPS[k] || UNIT_GROUPS.tractor; }
function otherGroup(k)   { return UNIT_GROUPS[k === 'heavy' ? 'tractor' : 'heavy']; }
function hasHeavyUnits(list)   { return (list || globalData).some(isHeavy); }
function hasTractorUnits(list) { return (list || globalData).some(u => !isHeavy(u)); }
// Always a NEW array. sortTable sorts filteredData in place, so filteredData
// must never be the same array as globalData.
function unitsOfGroup(list, sel) {
    return sel === 'all' ? list.slice() : list.filter(u => unitGroupOf(u) === sel);
}
function groupsInScope(sel) { return sel === 'all' ? ['tractor', 'heavy'] : [sel]; }
function fieldAllowedForGroup(field, g) { return !otherGroup(g).onlyFields.includes(field); }
// Fields of the OTHER group that carry a value — e.g. an excavator saved from
// a stale v108 tab with gps:'Breakdown'. Periksa Data reports and clears them.
function strayGroupFields(u) {
    const g = unitGroupOf(u);
    return otherGroup(g).onlyFields
        .filter(f => !sameStoredValue(u[f], ''))
        .map(f => ({ field: f, value: u[f] }));
}
function heavyComponentField(name) {
    if (!name) return null;
    const n = String(name).trim().toLowerCase();
    const c = UNIT_GROUPS.heavy.components.find(x => x.label.toLowerCase() === n);
    return c ? c.key : null;
}
function tractorComponentOffered(name) {
    const list = (typeof damageComponents !== 'undefined' && damageComponents.length)
        ? damageComponents : DEFAULT_DAMAGE_COMPONENTS;
    const n = String(name || '').toLowerCase();
    return list.some(c => (c.name || '').toLowerCase() === n);
}
// A damage component that belongs to the other group than the unit's.
function componentGroupConflict(name, unit) {
    if (!name || !unit) return false;
    if (isHeavy(unit)) return !heavyComponentField(name) && !!componentUnitField(name);
    return !!heavyComponentField(name) && !tractorComponentOffered(name);
}
function issueBadgeClass(label) {
    if (label === 'Unit') return 'badge-unit';
    for (const k of UNIT_GROUP_KEYS) {
        const c = UNIT_GROUPS[k].components.find(x => x.label === label);
        if (c) return c.badge;
    }
    return 'badge-' + String(label).toLowerCase();
}
function readPref(key, allowed, dflt) {
    try { const v = localStorage.getItem(key); return allowed.includes(v) ? v : dflt; }
    catch (_) { return dflt; }
}
function writePref(key, v) { try { localStorage.setItem(key, v); } catch (_) {} }

// Declared after the consts above on purpose: placing these in the state block
// at the top of the file would read UNIT_GROUP_KEYS in its temporal dead zone
// and stop the whole script. Preferences are loaded by loadUnitGroupPrefs(),
// the first thing setupEventListeners() does.
let editUnitsGroup = 'tractor';   // Edit Units tab asked for (saved or clicked)
let _editGroupPicked = false;     // a click this session beats the zero-heavy fallback
let dashGroupPref = 'tractor';    // dashboard scope asked for
let _editHeadGroup = 'tractor';
let _detailHeadGroup = 'tractor';
const EDIT_HEADS = { tractor: '' };
const DETAIL_HEADS = { tractor: '' };
const csvExplicitGroup = new WeakSet();
// Rows whose group came from the FILE's columns (Camera AI… vs Display/GPS…)
// rather than a Unit Group cell. Just as binding for an update: a sheet of
// excavator columns never rewrites a tractor that happens to share its SN.
const csvInferredGroup = new WeakSet();

function loadUnitGroupPrefs() {
    editUnitsGroup = readPref('editUnitsGroup', UNIT_GROUP_KEYS, 'tractor');
    dashGroupPref = readPref('dashUnitGroup', DASH_GROUP_KEYS, 'tractor');
    // Captured from the static markup before anything renders, so the tractor
    // header is byte-for-byte today's.
    const eh = document.querySelector('#editTable thead');
    const dh = document.querySelector('#detailTable thead');
    if (eh && !EDIT_HEADS.tractor) EDIT_HEADS.tractor = eh.innerHTML;
    if (dh && !DETAIL_HEADS.tractor) DETAIL_HEADS.tractor = dh.innerHTML;
}
// While no heavy unit exists, everything opens exactly as it does today,
// whatever preference a device saved.
function effectiveEditGroup() {
    const sc = effectiveUnitScope();
    if (sc === 'tractor' || sc === 'heavy') return sc;
    if (editUnitsGroup === 'heavy' && !_editGroupPicked && !hasHeavyUnits()) return 'tractor';
    // A fleet of heavy units only opens on them, like the dashboard does,
    // rather than on an empty Agricultural tab — unless that tab was chosen.
    if (editUnitsGroup === 'tractor' && !_editGroupPicked && hasHeavyUnits() && !hasTractorUnits()) return 'heavy';
    return editUnitsGroup;
}
function effectiveDashGroup() {
    const sc = effectiveUnitScope();
    if (sc === 'tractor' || sc === 'heavy') return sc;
    if (!hasHeavyUnits()) return 'tractor';
    if (!hasTractorUnits()) return 'heavy';
    return dashGroupPref;
}
function scopeDashUnits(list) { return unitsOfGroup(list || globalData, effectiveDashGroup()); }

// ---- The data a limited account may see (unit-group limit, v165) ----
// For an account limited to one group, globalData and globalDamages hold only
// that group; every screen reads those two lists, so all of them follow. The
// lists as they arrived are kept aside — never shown, never saved on the
// device — so "outside your access" can be told from "not found". An
// unlimited account keeps today's arrays exactly as they arrive.
let _fleetUnitsAll = null, _fleetDamagesAll = null;
let _appliedScope = 'all';
function applyUnitScopeToData(fresh) {
    fresh = fresh || {};
    const sc = effectiveUnitScope();
    if (sc === 'all') {
        if (fresh.units) globalData = fresh.units;
        else if (_fleetUnitsAll) globalData = _fleetUnitsAll;
        if (fresh.damages) globalDamages = fresh.damages;
        else if (_fleetDamagesAll) globalDamages = _fleetDamagesAll;
        _fleetUnitsAll = _fleetDamagesAll = null;
        return;
    }
    if (fresh.units) _fleetUnitsAll = fresh.units; else if (!_fleetUnitsAll) _fleetUnitsAll = globalData;
    if (fresh.damages) _fleetDamagesAll = fresh.damages; else if (!_fleetDamagesAll) _fleetDamagesAll = globalDamages;
    const inScope = u => !hasUnreadableGroup(u) && unitGroupOf(u) === sc;
    globalData = _fleetUnitsAll.filter(inScope);
    const byId = new Map(_fleetUnitsAll.map(u => [u.id, u]));
    const bySn = new Map(_fleetUnitsAll.filter(u => u.sn).map(u => [String(u.sn).toLowerCase(), u]));
    // A record follows its live unit (by id, then SN), as damageGroupOfRecord
    // does; one whose unit is gone keeps the group it was stamped with.
    globalDamages = _fleetDamagesAll.filter(d => {
        const u = (d.unitId && byId.get(d.unitId)) || (d.sn && bySn.get(String(d.sn).toLowerCase()));
        if (u) return inScope(u);
        return (d.unitGroup === 'heavy' ? 'heavy' : 'tractor') === sc;
    });
}
// What a limited account asks the server for: its group only (the rules
// refuse anything wider). null = everything, for an unlimited account.
function scopeQueryGroup() {
    const sc = effectiveUnitScope();
    return sc === 'all' ? null : sc;
}
function scopeHistoryGroups() {
    const sc = effectiveUnitScope();
    return sc === 'all' ? null : [sc, 'shared'];
}
// Is this unit id one the account cannot see? The server sends a limited
// account its own group only, so for it any unit not on its list may be the
// other group's (or gone — it cannot tell); for an unlimited account a unit
// not on the list is gone.
function unitOutsideScope(id) {
    if (!isUnitScoped()) return false;
    return !globalData.some(u => u.id === id);
}
// The account's limit changed (sign-in, or the owner changed it live): apply
// it to what is loaded and redraw. Returns true when it changed.
function applyScopeChange() {
    const sc = effectiveUnitScope();
    if (sc === 'all') delete document.body.dataset.unitScope; else document.body.dataset.unitScope = sc;
    // A limited state always holds the lists as they arrived (_fleetUnitsAll);
    // without them the loaded lists are unfiltered and must be filtered again.
    if (sc === _appliedScope && (sc === 'all' || _fleetUnitsAll)) return false;
    const wasLimited = _appliedScope !== 'all';
    _appliedScope = sc;
    if (sc === 'all' && wasLimited) {
        // Back to everything: the lists the limited session received from the
        // cloud, or else this device's own copy (a limited session never wrote
        // to it) until the subscriptions bring the rest. Nothing writes units
        // from that device copy before fresh cloud data has arrived.
        // The limited session's lists came from the server for one group only
        // (v167): the whole fleet is this device's own copy until the new
        // subscriptions deliver, and nothing writes units from it before then.
        _fleetUnitsAll = _fleetDamagesAll = null;
        loadFromStorage(); _unitsFromDeviceOnly = true;
        loadDamages(); loadImplements(); loadLicenseStock();
        // The limited session pinned the groups without saving them: go back
        // to this device's own choices.
        loadUnitGroupPrefs();
        _editGroupPicked = false;
        setDamageGroup('');
    } else {
        applyUnitScopeToData();
        if (!unitScopeAllows('tractor')) { globalImplements = []; globalLicenseStock = []; licenseRequirements = []; }
        if (!unitScopeAllows('heavy')) { inspections = []; inspectionPlans = []; }
    }
    if (sc === 'tractor' || sc === 'heavy') { dashGroupPref = sc; editUnitsGroup = sc; damageGroup = sc; }
    else if (sc !== 'all') damageGroup = '';
    const sel = document.getElementById('damageGroupFilter');
    if (sel && sel.value !== damageGroup) sel.value = damageGroup;
    return true;
}
// Set when the unit list came from this device's copy at a change of account
// limit, before any cloud snapshot: no automatic unit write may run from it.
let _unitsFromDeviceOnly = false;

// Which history rows a limited account may read: rows about a unit (or its
// damage) of its own group, and rows that are not about a unit group at all
// (team, warehouse, users…). Implement and licence rows are agricultural,
// inspection rows heavy equipment.
const NEUTRAL_HISTORY_TAGS = new Set(['User', 'Team', 'Leave', 'Daily Report', 'Vehicle', 'Inventory', 'Restore', 'Master']);
// The group a history row belongs to, stored on it so the server can let a
// limited account read only its own: 'tractor' / 'heavy', 'shared' for rows
// not about a unit group, '' when unknown (readable by unlimited accounts only).
function historyGroupOf(e) {
    const name = String((e && e.unitName) || '');
    const m = name.match(/^\[([A-Za-z ]+)\]/);
    const tag = m ? m[1] : '';
    const all = _fleetUnitsAll || globalData;
    const u = e && e.unitId ? all.find(x => x.id === e.unitId) : null;
    if (u) return hasUnreadableGroup(u) ? '' : unitGroupOf(u);
    if (tag === 'Implement' || tag === 'License') return 'tractor';
    if (tag === 'Inspection') return 'heavy';
    if (tag === 'Master' || tag === 'Restore') {
        const what = name.slice(m[0].length).trim();
        const k = Object.keys(MASTER_GROUP).find(x => MASTER_DEF[x] && MASTER_DEF[x].plural === what);
        if (k) return MASTER_GROUP[k];
    }
    return NEUTRAL_HISTORY_TAGS.has(tag) ? 'shared' : '';
}
function historyRowInScope(e) {
    const sc = effectiveUnitScope();
    if (sc === 'all') return true;
    const name = String((e && e.unitName) || '');
    const m = name.match(/^\[([A-Za-z ]+)\]/);
    const tag = m ? m[1] : '';
    // A row about a unit (or its damage) goes by that unit's group — whatever
    // its name looks like ("[BU] EX-9" is a unit, not a module).
    const all = _fleetUnitsAll || globalData;
    const u = e && e.unitId ? all.find(x => x.id === e.unitId) : null;
    if (u) return !hasUnreadableGroup(u) && unitGroupOf(u) === sc;
    if (tag === 'Implement' || tag === 'License') return sc === 'tractor';
    if (tag === 'Inspection') return sc === 'heavy';
    // The two brand lists belong to one group each.
    if (tag === 'Master' || tag === 'Restore') {
        const what = name.slice(m[0].length).trim();
        const k = Object.keys(MASTER_GROUP).find(x => MASTER_DEF[x] && MASTER_DEF[x].plural === what);
        if (k) return unitScopeAllows(MASTER_GROUP[k]);
    }
    return NEUTRAL_HISTORY_TAGS.has(tag);
}
// Names the tab explicitly once both groups exist: a bare 'editUnits' lands on
// whichever tab was open last, which may not hold the unit at all. With no
// heavy units there is one tab, and the link stays exactly what it was.
function unitEditTarget(u) {
    if (isHeavy(u)) return 'editUnits:heavy';
    return hasHeavyUnits() ? 'editUnits:tractor' : 'editUnits';
}
// Same for the dashboard: the scope that actually shows these units.
function dashTargetFor(units) {
    if (!hasHeavyUnits() || !hasTractorUnits()) return 'dashboard';
    const heavy = units.some(isHeavy), tractor = units.some(u => !isHeavy(u));
    return heavy && tractor ? 'dashboard:all' : heavy ? 'dashboard:heavy' : 'dashboard:tractor';
}

// ---- Chart.js Global Config (HD rendering on all screens) ----
// Chart.js (vendor/chart.umd.js) can still fail to load — blocked or simply unreachable in
// the field. Touching it unguarded here would throw at top level and abort the
// rest of this file: every `const` below would stay uninitialised while the
// hoisted function declarations still look alive, so the app would fail in a
// deeply confusing way instead of just losing its charts.
if (window.Chart) {
    Chart.defaults.devicePixelRatio = Math.max(window.devicePixelRatio || 1, 2);
} else {
    console.warn('[chart] Chart.js tidak termuat — grafik dinonaktifkan, sisa aplikasi tetap berjalan.');
}

// Every chart goes through here. Without Chart.js the canvas is replaced by a
// short note and the caller simply gets null back, so the rest of the render
// (KPIs, repair table, alerts) still runs instead of dying on a missing CDN.
function makeChart(canvasId, config) {
    const canvas = document.getElementById(canvasId);
    if (!canvas) return null;
    if (!window.Chart) {
        const host = canvas.parentNode;
        if (host && !host.querySelector('.chart-unavailable')) {
            const note = document.createElement('div');
            note.className = 'chart-unavailable';
            note.textContent = 'Chart unavailable — the chart library failed to load.';
            host.appendChild(note);
        }
        canvas.style.display = 'none';
        return null;
    }
    canvas.style.display = '';
    return new Chart(canvas, config);
}

// ---- Initialization ----
document.addEventListener('DOMContentLoaded', () => {
    // Light-only theme (warm editorial). Clear any stale dark preference so the
    // app never renders the retired dark mode.
    document.body.classList.remove('dark');

    setupEventListeners();
    setupKeyboardShortcuts();
    initNavGroups();   // 2.51.0: side menu categories fold
    showAppVersion();
    watchConnection();
    registerServiceWorker();

    loadImplements();
    loadDamages();
    loadLicenseStock();
    checkStorageUsage();

    if (loadFromStorage()) {
        onDataLoaded();
    }

    // Local data is now in globalData — safe to start cloud sync if cloud is ready.
    _localDataLoaded = true;
    maybeInitCloudSync();
});

function setupEventListeners() {
    // "Sign out & erase this device" in another tab: drop what this tab holds.
    window.addEventListener('storage', e => { if (e.key === ERASE_BROADCAST_KEY && e.newValue) appReload(); });
    // The offline database could not be cleared (the app was open in another tab).
    try {
        if (sessionStorage.getItem(ERASE_INCOMPLETE_KEY)) {
            sessionStorage.removeItem(ERASE_INCOMPLETE_KEY);
            setTimeout(() => showToast('Signed out, but the offline database is still on this device — close the other tabs of this app, sign in, and use "Sign out & erase this device" again', 'warning'), 500);
        }
    } catch (_) {}
    loadUnitGroupPrefs();
    // The damage component list follows the chosen unit's group.
    const dmgUnitEl = document.getElementById('dmgUnit');
    if (dmgUnitEl) {
        let t = null;
        dmgUnitEl.addEventListener('change', onDamageUnitChanged);
        dmgUnitEl.addEventListener('input', () => { clearTimeout(t); t = setTimeout(onDamageUnitChanged, 150); });
    }
    // Global unit search (topbar)
    const gSearch = document.getElementById('globalSearch');
    if (gSearch) {
        let gTimer = null;
        gSearch.addEventListener('input', () => {
            clearTimeout(gTimer);
            gTimer = setTimeout(renderGlobalSearchResults, 150);
        });
        gSearch.addEventListener('keydown', e => {
            if (e.key === 'Enter') {
                const first = document.querySelector('#globalSearchResults .global-search__item');
                if (first) first.click();
            } else if (e.key === 'Escape') {
                closeGlobalSearch();
                gSearch.blur();
            } else if (e.key === 'ArrowDown') {
                const first = document.querySelector('#globalSearchResults .global-search__item');
                if (first) { e.preventDefault(); first.focus(); }
            }
        });
        // In the list: arrows move between results, Escape goes back to the box.
        document.getElementById('globalSearchResults')?.addEventListener('keydown', e => {
            const items = [...document.querySelectorAll('#globalSearchResults .global-search__item')];
            const i = items.indexOf(document.activeElement);
            if (i < 0) return;
            if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                e.preventDefault();
                const next = items[i + (e.key === 'ArrowDown' ? 1 : -1)];
                if (next) next.focus(); else if (e.key === 'ArrowUp') gSearch.focus();
            } else if (e.key === 'Escape') {
                e.stopPropagation();
                closeGlobalSearch();
                gSearch.focus();
            }
        });
        document.addEventListener('click', e => {
            if (!e.target.closest('#globalSearchWrap')) closeGlobalSearch();
        });
    }

    // Dashboard filters
    document.getElementById('searchInput').addEventListener('input', applyFilter);
    document.getElementById('statusFilter').addEventListener('change', applyFilter);
    document.getElementById('siteFilter').addEventListener('change', applyFilter);
    document.getElementById('componentFilter').addEventListener('change', applyFilter);

    // Edit page search box
    const editSearch = document.getElementById('editSearch');
    if (editSearch) editSearch.addEventListener('input', renderEditTable);

    // Implements page search box
    const implementSearch = document.getElementById('implementSearch');
    if (implementSearch) implementSearch.addEventListener('input', renderImplementsTable);
    const implementCsvInput = document.getElementById('implementCsvInput');
    if (implementCsvInput) implementCsvInput.addEventListener('change', e => {
        const file = e.target.files[0];
        if (file) handleImplementCSVImport(file);
        implementCsvInput.value = '';
    });

    // Damage (Kerusakan) page search + type filter
    const damageSearch = document.getElementById('damageSearch');
    if (damageSearch) damageSearch.addEventListener('input', () => { damageUnitFilter = ''; renderDamageTable(); });
    const damageTypeFilter = document.getElementById('damageTypeFilter');
    if (damageTypeFilter) damageTypeFilter.addEventListener('change', renderDamageTable);

    // License stock page search + filters
    const licenseSearch = document.getElementById('licenseSearch');
    if (licenseSearch) licenseSearch.addEventListener('input', renderLicenseStockTable);
    const licenseTxnFilter = document.getElementById('licenseTxnFilter');
    if (licenseTxnFilter) licenseTxnFilter.addEventListener('change', renderLicenseStockTable);
    const licenseTypeFilter = document.getElementById('licenseTypeFilter');
    if (licenseTypeFilter) licenseTypeFilter.addEventListener('change', renderLicenseStockTable);
    const licenseCsvInput = document.getElementById('licenseCsvInput');
    if (licenseCsvInput) licenseCsvInput.addEventListener('change', e => {
        const file = e.target.files[0];
        if (file) handleLicenseCSVImport(file);
        licenseCsvInput.value = '';
    });

    // Edit page CSV upload
    const editInput = document.getElementById('editCsvInput');
    editInput.addEventListener('change', e => {
        const file = e.target.files[0];
        if (file) handleEditCSVImport(file);
        editInput.value = '';
    });

    // Edit page drag & drop
    const dropZone = document.getElementById('editDropZone');
    dropZone.addEventListener('dragover', e => { e.preventDefault(); dropZone.style.borderColor = themeColor('--info', '#5A7DA0'); });
    dropZone.addEventListener('dragleave', () => { dropZone.style.borderColor = ''; });
    dropZone.addEventListener('drop', e => {
        e.preventDefault();
        dropZone.style.borderColor = '';
        const file = e.dataTransfer.files[0];
        if (file && /\.(csv|xlsx?)$/i.test(file.name)) {
            handleEditCSVImport(file);
        } else {
            showToast('Please upload an Excel (.xlsx) or .csv file', 'error');
        }
    });

    // Restore backup file input
    const restoreInput = document.getElementById('restoreFileInput');
    if (restoreInput) {
        restoreInput.addEventListener('change', e => {
            const file = e.target.files[0];
            if (file) importBackup(file);
            restoreInput.value = '';
        });
    }

    // Attachment file input
    const attachInput = document.getElementById('attachFileInput');
    if (attachInput) {
        attachInput.addEventListener('change', handleAttachFileChange);
    }

    // Restore compact mode preference
    if (localStorage.getItem('editTableCompact') === '1') {
        const table = document.getElementById('editTable');
        if (table) table.classList.add('compact');
        const icon = document.querySelector('#compactToggle i');
        if (icon) icon.className = 'fas fa-expand';
    }

    // Close COA dropdowns on outside click
    document.addEventListener('click', () => {
        document.querySelectorAll('.coa-cell.open').forEach(el => el.classList.remove('open'));
    });
}

// Escape used to reach exactly three of the eighteen modals, even though every
// one of them already has a close function. The rest trapped the keyboard: the
// only way out was the mouse. One map, so a new modal is one line here rather
// than an edit to the key handler.
//
// The value is a function NAME, not the function: most of these are defined
// further down this file and would be undefined at this point.
const MODAL_CLOSERS = {
    bastImportModal: 'closeBastImport', bastFormModal: 'closeBastForm',   // 2.46.0
    devReturnModal: 'closeDeviceReturn',                                  // 2.47.0
    unitModal:            'closeModal',
    historyModal:         'closeHistory',
    errorLogModal:        'closeErrorLog',
    lcViewsModal:         'closeLearningViews',
    agriFactsModal:       'closeAgriFacts',
    importReportModal:    'closeImportReport',
    phantomHistoryModal:  'closePhantomHistory',
    emailSettingsModal:   'closeEmailSettingsModal',
    bulkEditModal:        'closeBulkEdit',
    implementModal:       'closeImplementModal',
    unitProfileModal:     'closeUnitProfile',
    damageModal:          'closeDamageModal',
    damageRepairModal:    'closeDamageRepair',
    licenseModal:         'closeLicenseModal',
    licSyncModal:         'closeLicSyncModal',
    inspectionModal:      'closeInspectionModal',
    licenseReqModal:      'closeLicenseRequirements',
    valueMergeModal:      'closeValueMerge',
    masterListsModal:     'closeMasterLists',
    inspectionPlanModal:  'closeInspectionPlanModal',
    categoriesModal:      'closeCategoriesModal',
    damageComponentsModal:'closeDamageComponentsModal',
    accessModal:          'closeAccessModal',
    userNameModal:        'closeUserNameModal',
    authDeleteModal:      'closeAuthDeleteModal',
    iosInstallModal:      'closeIosInstall',
    lcModal:              'closeLearningForm',
    lcViewer:             'closeLearningViewer',
    m3Modal:              'closeModel3dForm',
    m3Viewer:             'closeModel3dViewer',
    teamMembersModal:     'closeTeamMembersModal',
    workLogModal:         'closeWorkLogModal',
    leaveModal:           'closeLeaveModal',
    deviceModal:          'closeDeviceModal',
    deviceProfileModal:   'closeDeviceProfile',
    prModal:              'closePurchaseModal',
    prDetailModal:        'closePurchaseDetail',
    pjModal:              'closeProjectModal',
    wlDetailModal:        'closeWorkLogDetail',
    tkModal:              'closeTicketModal',
    tkDetailModal:        'closeTicketDetail',
    pjDetailModal:        'closeProjectDetail',
    pjMatModal:           'closeProjectMaterialForm',
    pjDoneModal:          'closeProjectDoneDate',
    otJobModal:           'closeJobModal',
    prReceiveModal:       'closePurchaseReceive',
    roleModal:            'closeRoleModal',
    vehicleModal:         'closeVehicleModal',
    fuelModal:            'closeFuelModal',
    stockModal:           'closeStockModal',
    // Not a plain dismissal: an abandoned breakdown reason has to put the
    // inline cell back, or the grid shows a status that was never saved.
    restoreReportModal:   'closeRestoreReport',
    autoBackupModal:      'closeAutoBackups',
    serverBackupModal:    'closeServerBackups',
    breakdownReasonModal: 'cancelBreakdownReason'
};

// ============================================================
// UNSAVED TYPING — Back, X and Cancel ask before throwing it away
// ------------------------------------------------------------
// A long damage "Kronologi" typed on a phone was wiped by one accidental
// edge-swipe Back: the closers asked only about photos. Each form's state is
// noted when its modal opens (after the open function has filled it — a
// MutationObserver callback runs after that code), and closing without
// saving asks when it differs.
// ============================================================
const FORM_GUARDS = { damageModal: 'damageForm', workLogModal: 'workLogForm', leaveModal: 'leaveForm',
                      inspectionModal: 'inspectionForm', unitModal: 'unitForm',
                      vehicleModal: 'vehicleForm', fuelModal: 'fuelForm' };
const _formOpenState = {};
const _formReopened = new Set();   // reopened with text a refused save kept

function _formStateKey(formId) {
    let key = JSON.stringify(captureFormState(formId));
    // A check report's results, and a daily report's units, are buttons and
    // chips, not inputs.
    if (formId === 'inspectionForm' && typeof _insResults !== 'undefined') key += JSON.stringify(_insResults || {});
    if (formId === 'workLogForm' && typeof _wlJobs !== 'undefined') key += JSON.stringify(_wlJobs || [], (k, v) => k === 'pics' ? (v || []).length : v);
    return key;
}
function watchFormEdits() {
    if (typeof MutationObserver !== 'function') return;
    Object.keys(FORM_GUARDS).forEach(modalId => {
        const formId = FORM_GUARDS[modalId];
        const m = document.getElementById(modalId);
        if (!m || !document.getElementById(formId)) return;
        let wasOpen = m.classList.contains('open');
        new MutationObserver(() => {
            const open = m.classList.contains('open');
            if (open && !wasOpen) _formOpenState[formId] = _formStateKey(formId);
            if (!open && wasOpen) { delete _formOpenState[formId]; _formReopened.delete(formId); }
            wasOpen = open;
        }).observe(m, { attributes: true, attributeFilter: ['class'] });
    });
}
function formHasUnsavedTyping(formId) {
    if (_formReopened.has(formId)) return true;
    const was = _formOpenState[formId];
    return was != null && was !== _formStateKey(formId);
}
// The question the closers share. True when it is fine to close.
function okToDiscardTyping(formId) {
    return !formHasUnsavedTyping(formId) || confirm('Discard what you typed? It has not been saved.');
}

// Closes the topmost open modal only. Closing all of them at once would
// dismiss the page behind a confirmation dialog the user is still reading.
// The lightbox has its own handler (with arrow-key navigation) and sits above
// everything, so it is checked first.
function closeTopModal() {
    const lightbox = document.getElementById('photoLightbox');
    if (lightbox && lightbox.classList.contains('open')) { closePhotoLightbox(); return true; }

    const open = Array.from(document.querySelectorAll('.modal-overlay.open'));
    if (open.length === 0) {
        if (isNavOpen()) { closeNav(); return true; }
        return false;
    }
    const top = open[open.length - 1];
    const fn = window[MODAL_CLOSERS[top.id]];
    if (typeof fn === 'function') {
        // closeWorkLogModal(force) must be called WITHOUT force, so the
        // unsaved-photo guard still gets to ask.
        fn();
        return true;
    }
    // A modal with no registered closer is a bug, but stranding the keyboard
    // is worse than closing it bluntly.
    console.warn(`[ui] ${top.id} belum terdaftar di MODAL_CLOSERS`);
    top.classList.remove('open');
    return true;
}

// Focus goes back where it came from when a modal closes. Without this, Tab
// after closing restarts at the top of the document and the place the person
// was working is lost — the reason keyboard users avoid modals.
let _focusBeforeModal = null;

function rememberFocus() {
    const el = document.activeElement;
    _focusBeforeModal = (el && el !== document.body) ? el : null;
}

function restoreFocus() {
    const el = _focusBeforeModal;
    _focusBeforeModal = null;
    if (el && document.contains(el) && typeof el.focus === 'function') {
        try { el.focus(); } catch (_) {}
    }
}

// Wiring remember/restore into all eighteen open and close functions would be
// thirty-six edits that the next modal would forget to repeat. Watch the class
// instead: every modal in this app opens and closes by toggling .open.
function watchModalFocus() {
    const overlays = document.querySelectorAll('.modal-overlay');
    if (!overlays.length || typeof MutationObserver !== 'function') return;
    const anyOpen = () => !!document.querySelector('.modal-overlay.open');
    let wasOpen = anyOpen();

    const obs = new MutationObserver(() => {
        const isOpen = anyOpen();
        if (isOpen === wasOpen) return;
        wasOpen = isOpen;
        if (isOpen) return;      // remembered on the way in, below
        restoreFocus();
    });

    overlays.forEach(el => {
        obs.observe(el, { attributes: true, attributeFilter: ['class'] });
    });

    // Remember before the modal opens, while the trigger still has focus —
    // by the time the class lands, focus may already have moved.
    document.addEventListener('mousedown', () => { if (!anyOpen()) rememberFocus(); }, true);
    document.addEventListener('keydown', e => {
        if ((e.key === 'Enter' || e.key === ' ') && !anyOpen()) rememberFocus();
    }, true);
}

// The 34 sortable headers are styled as controls and carry an onclick, but had
// no tabindex, no role and no aria-sort: unreachable by keyboard and silent to
// a screen reader. index.html now gives them tabindex/role; this makes the keys
// work, and marks which column is sorted.
//
// Delegated rather than 34 inline onkeydown attributes, so a new sortable
// column needs nothing but the two attributes.
function setupSortableHeaders() {
    document.addEventListener('keydown', e => {
        if (e.key !== 'Enter' && e.key !== ' ') return;
        const th = e.target.closest && e.target.closest('th[role="button"]');
        if (!th) return;
        e.preventDefault();          // Space would scroll the page
        th.click();
    });
}

// Mark the sorted column. This also lights the .sort-icon: style.css:678 has
// styled th.sorted since the beginning, but nothing ever added the class, so
// the arrow never turned on.
function markSortedHeader(theadSelector, key, asc) {
    const head = document.querySelector(theadSelector);
    if (!head) return;
    head.querySelectorAll('th[role="button"]').forEach(th => {
        const onclick = th.getAttribute('onclick') || '';
        const isThis = key && onclick.includes(`'${key}'`);
        th.classList.toggle('sorted', !!isThis);
        if (isThis) th.setAttribute('aria-sort', asc ? 'ascending' : 'descending');
        else th.removeAttribute('aria-sort');
    });
}

// ============================================================
// ANDROID BACK BUTTON
// ------------------------------------------------------------
// Installed as an app (display: standalone) there is no browser history of
// its own, so Back with nothing to go back to closed the app — and the report
// open in it, photos included, with no question asked. Each layer now has a
// history entry: an open modal, and every page after the first. Back peels
// one layer: it closes the top modal through its own closer (which still asks
// about unsaved photos — cancelling keeps the modal and its entry), or goes
// back to the previous page.
// ============================================================
let _histModals = 0;        // history entries pushed for modals still open
let _popClosing = 0;        // modal closes started by Back (entry already gone)
let _ignorePops = 0;        // pops caused by our own history.go()
let _navFromHistory = false;
let _drawerEntry = false;   // a history entry was pushed for the open phone menu

// ---- Phone menu (drawer) ----
// It used to close only when a page was picked: a tap on the dimmed page,
// Escape and Back did nothing — Back even changed the page behind it. Open,
// it is a layer with its own history entry, like a modal.
function _drawerShell() { return document.getElementById('appShell'); }
function isNavOpen() { const a = _drawerShell(); return !!(a && a.classList.contains('nav-open')); }
function openNav() {
    const a = _drawerShell();
    if (!a || isNavOpen()) return;
    a.classList.add('nav-open');
    if (window.history && typeof history.pushState === 'function') {
        try {
            // A page picked from the menu replaces the menu's entry, so the
            // page underneath keeps its scroll position for Back now.
            const st = history.state;
            if (st && st.ot === 'view') history.replaceState({ ...st, scroll: _pageScroll() }, '');
            history.pushState({ ot: 'drawer', view: currentView }, ''); _drawerEntry = true;
        } catch (_) {}
    }
}
function closeNav() {
    const a = _drawerShell();
    if (!a || !isNavOpen()) return;
    a.classList.remove('nav-open');
    if (!_drawerEntry) return;
    // Decided a microtask later: a link in the menu may have just opened a
    // page or a modal, which takes over the menu's entry (_pushViewHistory,
    // the layer observer). Only an entry nobody took over is stepped back
    // over — and only while it is ours and on top; stepping back blindly can
    // leave the app.
    queueMicrotask(() => {
        if (!_drawerEntry) return;
        _drawerEntry = false;
        if (history.state && history.state.ot === 'drawer') { _ignorePops++; history.back(); }
    });
}
function toggleNav() { if (isNavOpen()) closeNav(); else openNav(); }
// The buttons that open the menu (top bar, phone bottom bar) say whether it
// is open. Watched rather than set in openNav/closeNav: Back and a dialog
// opened from the menu close it too.
(function watchNavButtons() {
    const shell = _drawerShell();
    if (!shell || typeof MutationObserver !== 'function') return;
    new MutationObserver(() => {
        const open = isNavOpen() ? 'true' : 'false';
        document.querySelectorAll('.topbar__burger, .bottom-nav__more').forEach(b => b.setAttribute('aria-expanded', open));
    }).observe(shell, { attributes: true, attributeFilter: ['class'] });
})();

function _openLayers() {
    const lb = document.getElementById('photoLightbox');
    return document.querySelectorAll('.modal-overlay.open').length + (lb && lb.classList.contains('open') ? 1 : 0);
}

function setupBackButton() {
    const shell = _drawerShell();
    if (shell) shell.addEventListener('click', e => { if (e.target === shell && isNavOpen()) closeNav(); });
    // The page sets the scroll position itself on Back (the browser's own
    // restore runs against the old, shorter page and lands in the wrong place).
    try { if ('scrollRestoration' in history) history.scrollRestoration = 'manual'; } catch (_) {}
    if (!window.history || typeof history.pushState !== 'function' || typeof MutationObserver !== 'function') return;
    try { history.replaceState({ ot: 'view', view: currentView || 'dashboard' }, ''); } catch (_) {}
    let layers = _openLayers();
    const obs = new MutationObserver(() => {
        const now = _openLayers();
        if (now > layers) {
            for (let i = layers; i < now; i++) {
                // Opened from the phone menu (History, Master Lists, …): the
                // menu closes and its entry becomes the modal's, or it would
                // be left behind as a Back press that does nothing.
                if (_drawerEntry && history.state && history.state.ot === 'drawer') {
                    _drawerEntry = false;
                    _drawerShell().classList.remove('nav-open');
                    history.replaceState({ ot: 'modal' }, '');
                } else {
                    history.pushState({ ot: 'modal' }, '');
                }
                _histModals++;
            }
        } else if (now < layers) {
            let closed = layers - now;
            // Closed by Back: its entry is already gone.
            const byBack = Math.min(closed, _popClosing);
            _popClosing -= byBack; closed -= byBack;
            // Closed by X / Cancel / Save: drop its entry too, or the next
            // Back would seem to do nothing.
            const drop = Math.min(closed, _histModals);
            if (drop > 0) {
                _histModals -= drop;
                // Only ever step back over an entry that is ours and on top.
                // history.back() is asynchronous: a modal opened (or closed)
                // before it lands shifts what "back" means, and stepping back
                // from a page entry would leave the app altogether.
                if (history.state && history.state.ot === 'modal') { _ignorePops++; history.back(); }
            }
        }
        layers = now;
    });
    document.querySelectorAll('.modal-overlay, #photoLightbox').forEach(el =>
        obs.observe(el, { attributes: true, attributeFilter: ['class'] }));

    window.addEventListener('popstate', e => {
        if (_ignorePops > 0) { _ignorePops--; return; }
        // Back with the phone menu open closes the menu, nothing else.
        if (isNavOpen()) {
            _drawerEntry = false;
            _drawerShell().classList.remove('nav-open');
            return;
        }
        if (_openLayers() > 0) {
            // Back always closes what is open on top, whatever the count says.
            _histModals = Math.max(0, _histModals - 1);
            const before = _openLayers();
            _popClosing++;
            closeTopModal();
            if (_openLayers() >= before) {
                // The closer asked and the person chose to stay: keep the
                // modal, and give it its entry back.
                _popClosing--;
                history.pushState({ ot: 'modal' }, '');
                _histModals++;
            }
            return;
        }
        const st = e.state;
        if (st && st.ot === 'view' && st.view && st.view !== currentView) {
            _navFromHistory = true;
            try { navigateTo(st.view); } finally { _navFromHistory = false; }
            // Back returns to where the person was on that page.
            _setPageScroll(typeof st.scroll === 'number' ? st.scroll : 0);
        }
    });
}

// The page scrolls in .main on wide screens and in the document on phones.
// Only that one is read and set: on a desktop the document can still scroll
// a little (the footer sits below the full-height shell), and moving it
// pushed the top bar off the screen.
function _mainScroller() {
    const m = document.querySelector('.main');
    return m && /auto|scroll/.test(getComputedStyle(m).overflowY) ? m : null;
}
function _pageScroll() {
    const m = _mainScroller();
    return Math.round(m ? m.scrollTop : window.scrollY);
}
function _setPageScroll(y) {
    const m = _mainScroller();
    if (m) m.scrollTop = y; else window.scrollTo(0, y);
}

// A page change gets its own entry (not while a modal is open — those sit on
// top), so Back returns to the page before.
// leavingScroll: where the page being left was scrolled to, read BEFORE the
// views were switched (the shorter new page clamps the scroll position).
function _pushViewHistory(view, leavingScroll) {
    if (_navFromHistory || !window.history || typeof history.pushState !== 'function') return;
    if (_openLayers() > 0) return;
    const st = history.state;
    if (st && st.ot === 'view' && st.view === view) return;
    try {
        // A page picked from the phone menu takes over the menu's entry, so
        // Back from the new page returns to the page before it.
        // (Picking the page already shown adds nothing: closeNav() then pops
        // the menu's entry, so Back is not wasted on a page that is the same.)
        if (st && st.ot === 'drawer') {
            if (st.view === view) return;
            _drawerEntry = false; history.replaceState({ ot: 'view', view }, ''); return;
        }
        // Remember where the page being left was scrolled to, for Back.
        if (st && st.ot === 'view') history.replaceState({ ...st, scroll: leavingScroll != null ? leavingScroll : _pageScroll() }, '');
        history.pushState({ ot: 'view', view }, '');
    } catch (_) {}
}

function setupKeyboardShortcuts() {
    watchModalFocus();
    watchFormEdits();
    setupBackButton();
    setupSortableHeaders();
    document.addEventListener('keydown', e => {
        const tag = e.target.tagName;
        const isTyping = tag === 'INPUT' || tag === 'TEXTAREA' || e.target.isContentEditable;

        if (e.key === 'Escape') {
            // Leave the field first, and leave the modal alone. Escape is the
            // reflex for dismissing a datalist suggestion, and closing the unit
            // form on that keystroke threw away everything typed into it — no
            // confirmation, no undo. Closing stays on the X and Batal buttons.
            if (isTyping) { e.target.blur(); return; }
            closeTopModal();
            return;
        }

        if (isTyping) return;

        if (e.key === '/') {
            e.preventDefault();
            const id = currentView === 'editUnits' ? 'editSearch' : 'searchInput';
            document.getElementById(id)?.focus();
        } else if (e.key === 'n' && currentView === 'editUnits') {
            e.preventDefault();
            showAddForm();
        } else if ((e.ctrlKey || e.metaKey) && e.key === 's') {
            e.preventDefault();
            exportBackup();
        }
    });
}

// Stamp the running build into the footer. Runs regardless of sign-in state,
// so the version is readable even from the login screen.
function showAppVersion() {
    const el = document.getElementById('appVersion');
    if (el) el.textContent = APP_VERSION;
}

// Separate so tests can stand in for it.
function appReload() { window.location.reload(); }

let _updateWatch = null;
let _swRefreshing = false;

// A new service worker has taken over. Reload once so the fresh app shell is
// shown — but never in the middle of something: a deploy used to reload the
// page under an open daily report or inspection, and the text and photos
// typed into it, which live only in memory, were gone.
function handleControllerChange() {
    if (_swRefreshing) return;
    if (!userIsBusy()) { _swRefreshing = true; appReload(); return; }
    showUpdateBanner();
    // Reload by itself once the form is closed — but only when queued
    // offline writes survive a reload (persistent cache). Otherwise the
    // banner waits for the person to choose.
    if (_updateWatch) return;
    _updateWatch = setInterval(() => {
        const durable = !window.cloud || !window.cloud.cacheMode || window.cloud.cacheMode === 'persistent-multitab';
        if (!userIsBusy() && durable && !_swRefreshing) {
            _swRefreshing = true;
            clearInterval(_updateWatch); _updateWatch = null;
            appReload();
        }
    }, 2000);
}

// Something open that a reload would throw away: a form or dialog, or a
// Unit Database cell being typed into.
function userIsBusy() {
    if (document.querySelector('.modal-overlay.open')) return true;
    const a = document.activeElement;
    return !!(a && a.isContentEditable);
}

function showUpdateBanner() {
    if (document.getElementById('updateBanner')) return;
    const bar = document.createElement('div');
    bar.id = 'updateBanner';
    bar.className = 'update-banner';
    bar.setAttribute('role', 'status');
    bar.innerHTML = '<i class="fas fa-rotate"></i><span>A new version is ready.</span>'
        + '<button type="button" class="btn btn-primary btn-sm" onclick="reloadForUpdate()">Reload</button>';
    document.body.appendChild(bar);
}

function reloadForUpdate() {
    if (userIsBusy() && !confirm('A form is still open. Reload now? Anything not saved yet — text and photos — will be lost.')) return;
    if (_updateWatch) { clearInterval(_updateWatch); _updateWatch = null; }
    _swRefreshing = true;
    appReload();
}


// ============================================================
// INSTALL AS AN APP (2.11.6)
// ------------------------------------------------------------
// The dashboard is a PWA. Chrome/Edge (Android, Windows) offer their own
// install prompt, which is caught and fired from "Install app"; Safari on
// iPhone has none, so the steps are shown instead. Nothing is offered once it
// already runs installed. The launcher's long-press shortcuts arrive as
// ?action=… and are carried out once the account is signed in.
// ============================================================
let _installPrompt = null;
const INSTALL_DISMISS_KEY = 'installBannerDismissedAt';

function isStandalone() {
    return (window.matchMedia && matchMedia('(display-mode: standalone)').matches) || window.navigator.standalone === true;
}
function isIos() {
    const ua = navigator.userAgent || '';
    return /iPhone|iPad|iPod/.test(ua) || (/Macintosh/.test(ua) && navigator.maxTouchPoints > 1);
}
function canOfferInstall() { return !isStandalone() && (!!_installPrompt || isIos()); }
function syncInstallUi() {
    const item = document.getElementById('installMenuItem');
    if (item) item.hidden = !canOfferInstall();
    const banner = document.getElementById('installBanner');
    if (!banner) return;
    let dismissed = 0;
    try { dismissed = Number(localStorage.getItem(INSTALL_DISMISS_KEY)) || 0; } catch (_) {}
    const recent = Date.now() - dismissed < 30 * 86400000;
    const signedIn = !document.body.classList.contains('auth-blocked') && !!currentUser;
    const phone = window.matchMedia && matchMedia('(max-width: 900px)').matches;
    banner.hidden = !(canOfferInstall() && signedIn && phone && !recent);
}
function dismissInstallBanner() {
    try { localStorage.setItem(INSTALL_DISMISS_KEY, String(Date.now())); } catch (_) {}
    syncInstallUi();
}
async function installApp() {
    if (_installPrompt) {
        const p = _installPrompt;
        _installPrompt = null;
        try {
            await p.prompt();
            const choice = await p.userChoice;
            if (choice && choice.outcome === 'accepted') showToast('Installing OT Dashboard…', 'success');
        } catch (_) {}
        syncInstallUi();
        return;
    }
    if (isIos()) { document.getElementById('iosInstallModal').classList.add('open'); return; }
    showToast('Use your browser menu → "Install app" or "Add to Home screen"', 'info');
}
function closeIosInstall() {
    document.getElementById('iosInstallModal').classList.remove('open');
    dismissInstallBanner();
}
window.addEventListener('beforeinstallprompt', e => {
    e.preventDefault();          // offered from our own button instead
    _installPrompt = e;
    syncInstallUi();
});
window.addEventListener('appinstalled', () => {
    _installPrompt = null;
    try { localStorage.setItem(INSTALL_DISMISS_KEY, String(Date.now())); } catch (_) {}
    syncInstallUi();
});

// Launcher shortcuts (manifest "shortcuts") and links like ./?action=inbox.
const LAUNCH_ACTIONS = {
    'add-report':    () => { navigateTo('team'); if (currentView === 'team') { switchTeamTab('worklog'); showAddWorkLogForm(); } },
    'report-damage': () => { navigateTo('damage'); if (currentView === 'damage') showAddDamageForm(); },
    'inbox':         () => navigateTo('leader'),
    'damage':        () => navigateTo('damage'),
    'units':         () => navigateTo('editUnits'),
    // 2.30.0: a ticket push opens Tickets (and the ticket, once it has arrived).
    'tickets':       () => { navigateTo('tickets'); const id = _launchTicket; _launchTicket = '';
        if (id) { let n = 0; const open = () => { if (tickets.some(t => t.id === id)) showTicketDetail(id); else if (n++ < 20) setTimeout(open, 300); }; open(); } }
};
let _launchTicket = (() => { try { return new URLSearchParams(location.search).get('ticket') || ''; } catch (_) { return ''; } })();
let _launchAction = (() => {
    try { return new URLSearchParams(location.search).get('action') || ''; } catch (_) { return ''; }
})();
// Once signed in: wait until the records have arrived (the report form needs
// the member list), then carry it out once and tidy the address bar.
function runLaunchAction() {
    const act = _launchAction;
    if (!act) return;
    _launchAction = '';
    try { history.replaceState(history.state, '', location.pathname + location.hash); } catch (_) {}
    const fn = LAUNCH_ACTIONS[act];
    if (!fn) return;
    let tries = 0;
    const go = () => {
        const ready = (typeof _cloudReadyFired !== 'undefined' && _cloudReadyFired) || tries >= 20;
        if (!ready) { tries++; setTimeout(go, 300); return; }
        try { fn(); } catch (e) { console.warn('[launch] action failed:', act, e); }
    };
    setTimeout(go, 300);
}

// ---- Archived history (2.19.0, owner) ----
// The server moves history older than 2 years into one JSON file per month.
async function showHistoryArchives() {
    if (!isOwner() || !window.cloud || !window.cloud.listHistoryArchives) return;
    let files = [];
    try { files = await window.cloud.listHistoryArchives(); }
    catch (err) { showToast(err && /unauthorized|permission/.test(String(err.code)) ? 'Publish the latest storage.rules to open the archive' : 'Could not list the archive', 'warning'); return; }
    if (!files.length) { showToast('Nothing archived yet — history older than 2 years moves here automatically', 'info'); return; }
    const box = document.getElementById('errorLogList');
    document.getElementById('errorLogTitle').innerHTML = '<i class="fas fa-box-archive"></i> Archived history';
    document.getElementById('errorLogCount').textContent = `${files.length} month file(s), newest first`;
    box.innerHTML = files.map(f => `<li class="errlog-item"><button type="button" class="link-btn" onclick="openHistoryArchive(${jsArg(f.path)})">${escapeHtml(f.name)}</button></li>`).join('');
    document.getElementById('errorLogDesc').textContent = 'History older than 2 years, moved out of the database by the server. Each file is one month (JSON).';
    document.getElementById('errorLogClearBtn').hidden = true;
    document.getElementById('errorLogModal').classList.add('open');
    document.getElementById('errorLogModal').dataset.mode = 'archive';
}
async function openHistoryArchive(path) {
    try { window.open(await window.cloud.historyArchiveUrl(path), '_blank', 'noopener'); }
    catch (err) { showToast('Could not open that archive file', 'error'); }
}

// ---- Error log viewer (2.19.0, owner) ----
async function openErrorLog() {
    if (!isOwner()) return;
    document.getElementById('errorLogTitle').innerHTML = '<i class="fas fa-triangle-exclamation"></i> Error log';
    document.getElementById('errorLogModal').dataset.mode = 'errors';
    document.getElementById('errorLogDesc').textContent = "Errors in the dashboard on anyone's device, newest first. Kept 30 days.";
    document.getElementById('errorLogClearBtn').hidden = false;
    document.getElementById('errorLogModal').classList.add('open');
    const list = document.getElementById('errorLogList');
    list.innerHTML = '<li class="category-empty">Loading…</li>';
    let rows = [];
    try { rows = window.cloud && window.cloud.listClientErrors ? await window.cloud.listClientErrors(200) : []; }
    catch (err) { list.innerHTML = `<li class="category-empty">Could not load the error log${err && err.code === 'permission-denied' ? ' — publish the latest firestore.rules' : ''}.</li>`; return; }
    document.getElementById('errorLogCount').textContent = `${rows.length} error${rows.length === 1 ? '' : 's'} (last 30 days)`;
    if (!rows.length) { list.innerHTML = '<li class="category-empty">No errors recorded. 🎉</li>'; return; }
    list.innerHTML = rows.map(r => `<li class="errlog-item">
        <div class="errlog-item__head"><strong>${escapeHtml(r.message || '')}</strong></div>
        <div class="errlog-item__meta">${escapeHtml(toLocalDateTime(r.at || 0))} · ${escapeHtml(r.email || r.uid || 'unknown')} · ${escapeHtml(r.version || '')} · ${escapeHtml(r.view || '')}${r.count > 1 ? ` · ×${r.count}` : ''}</div>
        ${r.stack ? `<details><summary>Details</summary><pre class="errlog-item__stack">${escapeHtml(r.stack)}\n\n${escapeHtml(r.ua || '')}</pre></details>` : ''}
    </li>`).join('');
}
function closeErrorLog() { document.getElementById('errorLogModal').classList.remove('open'); }
// 2.52.0: who exported what. Read-only — entries cannot be changed or deleted.
async function openExportLog() {
    if (!isOwner()) return;
    const modal = document.getElementById('errorLogModal');
    document.getElementById('errorLogTitle').innerHTML = '<i class="fas fa-file-export"></i> Export log';
    modal.dataset.mode = 'exports';
    document.getElementById('errorLogDesc').textContent = 'Every export from the dashboard, newest first: who, when, which page and file. Entries cannot be changed or deleted. The Export ID is also inside each Excel file (sheet "Export Info").';
    document.getElementById('errorLogClearBtn').hidden = true;
    document.getElementById('errorLogCount').textContent = '';
    modal.classList.add('open');
    const list = document.getElementById('errorLogList');
    list.innerHTML = '<li class="category-empty">Loading…</li>';
    let rows = [];
    try { rows = window.cloud && window.cloud.listExportLog ? await window.cloud.listExportLog(300) : []; }
    catch (err) { list.innerHTML = `<li class="category-empty">Could not load the export log${err && err.code === 'permission-denied' ? ' — publish the latest firestore.rules' : ''}.</li>`; return; }
    document.getElementById('errorLogCount').textContent = `${rows.length} export${rows.length === 1 ? '' : 's'} (newest 300)`;
    if (!rows.length) { list.innerHTML = '<li class="category-empty">No exports recorded yet.</li>'; return; }
    list.innerHTML = rows.map(r => `<li class="errlog-item">
        <div class="errlog-item__head"><strong>${escapeHtml(r.name || r.email || r.uid || 'unknown')}</strong> · ${escapeHtml(r.area || '')}</div>
        <div class="errlog-item__meta">${escapeHtml(toLocalDateTime(r.at || 0))} · ${escapeHtml(r.file || '')} · ${Number(r.rows) || 0} row(s)${r.filtered ? ' · filtered' : ''} · ${escapeHtml(r.email || '')} · ${escapeHtml(r.role || '')}</div>
        <div class="errlog-item__meta">Export ID ${escapeHtml(r.id || '')} · ${escapeHtml(r.version || '')}</div>
    </li>`).join('');
}
async function clearErrorLog() {
    if (!isOwner() || document.getElementById('errorLogModal').dataset.mode !== 'errors' || !confirm('Delete every entry in the error log?')) return;
    try { await window.cloud.clearClientErrors(); showToast('Error log cleared', 'success'); }
    catch (err) { console.warn('[errors] clear failed:', err); showToast('Failed to clear the error log', 'error'); }
    openErrorLog();
}

// ---- Push notifications on this device (2.18.0) ----
// One entry in the account menu: turns this phone's notifications on or off.
// Shown only where the browser supports web push (on iPhone: the app must be
// installed to the Home Screen) and once the project key is configured.
let _pushOn = false;
async function syncPushMenu() {
    const item = document.getElementById('pushMenuItem');
    if (!item || !window.cloud || !window.cloud.pushAvailable) return;
    const ok = await window.cloud.pushAvailable();
    item.hidden = !ok;
    if (!ok) return;
    _pushOn = !!(window.cloud.pushPermission() === 'granted' && await window.cloud.pushTokenHere());
    document.getElementById('pushMenuLabel').textContent = _pushOn ? 'Phone notifications: On' : 'Turn on phone notifications';
}
async function togglePush() {
    if (!window.cloud || !window.cloud.enablePush) return;
    try {
        if (_pushOn) {
            await window.cloud.disablePush();
            showToast('Notifications turned off on this device', 'info');
        } else {
            await window.cloud.enablePush();
            showToast('Notifications are on for this device', 'success');
        }
    } catch (err) {
        console.warn('[push]', err);
        showToast(/denied/.test(String(err && (err.code || err.message))) ? 'Notifications are blocked — allow them for this site in the browser settings'
            : 'Could not turn on notifications on this device', 'warning');
    }
    await syncPushMenu();
}

function registerServiceWorker() {
    if (!('serviceWorker' in navigator)) return;

    // When a new service worker takes control, reload once so the fresh app
    // shell is shown. Guard against reload loops, and skip the very first
    // install (no previous controller = first visit, nothing to refresh).
    const hadController = !!navigator.serviceWorker.controller;
    navigator.serviceWorker.addEventListener('controllerchange', () => {
        if (hadController) handleControllerChange();
    });

    window.addEventListener('load', () => {
        navigator.serviceWorker.register('./service-worker.js').then(reg => {
            // Check for a newer version on every load.
            reg.update().catch(() => {});
            // If an updated worker is already waiting, activate it now.
            if (reg.waiting) reg.waiting.postMessage('SKIP_WAITING');
            reg.addEventListener('updatefound', () => {
                const nw = reg.installing;
                if (!nw) return;
                nw.addEventListener('statechange', () => {
                    if (nw.state === 'installed' && navigator.serviceWorker.controller) {
                        nw.postMessage('SKIP_WAITING');
                    }
                });
            });
        }).catch(() => { /* offline support is best-effort */ });
    });
}

// ---- Utilities ----
function clean(v) { return (v || '').toString().trim(); }
function isGood(v) { return clean(v).toLowerCase() === 'good'; }
// 2.34.0: a component the unit does not have (e.g. no Camera AI fitted). Not a
// fault: left out of issues, health percentages and damage links.
const NOT_INSTALLED = 'Not installed';
function isNotInstalled(v) { return clean(v).toLowerCase() === 'not installed'; }
function compOk(v) { return isGood(v) || isNotInstalled(v); }
function compCellClass(v) { return isGood(v) ? 'cell-good' : isNotInstalled(v) ? 'cell-na' : 'cell-bad'; }
// What a component select shows for a stored value.
function healthSelectValue(v) { return isGood(v) ? 'Good' : isNotInstalled(v) ? NOT_INSTALLED : 'Breakdown'; }
function pct(part, total) { return total > 0 ? Math.round((part / total) * 1000) / 10 : 0; }

// ---- CSV output ----
// Quoting alone does NOT stop a spreadsheet executing a cell: Excel and Google
// Sheets evaluate any cell whose text begins with = + - @ (or a leading tab /
// carriage return) when the file is opened. Every free-text field here —
// Nickname, Remarks, Deskripsi, Catatan — is user supplied and lands in an
// export other people open, so prefix those with an apostrophe, which
// spreadsheets strip on display but never evaluate.
// 2.45.0: not only the value's start. Excel opens a .csv with the system list
// separator — ';' in Indonesian settings — and then the quotes around our
// comma-separated cells mean nothing: every ';' (or line break) inside a value
// starts a new cell, so "x;=HYPERLINK(…)" became a live formula. Whatever
// follows one (after spaces or quotes) gets the apostrophe too. A "sep=," first
// line would also do it, but Excel then ignores the UTF-8 mark (— and × come
// out garbled) and Google Sheets / LibreOffice show that line as a row.
const CSV_INNER_CELL = /([;\r\n][ \t"]*)(?=[=+\-@])/g;
function csvCell(value) {
    let v = value == null ? '' : String(value);
    if (/^[=+\-@\t\r]/.test(v)) v = "'" + v;
    v = v.replace(CSV_INNER_CELL, "$1'");
    return '"' + v.replace(/"/g, '""') + '"';
}

function toCSV(headers, rows) {
    return [headers, ...rows].map(row => row.map(csvCell).join(',')).join('\n');
}

// ---- Excel (.xlsx) export and import (2.52.0) ----
// Every table export is a real Excel workbook, written with the self-hosted
// SheetJS (loadSheetJs, js/paddocks.js — loaded on first use only). Cells are
// typed: numbers stay numbers, a 'YYYY-MM-DD' (optionally ' HH:MM[:SS]')
// string becomes a real date, everything else is text. A text cell is never a
// formula, whatever it starts with, so the CSV apostrophe trick is not needed.
const XLSX_MIME = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
const XLSX_ISO_DATE = /^(\d{4})-(\d{2})-(\d{2})(?: (\d{2}):(\d{2})(?::(\d{2}))?)?$/;
function xlsxCell(v) {
    if (v == null || v === '') return null;
    if (typeof v === 'number') return Number.isFinite(v) ? { t: 'n', v } : { t: 's', v: String(v) };
    if (typeof v === 'boolean') return { t: 'b', v };
    const s = String(v);
    const m = XLSX_ISO_DATE.exec(s);
    if (m) {
        const y = +m[1], mo = +m[2], d = +m[3];
        const ms = Date.UTC(y, mo - 1, d), dt = new Date(ms);
        const timeOk = m[4] == null || (+m[4] < 24 && +m[5] < 60 && +(m[6] || 0) < 60);
        if (y >= 1900 && dt.getUTCMonth() === mo - 1 && dt.getUTCDate() === d && timeOk) {
            // Excel's day 0 is 1899-12-30 (it keeps 1900 as a leap year).
            let serial = (ms - Date.UTC(1899, 11, 30)) / 86400000;
            if (m[4] == null) return { t: 'n', v: serial, z: 'yyyy-mm-dd' };
            serial += (+m[4] * 3600 + +m[5] * 60 + +(m[6] || 0)) / 86400;
            return { t: 'n', v: serial, z: m[6] != null ? 'yyyy-mm-dd hh:mm:ss' : 'yyyy-mm-dd hh:mm' };
        }
    }
    return { t: 's', v: s.length > 32767 ? s.slice(0, 32767) : s };   // Excel's cell limit
}
function xlsxSheet(XLSX, rows, filter) {
    const ws = {}, widths = [];
    let maxC = 0;
    rows.forEach((row, r) => (row || []).forEach((v, c) => {
        const cell = xlsxCell(v);
        if (!cell) return;
        ws[XLSX.utils.encode_cell({ r, c })] = cell;
        if (c > maxC) maxC = c;
        const len = cell.z ? cell.z.length : Math.max(...String(cell.v).split('\n').map(l => l.length));
        widths[c] = Math.max(widths[c] || 0, Math.min(len, 60));
    }));
    ws['!ref'] = XLSX.utils.encode_range({ s: { r: 0, c: 0 }, e: { r: Math.max(rows.length - 1, 0), c: maxC } });
    ws['!cols'] = Array.from({ length: maxC + 1 }, (_, c) => ({ wch: Math.max(6, (widths[c] || 0) + 2) }));
    const head = rows[0] || [];
    if (filter !== false && rows.length > 1 && head.length) {
        ws['!autofilter'] = { ref: XLSX.utils.encode_range({ s: { r: 0, c: 0 }, e: { r: rows.length - 1, c: head.length - 1 } }) };
    }
    return ws;
}
function xlsxSheetName(name, used) {
    let n = String(name || 'Sheet').replace(/[\[\]:*?\/\\]/g, '-').trim().slice(0, 31) || 'Sheet';
    for (let i = 2; used.has(n.toLowerCase()); i++) n = `${n.slice(0, 28)} ${i}`;
    used.add(n.toLowerCase());
    return n;
}
// ---- Export file names (2.52.0) ----
// OT_<Page>[-<Section>]_[<Scope>_][Filtered_]<when>.<ext>, the page names as the
// menu shows them. <when> is the export's local date and time (2026-12-09_0830),
// or the period the file covers when it is one (a week, a month).
function otStamp(d) {
    d = d || new Date();
    const p = n => String(n).padStart(2, '0');
    return `${toISODate(d)}_${p(d.getHours())}${p(d.getMinutes())}`;
}
function otFileName(page, opts) {
    opts = opts || {};
    return ['OT', page, opts.scope, opts.filtered ? 'Filtered' : '', opts.period || otStamp()]
        .filter(Boolean).join('_') + '.' + (opts.ext || 'xlsx');
}
// True when any of these filter controls (inputs, selects, checkboxes) is set.
function filtersActive(ids) {
    return ids.some(id => {
        const el = document.getElementById(id);
        if (!el) return false;
        return el.type === 'checkbox' ? !!el.checked : String(el.value || '').trim() !== '';
    });
}

// ---- Who exported what (2.52.0) ----
// Two layers. In the file: a last sheet "Export Info" (protected) and the
// workbook's Author — a marker, not a lock: any spreadsheet tool can strip it.
// On the server: an append-only exportLog entry with the same Export ID, which
// nobody can change or delete from the app (firestore.rules). The owner reads
// it under "Export log".
function exportActor() {
    const u = typeof currentUser !== 'undefined' ? currentUser : null;
    const d = typeof currentUserDoc !== 'undefined' ? currentUserDoc : null;
    if (!u) return { uid: '', email: '', name: 'Not signed in', role: '' };
    return { uid: u.uid, email: u.email || '', role: (d && d.role) || '',
             name: (d && d.displayName) || u.displayName || (u.email || '').split('@')[0] };
}
// meta: { area, file, rows, filtered } → the record (with its Export ID) for both layers.
function newExportRecord(meta) {
    const who = exportActor();
    let id = '';
    try { id = window.cloud && window.cloud.isReady && window.cloud.newExportLogId ? window.cloud.newExportLogId() : ''; } catch (_) { id = ''; }
    return { id: id || `local_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
        uid: who.uid, email: who.email, name: String(who.name || '').slice(0, 120), role: String(who.role || '').slice(0, 40),
        area: String(meta.area || '').slice(0, 60), file: String(meta.file || '').slice(0, 160),
        rows: Math.max(0, Math.floor(Number(meta.rows) || 0)), filtered: !!meta.filtered,
        clientAt: Date.now(), version: String(typeof APP_VERSION === 'string' ? APP_VERSION : '').slice(0, 20) };
}
function exportInfoRows(rec) {
    let tz = '';
    try { tz = Intl.DateTimeFormat().resolvedOptions().timeZone || ''; } catch (_) { tz = ''; }
    return [
        ['Export Info', ''],
        ['Exported by', rec.name],
        ['Email', rec.email],
        ['Role', rec.role],
        ['Exported at', toLocalDateTime(rec.clientAt)],
        ['Time zone', tz],
        ['Page', rec.area],
        ['File', rec.file],
        ['Rows', rec.rows],
        ['Filtered', rec.filtered ? 'Yes — only the rows shown on screen' : 'No'],
        ['App version', rec.version],
        ['Export ID', rec.id],
        ['', ''],
        ['Note', 'Every export is recorded in the dashboard Export log under this Export ID. ' +
                 'A file whose details do not match that log entry has been changed after export.']
    ];
}
function xlsxStampWorkbook(XLSX, wb, rec, used) {
    const ws = xlsxSheet(XLSX, exportInfoRows(rec), false);
    ws['!cols'] = [{ wch: 14 }, { wch: 70 }];
    // A deterrent against casual edits only (Excel's sheet password is weak by design).
    ws['!protect'] = { password: Math.random().toString(36).slice(2, 12) };
    XLSX.utils.book_append_sheet(wb, ws, xlsxSheetName('Export Info', used));
    wb.Props = { Title: rec.file, Subject: `OT Dashboard export — ${rec.area}`, Author: rec.name,
                 LastAuthor: rec.name, Company: 'OT Dashboard', CreatedDate: new Date(rec.clientAt) };
    wb.Custprops = { 'Exported by': rec.name, 'Exported by email': rec.email, 'Export ID': rec.id, 'Exported at': toLocalDateTime(rec.clientAt) };
}
// Sends the record to the server log. Never blocks the export: offline, the
// write waits in the local cache; refused (rules not published), it is noted
// in the Error log so the owner sees it.
function logExport(rec) {
    try {
        if (!rec || !rec.uid || rec.id.startsWith('local_') || !window.cloud || !window.cloud.logExport) {
            if (rec && rec.uid) reportClientError('warn', `Export not logged (offline at start): ${rec.area} ${rec.file}`, '', '');
            return;
        }
        const { id, ...data } = rec;
        window.cloud.logExport(id, data).catch(err => {
            reportClientError('warn', `Export log not saved (${(err && err.code) || 'error'}): ${rec.area} ${rec.file}`, '', '');
        });
    } catch (_) { /* never let logging break an export */ }
}
// For files that are not workbooks (JSON backup, photo ZIP): the server log only.
function recordExport(meta) { const rec = newExportRecord(meta); logExport(rec); return rec; }

// sheets: [{ name, rows (the first row is the header), filter (default true) }]
// rec (optional): stamps the workbook with an Export Info sheet.
async function xlsxBytes(sheets, rec) {
    const XLSX = await loadSheetJs();
    const wb = XLSX.utils.book_new(), used = new Set();
    sheets.forEach(s => XLSX.utils.book_append_sheet(wb, xlsxSheet(XLSX, s.rows, s.filter), xlsxSheetName(s.name, used)));
    if (rec) xlsxStampWorkbook(XLSX, wb, rec, used);
    return new Uint8Array(XLSX.write(wb, { bookType: 'xlsx', type: 'array', compression: true }));
}
// Builds, stamps, downloads and logs the workbook. meta: { area, filtered,
// rows (default: data rows of the first sheet) }. Resolves true when the file
// was handed to the browser, false (after saying why) when the Excel library
// did not load.
async function downloadXlsx(fileName, sheets, meta) {
    meta = meta || {};
    const rec = newExportRecord({ area: meta.area || (sheets[0] && sheets[0].name) || '', file: fileName,
        rows: meta.rows != null ? meta.rows : Math.max(0, ((sheets[0] && sheets[0].rows.length) || 1) - 1), filtered: meta.filtered });
    let bytes;
    try {
        bytes = await xlsxBytes(sheets, rec);
    } catch (err) {
        showToast(err && err.code === 'xlsx/load' ? err.message : 'The Excel file could not be made. Try again.', 'error');
        return false;
    }
    const url = URL.createObjectURL(new Blob([bytes], { type: XLSX_MIME }));
    const a = document.createElement('a');
    a.href = url;
    a.download = fileName;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 10000);
    logExport(rec);
    return true;
}
function exportXlsx(fileName, headers, rows, sheetName, meta) {
    return downloadXlsx(fileName, [{ name: sheetName || 'Data', rows: [headers, ...rows] }], { area: sheetName, ...(meta || {}) });
}
// The first sheet of a workbook as rows of text, the way a CSV would read:
// a date cell becomes 'YYYY-MM-DD' (plus ' HH:MM' when it has a time), a
// number its plain digits. Shared by the importers and the tests.
function xlsxRowsOf(XLSX, data) {
    const wb = XLSX.read(data, { type: 'array', cellNF: true });
    const ws = wb.Sheets[wb.SheetNames[0]];
    if (!ws || !ws['!ref']) return [];
    const p = n => String(n).padStart(2, '0');
    Object.keys(ws).forEach(k => {
        const c = ws[k];
        if (k[0] === '!' || !c || c.t !== 'n' || !c.z || !XLSX.SSF.is_date(c.z)) return;
        const d = XLSX.SSF.parse_date_code(c.v);
        if (!d) return;
        let s = `${d.y}-${p(d.m)}-${p(d.d)}`;
        if (d.H || d.M || d.S) s += ` ${p(d.H)}:${p(d.M)}` + (/s/.test(c.z) ? `:${p(d.S)}` : '');
        ws[k] = { t: 's', v: s };
    });
    return XLSX.utils.sheet_to_json(ws, { header: 1, raw: true, defval: '', blankrows: false })
        .map(r => r.map(v => v == null ? '' : String(v)));
}
async function xlsxFileRows(file) {
    const XLSX = await loadSheetJs();
    return xlsxRowsOf(XLSX, await file.arrayBuffer());
}
function isXlsxFile(file) { return !!file && /\.xlsx?$/i.test(file.name || ''); }
// Papa.parse for a CSV, and the same for an Excel file: its first sheet is
// turned into CSV text first, so every importer keeps one code path.
function parseTableFile(file, config) {
    if (!isXlsxFile(file)) return Papa.parse(file, config);
    xlsxFileRows(file).then(rows => {
        Papa.parse(Papa.unparse(rows), config);
    }).catch(err => {
        if (typeof showLoading === 'function') showLoading(false);
        showToast(err && err.code === 'xlsx/load' ? err.message : 'This Excel file could not be read. Save it again as .xlsx and retry.', 'error');
    });
}

// ---- Calendar dates (YYYY-MM-DD), always in the viewer's LOCAL time ----
// Every date in this app is a calendar day, not an instant, but the built-ins
// treat them as UTC: `new Date('2026-09-01')` is UTC midnight, and
// `toISOString().slice(0,10)` reports the UTC day. That skews a whole day
// wherever the local date differs from the UTC one — one day EARLY west of
// UTC, and in WIB/WITA any time before 07:00/08:00 local still reports
// yesterday. It stopped being cosmetic once applyExpiredLicenseDowngrades
// began WRITING a tier downgrade off getExpiryStatus.
function parseLocalDate(value) {
    const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(value || '').trim());
    if (m) return new Date(+m[1], +m[2] - 1, +m[3]);   // local midnight
    const d = new Date(value);
    return isNaN(d.getTime()) ? null : d;
}

// "YYYY-MM-DD HH:MM:SS" in the viewer's local time — what a spreadsheet shows
// as-is. toISOString() wrote UTC, nine hours behind WIT, and before 09:00
// the date itself read as yesterday.
function toLocalDateTime(ms) {
    const d = new Date(ms);
    if (isNaN(d.getTime())) return '';
    const p = n => String(n).padStart(2, '0');
    return `${toISODate(d)} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function toISODate(d = new Date()) {
    if (!d || isNaN(d.getTime())) return '';
    const p = n => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}`;
}

// Calendar date exactly one year on, or '' when the input isn't a date.
function addOneYearISO(value) {
    const d = parseLocalDate(value);
    if (!d) return '';
    d.setFullYear(d.getFullYear() + 1);
    return toISODate(d);
}

function getVal(row, key) {
    const k = Object.keys(row).find(h => h.toLowerCase().trim() === key.toLowerCase());
    return k ? uncsvCell(row[k]) : '';
}

// The other half of csvCell(): our exports put a ' in front of a value that
// starts with = + - @ so a spreadsheet does not run it as a formula. Read
// back, "-0.5 m" or "- ganti oli" must not come in as "'-0.5 m".
// 2.45.0: and the one csvCell puts after a ';' or line break inside a value.
function uncsvCell(v) {
    if (typeof v !== 'string') return v;
    v = v.replace(/([;\r\n][ \t"]*)'(?=[=+\-@])/g, '$1');
    return /^'[=+\-@\t\r]/.test(v) ? v.slice(1) : v;
}

// Try multiple header aliases (e.g. "Status Unit" or short "Status") and
// return the first non-empty match. Lets CSVs use either the legacy long
// headers or the shorter ones produced by exportCSV.
function getValAny(row, keys) {
    for (const key of keys) {
        const v = getVal(row, key);
        if (v !== '' && v != null) return v;
    }
    return '';
}

function generateId() {
    return 'u_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

function showToast(message, type = 'info') {
    const container = document.getElementById('toastContainer');
    const toast = document.createElement('div');
    toast.className = `toast ${type}`;
    const icons = { success: 'check-circle', error: 'times-circle', warning: 'exclamation-circle', info: 'info-circle' };
    // Plain text, always. Toast messages carry unit names, member names,
    // licence types, emails — values other users write — and innerHTML made
    // every one of them a way to run code in whoever saw the toast (usually
    // the Super Admin). Pass values raw; do not escapeHtml them.
    const icon = document.createElement('i');
    icon.className = `fas fa-${icons[type] || icons.info}`;
    toast.append(icon, ' ', String(message == null ? '' : message));
    container.appendChild(toast);
    setTimeout(() => { toast.style.opacity = '0'; setTimeout(() => toast.remove(), 300); }, 4000);
}

// text: an optional line under the spinner saying what is being waited for.
let _loadingDoneTimer = null, _loadingHintTimer = null;
// hint: a quieter second line, shown only if the wait runs past a few seconds.
function showLoading(show, text, hint) {
    const ov = document.getElementById('loadingOverlay');
    // Done: the logo shows in full colour for a moment, then the card goes.
    // 'active' drops at once (nothing waits on the overlay any more); the
    // 'finishing' look is decoration only and lets every click through.
    clearTimeout(_loadingDoneTimer);
    if (!show && ov.classList.contains('active')) {
        ov.classList.add('finishing');
        _loadingDoneTimer = setTimeout(() => ov.classList.remove('finishing'), 450);
    } else if (show) ov.classList.remove('finishing');
    ov.classList.toggle('active', show);
    const t = document.getElementById('loadingText');
    if (t) t.textContent = show && text ? text : '';
    const h = document.getElementById('loadingHint');
    clearTimeout(_loadingHintTimer);
    if (h) {
        h.hidden = true;
        h.textContent = show && hint ? hint : '';
        if (show && hint) _loadingHintTimer = setTimeout(() => { h.hidden = false; }, 6000);
    }
}

// Signing in is not over when signIn() resolves: the profile is read next,
// slowly on a weak signal. The busy state lasts until a screen is shown —
// the app, the pending screen or the sign-in screen again.
let _authBusy = false;
let _authBusyTimer = null;
function setAuthBusy(formId, label, text, hint) {
    _authBusy = true;
    showLoading(true, text, hint);
    setFormBusy(formId, true, label);
    clearTimeout(_authBusyTimer);
    // Safety net: never leave the overlay up if no screen ever follows.
    // 2.51.6: and say why the form is back. Without a word it looked as if
    // the sign-in had failed, and people typed their password again while the
    // first sign-in was still on its way (it still finishes if it gets through).
    _authBusyTimer = setTimeout(() => {
        if (!_authBusy) return;
        signinTraceStall();
        releaseAuthBusy();
        showAuthError(formId === 'signUpForm' ? 'signUpError' : 'signInError',
            'This is taking much longer than usual: the connection to the Firebase / Google servers is not getting through. '
            + 'Keep this page open — you are let in as soon as it does — or try another network (a phone hotspot, for example). '
            + 'If it only happens on one Wi-Fi, its firewall may be blocking *.googleapis.com, www.gstatic.com or www.google.com.');
    }, 45000);
}
function releaseAuthBusy() {
    clearTimeout(_authBusyTimer);
    if (!_authBusy) return;
    _authBusy = false;
    showLoading(false);
    setFormBusy('signInForm', false);
    setFormBusy('signUpForm', false);
}

// Disables the form's submit buttons while it is being sent, so a second tap
// on a slow signal does not send it twice.
function setFormBusy(formId, busy, busyLabel) {
    const form = document.getElementById(formId);
    if (!form) return;
    form.querySelectorAll('button[type="submit"]').forEach(b => {
        if (busy) {
            if (!b.dataset.idleHtml) b.dataset.idleHtml = b.innerHTML;
            b.disabled = true;
            if (busyLabel) b.textContent = busyLabel;
        } else {
            b.disabled = false;
            if (b.dataset.idleHtml) { b.innerHTML = b.dataset.idleHtml; delete b.dataset.idleHtml; }
        }
    });
}

// A value as a JS string literal that is safe INSIDE an HTML attribute such as
// onclick="fn(${jsArg(id)})". escapeHtml alone is not: the browser decodes
// &#39; back to ' before the handler runs, so '${escapeHtml(x)}' lets a
// stored value close the string and run code. JSON.stringify escapes quotes,
// backslashes and line breaks; escapeHtml then protects the attribute.
function jsArg(v) { return escapeHtml(JSON.stringify(String(v == null ? '' : v))); }
// The same for a list of strings.
function jsArgList(list) { return escapeHtml(JSON.stringify((list || []).map(v => String(v == null ? '' : v)))); }

// A stored photo is a base64 image data URL, or (2.17.0) a download URL of
// this project's Cloud Storage bucket. Anything else — a value written
// straight to Firestore with a quote in it — renders nothing instead of
// becoming markup.
const STORAGE_URL_RE = /^https:\/\/firebasestorage\.googleapis\.com\/v0\/b\/ot-monitoring-tractor\.firebasestorage\.app\/o\/[A-Za-z0-9%._~\-]+\?alt=media(&token=[A-Za-z0-9-]+)?$/;
function safeImageSrc(v) {
    const s = String(v == null ? '' : v);
    return /^data:image\/(png|jpe?g|webp|gif);base64,[A-Za-z0-9+\/=\s]+$/.test(s) || STORAGE_URL_RE.test(s) ? s : '';
}

// 2.35.0: the attributes of an <img> that shows a photo small. A photo in
// Storage starts as a 1-pixel placeholder and takes its thumbnail (<file>_t)
// as soon as the placeholder has loaded — the full photo if there is none yet.
// The full photo itself is fetched only when someone opens it.
const _THUMB_BLANK = 'data:image/gif;base64,R0lGODlhAQABAAAAACH5BAEKAAEALAAAAAABAAEAAAICTAEAOw==';
function thumbAttrs(v, anySrc) {
    const s = anySrc ? String(v == null ? '' : v) : safeImageSrc(v);
    if (!s || !STORAGE_URL_RE.test(s)) return `src="${escapeHtml(s)}"`;
    return `src="${_THUMB_BLANK}" data-full="${escapeHtml(s)}" onload="thumbLoad(this)"`;
}
function thumbLoad(img) {
    img.onload = null; img.removeAttribute('onload');
    const full = img.dataset.full || '';
    const set = u => { img.onerror = () => { img.onerror = null; img.src = full; }; img.src = u || full; };
    if (!window.cloud || typeof window.cloud.photoThumbUrl !== 'function') { set(''); return; }
    Promise.resolve(window.cloud.photoThumbUrl(full)).then(set, () => set(''));
}

// For showToast, which renders text: the value as a string, nothing escaped.
function plainText(v) { return String(v == null ? '' : v); }

function escapeHtml(v) {
    return String(v == null ? '' : v)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

function formatDuration(ms) {
    if (!ms || ms < 0) return '0h';
    const h = ms / 3600000;
    if (h < 1) return Math.round(ms / 60000) + 'm';
    if (h < 24) return h.toFixed(1) + 'h';
    const d = h / 24;
    return d.toFixed(1) + 'd';
}

// ============================================================
// NAVIGATION
// ============================================================

function navigateTo(view) {
    // Per-user access gating: the user needs at least 'view' on the area.
    if (GATED_VIEWS.includes(view) && !canViewView(view)) {
        showToast('You do not have access to this menu', 'warning');
        view = 'dashboard';
    }
    if ((view === 'users' || view === 'calendar') && !isOwner()) {
        showToast('Owner only', 'warning');
        view = 'dashboard';
    }

    const leavingScroll = _pageScroll();
    document.getElementById('viewDashboard').style.display = (view === 'dashboard') ? 'block' : 'none';
    document.getElementById('viewEditUnits').style.display = (view === 'editUnits') ? 'block' : 'none';
    const implView = document.getElementById('viewImplements');
    if (implView) implView.style.display = (view === 'implements') ? 'block' : 'none';
    const damageView = document.getElementById('viewDamage');
    if (damageView) damageView.style.display = (view === 'damage') ? 'block' : 'none';
    const licenseView = document.getElementById('viewLicenseStock');
    if (licenseView) licenseView.style.display = (view === 'licenseStock') ? 'block' : 'none';
    const teamView = document.getElementById('viewTeam');
    if (teamView) teamView.style.display = (view === 'team') ? 'block' : 'none';
    const whView = document.getElementById('viewWarehouse');
    if (whView) whView.style.display = (view === 'warehouse') ? 'block' : 'none';
    const prView = document.getElementById('viewPurchase');
    if (prView) prView.style.display = (view === 'purchase') ? 'block' : 'none';
    const wrView = document.getElementById('viewWeeklyReport');
    if (wrView) wrView.style.display = (view === 'weeklyReport') ? 'block' : 'none';
    const tkView = document.getElementById('viewTickets');
    if (tkView) tkView.style.display = (view === 'tickets') ? 'block' : 'none';
    const pjView = document.getElementById('viewProjects');
    if (pjView) pjView.style.display = (view === 'projects') ? 'block' : 'none';
    const lcView = document.getElementById('viewLearning');
    if (lcView) lcView.style.display = (view === 'learning') ? 'block' : 'none';
    const leaderView = document.getElementById('viewLeader');
    if (leaderView) leaderView.style.display = (view === 'leader') ? 'block' : 'none';
    const insView = document.getElementById('viewInspection');
    if (insView) insView.style.display = (view === 'inspection') ? 'block' : 'none';
    const usersView = document.getElementById('viewUsers');
    if (usersView) usersView.style.display = (view === 'users') ? 'block' : 'none';
    const calView = document.getElementById('viewCalendar');
    if (calView) calView.style.display = (view === 'calendar') ? 'block' : 'none';
    const m3View = document.getElementById('viewModels3d');
    if (m3View) m3View.style.display = (view === 'models3d') ? 'block' : 'none';
    const bastView = document.getElementById('viewBast');
    if (bastView) bastView.style.display = (view === 'bast') ? 'block' : 'none';

    const changed = currentView !== view;
    currentView = view;
    _pushViewHistory(view, leavingScroll);
    markActiveNav();
    // A new page opens at its top. On a phone the old scroll position carried
    // over, so a page picked from the menu often opened at its last card and
    // footer. Back restores the old position instead (popstate handler).
    if (changed && !_navFromHistory) _setPageScroll(0);

    // Once cloud sync is live, the in-memory arrays ARE the data — the
    // snapshots keep them current. Re-reading localStorage here swapped them
    // for whatever the cache last managed to store: when the quota was full,
    // that was an older copy, and the next edit pushed it back to the cloud.
    const fromCache = !cloudInitialized;

    if (view === 'dashboard') {
        if (fromCache) loadFromStorage();
        if (globalData.length > 0) {
            document.getElementById('emptyState').style.display = 'none';
            document.getElementById('dashboardContent').style.display = 'block';
            filteredData = scopeDashUnits();
            clearFilter();
            checkPendingAlerts();
        } else {
            document.getElementById('emptyState').style.display = '';
            document.getElementById('dashboardContent').style.display = 'none';
        }
    }

    if (view === 'editUnits') {
        if (fromCache) loadFromStorage();
        renderEditTable();
    }

    if (view === 'implements') {
        if (fromCache) loadImplements();
        renderImplementsTable();
        if (changed) {
            let t = 'profiles';
            try { t = sessionStorage.getItem('ot.implTab') || 'profiles'; } catch (_) {}
            _implOwnEdit = false;
            switchImplementTab(t);
        }
    }

    if (view === 'damage' && currentView !== 'damage') damageUnitFilter = '';
    if (view === 'damage') {
        if (fromCache) loadDamages();
        populateDamageUnitSelect();
        renderDamageTable();
    }

    if (view === 'licenseStock') {
        if (fromCache) loadLicenseStock();
        populateLicenseTypeList();
        renderLicenseSummary();
        renderLicenseStockTable();
    }

    if (view === 'team') {
        populateWorkLogFilters();
        renderTeamView();
    }

    if (view === 'warehouse') {
        populateWarehouseFilters();
        renderWarehouseView();
    }

    if (view === 'purchase') renderPurchaseView();
    if (view === 'projects' && typeof renderProjectsView === 'function') renderProjectsView();
    if (view === 'tickets' && typeof renderTicketsView === 'function') renderTicketsView();
    if (view === 'weeklyReport' && typeof renderWeeklyReportView === 'function') renderWeeklyReportView();
    if (view === 'learning') renderLearningView();
    if (view === 'calendar' && typeof renderCalendarView === 'function') renderCalendarView();
    if (view === 'models3d' && typeof renderModels3dView === 'function') renderModels3dView();
    if (view === 'bast' && typeof renderBastView === 'function') renderBastView();
    if (typeof twRefresh === 'function') twRefresh();   // 2.42.0: long lists measured once their page shows

    if (view === 'inspection') renderInspectionView();

    if (view === 'leader') {
        // Pending sign-ups only load once the owner's user subscription runs.
        if (isOwner()) ensureUsersSubscription();
        renderLeaderView();
    }

    if (view === 'users') {
        ensureUsersSubscription();
        renderUsersView();
    }
    // Page-level UI (headers, switches) listens instead of growing this function.
    document.dispatchEvent(new CustomEvent('ot:view', { detail: { view } }));
}

// ---- Sidebar: one link per page (design F) ----
// Dashboard, Units and Damage are each ONE page; the equipment group is
// picked on the page itself, and the link opens it on the group last shown
// there. goNav(view, group) still opens a page straight on a given group
// (the tests use it to set up a page).
function goNav(view, group) {
    navigateTo(view);
    if (currentView !== view) return;   // refused for lack of access
    if (group) {
        // Switching group on the same page (Agricultural → Heavy) is a new
        // page to the person too.
        _setPageScroll(0);
        if (view === 'dashboard') setDashGroup(group);
        else if (view === 'editUnits') switchEditUnitsGroup(group);
        else if (view === 'damage') setDamageGroup(group === 'all' ? '' : group);
    }
    markActiveNav();
}

// The link of the page on screen lights up — in the sidebar and in the
// phone's bottom bar — and the phone's top row names the page. Pages without
// a button of their own in the bottom bar are reached through More, so More
// lights up for them.
// ---- Side menu categories open and close (2.51.0) ----
// Fleet / Operations / Admin each fold like a dropdown under its heading. The category of the
// page on screen always stays open; what someone folded is remembered on this device. A folded
// category shows the sum of its links' badges on its heading, so nothing waiting is hidden.
const NAV_FOLD_KEY = 'otNavFolded';
function _navFolded() { try { const v = JSON.parse(localStorage.getItem(NAV_FOLD_KEY) || '[]'); return Array.isArray(v) ? v : []; } catch (_) { return []; } }
function _navSaveFolded(list) { try { localStorage.setItem(NAV_FOLD_KEY, JSON.stringify(list)); } catch (_) {} }
function initNavGroups() {
    document.querySelectorAll('.sidebar__nav .nav-group').forEach(grp => {
        const label = grp.querySelector(':scope > .nav-group__label');
        if (!label || label.dataset.fold) return;
        label.dataset.fold = '1';
        label.setAttribute('role', 'button');
        label.tabIndex = 0;
        label.classList.add('nav-group__toggle');
        label.insertAdjacentHTML('beforeend', '<span class="nav-group__sum" hidden></span><svg class="nav-group__chev" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m6 9 6 6 6-6"/></svg>');
        // 2.51.1: the links move into a box that slides open and shut (style.css .nav-group__items).
        const box = document.createElement('div'), inner = document.createElement('div');
        box.className = 'nav-group__items'; box.id = label.id + 'Items'; inner.className = 'nav-group__inner';
        [...grp.children].filter(el => el !== label).forEach(el => inner.appendChild(el));
        box.appendChild(inner); grp.appendChild(box);
        label.setAttribute('aria-controls', box.id);
        const toggle = () => toggleNavGroup(label.id);
        label.addEventListener('click', toggle);
        label.addEventListener('keydown', e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle(); } });
    });
    // Badges change all over the app: the folded headings follow them.
    const nav = document.querySelector('.sidebar__nav');
    if (nav && !nav.dataset.foldWatch) {
        nav.dataset.foldWatch = '1';
        new MutationObserver(() => navGroupsSync()).observe(nav, { subtree: true, characterData: true, childList: true, attributes: true, attributeFilter: ['style'] });
    }
    navGroupsSync();
}
function toggleNavGroup(id) {
    const grp = document.getElementById(id) && document.getElementById(id).closest('.nav-group');
    if (!grp) return;
    // The category of the page on screen cannot be folded away.
    if (grp.querySelector('.nav__link.active') && !grp.classList.contains('nav-group--folded')) return;
    const folded = _navFolded().filter(x => x !== id);
    if (!grp.classList.contains('nav-group--folded')) folded.push(id);
    _navSaveFolded(folded);
    navGroupsSync();
}
let _navSyncing = false;
function navGroupsSync() {
    if (_navSyncing) return;
    _navSyncing = true;
    try {
        const folded = new Set(_navFolded());
        document.querySelectorAll('.sidebar__nav .nav-group').forEach(grp => {
            const label = grp.querySelector(':scope > .nav-group__label[data-fold]');
            if (!label) return;
            const fold = folded.has(label.id) && !grp.querySelector('.nav__link.active');
            if (grp.classList.contains('nav-group--folded') !== fold) grp.classList.toggle('nav-group--folded', fold);
            // A folded box cannot be reached with Tab or read aloud.
            const box = grp.querySelector(':scope > .nav-group__items');
            if (box && box.inert !== fold) box.inert = fold;
            if (label.getAttribute('aria-expanded') !== String(!fold)) label.setAttribute('aria-expanded', String(!fold));
            const sum = label.querySelector('.nav-group__sum');
            let n = 0;
            if (fold) grp.querySelectorAll('.nav__link .nav__badge').forEach(bd => {
                const link = bd.closest('.nav__link');
                if (link.style.display === 'none' || bd.style.display === 'none' || bd.hidden) return;
                n += parseInt(bd.textContent, 10) || 0;
            });
            // Drawn from data-n (CSS), so the heading's own text stays just its name.
            const txt = n ? String(n) : '';
            if (sum && (sum.dataset.n || '') !== txt) { sum.dataset.n = txt; sum.setAttribute('aria-label', n ? `${n} waiting` : ''); }
            if (sum && sum.hidden !== !n) sum.hidden = !n;
        });
    } finally { _navSyncing = false; }
}

function markActiveNav() {
    const mark = (el, on) => {
        el.classList.toggle('active', on);
        if (on) el.setAttribute('aria-current', 'page'); else el.removeAttribute('aria-current');
    };
    document.querySelectorAll('.nav__link').forEach(el => mark(el, !!el.dataset.view && el.dataset.view === currentView));
    let inBar = false;
    document.querySelectorAll('.bottom-nav__item[data-bnav]').forEach(el => {
        const on = el.dataset.bnav === currentView && !el.hidden;
        inBar = inBar || on;
        mark(el, on);
    });
    const more = document.querySelector('.bottom-nav__more');
    if (more) more.classList.toggle('active', !inBar);
    if (typeof navGroupsSync === 'function') navGroupsSync();
    const title = document.getElementById('topbarTitle');
    const name = document.querySelector(`.nav__link[data-view="${currentView}"] .nav__text`);
    if (title) title.textContent = name ? name.textContent : 'Dashboard';
}

// Areas that make someone "work with" a group, for the menu only.
const NAV_GROUP_AREAS = {
    tractor: ['editUnits', 'implements', 'damage', 'licenseStock'],
    heavy:   ['editUnits', 'damage', 'inspection', 'inspectionApprove']
};
// Pages that belong to one equipment group: listed only for someone who may
// see that group. Access already closes them for an account limited to the
// other group (effectiveAccess); the menu checks the limit itself as well,
// so it never offers a page of the other group.
const NAV_PAGE_GROUP = { implements: 'tractor', licenseStock: 'tractor', inspection: 'heavy' };

function updateNavGroups() {
    const both = hasHeavyUnits() && hasTractorUnits();
    const works = { tractor: NAV_GROUP_AREAS.tractor.some(a => hasAccess(a, 'view')),
                    heavy:   NAV_GROUP_AREAS.heavy.some(a => hasAccess(a, 'view')) };
    // Someone who works with one group only lands on that group's dashboard
    // — not on the other group's, which is not their work.
    const only = works.heavy && !works.tractor ? 'heavy' : works.tractor && !works.heavy ? 'tractor' : '';
    if (only && both && dashGroupPref !== only) {
        if (currentView === 'dashboard') setDashGroup(only, { persist: false });
        else dashGroupPref = only;
    }
    // Per-area access was applied by applyAccessVisibility(); the group limit
    // closes the other group's pages on top of it.
    document.querySelectorAll('.sidebar__nav .nav__link[data-view]').forEach(el => {
        const g = NAV_PAGE_GROUP[el.dataset.view];
        if (g && !unitScopeAllows(g)) el.style.display = 'none';
    });
    // Phone bottom bar: a page the person cannot open has no button.
    document.querySelectorAll('.bottom-nav__item[data-bnav]').forEach(el => {
        const v = el.dataset.bnav;
        el.hidden = (GATED_VIEWS.includes(v) && !canViewView(v)) ||
                    (!!NAV_PAGE_GROUP[v] && !unitScopeAllows(NAV_PAGE_GROUP[v]));
    });
    // A heading whose links are all hidden goes too.
    document.querySelectorAll('.sidebar__nav .nav-group').forEach(grp => {
        const any = [...grp.querySelectorAll('.nav__link')].some(l => l.style.display !== 'none');
        grp.style.display = any ? '' : 'none';
    });
    markActiveNav();
    updateMenuButtonLabel();
}

// ============================================================
// LOCAL STORAGE
// ============================================================

function saveToStorage(data) {
    // A limited session's list must never become this device's copy: the next
    // full session would save it into the rollback ring, and restoring that
    // would delete the other group.
    if (isUnitScoped()) return;
    try {
        const next = JSON.stringify(data);
        let prev = null;
        try { prev = localStorage.getItem(STORAGE_KEY); } catch (_) {}
        localStorage.setItem(STORAGE_KEY, next);
        // The ring keeps what was there BEFORE this save. Storing the state
        // after it made the newest entry always identical to the live data —
        // three slots, two rollback points.
        if (prev && prev !== next) {
            try { writeAutoBackup(JSON.parse(prev)); } catch (_) { /* unreadable old copy: nothing to keep */ }
        }
    } catch (e) {
        showToast('Storage full. Data not saved.', 'error');
    }
}

function writeAutoBackup(data) {
    try {
        const ring = JSON.parse(localStorage.getItem(BACKUP_RING_KEY) || '[]');
        if (!Array.isArray(data)) return;
        // The same state twice is one rollback point, not two.
        const last = ring[ring.length - 1];
        if (last && JSON.stringify(last.units) === JSON.stringify(data)) return;
        ring.push({ at: Date.now(), count: data.length, units: data });
        while (ring.length > BACKUP_RING_SIZE) ring.shift();
        localStorage.setItem(BACKUP_RING_KEY, JSON.stringify(ring));
        _autoBackupFailed = false;
    } catch (e) {
        // This used to be swallowed in silence, which is the worst possible
        // place for silence: the ring quietly stopped updating while the owner
        // went on believing they had three rollback points. Said once per
        // failure run so a full disk does not become a wall of toasts.
        console.error('[backup] auto backup failed:', e);
        if (!_autoBackupFailed) {
            _autoBackupFailed = true;
            showToast('Automatic backup stopped — browser storage is full. Export a backup now.', 'error');
        }
    }
}

function loadFromStorage() {
    try {
        const raw = localStorage.getItem(STORAGE_KEY);
        if (raw) {
            applyUnitScopeToData({ units: JSON.parse(raw) });
            return globalData.length > 0;
        }
    } catch (e) { /* ignore */ }
    applyUnitScopeToData({ units: [] });
    return false;
}

// ============================================================
// INDEXEDDB — ATTACHMENT STORAGE
// ============================================================

const ATTACH_DB_NAME = 'tractorAttachments';
const ATTACH_DB_VERSION = 1;
const ATTACH_STORE = 'files';
const ATTACH_MAX_SIZE = 5 * 1024 * 1024;
const ATTACH_MAX_PER_UNIT = 10;
const ATTACH_ALLOWED_EXT = ['.pdf', '.csv', '.doc', '.docx', '.xls', '.xlsx'];

let _attachDb = null;

function attachDbOpen() {
    if (_attachDb) return Promise.resolve(_attachDb);
    return new Promise((resolve, reject) => {
        if (!window.indexedDB) { reject(new Error('IndexedDB not available')); return; }
        const req = indexedDB.open(ATTACH_DB_NAME, ATTACH_DB_VERSION);
        req.onupgradeneeded = e => {
            const db = e.target.result;
            if (!db.objectStoreNames.contains(ATTACH_STORE)) {
                const store = db.createObjectStore(ATTACH_STORE, { keyPath: 'id' });
                store.createIndex('unitId', 'unitId', { unique: false });
            }
        };
        req.onsuccess = () => { _attachDb = req.result; resolve(_attachDb); };
        req.onerror = () => reject(req.error);
    });
}

function attachDbPut(record) {
    return attachDbOpen().then(db => new Promise((resolve, reject) => {
        const tx = db.transaction(ATTACH_STORE, 'readwrite');
        tx.objectStore(ATTACH_STORE).put(record);
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
    }));
}

function attachDbGet(id) {
    return attachDbOpen().then(db => new Promise((resolve, reject) => {
        const tx = db.transaction(ATTACH_STORE, 'readonly');
        const req = tx.objectStore(ATTACH_STORE).get(id);
        req.onsuccess = () => resolve(req.result || null);
        req.onerror = () => reject(req.error);
    }));
}

function attachDbDelete(ids) {
    if (!ids || ids.length === 0) return Promise.resolve();
    return attachDbOpen().then(db => new Promise((resolve, reject) => {
        const tx = db.transaction(ATTACH_STORE, 'readwrite');
        const store = tx.objectStore(ATTACH_STORE);
        ids.forEach(id => store.delete(id));
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
    }));
}

function generateAttachId() {
    return 'att_' + Date.now() + '_' + Math.random().toString(36).slice(2, 7);
}

function formatFileSize(bytes) {
    if (bytes < 1024) return bytes + ' B';
    if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB';
    return (bytes / (1024 * 1024)).toFixed(1) + ' MB';
}

function attachFileIcon(name) {
    const ext = (name || '').split('.').pop().toLowerCase();
    if (ext === 'pdf') return 'fa-file-pdf';
    if (ext === 'csv') return 'fa-file-csv';
    if (ext === 'doc' || ext === 'docx') return 'fa-file-word';
    if (ext === 'xls' || ext === 'xlsx') return 'fa-file-excel';
    return 'fa-file';
}

// ---- Attachment UI in Edit Table ----

let _currentAttachUnitId = null;
let _pendingAttachPurge = [];

function triggerAttachUpload(unitId) {
    if (!requireEdit('editUnits')) return;
    _currentAttachUnitId = unitId;
    document.getElementById('attachFileInput').click();
}

async function handleAttachFileChange(e) {
    const files = e.target.files;
    if (!files || files.length === 0) return;
    const unitId = _currentAttachUnitId;
    if (!unitId) return;

    const unit = globalData.find(d => d.id === unitId);
    if (!unit) return;
    if (!unit.attachments) unit.attachments = [];

    const currentCount = unit.attachments.length;
    let added = 0;

    for (const file of files) {
        if (currentCount + added >= ATTACH_MAX_PER_UNIT) {
            showToast(`Max ${ATTACH_MAX_PER_UNIT} files per unit`, 'warning');
            break;
        }
        const ext = '.' + file.name.split('.').pop().toLowerCase();
        if (!ATTACH_ALLOWED_EXT.includes(ext)) {
            showToast(`"${file.name}" — file type not supported (PDF, CSV, Word, Excel only)`, 'warning');
            continue;
        }
        if (file.size > ATTACH_MAX_SIZE) {
            showToast(`"${file.name}" — exceeds the 5MB limit`, 'warning');
            continue;
        }

        const attId = generateAttachId();
        const meta = { id: attId, name: file.name, type: file.type, size: file.size, addedAt: new Date().toISOString() };
        try {
            await attachDbPut({ id: attId, unitId, name: file.name, type: file.type, size: file.size, addedAt: meta.addedAt, blob: file });
            unit.attachments.push(meta);
            added++;
        } catch (err) {
            showToast(`Failed to save "${file.name}": ${err.message}`, 'error');
        }
    }

    if (added > 0) {
        saveToStorage(globalData);
        cloudPushUnits([unit]);
        renderEditTable();
        showToast(`${added} file(s) attached`, 'success');
    }

    e.target.value = '';
    _currentAttachUnitId = null;
}

async function downloadAttachment(attId) {
    try {
        const record = await attachDbGet(attId);
        if (!record || !record.blob) {
            showToast('File not available on this device — it was uploaded from another device. Use Export/Import Backup.', 'warning');
            return;
        }
        const blob = record.blob instanceof Blob ? record.blob : new Blob([record.blob], { type: record.type });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = record.name;
        a.click();
        URL.revokeObjectURL(url);
    } catch (err) {
        showToast('Failed to download file: ' + err.message, 'error');
    }
}

async function removeAttachment(unitId, attId) {
    if (!requireEdit('editUnits')) return;
    if (!confirm('Delete this attachment?')) return;
    const unit = globalData.find(d => d.id === unitId);
    if (!unit) return;

    try {
        await attachDbDelete([attId]);
    } catch (err) { /* best effort */ }

    unit.attachments = (unit.attachments || []).filter(a => a.id !== attId);
    saveToStorage(globalData);
    cloudPushUnits([unit]);
    renderEditTable();
    showToast('Attachment deleted', 'success');
}

function renderAttachCell(d) {
    const atts = d.attachments || [];
    let html = '<div class="attach-cell">';
    if (atts.length === 0) {
        html += '<span class="attach-empty">No files</span>';
    }
    atts.forEach(att => {
        // Attachment metadata rides on the unit document, so treat it as data
        // anyone with unit-edit rights could have written.
        const a = { ...att, name: String((att && att.name) || ''), size: Number(att && att.size) || 0 };
        const ext = a.name.split('.').pop().toLowerCase();
        const shortName = a.name.length > 18 ? a.name.slice(0, 15) + '…' + a.name.slice(a.name.lastIndexOf('.')) : a.name;
        html += `<div class="attach-chip attach-chip--${escapeHtml(ext)}" title="${escapeHtml(a.name)} (${escapeHtml(formatFileSize(a.size))})">
            <i class="fas ${escapeHtml(attachFileIcon(a.name))}"></i>
            <span class="attach-chip__name">${escapeHtml(shortName)}</span>
            <button class="btn-icon attach-chip__dl" title="Download" onclick="downloadAttachment(${jsArg(a.id)})"><i class="fas fa-download"></i></button>
            <button class="btn-icon attach-chip__rm" title="Delete" onclick="removeAttachment(${jsArg(d.id)},${jsArg(a.id)})"><i class="fas fa-xmark"></i></button>
        </div>`;
    });
    html += `<button class="btn-icon attach-upload-btn" title="Upload file" onclick="triggerAttachUpload(${jsArg(d.id)})"><i class="fas fa-paperclip"></i></button>`;
    html += '</div>';
    return html;
}

// Compare two field values the way the audit log will store them. logEvent
// coerces both sides through String(), so 2020 and '2020' land as the same
// entry — a strict !== here records a "change" whose Sebelum and Sesudah
// columns read identically on screen. Values arrive as strings from forms and
// CSV but as numbers from a JSON backup, so this is not hypothetical.
function sameStoredValue(a, b) {
    return String(a == null ? '' : a).trim() === String(b == null ? '' : b).trim();
}

// Last-resort client-side gate on every write to the units collection.
//
// Every other guard in this file sits at the call site, so a new caller
// inherits no protection at all. That is exactly how four automatic
// migrations came to rewrite unit names, licences and site assignments under
// accounts that had no edit rights: the rules rejected the writes, but
// logEvent had already recorded them, so the history filled with changes that
// never happened. Guarding the writers themselves means a future caller has to
// opt out deliberately instead of merely forgetting.
//
// Silent by design. Legitimate callers already went through
// requireEdit('editUnits'), which shows the message; a loop over hundreds of
// units must not raise hundreds of toasts.
function canWriteUnits(what) {
    if (hasAccess('editUnits', 'edit')) return true;
    console.warn(`[access] ${what} blocked — no edit rights on units`);
    return false;
}

function addUnits(newUnits) {
    if (!canWriteUnits('addUnits')) {
        return { added: 0, skipped: (newUnits || []).length, skippedDetails: [] };
    }
    const existingSNs = new Set(globalData.map(d => (d.sn || '').toLowerCase()));
    const toAdd = [];
    const skippedDetails = [];
    let skipped = 0;

    const existingById = new Map(globalData.map(d => [d.id, d]));
    newUnits.forEach(u => {
        // Group first. addUnits never invents a group — callers that create a
        // unit stamp it — but it refuses one it cannot read, and refuses an id
        // that already belongs to a unit of the other group.
        const k = 'unitGroup' in u ? normalizeGroupKey(u.unitGroup) : '';
        if (k === null) {
            skipped++;
            skippedDetails.push({ name: u.name, sn: u.sn, reason: `Group "${u.unitGroup}" not recognized` });
            return;
        }
        // Stored on every new unit (a missing one meaning Agricultural, as
        // always): accounts limited to one group read only stamped units.
        u.unitGroup = k || 'tractor';
        if (u.id && existingById.has(u.id) && unitGroupOf(existingById.get(u.id)) !== unitGroupOf(u)) {
            skipped++;
            skippedDetails.push({ name: u.name, sn: u.sn, reason: 'ID already used by a unit in the other group' });
            return;
        }
        // A unit never carries the other group's fields. Tractor inputs today
        // carry none, so for them this deletes nothing.
        otherGroup(unitGroupOf(u)).onlyFields.forEach(f => { delete u[f]; });

        if (!u.id) u.id = generateId();
        const snLower = (u.sn || '').toLowerCase();
        if (snLower && existingSNs.has(snLower)) {
            skipped++;
            skippedDetails.push({ name: u.name, sn: u.sn, reason: 'Duplicate serial number' });
        } else {
            if (!u.downtimeHistory) u.downtimeHistory = [];
            if (!isGood(u.status)) {
                u.breakdownStartedAt = Date.now();
                if (!u.breakdownReason) u.breakdownReason = 'Diset via impor CSV';
            }
            toAdd.push(u);
            if (snLower) existingSNs.add(snLower);
        }
    });

    if (toAdd.length > 0) {
        globalData = [...globalData, ...toAdd];
        saveToStorage(globalData);
        recordChange({ type: 'added', detail: `${toAdd.length} unit(s) added` });
        toAdd.forEach(u => logEvent({ action: 'add', unitId: u.id, unitName: u.name, after: u.sn }));
        cloudPushUnits(toAdd);
    }

    return { added: toAdd.length, skipped, skippedDetails };
}

// The write firewall for unit groups. Drops undefined (Firestore here has no
// ignoreUndefinedProperties), drops unitGroup (a group is set once, at
// creation), and drops fields owned by the other group — so no path, however
// it was reached, can write GPS onto an excavator or Camera AI onto a tractor.
// Two exceptions, both Periksa Data: clearing such a stray field to ''
// (clearStray), and naming the group of a unit whose stored group is
// unreadable (setGroup). A readable group can never be changed.
function guardUnitFields(before, fields, opts) {
    const g = unitGroupOf(before);
    const unreadable = hasUnreadableGroup(before);
    const out = {};
    const dropped = [];
    Object.keys(fields || {}).forEach(k => {
        const v = fields[k];
        if (v === undefined) { dropped.push(k); return; }
        if (k === 'unitGroup') {
            // The one way to set a group after creation: Periksa Data naming
            // the group of a unit whose stored group cannot be read. A
            // readable group stays immutable.
            const to = normalizeGroupKey(v);
            if (opts && opts.setGroup && unreadable && to) { out[k] = to; return; }
            dropped.push(k); return;
        }
        // An unreadable group owns neither group's fields: writing GPS or
        // Camera AI would be a guess about what the unit is.
        if (unreadable && (TRACTOR_ONLY_FIELDS.includes(k) || HEAVY_ONLY_FIELDS.includes(k))) { dropped.push(k); return; }
        if (!fieldAllowedForGroup(k, g) && !(opts && opts.clearStray && v === '')) { dropped.push(k); return; }
        out[k] = v;
    });
    if (dropped.length) console.warn(`[group] ${dropped.join(', ')} diabaikan untuk unit `
        + (unreadable ? `berkelompok "${before.unitGroup}" (tidak dikenal)` : groupDef(g).shortLabel));
    return out;
}

function updateUnit(id, fields, opts) {
    if (!canWriteUnits('updateUnit')) return false;
    const idx = globalData.findIndex(d => d.id === id);
    if (idx === -1) return false;

    const before = { ...globalData[idx] };
    const guarded = guardUnitFields(before, fields, opts);
    // Only a payload the guard emptied is refused; updateUnit(id, {}) keeps
    // today's behaviour.
    if (Object.keys(fields || {}).length && !Object.keys(guarded).length) return false;
    fields = guarded;
    const unit = { ...before, ...fields };

    // Downtime tracking when status changes
    if (fields.status !== undefined && fields.status !== before.status) {
        trackStatusChange(unit, before.status, fields.status);
    }

    globalData[idx] = unit;
    saveToStorage(globalData);
    cloudPushUnits([unit]);
    recordChange({ type: 'updated', detail: `Unit "${unit.name}" updated` });

    // Log each field change
    Object.keys(fields).forEach(field => {
        if (field === 'id' || field === 'downtimeHistory' || field === 'breakdownStartedAt') return;
        if (!sameStoredValue(before[field], fields[field])) {
            logEvent({
                action: 'update',
                unitId: id,
                unitName: unit.name,
                field,
                before: before[field],
                after: fields[field]
            });
        }
    });
    return true;
}

// Bulk-update existing units from parsed CSV rows, matched by serial number.
// Only non-empty CSV fields are applied so a partial CSV (e.g. just
// "Serial Number, Tahun Penerimaan") never blanks out other data.
// Storage/cloud/changelog are written once for the whole batch.
const CSV_UPDATABLE_FIELDS = [
    'name', 'model', 'implement', 'status', 'display', 'gps', 'steering', 'jdlink', 'site',
    'yearReceived', 'userCategory', 'gpsLicense', 'licenseDisplay',
    'gpsLicenseStartDate', 'gpsLicenseEndDate',
    'displayLicenseStartDate', 'displayLicenseEndDate', 'remarks', 'breakdownReason'
];

function bulkUpdateUnitsFromCSV(parsedUnits) {
    if (!canWriteUnits('bulkUpdateUnitsFromCSV')) {
        return { updated: 0, unchanged: 0, failed: [] };
    }
    const bySN = new Map();
    globalData.forEach(d => { const k = (d.sn || '').toLowerCase(); if (k) bySN.set(k, d); });

    let updated = 0, unchanged = 0;
    const failed = [];
    const changedUnits = [];

    parsedUnits.forEach(p => {
        const existing = bySN.get((p.sn || '').toLowerCase());
        if (!existing) {
            failed.push({ sn: p.sn, reason: 'Serial number not found' });
            return;
        }

        const idx = globalData.findIndex(d => d.id === existing.id);
        if (idx === -1) {
            failed.push({ sn: p.sn, reason: 'Unit not found' });
            return;
        }

        const before = { ...globalData[idx] };
        const g = unitGroupOf(before);
        if (hasUnreadableGroup(before)) {
            failed.push({ sn: p.sn, reason: `Unit group "${before.unitGroup}" not recognized — set it first via Data Check` });
            return;
        }
        // A row that names a group can only update a unit of that group: a
        // CSV never moves a unit between groups.
        if (csvExplicitGroup.has(p) && normalizeGroupKey(p.unitGroup) !== g) {
            failed.push({ sn: p.sn, reason: 'Group in the CSV differs from the unit — not moved' });
            return;
        }
        // Nor does a file whose columns belong to the other group: its values
        // for this unit would be dropped and only name/status would land —
        // on what is most likely the wrong unit.
        if (csvInferredGroup.has(p) && p.unitGroup !== g) {
            failed.push({ sn: p.sn, reason: `This file's columns belong to ${groupDef(p.unitGroup).label}, `
                + `but this SN belongs to a ${groupDef(g).label} unit — not updated` });
            return;
        }
        const fields = {};
        (g === 'heavy' ? HEAVY_CSV_UPDATABLE_FIELDS : CSV_UPDATABLE_FIELDS).forEach(f => {
            const val = p[f];
            if (val !== undefined && val !== null && String(val).trim() !== '' &&
                !sameStoredValue(val, before[f])) {
                fields[f] = val;
            }
        });

        if (Object.keys(fields).length === 0) {
            unchanged++;
            return;
        }

        // A CSV can push a unit into Breakdown without naming a reason, which
        // leaves the Alasan Breakdown column blank — the same gap Bulk Edit
        // already guards against. Keep a real reason if one is already on the
        // unit, otherwise record where it came from.
        if (fields.status !== undefined && !isGood(fields.status) && !fields.breakdownReason) {
            if (!(!isGood(before.status) && before.breakdownReason) &&
                !sameStoredValue('Diset via impor CSV', before.breakdownReason)) {
                fields.breakdownReason = 'Diset via impor CSV';
            }
        }

        const unit = { ...before, ...fields };
        if (fields.status !== undefined && fields.status !== before.status) {
            trackStatusChange(unit, before.status, fields.status);
        }

        globalData[idx] = unit;
        Object.keys(fields).forEach(field => {
            logEvent({
                action: 'update',
                unitId: unit.id,
                unitName: unit.name,
                field,
                before: before[field],
                after: fields[field]
            });
        });
        changedUnits.push(unit);
        updated++;
    });

    if (changedUnits.length > 0) {
        saveToStorage(globalData);
        cloudPushUnits(changedUnits);
        recordChange({ type: 'updated', detail: `${changedUnits.length} unit(s) updated via CSV import` });
    }

    return { updated, unchanged, failed };
}
// ============================================================
// OFFLINE-SAFE WRITES
// ------------------------------------------------------------
// Firestore queues writes made offline and replays them later, but the promise
// setDoc() returns only settles once the SERVER confirms. Offline it stays
// pending forever, so anything inside .then() never runs. That is why these two
// helpers exist: the audit entry and the user's confirmation must not depend on
// a promise that will not settle until the signal comes back.
// ============================================================

// Records the failure of a change that was already logged as done. Called from
// .catch(), so the trail says "attempted, then rejected" rather than implying
// the change stuck.
function logEventFailed(entry, err) {
    logEvent({
        ...entry,
        action: 'error',
        before: entry.after != null ? String(entry.after) : '',
        after: `FAILED (${(err && err.code) || 'error'}) — change not saved`
    });
}

// Wraps a cloud write so the user always hears something. Online, the success
// toast waits for the server as before. Offline — or if the server is simply
// slow — it says the change is held on the device, which is the truth.
function saveWithFeedback(promise, successMsg, onError) {
    let settled = false;
    // Offline we know immediately; online we give the server a fair chance
    // before claiming anything.
    const delay = navigator.onLine ? 8000 : 0;
    const timer = setTimeout(() => {
        if (settled) return;
        showToast('Saved on this device — will be sent when the signal returns', 'info');
    }, delay);
    return promise.then(value => {
        settled = true;
        clearTimeout(timer);
        if (successMsg) showToast(successMsg, 'success');
        return value;
    }).catch(err => {
        settled = true;
        clearTimeout(timer);
        // A stale service-worker bundle is not a server refusal, and the
        // caller's own "gagal menyimpan" toast does not tell anyone what to
        // do about it. Say the one thing that fixes it, then let the caller
        // roll back exactly as it would for any other rejection.
        if (err && err.code === 'stale-client') showToast(STALE_CLIENT_MSG, 'warning');
        if (onError) return onError(err);
        throw err;
    });
}

// One place where a cloud write, its audit entry and its user feedback are put
// in the right order for offline. The audit entry is recorded FIRST — logEvent
// writes to the local cache and queues its own cloud push, so it survives a
// signal drop — and only a genuine rejection adds the cancelling entry.
function cloudWrite(auditEntry, promise, successMsg, onError) {
    // An array is allowed because one action can change several fields, and
    // each field gets its own row — updateUnit is the usual case.
    const entries = Array.isArray(auditEntry) ? auditEntry.filter(Boolean)
                  : auditEntry ? [auditEntry] : [];
    entries.forEach(logEvent);
    return saveWithFeedback(promise, successMsg, err => {
        entries.forEach(e => logEventFailed(e, err));
        if (onError) onError(err);
    });
}

const STALE_CLIENT_MSG = 'Reload the page — an old version is still running, changes not sent yet';

// The service worker serves firebase-init.js network-first but falls back to
// the cache when the fetch fails — which on a bad signal is exactly when
// people are saving. A device can therefore be running today's script.js
// against a firebase-init.js from before a function existed, and a bare
// window.cloud.saveDevice(...) then throws a TypeError out of the click
// handler: no toast, no audit row, and the modal stays open over a save that
// never happened. saveWorkLog already guarded this by hand (see the
// saveWorkLogPhotos check); this is that guard, once, for everyone.
//
// Returns null when the method is missing, so callers read:
//     const fn = cloudFn('saveDevice'); if (!fn) return;
function cloudFn(name) {
    const fn = window.cloud && window.cloud[name];
    if (typeof fn === 'function') return fn.bind(window.cloud);
    console.warn(`[cloud] ${name} tidak ada — firebase-init.js lama masih disajikan`);
    showToast(STALE_CLIENT_MSG, 'warning');
    return null;
}

// The same guard for the cloudWrite(...) call sites. There the call is an
// ARGUMENT — cloudWrite(entry, window.cloud.saveDevice(rec), …) — so a missing
// method throws while the arguments are being evaluated, before cloudWrite can
// do anything about it. Returning a rejected promise instead keeps the whole
// existing failure path intact: the cancelling audit row, the rollback, the
// banner. saveWithFeedback recognises the code and explains what to do.
function cloudCall(name, ...args) {
    const fn = window.cloud && window.cloud[name];
    if (typeof fn === 'function') return fn.apply(window.cloud, args);
    console.warn(`[cloud] ${name} tidak ada — firebase-init.js lama masih disajikan`);
    const err = new Error(`window.cloud.${name} is not available`);
    err.code = 'stale-client';
    return Promise.reject(err);
}

// The four oldest modules — units, implements, damage, licenseStock — write
// through the cloudPush*/cloudDelete* helpers rather than cloudWrite. Those
// helpers used to swallow a rejection into a console line and a toast reading
// "perubahan tersimpan lokal", which was not true: the change existed only on
// that device and the audit entry had already been written as if it stuck.
// That is how the history filled with changes the server had refused.
//
// Three things happen on a rejection now:
//   1. a cancelling audit entry, so the trail says the change did not stick;
//   2. a re-read from the server, because a rejected write produces no
//      snapshot of its own — without this the screen keeps showing a value
//      that exists nowhere else, until some unrelated change triggers a sync;
//   3. a toast that names a rules rejection as a rules rejection.
//
// Offline is deliberately NOT this path: Firestore never settles the promise
// while offline, so .catch does not run and the queued write still lands.
function cloudWriteFailed(err, opts) {
    const code = (err && err.code) || 'error';
    console.error(`[cloud] ${opts.what} write failed:`, err);

    logEvent({
        action: 'error',
        unitId: opts.unitId || '',
        unitName: opts.label || '-',
        field: opts.what,
        after: `FAILED (${code}) — change not saved`
    });

    if (opts.resync && navigator.onLine) {
        Promise.resolve().then(opts.resync)
            .catch(e => console.error('[cloud] resync failed:', e));
    }

    showToast(code === 'permission-denied'
        ? `Rejected by the server — ${opts.what} reverted. Your access does not allow this change.`
        : `Failed to save ${opts.what} to the cloud — change reverted`, 'error');
}

// Pull the server's copy back over the local one after a rejected write. Each
// reuses the same snapshot applier the live subscription uses, so there is no
// second code path that could drift from it.
function resyncUnits()      { return window.cloud.getAllUnits(scopeQueryGroup()).then(applyCloudUnitsSnapshot); }
function resyncImplements() { return window.cloud.getAllImplements().then(applyCloudImplementsSnapshot); }
function resyncDamages()    { return window.cloud.getAllDamages(scopeQueryGroup()).then(applyCloudDamagesSnapshot); }
function resyncLicenses()   { return window.cloud.getAllLicenses().then(applyCloudLicenseSnapshot); }

// The status pill in the topbar doubles as the offline indicator: without it a
// field operator has no way to tell a queued save from a finished one.
function updateConnectionLabel() {
    const el = document.getElementById('connectionLabel');
    if (!el) return;
    if (navigator.onLine) {
        delete document.body.dataset.offline;
        el.textContent = `${globalData.length} Units`;
        el.removeAttribute('title');
    } else {
        document.body.dataset.offline = '1';
        // A phone shows only "Offline" — the full sentence squeezed the unit
        // search down to a few letters — but screen readers still hear it.
        el.innerHTML = '<span class="conn-long">Offline — changes saved on this device</span><span class="conn-short" aria-hidden="true">Offline</span>';
        el.title = 'Offline — changes saved on this device';
    }
}

// The sync chip shows the time of the last update; the full date stays in
// its tooltip. onDataLoaded() writes the long form, this shortens it.
document.addEventListener('ot:data', () => {
    const el = document.getElementById('lastUpdated');
    if (!el) return;
    const now = new Date();
    el.textContent = `Updated ${now.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })}`;
    el.title = `Last updated: ${now.toLocaleString()}`;
});

function watchConnection() {
    window.addEventListener('online', () => {
        updateConnectionLabel();
        if (typeof renderInspectionSyncNotice === 'function') renderInspectionSyncNotice();
        showToast('Back online — sending pending changes', 'success');
    });
    window.addEventListener('offline', () => {
        updateConnectionLabel();
        if (typeof renderInspectionSyncNotice === 'function') renderInspectionSyncNotice();
        showToast('Signal lost — changes can still be saved on this device', 'warning');
    });
    updateConnectionLabel();
}

// Enough of a deleted unit, in History, to put it back by hand: who it was,
// where, what it carried and its licences. The serial number alone was all
// that remained before.
function deletedUnitSummary(u) {
    const lic = (type, end) => type ? `${type}${end ? ' until ' + end : ''}` : '';
    const bits = [
        u.sn ? `SN ${u.sn}` : '',
        [u.brand, u.model].filter(Boolean).join(' '),
        u.machineType || '',
        u.site ? `site ${u.site}` : '',
        isHeavy(u) ? (u.workTool ? `work tool ${u.workTool}` : '') : (u.implement ? `implement ${u.implement}` : ''),
        u.status ? `status ${u.status}` : '',
        isHeavy(u) ? '' : lic(u.gpsLicense, u.gpsLicenseEndDate),
        isHeavy(u) ? '' : lic(u.licenseDisplay, u.displayLicenseEndDate),
        u.yearReceived ? `received ${u.yearReceived}` : ''
    ].filter(Boolean);
    return bits.join(' · ').slice(0, 400);
}

function deleteUnits(ids) {
    if (!canWriteUnits('deleteUnits')) return { count: 0, removed: [] };
    const idSet = new Set(ids);
    const removed = globalData.filter(d => idSet.has(d.id));
    const count = removed.length;
    globalData = globalData.filter(d => !idSet.has(d.id));
    saveToStorage(globalData);
    if (count > 0) {
        recordChange({ type: 'deleted', detail: `${count} unit(s) deleted` });
        removed.forEach(u => logEvent({ action: 'delete', unitId: u.id, unitName: u.name, before: deletedUnitSummary(u),
                                        unitGroup: hasUnreadableGroup(u) ? '' : unitGroupOf(u) }));
        cloudDeleteUnits(ids);
        // A second delete inside the undo window replaces the undo toast, so
        // the first batch can no longer be undone — purge its files now, or
        // the overwritten list leaves them in IndexedDB for good.
        if (_pendingAttachPurge.length > 0) attachDbDelete(_pendingAttachPurge).catch(() => {});
        _pendingAttachPurge = removed.flatMap(u => (u.attachments || []).map(a => a.id));
    }
    return { count, removed };
}

// ============================================================
// AUDIT LOG
// ============================================================

function logEvent(entry) {
    const ts = Date.now();
    const id = `${ts}_${Math.random().toString(36).slice(2, 10)}`;
    const actor = currentUser ? {
        actorUid:   currentUser.uid,
        actorEmail: currentUser.email || '',
        actorName:  (currentUserDoc && currentUserDoc.displayName)
                    || currentUser.displayName
                    || (currentUser.email || '').split('@')[0],
        actorRole:  (currentUserDoc && currentUserDoc.role) || 'unknown'
    } : { actorUid: '', actorEmail: '', actorName: 'system', actorRole: 'system' };

    const full = {
        id,
        timestamp: ts,
        action:    entry.action || 'edit',
        unitId:    entry.unitId || '',
        unitName:  entry.unitName || '',
        field:     entry.field || '',
        before:    entry.before != null ? String(entry.before) : '',
        after:     entry.after  != null ? String(entry.after)  : '',
        ...actor
    };
    // Which group's accounts may read this row (v167); '' = only unlimited ones.
    // A caller that knows it (a unit being deleted is gone from the list)
    // passes it along.
    full.unitGroup = ['tractor', 'heavy', 'shared'].includes(entry.unitGroup) ? entry.unitGroup : historyGroupOf(full);

    // Local cache — instant render + offline support.
    try {
        const log = JSON.parse(localStorage.getItem(AUDIT_LOG_KEY) || '[]');
        log.unshift(full);
        while (log.length > AUDIT_LOG_MAX) log.pop();
        localStorage.setItem(AUDIT_LOG_KEY, JSON.stringify(log));
    } catch (e) { /* ignore */ }

    // Cloud push — coalesce many calls in the same tick into one batch.
    // Skip if not signed in (auto-migrations), or while a snapshot is being
    // applied (those mutations aren't user-initiated and shouldn't be logged).
    if (!currentUser || suppressCloudWrites || !window.cloud?.addHistoryEvents) return;
    _historyPushQueue.push(full);
    _scheduleHistoryFlush(80);
}

// Backoff for a batch that failed transiently: 5s, 10s, 20s … capped at 5 min,
// reset by the first success. Before, a failed batch waited for the NEXT
// logEvent to carry it, and closing the tab first meant it never left.
let _historyRetryDelay = 0;
function _scheduleHistoryFlush(delay) {
    if (_historyFlushTimer) return;
    _historyFlushTimer = setTimeout(_flushHistoryQueue, delay);
}

// Rules published before v167 refuse the unitGroup key on history rows. Then
// the rows go out without it for the rest of the session rather than being
// lost; the next session tries again.
let _historyWithoutGroup = false;
function _flushHistoryQueue() {
    _historyFlushTimer = null;
    if (!currentUser || !window.cloud?.addHistoryEvents) return;
    const batch = _historyPushQueue.splice(0);
    if (batch.length === 0) return;
    // Decided per send: every batch that went out WITH the key gets one retry
    // without it, however many were in flight when the first refusal came.
    const stripped = _historyWithoutGroup;
    const send = stripped ? batch.map(({ unitGroup, ...rest }) => rest) : batch;
    window.cloud.addHistoryEvents(send).then(() => {
        _historyRetryDelay = 0;
    }).catch(err => {
        console.error('[cloud] history push failed:', err);
        if (err && err.code === 'permission-denied' && !stripped && batch.some(e => 'unitGroup' in e)) {
            _historyWithoutGroup = true;
            _historyPushQueue.unshift(...batch);
            _scheduleHistoryFlush(0);
            return;
        }
        // Refused without the key too: the key was not the cause.
        if (err && err.code === 'permission-denied' && stripped) _historyWithoutGroup = false;
        if (err && err.code === 'permission-denied') {
            // The rules will keep refusing this batch, so putting it back
            // would only cost the next one too. The local cache still has
            // these rows; they just never become shared.
            showHistoryRulesBanner();
            return;
        }
        // Transient failure. splice(0) above already emptied the queue, so
        // without this the batch is simply gone. Capped, because a queue that
        // never drains is a leak and the local cache is the durable copy
        // either way.
        if (_historyPushQueue.length + batch.length <= AUDIT_LOG_MAX) {
            _historyPushQueue.unshift(...batch);
        }
        _historyRetryDelay = Math.min(_historyRetryDelay ? _historyRetryDelay * 2 : 5000, 300000);
        _scheduleHistoryFlush(_historyRetryDelay);
    });
}

function getAuditLog() {
    let local = [];
    try { local = JSON.parse(localStorage.getItem(AUDIT_LOG_KEY) || '[]'); }
    catch (e) {}
    // Cloud is the source of truth; fall back to local when offline or for
    // any entry that hasn't synced yet.
    if (!cloudHistory.length) return local.filter(historyRowInScope);
    const seen = new Set(cloudHistory.map(e => e.id));
    const merged = [...cloudHistory, ...local.filter(e => e.id && !seen.has(e.id))];
    merged.sort((a, b) => (b.timestamp || 0) - (a.timestamp || 0));
    return merged.filter(historyRowInScope).slice(0, AUDIT_LOG_MAX);
}

// The audit log used to be subscribed for everyone the moment they signed in:
// 500 documents, roughly 150 KB, on every app open — for a modal most people
// never open. Worse, the History page is gated on hasAccess('history','view')
// (see below) while the subscription was not, so an account whose History menu
// is hidden still pulled down 500 audit rows complete with every actor's name
// and e-mail. That is not merely wasteful.
//
// So it starts on the first open instead, and only for someone allowed to read
// it. Idempotent: reopening the modal does not resubscribe. tearDownCloudSync
// clears cloudHistoryUnsub, so a new session starts clean.
function startHistorySubscription() {
    if (cloudHistoryUnsub) return;
    if (!window.cloud?.isReady || !window.cloud.subscribeHistory) return;
    if (!hasAccess('history', 'view')) return;
    cloudHistoryUnsub = window.cloud.subscribeHistory(events => {
        cloudHistory = events || [];
        clearRulesBanner('history');
        // Re-render the history modal live if it's currently open
        const modal = document.getElementById('historyModal');
        if (modal && modal.classList.contains('open')) {
            showHistory(modal.dataset.unitId || undefined);
        }
    }, err => {
        console.warn('[cloud] history offline:', err && err.code, err && err.message);
        if (err && err.code === 'permission-denied') {
            showHistoryRulesBanner();
            showToast('History blocked by Firestore rules — see the message in the History panel', 'warning');
        } else if (err && err.code === 'failed-precondition' && scopeHistoryGroups()) {
            // A limited account's History needs one composite index, created
            // once by the owner (README: "Batas kelompok unit").
            showToast('History for this account needs a database index — ask the owner to create it', 'warning');
        }
        // A failed listener is dead: let the next History open try again.
        if (cloudHistoryUnsub) { try { cloudHistoryUnsub(); } catch (_) {} cloudHistoryUnsub = null; }
    }, 500, scopeHistoryGroups());
}

// Access can be revoked mid-session. Drop the stream and the cached rows with
// it, or a demoted account keeps the audit trail it was just cut off from.
function stopHistorySubscription() {
    if (!cloudHistoryUnsub) return;
    try { cloudHistoryUnsub(); } catch (_) {}
    cloudHistoryUnsub = null;
    cloudHistory = [];
}

// ---- History dialog (design F) ----
// Filters (search, when, who, action) sit above the table and narrow the rows
// already loaded; they start empty on every fresh open. The list grows by
// HISTORY_PAGE rows, so even the full 500-row window opens at once.
const HISTORY_PAGE = 100;
let _historyShown = HISTORY_PAGE;
const AUDIT_ACTION_LABEL = {
    add: 'Added', create: 'Added', update: 'Changed', edit: 'Changed', delete: 'Deleted', remove: 'Removed',
    restore: 'Restored', migrate: 'Migrated', approve: 'Approved', reject: 'Rejected', 'role-change': 'Role changed',
    error: 'Not saved'
};
function auditActionLabel(a) { return AUDIT_ACTION_LABEL[a] || sentenceCase(String(a || '-').replace(/-/g, ' ')); }

// "23 Oct · 13:52"; the year only when it is not this year.
function formatHistoryWhen(ms) {
    if (!ms) return '—';
    const d = new Date(ms);
    if (isNaN(d.getTime())) return '—';
    const time = d.toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' });
    return `${formatUserDay(ms)} · ${time}`;
}

// "[Damage] GGTR-009" reads as "Damage · GGTR-009"; a plain unit name that is
// still in the fleet opens that unit's profile.
function historyRecordCell(e) {
    const raw = String(e.unitName == null ? '' : e.unitName).trim();
    if (!raw || raw === '-') return '<span class="adm-muted">—</span>';
    const m = raw.match(/^\[([^\]]+)\]\s*(.*)$/);
    if (m) return `<span><span class="hist-kind">${escapeHtml(sentenceCase(m[1]))}</span> · ${escapeHtml(m[2] || '—')}</span>`;
    const unit = e.unitId ? globalData.find(u => u.id === e.unitId) : null;
    return unit
        ? `<button type="button" class="adm-link" onclick="openHistoryUnit(${jsArg(unit.id)})">${escapeHtml(raw)}</button>`
        : escapeHtml(raw);
}
function openHistoryUnit(id) { closeHistory(); showUnitProfile(id); }

// Before → after, with the arrow hidden from screen readers ("changed to").
const HIST_ARROW = '<svg class="hist-arrow" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12h14"></path><path d="m12 5 7 7-7 7"></path></svg>';
function historyChangeCell(e) {
    const val = v => (v == null || v === '-' ? '' : String(v));
    const before = val(e.before), after = val(e.after);
    const tone = /^(breakdown|damaged|failed)\b/i.test(after) || e.action === 'error' ? ' hist-after--bad'
               : /^good$/i.test(after) ? ' hist-after--good' : '';
    if (!after && before && ['delete', 'remove', 'reject'].includes(e.action)) {
        return `<span class="hist-before hist-before--gone">${escapeHtml(before)}</span>`;
    }
    if (!before) return after ? `<strong class="hist-after${tone}">${escapeHtml(after)}</strong>` : '<span class="adm-muted">—</span>';
    return `<span><span class="hist-before">${escapeHtml(before)}</span> ${HIST_ARROW}<span class="adm-sr"> changed to </span> ${
        after ? `<strong class="hist-after${tone}">${escapeHtml(after)}</strong>` : '<span class="adm-muted">(empty)</span>'}</span>`;
}

function showHistory(unitId) {
    if (!hasAccess('history', 'view')) { showToast('You do not have access to History', 'warning'); return; }
    startHistorySubscription();
    const modal = document.getElementById('historyModal');
    // A fresh open starts unfiltered at the first page; a live update of an
    // open dialog keeps what the reader set.
    if (!modal.classList.contains('open') || (modal.dataset.unitId || '') !== (unitId || '')) {
        ['histSearch', 'histWhen', 'histWho', 'histAction'].forEach(id => { const el = document.getElementById(id); if (el) el.value = ''; });
        _historyShown = HISTORY_PAGE;
    }
    // Stash filter so live snapshots can re-render with the same scope.
    modal.dataset.unitId = unitId || '';
    const title = unitId
        ? `History: ${escapeHtml((globalData.find(u => u.id === unitId) || {}).name || 'Unit')}`
        : 'History';
    document.getElementById('historyTitle').innerHTML = title;
    renderHistoryTable();
    modal.classList.add('open');
}

function showMoreHistory() {
    _historyShown += HISTORY_PAGE;
    renderHistoryTable();
}

function renderHistoryTable(resetPage) {
    const modal = document.getElementById('historyModal');
    const tbody = document.getElementById('historyBody');
    if (!modal || !tbody) return;
    if (resetPage) _historyShown = HISTORY_PAGE;
    const unitId = modal.dataset.unitId || '';
    const log = getAuditLog();
    const filtered = unitId ? log.filter(e => e.unitId === unitId) : log;

    // Who and Action offer what this log actually holds.
    const fillSel = (id, values, allLabel) => {
        const sel = document.getElementById(id);
        if (!sel) return '';
        const keep = sel.value;
        sel.innerHTML = `<option value="">${escapeHtml(allLabel)}</option>` +
            values.map(([v, label]) => `<option value="${escapeHtml(v)}">${escapeHtml(label)}</option>`).join('');
        sel.value = values.some(([v]) => v === keep) ? keep : '';
        return sel.value;
    };
    const who = fillSel('histWho', [...new Set(filtered.map(e => e.actorName).filter(Boolean))]
        .sort((a, b) => a.localeCompare(b)).map(n => [n, n]), 'Everyone');
    const action = fillSel('histAction', [...new Set(filtered.map(e => e.action).filter(Boolean))]
        .map(a => [a, auditActionLabel(a)]).sort((a, b) => a[1].localeCompare(b[1])), 'Any');
    const q = (document.getElementById('histSearch')?.value || '').toLowerCase().trim();
    const days = Number(document.getElementById('histWhen')?.value || 0);
    let since = 0;
    if (days === 1) { const d = new Date(); d.setHours(0, 0, 0, 0); since = d.getTime(); }
    else if (days) since = Date.now() - days * 86400000;
    const filtersOn = !!(q || days || who || action);
    const matched = !filtersOn ? filtered : filtered.filter(e => {
        if (since && (e.timestamp || 0) < since) return false;
        if (who && e.actorName !== who) return false;
        if (action && e.action !== action) return false;
        if (q && ![e.unitName, e.field, e.before, e.after, e.actorName].join(' ').toLowerCase().includes(q)) return false;
        return true;
    });
    const rows = matched.slice(0, _historyShown);

    // This view is fed by a subscription capped at the newest 500 and then
    // capped again on merge, with nothing on screen saying so. Someone looking
    // for an old change scrolled to the bottom of an ordinary-looking list and
    // concluded it was not there. Say it plainly, and point at Export, which
    // is the only path that reads the whole collection.
    const truncated = filtered.length >= AUDIT_LOG_MAX;
    const countEl = document.getElementById('historyCount');
    if (countEl) {
        const n = matched.length, noun = `change${n === 1 ? '' : 's'}`;
        const head = rows.length < n ? `Showing ${rows.length} of ${n} ${filtersOn ? 'matching ' : ''}${noun}`
                                     : `${n} ${filtersOn ? 'matching ' : ''}${noun}`;
        countEl.textContent = head + (filtersOn ? ` (${filtered.length} in all)` : '')
            + (truncated ? ` · showing the latest ${filtered.length} — full history via the Export button` : '');
    }
    const more = document.getElementById('historyMore');
    if (more) {
        more.hidden = rows.length >= matched.length;
        more.textContent = `Show ${Math.min(HISTORY_PAGE, matched.length - rows.length)} more`;
    }

    if (filtered.length === 0) {
        // 'Belum ada riwayat' would be a lie for a unit whose events exist but
        // fall outside the capped window, so separate the two cases.
        tbody.innerHTML = `<tr><td colspan="6" class="adm-empty">${
            unitId
                ? 'No history for this unit in the latest 500 events — use Export for the full history'
                : 'No history yet'
        }</td></tr>`;
        return;
    }
    if (!rows.length) {
        tbody.innerHTML = '<tr><td colspan="6" class="adm-empty">No changes match the filters</td></tr>';
        return;
    }
    tbody.innerHTML = rows.map(e => {
        const who = e.actorName
            ? `<span class="audit-actor" title="${escapeHtml(e.actorEmail || '')}">${escapeHtml(e.actorName)}${
                e.actorRole ? ` <em>${escapeHtml(roleLabel(e.actorRole))}</em>` : ''}</span>`
            : '<span class="adm-muted">—</span>';
        const field = String(e.field || '');
        return `
        <tr>
            <td data-label="When" class="adm-nowrap hist-when" title="${escapeHtml(formatUserTime(e.timestamp))}">${escapeHtml(formatHistoryWhen(e.timestamp))}</td>
            <td data-label="Who">${who}</td>
            <td data-label="Action"><span class="audit-badge audit-${escapeHtml(e.action)}">${escapeHtml(auditActionLabel(e.action))}</span></td>
            <td data-label="Record">${historyRecordCell(e)}</td>
            <td data-label="Field" class="hist-field">${field && field !== '-' ? escapeHtml(field.charAt(0).toUpperCase() + field.slice(1)) : '<span class="adm-muted">—</span>'}</td>
            <td data-label="Before → after" class="hist-change">${historyChangeCell(e)}</td>
        </tr>`;
    }).join('');
}

function closeHistory() {
    document.getElementById('historyModal').classList.remove('open');
}

function clearHistory() {
    if (!isOwner || !isOwner()) {
        showToast('Only the owner can delete the shared history', 'warning');
        return;
    }
    if (!confirm('Delete the ENTIRE change history for the whole team? This cannot be undone.')) return;
    localStorage.removeItem(AUDIT_LOG_KEY);
    if (window.cloud?.clearHistoryCloud) {
        window.cloud.clearHistoryCloud().then(() => {
            cloudHistory = [];
            showHistory();
            showToast('Team history deleted', 'success');
        }).catch(err => {
            console.error('[cloud] clear history failed:', err);
            showToast('Failed to delete in the cloud — check the console', 'error');
        });
    } else {
        cloudHistory = [];
        showHistory();
        showToast('History deleted', 'success');
    }
}

// ============================================================
// PHANTOM HISTORY — entries for changes the server refused
// ------------------------------------------------------------
// A history entry is written the moment an action is taken, before the server
// answers. When the server then refuses the data write — wrong access area,
// rules not published — the entry stays behind describing a change that never
// happened. It lands because /history is gated on canEditAnything(), edit on
// ANY area, while each data collection is gated on its own area.
//
// Deliberately narrow. It judges only unit field updates, because units are
// the one module whose entries carry a real document id in unitId; every other
// module reuses that field for something else, or has no pointer at all. And
// it judges only the NEWEST entry per unit and field, because an older entry
// in a chain cannot be told apart from one that applied and was later changed
// again. Everything it cannot be sure about it leaves alone — this deletes
// audit data, so under-reaching is the safe direction.
// ============================================================

const PHANTOM_SKIP_FIELDS = new Set(['id', 'downtimeHistory', 'breakdownStartedAt']);
let _phantomHistoryFound = [];

function findPhantomUnitHistory(log) {
    const byUnit = new Map(globalData.map(u => [u.id, u]));
    const newest = new Map();
    // A restore puts values back WITHOUT a per-field history row, so after
    // one a real change legitimately reads as "never happened". Nothing from
    // before the latest restore can be judged: whole-fleet restores (no
    // unitId) cover every unit, an undelete covers its own unit.
    let lastFleetRestore = 0;
    const lastUnitRestore = new Map();
    log.forEach(e => {
        if (!e || e.action !== 'restore') return;
        const ts = e.timestamp || 0;
        if (e.unitId) lastUnitRestore.set(e.unitId, Math.max(lastUnitRestore.get(e.unitId) || 0, ts));
        else lastFleetRestore = Math.max(lastFleetRestore, ts);
    });

    log.forEach(e => {
        if (!e || e.action !== 'update' || !e.unitId || !e.field) return;
        const ts = e.timestamp || 0;
        if (ts <= lastFleetRestore || ts <= (lastUnitRestore.get(e.unitId) || 0)) return;
        if (PHANTOM_SKIP_FIELDS.has(e.field)) return;
        // Other modules prefix unitName with [Tim], [Gudang], [Lisensi]… and
        // put something that is not a unit document id into unitId.
        if (String(e.unitName || '').startsWith('[')) return;
        // Unit is gone: a deleted unit leaves nothing to compare against, and
        // the entry may well be a true record of a change made before deletion.
        if (!byUnit.has(e.unitId)) return;

        const key = `${e.unitId}::${e.field}`;
        const prev = newest.get(key);
        if (!prev || (e.timestamp || 0) > (prev.timestamp || 0)) newest.set(key, e);
    });

    const found = [];
    newest.forEach(e => {
        const unit = byUnit.get(e.unitId);
        // Field not part of the record any more — nothing to compare.
        if (!(e.field in unit)) return;
        const now = unit[e.field];
        // Two conditions, and the second is what keeps this safe. The value
        // must not be what the entry claims it became, AND it must still be
        // exactly what the entry was changing away FROM — the value never
        // moved at all. Requiring only the first would mean that deleting a
        // phantom row exposes the older row beneath it to the next scan, and
        // repeated scans would eat backwards through a legitimate chain.
        if (sameStoredValue(now, e.after)) return;
        if (!sameStoredValue(now, e.before)) return;
        found.push({ entry: e, current: now });
    });
    found.sort((a, b) => (b.entry.timestamp || 0) - (a.entry.timestamp || 0));
    return found;
}

async function scanPhantomHistory() {
    if (!isOwner || !isOwner()) {
        showToast('Only the owner can check the shared history', 'warning');
        return;
    }
    if (!window.cloud?.getAllHistory) {
        showToast('A cloud connection is needed to check the history', 'warning');
        return;
    }
    showLoading(true);
    try {
        // The whole collection, not getAuditLog() — that is capped at 500 twice
        // over, and the rows we are hunting are mostly older than that.
        const log = await window.cloud.getAllHistory();
        _phantomHistoryFound = findPhantomUnitHistory(log);

        if (_phantomHistoryFound.length === 0) {
            showToast(`Checked ${log.length} records — nothing suspicious`, 'success');
            return;
        }
        renderPhantomHistory(log.length);
    } catch (err) {
        console.error('[audit] phantom scan failed:', err);
        showToast('Failed to check the history — check the console', 'error');
    } finally {
        showLoading(false);
    }
}

function renderPhantomHistory(scanned) {
    const actors = new Set(_phantomHistoryFound.map(f => f.entry.actorName || '-'));
    document.getElementById('phantomHistorySummary').textContent =
        `${_phantomHistoryFound.length} of ${scanned} records do not match the current unit data · ${actors.size} actor(s)`;

    document.getElementById('phantomHistoryBody').innerHTML = _phantomHistoryFound.map(f => {
        const e = f.entry;
        return `<tr>
            <td data-label="Time" style="white-space:nowrap">${formatUserTime(e.timestamp)}</td>
            <td data-label="By">${escapeHtml(e.actorName || '-')}</td>
            <td data-label="Unit">${escapeHtml(e.unitName || '-')}</td>
            <td data-label="Field">${escapeHtml(e.field)}</td>
            <td data-label="Before">${escapeHtml(e.before != null && e.before !== '' ? String(e.before) : '(empty)')}</td>
            <td data-label="Recorded as">${escapeHtml(e.after != null ? String(e.after) : '-')}</td>
            <td data-label="Current Value"><strong>${escapeHtml(f.current != null && f.current !== '' ? String(f.current) : '(empty)')}</strong></td>
        </tr>`;
    }).join('');

    document.getElementById('phantomHistoryDeleteBtn').textContent =
        `Delete these ${_phantomHistoryFound.length} rows`;
    document.getElementById('phantomHistoryModal').classList.add('open');
}

function closePhantomHistory() {
    document.getElementById('phantomHistoryModal').classList.remove('open');
    _phantomHistoryFound = [];
}

async function deletePhantomHistory() {
    if (!isOwner || !isOwner()) return;
    if (_phantomHistoryFound.length === 0) return;
    // The service worker can still be serving a firebase-init.js from before
    // this function existed; without the check the delete silently does
    // nothing while the toast says it worked.
    if (!window.cloud?.deleteHistoryEvents) {
        showToast('Reload the page — an old version is still running', 'warning');
        return;
    }
    const n = _phantomHistoryFound.length;
    if (!confirm(`Delete these ${n} history records for the whole team? This cannot be undone.`)) return;

    const ids = _phantomHistoryFound.map(f => f.entry.id).filter(Boolean);
    showLoading(true);
    try {
        await window.cloud.deleteHistoryEvents(ids);
        // getAuditLog() merges the local cache back over the cloud list, so
        // rows deleted only in Firestore reappear on the next render. Prune
        // both or the work is undone the moment the modal closes.
        pruneLocalAuditByIds(ids);
        const gone = new Set(ids);
        cloudHistory = cloudHistory.filter(e => !gone.has(e.id));
        closePhantomHistory();
        showHistory();
        showToast(`${n} false records deleted`, 'success');
    } catch (err) {
        console.error('[audit] phantom delete failed:', err);
        showToast('Failed to delete — check the console', 'error');
    } finally {
        showLoading(false);
    }
}

function pruneLocalAuditByIds(ids) {
    const gone = new Set(ids);
    try {
        const log = JSON.parse(localStorage.getItem(AUDIT_LOG_KEY) || '[]');
        localStorage.setItem(AUDIT_LOG_KEY, JSON.stringify(log.filter(e => e && !gone.has(e.id))));
    } catch (e) { /* ignore */ }
}

// The History view is fed by a capped live subscription (newest 500), so
// exporting what's on screen silently truncated the audit trail. Pull the full
// collection from Firestore instead, falling back to the cached window when
// offline — and say which one the file actually contains.
async function exportHistory() {
    if (!canCsv('export')) return;

    let log = getAuditLog();
    let complete = false;
    if (window.cloud?.isReady && window.cloud.getAllHistory) {
        try {
            showLoading(true);
            const all = (await window.cloud.getAllHistory(scopeHistoryGroups()) || []).filter(historyRowInScope);
            if (Array.isArray(all) && all.length >= log.length) {
                log = all.slice().sort((a, b) => (b.timestamp || 0) - (a.timestamp || 0));
                complete = true;
            }
        } catch (err) {
            console.warn('[cloud] full history fetch failed, exporting cached window:', err);
        } finally {
            showLoading(false);
        }
    }

    if (log.length === 0) { showToast('No history to export', 'warning'); return; }
    // The actor columns matter more here than anywhere else in the app: this
    // export is the only path that sees the whole collection rather than the
    // newest 500, so it is the tool you reach for to answer "who changed this"
    // — and it used to be the one place that dropped the answer.
    const headers = ['Time', 'Action', 'Object', 'Field', 'Before', 'After',
                     'By', 'Email', 'Role', 'ID'];
    const rows = log.map(e => [
        toLocalDateTime(e.timestamp),
        e.action, e.unitName || '', e.field || '',
        e.before != null ? e.before : '', e.after != null ? e.after : '',
        e.actorName || '', e.actorEmail || '', e.actorRole || '', e.id || ''
    ]);
    if (!await exportXlsx(otFileName('History'), headers, rows, 'History', { area: 'History' })) return;
    showToast(complete
        ? `${log.length} history events exported (complete)`
        : `${log.length} history events exported — only those stored on this device, not the full history`,
        complete ? 'success' : 'warning');
}

// ============================================================
// BACKUP & RESTORE
// ============================================================

// ============================================================
// BACKUP — what a backup actually contains
// ============================================================
// For three versions this file exported four collections out of fifteen while
// the button read "Download full JSON backup". Everything the Team and
// Warehouse modules hold — people, shift schedules, daily reports, devices,
// stock movements — had no backup at all. One table now drives both the export
// and the restore, so a collection cannot be added to the app and forgotten
// here: adding it is one row.
//
// `read` is the in-memory array. `fullRead` exists for collections whose
// in-memory copy is deliberately incomplete — shifts hold only the subscribed
// 120-day window, so backing up that array would produce a file that looks
// whole and is not, and a REPLACE restore computed against it would delete
// every shift outside the window.
const BACKUP_PARTS = [
    { key: 'implements', label: 'Implement', area: 'implements',
      read: () => globalImplements, write: l => { globalImplements = l; },
      saveLocal: () => saveImplements(), bulk: 'saveImplements',
      deleteOne: id => cloudDeleteImplement(id), resync: () => resyncImplements() },

    { key: 'damages', label: 'Damage Records', area: 'damage',
      read: () => globalDamages, write: l => { globalDamages = l; },
      // Units are restored first, so each record can take its unit's group.
      prepare: r => (r && r.id ? { ...r, unitGroup: damageGroupStamp(r) } : r),
      saveLocal: () => saveDamages(), bulk: 'saveDamages',
      deleteOne: (id, r) => { cloudDeleteDamage(id); dropDamagePhotos(r); },
      resync: () => resyncDamages() },

    { key: 'licenseStock', label: 'License Stock', area: 'licenseStock',
      read: () => globalLicenseStock, write: l => { globalLicenseStock = l; },
      saveLocal: () => saveLicenseStockLocal(), bulk: 'saveLicenses',
      deleteOne: id => cloudDeleteLicense(id), resync: () => resyncLicenses() },

    // What each implement type needs — the whole Purchase Plan hangs on it,
    // and a lost set empties the plan without a word.
    { key: 'licenseRequirements', label: 'License Requirements', area: 'licenseStock',
      read: () => licenseRequirements,
      write: l => { licenseRequirements = l; refreshLicensePlan(); },
      // firestore.rules accept only the known licence values; one odd row in a
      // hand-edited file would sink the whole batch it rides in.
      accept: r => LIC_REQ_OPTIONS.gps.includes(r.gps || '') && LIC_REQ_OPTIONS.display.includes(r.display || '')
          && typeof (r.type || '') === 'string' && String(r.type || '').length <= 120,
      bulk: 'saveLicenseRequirements',
      deleteOne: id => cloudCall('deleteLicenseRequirement', id)
          .catch(err => console.warn(`[restore] deleteLicenseRequirement(${id}) gagal:`, err)) },

    { key: 'userCategories', label: 'User Categories', area: 'editUnits',
      read: () => userCategories, write: l => { userCategories = l; },
      bulk: 'saveUserCategories', deleteOne: id => window.cloud.deleteUserCategory(id) },

    { key: 'damageComponents', label: 'Damage Components', area: 'damage',
      read: () => damageComponents, write: l => { damageComponents = l; },
      bulk: 'saveDamageComponents', deleteOne: id => window.cloud.deleteDamageComponent(id) },

    // The agreed spellings (Site, Brand, Company). Four documents keyed by
    // kind, each with its own edit area, so this one restores through
    // _restoreMasterLists instead of the per-id path. Every active account
    // reads these lists (firestore.rules), so backing them up shows nobody
    // anything new.
    { key: 'masterLists', label: 'Master Lists',
      canView: () => true,
      canEdit: () => MASTER_KINDS.some(canEditMasterList),
      read: () => MASTER_KINDS.map(k => ({ id: k, values: (masterLists[k] || []).slice() })),
      restore: (rows, merge) => _restoreMasterLists(rows, merge) },

    { key: 'teamMembers', label: 'Team Members', area: 'teamMembers',
      read: () => teamMembers, write: l => { teamMembers = l; },
      bulk: 'saveTeamMembers', deleteOne: id => window.cloud.deleteTeamMember(id) },

    { key: 'shifts', label: 'Shift Schedules', area: 'teamShift',
      read: () => teamShifts, write: l => { teamShifts = l; },
      // The subscription is windowed; the backup must not be.
      fullRead: () => window.cloud.getAllShifts(),
      bulk: 'saveShifts', deleteOne: id => window.cloud.deleteShift(id) },

    { key: 'workLogs', label: 'Daily Reports', area: 'teamLog',
      read: () => workLogs, write: l => { workLogs = l; },
      bulk: 'saveWorkLogs',
      deleteOne: (id, r) => { window.cloud.deleteWorkLog(id); if (workLogPhotoCount(r) > 0) _dropPhotoDoc('deleteWorkLogPhotos', id); } },

    { key: 'leaveRequests', label: 'Leave / Sick', area: 'teamLog',
      read: () => leaveRequests, write: l => { leaveRequests = l; },
      bulk: 'saveLeaveRequests',
      deleteOne: (id, r) => { window.cloud.deleteLeaveRequest(id); if (leaveDocCount(r) > 0) _dropPhotoDoc('deleteTeamDocs', id); } },

    { key: 'inspectionPlans', label: 'Inspection Schedules', area: 'inspection',
      read: () => inspectionPlans, write: l => { inspectionPlans = l; },
      bulk: 'saveInspectionPlans', deleteOne: id => window.cloud.deleteInspectionPlan(id) },

    { key: 'inspections', label: 'Inspection Reports', area: 'inspection',
      read: () => inspections, write: l => { inspections = l; },
      bulk: 'saveInspections',
      deleteOne: (id, r) => { window.cloud.deleteInspection(id); if (Number(r && r.photoCount) > 0) _dropPhotoDoc('deleteInspectionPhotos', id); } },

    { key: 'devices', label: 'Inventory Devices', area: 'warehouse',
      read: () => warehouseDevices, write: l => { warehouseDevices = l; },
      bulk: 'saveDevices', deleteOne: id => window.cloud.deleteDevice(id) },

    { key: 'stockItems', label: 'Stock Items', area: 'warehouse',
      read: () => stockLedger, write: l => { stockLedger = l; },
      bulk: 'saveStockItems', deleteOne: id => window.cloud.deleteStockItem(id) },

    { key: 'vehicles', label: 'Vehicles', area: 'warehouse',
      read: () => vehicles, write: l => { vehicles = l; },
      bulk: 'saveVehicles', deleteOne: id => window.cloud.deleteVehicle(id) },

    { key: 'fuelLogs', label: 'Fuel Records', area: 'warehouse',
      read: () => fuelLogs, write: l => { fuelLogs = l; },
      bulk: 'saveFuelLogs',
      deleteOne: (id, r) => { window.cloud.deleteFuelLog(id); if (r && r.hasPhoto) { _fuelPhotoCache.delete(id); _dropPhotoDoc('deleteFuelPhoto', id); } } }
];

// Two collections are left out on purpose, and the UI says so rather than
// leaving it a mystery:
//   users   — role and per-area access. Restoring it would rewrite people's
//             permissions from a file. Accounts belong on the Users page.
//   history — the audit log has its own Export button, reads the whole
//             collection, and has no size limit worth putting in every backup.
const BACKUP_EXCLUDED = [
    { label: 'Accounts & Access', why: 'managed on the Users page, not through a file' },
    { label: 'Audit History', why: 'has its own Export button on the History page' }
];

async function exportBackup() {
    // A backup is a full-dataset export, so it needs the export privilege AND
    // read access to every area it contains — otherwise it is a way around
    // both the CSV privilege and per-area 'none'.
    if (!canCsv('export')) return;
    // A backup of one group is a trap: restoring it with REPLACE deletes the
    // other group.
    if (isUnitScoped()) { showToast('Backup is for accounts that see all unit groups', 'warning'); return; }
    const blocked = ['editUnits', 'implements', 'damage', 'licenseStock']
        .filter(a => !hasAccess(a, 'view'));
    if (blocked.length) {
        showToast('Backup needs access to all data — you do not have full access', 'warning');
        return;
    }

    const includeFiles = globalData.some(u => u.attachments && u.attachments.length > 0)
        && confirm('Include attached files in the backup? (files can be large)');

    const payload = {
        version: 4,
        exportedAt: new Date().toISOString(),
        count: globalData.length,
        units: globalData,
        // Everything else comes from BACKUP_PARTS, so a new collection is one
        // row there instead of an edit in two places that drift apart.
        omitted: []
    };
    const included = [];

    showLoading(true);
    try {
        for (const part of BACKUP_PARTS) {
            // A backup must not become a way around per-area 'none'. Skip what
            // this account may not read — and record it, so the file says what
            // it is missing instead of looking complete.
            if (!(part.canView ? part.canView() : hasAccess(part.area, 'view'))) {
                payload.omitted.push({ key: part.key, label: part.label, why: 'no access' });
                continue;
            }
            let rows = part.read() || [];
            // Not loaded yet: what is in memory is a guess (often empty), and
            // a REPLACE restore of this file would delete the real thing.
            if (cloudInitialized && !part.fullRead && !_loadedParts.has(part.key)) {
                payload.omitted.push({ key: part.key, label: part.label, why: 'not loaded yet — try again shortly' });
                continue;
            }
            if (part.fullRead && window.cloud?.isReady) {
                try {
                    const all = await part.fullRead();
                    if (Array.isArray(all)) rows = all;
                } catch (err) {
                    // Better a short backup that admits it than a short backup
                    // that does not.
                    console.warn(`[backup] ${part.key} full read failed:`, err);
                    payload.omitted.push({ key: part.key, label: part.label, why: 'could not be read in full' });
                }
            }
            payload[part.key] = rows;
            included.push(`${rows.length} ${part.label.toLowerCase()}`);
        }
    } finally {
        showLoading(false);
    }

    // ---- Photos and letters ----
    const photoJobs = [];
    BACKUP_PHOTO_KINDS.forEach(k => {
        (Array.isArray(payload[k.part]) ? payload[k.part] : []).forEach(r => {
            if (r && r.id && k.has(r)) photoJobs.push({ k, id: r.id });
        });
    });
    const kindsWith = BACKUP_PHOTO_KINDS.filter(k => photoJobs.some(j => j.k === k));
    const cloudCanRead = window.cloud?.isReady && kindsWith.every(k => typeof window.cloud[k.get] === 'function');
    const includePhotos = photoJobs.length > 0 && cloudCanRead
        && confirm(`Include ${photoJobs.length} photo & letter documents (${kindsWith.map(k => k.label.toLowerCase()).join(', ')})?\n\n`
            + 'Without them, the backup keeps only the records — the photos cannot be restored from this file. '
            + 'With them, the file can be much larger and needs signal to download.');
    if (includePhotos) {
        showLoading(true);
        const failed = new Map();
        try {
            kindsWith.forEach(k => { payload[k.key] = {}; });
            await _mapLimit(photoJobs, 4, async ({ k, id }) => {
                try {
                    // inline: the file carries the pictures themselves, not links.
                    const v = await window.cloud[k.get](id, { inline: true, noMigrate: true });
                    if (k.present(v)) payload[k.key][id] = v;
                } catch (err) {
                    console.warn(`[backup] ${k.get}(${id}) gagal:`, err);
                    failed.set(k, (failed.get(k) || 0) + 1);
                }
            });
        } finally {
            showLoading(false);
        }
        kindsWith.forEach(k => {
            const n = Object.keys(payload[k.key]).length;
            included.push(`${n} ${k.label.toLowerCase()}`);
            if (failed.get(k)) payload.omitted.push({ key: k.key, label: k.label, why: `${failed.get(k)} failed to download` });
        });
    } else {
        kindsWith.forEach(k => payload.omitted.push({ key: k.key, label: k.label,
            why: cloudCanRead ? 'not included' : 'can only be downloaded while online' }));
    }

    if (includeFiles) {
        const attachArr = [];
        for (const unit of globalData) {
            if (!unit.attachments || unit.attachments.length === 0) continue;
            for (const meta of unit.attachments) {
                try {
                    const rec = await attachDbGet(meta.id);
                    if (rec && rec.blob) {
                        const b64 = await new Promise((resolve, reject) => {
                            const reader = new FileReader();
                            reader.onload = () => resolve(reader.result);
                            reader.onerror = () => reject(reader.error);
                            reader.readAsDataURL(rec.blob instanceof Blob ? rec.blob : new Blob([rec.blob], { type: rec.type }));
                        });
                        attachArr.push({ id: meta.id, unitId: unit.id, name: meta.name, type: meta.type, size: meta.size, dataB64: b64 });
                    }
                } catch (e) { /* skip unavailable */ }
            }
        }
        if (attachArr.length > 0) payload.attachments = attachArr;
    }

    const blob = new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `tractor_backup_${toISODate()}.json`;
    a.click();
    URL.revokeObjectURL(url);
    recordExport({ area: 'Backup (JSON)', file: a.download, rows: globalData.length });   // 2.52.0: in the Export log too
    // Say what it holds AND what it does not. The old toast named the four
    // collections it saved, which read as a complete list when eleven others
    // were missing.
    const missing = payload.omitted.map(o => o.label);
    showToast(`Backup saved: ${globalData.length} units, ${included.join(', ')}`
        + (missing.length ? ` · NOT included: ${missing.join(', ')}` : ''),
        missing.length ? 'warning' : 'success');
}

// ---- localStorage usage guard ----
// Damage photos (base64) are the main storage driver; warn before the ~5MB
// quota is hit so the user can export a backup / prune old photos in time.
let _storageWarnedAt = 0;
let _autoBackupFailed = false;
const STORAGE_WARN_BYTES = 4.5 * 1024 * 1024;
const STORAGE_WARN_REPEAT_MS = 10 * 60 * 1000;

function estimateLocalStorageBytes() {
    let total = 0;
    try {
        for (let i = 0; i < localStorage.length; i++) {
            const k = localStorage.key(i);
            total += (k.length + (localStorage.getItem(k) || '').length) * 2; // UTF-16
        }
    } catch (e) { /* ignore */ }
    return total;
}

// Warns again every STORAGE_WARN_REPEAT_MS while the problem persists. It used
// to latch on a module-level flag, so a user who missed or dismissed the single
// toast got no further signal as writes began failing — and the toast is the
// only indication that anything is wrong until data stops saving.
function checkStorageUsage() {
    const used = estimateLocalStorageBytes();
    if (used <= STORAGE_WARN_BYTES) { _storageWarnedAt = 0; return; }
    const now = Date.now();
    if (_storageWarnedAt && now - _storageWarnedAt < STORAGE_WARN_REPEAT_MS) return;
    _storageWarnedAt = now;
    showToast(`Browser storage almost full (${(used / 1048576).toFixed(1)} MB used) — export a backup now`, 'warning');
}

function triggerRestore() {
    document.getElementById('restoreFileInput').click();
}

// Merge or replace one auxiliary collection from a backup file, mirroring the
// mode chosen for units.
//
// MERGE keeps every record that exists now exactly as it is and only ADDS
// what the file has and the app does not — what the dialog promises. The
// backup copy used to win, so restoring a three-week-old file to recover one
// deleted record quietly undid every approval, re-activated members and moved
// devices back, and wrote nothing to History.
// REPLACE returns the file's records; they are then written WHOLE (see
// _replaceInCloud), not merged into what is there.
function _restoreCollection(items, current, merge) {
    const valid = items.filter(r => r && r.id);
    if (!merge) return valid;
    const have = new Set(current.map(r => r.id));
    return current.concat(valid.filter(r => !have.has(r.id)));
}

// The records of `items` that MERGE adds (ids not present in `current`).
function _restoreAdded(items, current) {
    const have = new Set(current.map(r => r && r.id));
    return items.filter(r => r && r.id && !have.has(r.id));
}

// A REPLACE writes each record as the whole document. The bulk savers upsert
// with merge:true — right for an edit, wrong here: a field added after the
// backup survived the "replace", leaving a record half backup, half today.
// Falls back to the merging saver only when firebase-init.js is an older copy.
function _replaceInCloud(key, rows, fallbackBulk) {
    const replace = window.cloud && typeof window.cloud.replaceDocs === 'function'
        ? list => window.cloud.replaceDocs(key, list) : null;
    return (replace || fallbackBulk)(rows);
}

// Master Lists come back one list at a time, each under its own edit right.
// MERGE adds the file's entries a list does not have yet (same spelling rule
// as the list itself: case, spacing and punctuation do not make a new entry).
// REPLACE loads the file's list — except that an empty list in the file never
// wipes a filled one, the same guard every other collection has.
const _entries = n => `${n} ${n === 1 ? 'entry' : 'entries'}`;
async function _restoreMasterLists(rows, merge) {
    const done = [], skipped = [];
    let total = 0;
    for (const kind of MASTER_KINDS) {
        const row = (rows || []).find(r => r && r.id === kind);
        if (!row || !Array.isArray(row.values)) continue;
        const fileVals = [...new Set(row.values.map(_toolNorm).filter(Boolean))].slice(0, 500);
        if (!canEditMasterList(kind)) { skipped.push(MASTER_DEF[kind].plural); continue; }
        const cur = masterLists[kind] || [];
        let next;
        if (merge) {
            next = cur.slice();
            fileVals.forEach(v => { if (!next.some(x => x.toLowerCase() === v.toLowerCase() || (_simKey(x) && _simKey(x) === _simKey(v)))) next.push(v); });
        } else {
            next = fileVals.length || !cur.length ? fileVals : cur;
        }
        next = [...new Set(next)].sort((a, b) => a.localeCompare(b)).slice(0, 500);
        const changed = JSON.stringify(next) !== JSON.stringify(cur);
        total += next.length;
        if (!changed) { done.push(`${MASTER_DEF[kind].plural} unchanged`); continue; }
        masterLists = { ...masterLists, [kind]: next };
        const fn = cloudFn('saveMasterList');
        if (fn && window.cloud?.isReady && !suppressCloudWrites) {
            fn(kind, next, (currentUser && currentUser.email) || '').catch(err => cloudWriteFailed(err, {
                what: `${MASTER_DEF[kind].label.toLowerCase()} list (restore)`, label: `[Master] ${MASTER_DEF[kind].plural}`
            }));
        }
        logEvent({ action: 'restore', unitName: `[Restore] ${MASTER_DEF[kind].plural}`, field: merge ? 'MERGE' : 'REPLACE',
                   before: _entries(cur.length), after: _entries(next.length) });
        done.push(`${MASTER_DEF[kind].plural} ${cur.length} → ${next.length}`);
    }
    populateMasterDatalists();
    if (!done.length && skipped.length) {
        return { label: 'Master Lists', count: '—', note: `skipped — you do not have edit rights (${skipped.join(', ')})` };
    }
    return { label: 'Master Lists', count: total,
             note: `${merge ? 'merged' : 'replaced'} — ${done.join(', ') || 'nothing in the file'}`
                 + (skipped.length ? ` · skipped (no edit rights): ${skipped.join(', ')}` : '') };
}

// One History row per collection a restore touched, with what it did — a
// restore can rewrite thousands of records and used to leave no trace.
function _logRestore(label, merge, counts) {
    // A collection the file holds no rows of, and that the restore left as it
    // was, is not worth a History row.
    if (!Object.values(counts).some(n => n > 0)) return;
    const bits = merge
        ? [`${counts.added} added`, `${counts.kept} kept as they are`]
        : [`${counts.written} written from the file`, `${counts.deleted} deleted`];
    logEvent({ action: 'restore', unitName: `[Restore] ${label}`, field: merge ? 'MERGE' : 'REPLACE', before: '', after: bits.join(', ') });
}

// The bulk cloud savers only upsert, so a REPLACE restore would leave the
// dropped documents alive in Firestore and the next live snapshot would put
// them straight back — silently undoing the restore. Delete what the restore
// removed, one id at a time (these collections have no bulk delete).
function _cloudDeleteRemoved(previous, kept, deleteOne) {
    if (suppressCloudWrites || !window.cloud?.isReady) return;
    const keptIds = new Set(kept.map(r => r.id));
    previous.forEach(r => { if (r.id && !keptIds.has(r.id)) deleteOne(r.id, r); });
}

// REPLACE keeps a record whose copy in the file has no photo of a kind the
// current one has — a backup from before that photo was taken. The record
// loses the flag, so drop the photo document as well; left behind, nothing
// would ever list or delete it. Only kinds that name a delete ('del').
function _dropUnflaggedPhotos(partKey, before, next) {
    if (suppressCloudWrites || !window.cloud?.isReady) return;
    const nextById = new Map(next.filter(r => r && r.id).map(r => [r.id, r]));
    BACKUP_PHOTO_KINDS.filter(k => k.part === partKey && k.del).forEach(k => {
        before.forEach(r => {
            const n = r && r.id ? nextById.get(r.id) : null;
            if (!n || !k.has(r) || k.has(n)) return;
            k.cache().delete(r.id);
            _dropPhotoDoc(k.del, r.id);
        });
    });
}

// A record's photo or letters live in a document of their own, keyed by the
// record's id. Deleting only the record left that document behind for good —
// nothing lists those collections, so nothing would ever find it again.
function _dropPhotoDoc(fnName, id) {
    const fn = window.cloud && window.cloud[fnName];
    if (typeof fn !== 'function') return;
    Promise.resolve(fn.call(window.cloud, id)).catch(err =>
        console.warn(`[photo-doc] ${fnName}(${id}) failed:`, err));
}

// Photos and letters, one document per record, fetched one at a time — which
// is why they are optional in a backup and the file says so when they are not
// in it. 'has' is true only for a record whose image lives OUTSIDE the record
// (an inline one already travels with the record itself).
const BACKUP_PHOTO_KINDS = [
    { key: 'damagePhotos', label: 'Damage photos', part: 'damages', area: 'damage',
      has: r => !r.photo && !!r.hasPhoto, get: 'getDamagePhoto', save: 'saveDamagePhoto', del: 'deleteDamagePhoto',
      present: v => typeof v === 'string' && v.length > 0, cache: () => _dmgPhotoCache },
    { key: 'damageAfterPhotos', label: 'Damage photos after repair', part: 'damages', area: 'damage',
      has: r => damageHasAfterPhoto(r), get: 'getDamageAfterPhoto', save: 'saveDamageAfterPhoto', del: 'deleteDamageAfterPhoto',
      present: v => typeof v === 'string' && v.length > 0, cache: () => _dmgAfterCache },
    { key: 'workLogPhotos', label: 'Daily report photos', part: 'workLogs', area: 'teamLog',
      has: r => !(Array.isArray(r.photos) && r.photos.length) && Number(r.photoCount) > 0,
      get: 'getWorkLogPhotos', save: 'saveWorkLogPhotos',
      present: v => Array.isArray(v) && v.length > 0, cache: () => _wlPhotoCache },
    { key: 'leaveDocs', label: 'Leave / sick letters', part: 'leaveRequests', area: 'teamLog',
      has: r => leaveDocCount(r) > 0, get: 'getTeamDocs', save: 'saveTeamDocs',
      present: v => Array.isArray(v) && v.length > 0, cache: () => _leaveDocCache },
    { key: 'fuelPhotos', label: 'Fuel receipt photos', part: 'fuelLogs', area: 'warehouse',
      has: r => !!(r && r.hasPhoto), get: 'getFuelPhoto', save: 'saveFuelPhoto', del: 'deleteFuelPhoto',
      present: v => typeof v === 'string' && v.length > 0, cache: () => _fuelPhotoCache },
    { key: 'inspectionPhotos', label: 'Inspection photos', part: 'inspections', area: 'inspection',
      has: r => Number(r.photoCount) > 0, get: 'getInspectionPhotos', save: 'saveInspectionPhotos',
      present: v => !!v && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length > 0,
      cache: () => _insPhotoCache }
];

// Backups from before photos had their own collections carry them INSIDE the
// records. Restored as they are, they bring back what the split fixed — every
// device downloading every photo, localStorage filling up — and the one-shot
// migration has already set its flag and will not run again. Moved here into
// the file's photo maps, they go out through the same path as a v5 backup.
function splitInlineBackupPhotos(data) {
    if (Array.isArray(data.damages)) {
        data.damages = data.damages.map(r => {
            if (!r || !r.id || typeof r.photo !== 'string' || !r.photo) return r;
            data.damagePhotos = data.damagePhotos && typeof data.damagePhotos === 'object' ? data.damagePhotos : {};
            if (!data.damagePhotos[r.id]) data.damagePhotos[r.id] = r.photo;
            return { ...r, photo: '', hasPhoto: true };
        });
    }
    if (Array.isArray(data.workLogs)) {
        data.workLogs = data.workLogs.map(r => {
            if (!r || !r.id || !Array.isArray(r.photos) || !r.photos.length) return r;
            data.workLogPhotos = data.workLogPhotos && typeof data.workLogPhotos === 'object' ? data.workLogPhotos : {};
            if (!data.workLogPhotos[r.id]) data.workLogPhotos[r.id] = r.photos.slice();
            return { ...r, photos: [], photoCount: r.photos.length };
        });
    }
    return data;
}

// Runs fn over items, at most n at a time. Photos are fetched one document per
// record; firing hundreds of getDoc calls at once only makes them all slow.
async function _mapLimit(items, n, fn) {
    const out = new Array(items.length);
    let next = 0;
    const worker = async () => { while (next < items.length) { const i = next++; out[i] = await fn(items[i], i); } };
    await Promise.all(Array.from({ length: Math.min(n, items.length) }, worker));
    return out;
}

// A restore replaces FOUR collections at once, so it needs edit rights on all
// of them — gating on editUnits alone let a units-only editor wipe implements,
// damage records and licence stock.
function importBackup(file) {
    if (!canCsv('full')) return;
    if (isUnitScoped()) { showToast('Restore is for accounts that see all unit groups', 'warning'); return; }
    // Units are non-negotiable: every backup carries them and the units path
    // below writes unconditionally. The rest are checked per collection as
    // they are restored, so someone with partial rights restores what they may
    // and is told plainly what was left alone.
    if (!hasAccess('editUnits', 'edit')) {
        showToast('Restore needs edit rights on Unit data', 'warning');
        return;
    }
    const reader = new FileReader();
    reader.onload = async e => {
        try {
            const data = JSON.parse(e.target.result);
            if (!data || !Array.isArray(data.units)) {
                showToast('Invalid backup file', 'error');
                return;
            }
            splitInlineBackupPhotos(data);
            const merge = confirm(
                `Backup contains ${data.units.length} units.\n\n` +
                `OK     = MERGE (add only what is missing — every record that exists now is kept exactly as it is)\n` +
                `Cancel = REPLACE (delete current data, load the backup)\n\n` +
                `This choice applies to ALL collections in the file, not just units.`
            );
            if (merge) {
                // By id as well as serial number: a unit whose SN was corrected
                // since the backup has the same id and an old SN, and used to
                // be added again on top of the live one.
                const haveIds = new Set(globalData.map(u => u.id));
                const fresh = data.units.filter(u => !(u && u.id && haveIds.has(u.id)));
                const result = addUnits(fresh);
                const kept = data.units.length - result.added;
                _logRestore('Units', true, { added: result.added, kept });
                showToast(`Backup merged: ${result.added} unit(s) added, ${kept} already there and kept as they are`, 'success');
            } else {
                if (_refuseCrossGroupRestore(data.units)) return;
                const nHeavy = data.units.filter(isHeavy).length;
                if (!confirm(`This will DELETE all ${globalData.length} current units and replace them with the backup contents`
                    + (nHeavy ? ` (including ${nHeavy} ${UNIT_GROUPS.heavy.shortLabel} units)` : '') + `. Continue?`)) return;
                // Mirror the replace to the cloud, otherwise the next units
                // snapshot overwrites localStorage and silently undoes the
                // whole restore (and deleted units come back).
                const previousIds = globalData.map(u => u.id);
                globalData = data.units.map(u => ({ ...u, id: u.id || generateId(), unitGroup: storedUnitGroup(u) }));
                const keptIds = new Set(globalData.map(u => u.id));
                saveToStorage(globalData);
                const dropped = previousIds.filter(id => !keptIds.has(id));
                cloudDeleteUnits(dropped);
                if (!suppressCloudWrites && window.cloud?.isReady && canWriteUnits('restore')) {
                    _replaceInCloud('units', globalData, list => window.cloud.saveUnits(list))
                        .catch(err => cloudWriteFailed(err, { what: 'units (restore)', label: '[Units] restore', resync: resyncUnits }));
                }
                logEvent({ action: 'restore', unitName: '-', after: `${data.units.length} units restored from backup` });
                _logRestore('Units', false, { written: globalData.length, deleted: dropped.length });
                recordChange({ type: 'restored', detail: `${data.units.length} units restored from backup` });
                showToast(`${data.units.length} units restored from backup`, 'success');
            }

            // Every other collection goes through BACKUP_PARTS, in the same
            // mode (merge / replace) the user chose for units. The report
            // afterwards names three different outcomes, and the third is the
            // one that used to be silent: a collection that is simply NOT IN
            // THE FILE. A v3 backup has no Team or Warehouse data at all, and
            // the person restoring it has to know that rather than assume the
            // restore covered everything.
            const report = [];
            // Records each collection actually wrote — photos are restored only
            // for these (a MERGE keeps an existing record's photos too).
            const writtenIds = new Map();
            for (const part of BACKUP_PARTS) {
                let rows = data[part.key];
                if (!Array.isArray(rows)) {
                    report.push({ label: part.label, count: '—', note: 'not in this file' });
                    continue;
                }
                // A collection with its own shape (one document per list).
                if (part.restore) {
                    report.push(await part.restore(rows, merge));
                    continue;
                }
                // Rows the server would refuse sink the whole batch they ride
                // in; leave them out and say how many.
                if (part.prepare) rows = rows.map(part.prepare);
                let refused = 0;
                if (part.accept) {
                    const ok = rows.filter(r => r && part.accept(r));
                    refused = rows.length - ok.length;
                    rows = ok;
                }
                if (!hasAccess(part.area, 'edit')) {
                    report.push({ label: part.label, count: rows.length, note: 'skipped — you do not have edit rights' });
                    continue;
                }
                const bulk = cloudFn(part.bulk);
                if (window.cloud?.isReady && !bulk) {
                    report.push({ label: part.label, count: rows.length, note: 'skipped — an old version is still running, reload the page' });
                    continue;
                }

                // REPLACE has to be computed against what the SERVER holds, not
                // against the in-memory array: shifts only keep the subscribed
                // window, so diffing the array would delete every shift outside
                // it. fullRead gives the real "before".
                let before = part.read() || [];
                if (!merge && part.fullRead && window.cloud?.isReady) {
                    try {
                        const all = await part.fullRead();
                        if (Array.isArray(all)) before = all;
                    } catch (err) {
                        // Without a trustworthy "before" a REPLACE could delete
                        // rows it cannot see. Upsert only, and say so.
                        console.warn(`[restore] ${part.key} full read failed:`, err);
                        report.push({ label: part.label, count: rows.length,
                                      note: 'added only — the old list could not be read, nothing was deleted' });
                        const cur = part.read() || [];
                        const added = _restoreAdded(rows, cur);
                        part.write(cur.concat(added));
                        if (part.saveLocal) part.saveLocal();
                        if (bulk && added.length) bulk(added).catch(e => cloudWriteFailed(e, {
                            what: `${part.label.toLowerCase()} (restore)`,
                            label: `[${part.label}] restore`, resync: part.resync }));
                        writtenIds.set(part.key, new Set(added.map(r => r.id)));
                        _logRestore(part.label, true, { added: added.length, kept: rows.length - added.length });
                        continue;
                    }
                }

                // A file that lists a collection as EMPTY never wipes it: that
                // is far more often a backup taken before the data had loaded
                // than a real wish to delete everything.
                if (!merge && rows.length === 0 && before.length > 0) {
                    report.push({ label: part.label, count: 0,
                                  note: `skipped — the file has 0 rows; the ${before.length} existing ones were not deleted` });
                    continue;
                }
                const next = _restoreCollection(rows, before, merge);
                // MERGE sends only what it adds; re-sending every existing
                // record from this device's copy would overwrite whatever
                // another device changed since it loaded.
                const toWrite = merge ? _restoreAdded(rows, before) : next;
                part.write(next);
                if (part.saveLocal) part.saveLocal();
                const nextIds = new Set(next.map(x => x.id));
                const deleted = merge ? 0 : before.filter(r => r.id && !nextIds.has(r.id)).length;
                _cloudDeleteRemoved(before, next, part.deleteOne);
                if (!merge) _dropUnflaggedPhotos(part.key, before, next);
                if (bulk && toWrite.length) {
                    (merge ? bulk(toWrite) : _replaceInCloud(part.key, toWrite, bulk)).catch(err => cloudWriteFailed(err, {
                        what: `${part.label.toLowerCase()} (restore)`,
                        label: `[${part.label}] restore`,
                        resync: part.resync
                    }));
                }
                writtenIds.set(part.key, new Set(toWrite.map(r => r.id)));
                const counts = merge ? { added: toWrite.length, kept: rows.length - toWrite.length } : { written: next.length, deleted };
                _logRestore(part.label, merge, counts);
                const refusedNote = refused ? ` · ${refused} invalid row(s) left out` : '';
                report.push({ label: part.label, count: rows.length + refused,
                    note: (merge ? `merged — ${counts.added} added, ${counts.kept} kept as they are` : 'replaced') + refusedNote });
            }
            // Photos and letters, for the records this restore actually wrote.
            for (const k of BACKUP_PHOTO_KINDS) {
                const rows = data[k.key];
                const partLabel = (BACKUP_PARTS.find(p => p.key === k.part) || {}).label;
                const partDone = report.some(r => r.label === partLabel && /^(merged|replaced)/.test(r.note));
                const recs = Array.isArray(data[k.part]) ? data[k.part] : [];
                if (!rows || typeof rows !== 'object') {
                    // Only worth a line when the file's records expected one.
                    if (partDone && recs.some(r => r && k.has(r))) {
                        report.push({ label: k.label, count: '—', note: 'not in this file — the records are there, the photos are not' });
                    }
                    continue;
                }
                const wrote = writtenIds.get(k.part);
                const ids = Object.keys(rows).filter(id => k.present(rows[id]) && recs.some(r => r && r.id === id)
                    && (!wrote || wrote.has(id)));
                if (!partDone) {
                    report.push({ label: k.label, count: ids.length, note: 'skipped — the records were not restored' });
                    continue;
                }
                const save = window.cloud && window.cloud[k.save];
                if (window.cloud?.isReady && typeof save !== 'function') {
                    report.push({ label: k.label, count: ids.length, note: 'skipped — an old version is still running, reload the page' });
                    continue;
                }
                ids.forEach(id => k.cache().set(id, rows[id]));
                let failedN = 0;
                if (window.cloud?.isReady && !suppressCloudWrites) {
                    await _mapLimit(ids, 4, id => Promise.resolve(save.call(window.cloud, id, rows[id]))
                        .catch(err => { failedN++; console.warn(`[restore] ${k.save}(${id}) gagal:`, err); }));
                }
                report.push({ label: k.label, count: ids.length,
                    note: failedN ? `${failedN} failed to send` : (merge ? 'merged' : 'replaced') });
            }
            showRestoreReport(report, data.version || 0, merge);

            if (Array.isArray(data.attachments) && data.attachments.length > 0) {
                let restored = 0;
                for (const att of data.attachments) {
                    try {
                        const parts = att.dataB64.split(',');
                        const byteStr = atob(parts.length > 1 ? parts[1] : parts[0]);
                        const bytes = new Uint8Array(byteStr.length);
                        for (let i = 0; i < byteStr.length; i++) bytes[i] = byteStr.charCodeAt(i);
                        const blob = new Blob([bytes], { type: att.type });
                        await attachDbPut({ id: att.id, unitId: att.unitId, name: att.name, type: att.type, size: att.size, addedAt: new Date().toISOString(), blob });
                        restored++;
                    } catch (err) { /* skip invalid */ }
                }
                if (restored > 0) showToast(`${restored} attachment(s) restored`, 'success');
            }

            // Refresh every surface, not just the units table — a restore can
            // be triggered from any view and replaces four collections.
            // Every surface, not just units: a restore can be triggered from
            // any view and now replaces up to eleven collections.
            renderEditTable();
            renderImplementsTable();
            populateLicenseTypeList();
            renderLicenseSummary();
            renderLicenseStockTable();
            renderDamageTable();
            renderUserCategoryOptions();
            renderDamageComponentsList();
            if (typeof renderTeamView === 'function') renderTeamView();
            if (typeof renderDeviceTable === 'function') renderDeviceTable();
            if (typeof renderStockView === 'function') renderStockView();
            scheduleDecisionRefresh();
            filteredData = scopeDashUnits();
            updateDashboard(filteredData);
        } catch (err) {
            showToast('Failed to read backup: ' + err.message, 'error');
        }
    };
    reader.readAsText(file);
}

// ============================================================
// CHANGE ALERT SYSTEM
// ============================================================

function recordChange(change) {
    const changes = JSON.parse(sessionStorage.getItem(PENDING_CHANGES_KEY) || '[]');
    changes.push({ ...change, timestamp: Date.now() });
    sessionStorage.setItem(PENDING_CHANGES_KEY, JSON.stringify(changes));
}

function checkPendingAlerts() {
    const changes = JSON.parse(sessionStorage.getItem(PENDING_CHANGES_KEY) || '[]');
    if (changes.length === 0) return;

    const summary = changes.map(c => c.detail).join('; ');
    document.getElementById('changeBannerText').textContent = `Data updated: ${summary}`;
    document.getElementById('changeBanner').classList.add('show');
    sessionStorage.removeItem(PENDING_CHANGES_KEY);
}

function dismissBanner() {
    document.getElementById('changeBanner').classList.remove('show');
}

// ============================================================
// DOWNTIME TRACKING
// ============================================================

function trackStatusChange(unit, oldStatus, newStatus) {
    const wasGood = isGood(oldStatus);
    const willBeGood = isGood(newStatus);
    if (wasGood && !willBeGood) {
        unit.breakdownStartedAt = Date.now();
    } else if (!wasGood && willBeGood && unit.breakdownStartedAt) {
        const start = unit.breakdownStartedAt;
        const end = Date.now();
        if (!unit.downtimeHistory) unit.downtimeHistory = [];
        unit.downtimeHistory.push({ start, end, durationMs: end - start });
        unit.breakdownStartedAt = null;
        unit.breakdownReason = '';
    }
    // Back to Good by any path: no damage record is behind it any more.
    if (willBeGood && unit.breakdownDamageId) unit.breakdownDamageId = '';
}

// Takes the units to measure; the default (every unit) keeps the old call
// sites — the email report and the decision inbox — fleet-wide.
function computeDowntimeStats(units) {
    const list = units || globalData;
    const now = Date.now();
    const monthStart = new Date();
    monthStart.setDate(1); monthStart.setHours(0, 0, 0, 0);
    const monthStartMs = monthStart.getTime();

    let totalDowntimeMs = 0;
    let totalFailures = 0;
    let totalMonthDowntime = 0;
    const perUnit = [];

    // How far back the downtime record actually goes. MTBF used to divide
    // all-time failures by a FIXED 30 days per unit, so the denominator stood
    // still while the numerator kept growing: an unchanged fleet's MTBF fell
    // from ~30 days to ~2 days over a year, and hit 0 once total downtime
    // passed 30 days per unit. Measure the real observation window instead.
    let earliestEventMs = Infinity;
    list.forEach(u => {
        (u.downtimeHistory || []).forEach(iv => {
            if (typeof iv.start === 'number' && iv.start < earliestEventMs) earliestEventMs = iv.start;
        });
        if (typeof u.breakdownStartedAt === 'number' && u.breakdownStartedAt < earliestEventMs) {
            earliestEventMs = u.breakdownStartedAt;
        }
    });

    list.forEach(u => {
        const history = u.downtimeHistory || [];
        let unitDowntime = 0;
        history.forEach(iv => {
            totalDowntimeMs += iv.durationMs;
            unitDowntime += iv.durationMs;
            totalFailures++;
            if (iv.end >= monthStartMs) {
                totalMonthDowntime += Math.min(iv.durationMs, iv.end - Math.max(iv.start, monthStartMs));
            }
        });
        if (u.breakdownStartedAt) {
            const ongoing = now - u.breakdownStartedAt;
            unitDowntime += ongoing;
            totalDowntimeMs += ongoing;
            totalFailures++;
            const effStart = Math.max(u.breakdownStartedAt, monthStartMs);
            if (now > effStart) totalMonthDowntime += (now - effStart);
        }
        if (unitDowntime > 0) perUnit.push({ id: u.id, name: u.name, downtime: unitDowntime });
    });

    const mttr = totalFailures > 0 ? totalDowntimeMs / totalFailures : 0;

    // Observed window per unit, floored at a day so a fleet whose first
    // breakdown happened minutes ago can't produce an absurd MTBF.
    const DAY_MS = 24 * 3600 * 1000;
    const windowMs = earliestEventMs === Infinity
        ? 30 * DAY_MS                       // nothing recorded yet
        : Math.max(DAY_MS, now - earliestEventMs);
    // When both groups are in the list, each group is credited with its OWN
    // observation window; one old tractor breakdown must not stretch the
    // window of excavators registered last week. A single group uses the
    // original expression verbatim.
    const fleetOperatingMs = (hasHeavyUnits(list) && hasTractorUnits(list))
        ? _groupOperatingMs(list, now)
        : Math.max(1, list.length) * windowMs;
    const uptimeMs = Math.max(0, fleetOperatingMs - totalDowntimeMs);
    const mtbf = totalFailures > 0 ? uptimeMs / totalFailures : 0;

    perUnit.sort((a, b) => b.downtime - a.downtime);
    return {
        mtbf, mttr, totalMonthDowntime, totalFailures,
        observedMs: earliestEventMs === Infinity ? 0 : now - earliestEventMs,
        topOffenders: perUnit.slice(0, 5), topTen: perUnit.slice(0, 10)
    };
}

function _groupOperatingMs(list, now) {
    const DAY_MS = 24 * 3600 * 1000;
    return UNIT_GROUP_KEYS.reduce((sum, g) => {
        const members = list.filter(u => unitGroupOf(u) === g);
        if (!members.length) return sum;
        let earliest = Infinity;
        members.forEach(u => {
            (u.downtimeHistory || []).forEach(iv => { if (typeof iv.start === 'number' && iv.start < earliest) earliest = iv.start; });
            if (typeof u.breakdownStartedAt === 'number' && u.breakdownStartedAt < earliest) earliest = u.breakdownStartedAt;
        });
        const win = earliest === Infinity ? 30 * DAY_MS : Math.max(DAY_MS, now - earliest);
        return sum + members.length * win;
    }, 0);
}

// Hours in breakdown per calendar month, oldest first, for the units given.
// Each recorded interval (and a breakdown still running) is split at month
// boundaries, so a breakdown from 28 Sep to 3 Oct counts in both months; a
// failure counts in the month it started.
function downtimeByMonth(units, count) {
    const now = Date.now();
    const base = new Date(); base.setDate(1); base.setHours(0, 0, 0, 0);
    const months = [];
    for (let i = (count || 6) - 1; i >= 0; i--) {
        const s = new Date(base.getFullYear(), base.getMonth() - i, 1);
        const e = new Date(base.getFullYear(), base.getMonth() - i + 1, 1);
        months.push({ start: s.getTime(), end: Math.min(e.getTime(), now), ms: 0, failures: 0,
            label: s.toLocaleDateString('en-GB', { month: 'long' }).slice(0, 3),
            name: s.toLocaleDateString('en-GB', { month: 'long' }) });
    }
    const add = (a, b) => {
        months.forEach(m => { const o = Math.min(b, m.end) - Math.max(a, m.start); if (o > 0) m.ms += o; });
        const m = months.find(x => a >= x.start && a < x.end);
        if (m) m.failures++;
    };
    (units || []).forEach(u => {
        (u.downtimeHistory || []).forEach(iv => {
            const end = typeof iv.end === 'number' ? iv.end : null;
            const start = typeof iv.start === 'number' ? iv.start
                : (end != null && typeof iv.durationMs === 'number' ? end - iv.durationMs : null);
            if (start != null && end != null && end > start) add(start, end);
        });
        if (typeof u.breakdownStartedAt === 'number' && u.breakdownStartedAt > 0 && u.breakdownStartedAt < now) add(u.breakdownStartedAt, now);
    });
    return months;
}
function _dashHours(ms) {
    const h = ms / 3600000;
    return (h >= 10 || h === 0 ? Math.round(h) : h.toFixed(1)) + ' h';
}

// Downtime per month as plain bars: the current month in the accent colour,
// the five before it in a light tint.
function renderDowntimeTrend(months) {
    const host = document.getElementById('dashTrend');
    if (!host) return;
    const max = Math.max(0, ...months.map(m => m.ms));
    if (!max) { host.innerHTML = '<p class="dash-empty">No downtime recorded in the last six months.</p>'; return; }
    const label = 'Downtime per month: ' + months.map((m, i) =>
        `${m.name}${i === months.length - 1 ? ' so far' : ''} ${_dashHours(m.ms)}`).join(', ');
    host.innerHTML = `
        <div class="dash-trend__bars" role="img" aria-label="${escapeHtml(label)}">${months.map((m, i) => `
            <div class="dash-trend__col${i === months.length - 1 ? ' dash-trend__col--now' : ''}">
                <span class="dash-trend__val">${_dashHours(m.ms)}</span>
                <span class="dash-trend__bar" style="height:${m.ms ? Math.max(3, Math.round(m.ms / max * 150)) : 0}px"></span>
            </div>`).join('')}
        </div>
        <div class="dash-trend__labels" aria-hidden="true">${months.map((m, i) =>
            `<span${i === months.length - 1 ? ' class="dash-trend__now"' : ''}>${escapeHtml(m.label)}</span>`).join('')}</div>`;
}

function renderDowntimeKPIs(units) {
    const list = units || scopeDashUnits();
    const s = computeDowntimeStats(list);
    document.getElementById('kpiMTBF').textContent = formatDuration(s.mtbf);
    document.getElementById('kpiMTTR').textContent = formatDuration(s.mttr);
    // MTBF only means something against the period it was measured over.
    const mtbfSub = document.getElementById('kpiMTBFSub');
    if (mtbfSub) {
        mtbfSub.textContent = s.observedMs > 0
            ? `Average time between failures · observed over ${formatDuration(s.observedMs)}`
            : 'Average time between failures';
    }
    document.getElementById('kpiMonthDowntime').textContent = formatDuration(s.totalMonthDowntime);
    document.getElementById('kpiFailures').textContent = s.totalFailures;

    // This month, by name, for the Reliability card and the Overview strip.
    const months = downtimeByMonth(list, 6);
    const cur = months[months.length - 1];
    const today = new Date();
    const range = document.getElementById('dashMonthRange');
    if (range) range.textContent = `Time units spent in breakdown, 1–${today.getDate()} ${cur.name}`;
    const setText = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    setText('dashMonthKpiLabel', `Downtime in ${cur.name}`);
    setText('dashMonthDowntimeLabel', `Downtime in ${cur.name}`);
    setText('dashMonthDowntime', formatDuration(s.totalMonthDowntime));
    setText('dashMonthFailuresLabel', `Failures in ${cur.name}`);
    setText('dashMonthFailures', String(cur.failures));
    setText('dashMonthMTTR', formatDuration(s.mttr));
    setText('dashMonthMTBF', formatDuration(s.mtbf));
    renderDowntimeTrend(months);

    const listEl = document.getElementById('topOffendersList');
    if (!listEl) return;
    if (s.topOffenders.length === 0) {
        listEl.innerHTML = '<div class="top-offender top-offender--empty">No downtime recorded yet</div>';
    } else {
        // Ranked units with their site and number of failures, and the
        // downtime as a bar against the worst one.
        const max = s.topOffenders[0].downtime || 1;
        const byId = new Map(list.map(u => [u.id, u]));
        listEl.innerHTML = `
            <div class="dash-table-wrap">
            <table class="dash-table dash-worst__table">
                <thead><tr><th scope="col" class="dash-worst__rank">#</th><th scope="col">Unit</th><th scope="col" class="dash-worst__site">Site</th>
                    <th scope="col" class="dash-num dash-worst__fails">Failures</th><th scope="col" class="dash-worst__barcol">Downtime</th>
                    <th scope="col" class="dash-num">Time</th></tr></thead>
                <tbody>${s.topOffenders.map((o, i) => {
                    const u = byId.get(o.id) || {};
                    const fails = (u.downtimeHistory || []).length + (u.breakdownStartedAt ? 1 : 0);
                    return `
                    <tr>
                        <td class="dash-worst__rank">${i + 1}</td>
                        <td><button type="button" class="dash-unit" title="View unit profile"
                            onclick="showUnitProfile(${jsArg(o.id)})">${escapeHtml(o.name || 'Unnamed')}</button></td>
                        <td class="dash-muted dash-worst__site">${escapeHtml(u.site || '—')}</td>
                        <td class="dash-num dash-worst__fails">${fails}</td>
                        <td class="dash-worst__barcol"><div class="dash-bar dash-bar--bad" aria-hidden="true"><span style="width:${Math.round(o.downtime / max * 1000) / 10}%"></span></div></td>
                        <td class="dash-num">${formatDuration(o.downtime)}</td>
                    </tr>`;
                }).join('')}
                </tbody>
            </table>
            </div>`;
    }

    destroyChart('downtimeChart');
    if (s.topTen.length > 0) {
        charts.downtimeChart = makeChart('downtimeChart', {
            type: 'bar',
            data: {
                labels: s.topTen.map(u => u.name || 'Unnamed'),
                datasets: [{
                    data: s.topTen.map(u => +(u.downtime / 3600000).toFixed(2)),
                    backgroundColor: themeColor('--dot-bad', '#F04438'), borderRadius: 4, barPercentage: 0.6
                }]
            },
            options: {
                responsive: true, maintainAspectRatio: false, indexAxis: 'y',
                scales: {
                    x: { beginAtZero: true, title: { display: true, text: 'Downtime (hours)', color: dashChartInk(), font: dashChartFont(12) },
                         ticks: { color: dashChartInk(), font: dashChartFont(12) }, grid: dashChartGrid(), border: { display: false } },
                    y: { ticks: { color: dashChartInk(), font: dashChartFont(12) }, grid: { display: false } }
                },
                plugins: { legend: { display: false }, tooltip: { callbacks: { label: ctx => ` ${ctx.parsed.x}h` } } }
            }
        });
    }
}

// Chart text and grid in the design-F palette: Open Sans (--font-sans) in the
// secondary grey, hairline grid in --border.
function dashChartFont(size, weight) {
    const f = { size, family: themeColor('--font-sans', "'Open Sans', 'Segoe UI', sans-serif") };
    if (weight) f.weight = weight;
    return f;
}
function dashChartInk() { return themeColor('--text-secondary', '#475467'); }
function dashChartGrid() { return { color: themeColor('--border', '#EAECF0') }; }

// ============================================================
// DATA PROCESSING
// ============================================================

// The group column is ONLY "Unit Group". "Kelompok", "Group" and the like are
// ordinary column names in a plantation tractor sheet (a crew, a block), and
// must never be read as a unit group.
const CSV_HEAVY_COLUMNS = {
    brand: ['Merek', 'Brand'],
    machineType: ['Jenis Alat', 'Machine Type'],
    assetCode: ['Nomor Lambung', 'Kode Aset', 'Asset Code'],
    workTool: ['Alat Kerja', 'Work Tool'],
    cameraAi: ['Camera AI'], telematicBox: ['Telematic Box'],
    switchLimiter: ['Switch Limiter'], rotaryLamp: ['Rotary Lamp']
};
// Heavy fields whose headers tractor sheets also use for their own purposes.
const CSV_SHARED_HEADER_FIELDS = ['assetCode', 'machineType', 'brand'];

// Infer the file's group from its headers, using only unambiguous markers: the
// four heavy component headers on one side, the John Deere headers on the
// other. 'Nomor Lambung', 'Jenis Alat' and 'Kelompok' are deliberately NOT
// markers — tractor sheets use them too.
function inferCsvGroup(fields) {
    const f = (fields || []).map(x => String(x || '').trim().toLowerCase());
    const has = list => list.some(h => f.includes(h.toLowerCase()));
    const heavy = has(['Camera AI', 'Telematic Box', 'Switch Limiter', 'Rotary Lamp']);
    const tractor = has(['Implement', 'Display', 'GPS', 'Steering', 'JDLink', 'Status Unit Display',
        'Status Unit GPS', 'Status Unit Steering', 'Status Unit JDLink', 'GPS License', 'License Display', 'Display License']);
    if (heavy && !tractor) return 'heavy';
    if (tractor && !heavy) return 'tractor';
    return null;
}

function processData(rows, ctx) {
    const valid = [];
    const rejected = [];
    const groupWarnings = [];
    const fallback = ctx && ctx.fallbackGroup === 'heavy' ? 'heavy' : 'tractor';
    const fileGroup = (ctx && ctx.fileGroup) || null;
    rows.forEach((r, idx) => {
        const unit = {
            id: generateId(),
            name: clean(getVal(r, 'Nickname')),
            model: clean(getVal(r, 'Model')),
            sn: clean(getVal(r, 'Serial Number')),
            implement: clean(getVal(r, 'Implement')),
            status: clean(getValAny(r, ['Status Unit', 'Status'])),
            display: clean(getValAny(r, ['Status Unit Display', 'Display'])),
            gps: clean(getValAny(r, ['Status Unit GPS', 'GPS'])),
            steering: clean(getValAny(r, ['Status Unit Steering', 'Steering'])),
            jdlink: clean(getValAny(r, ['Status Unit JDLink', 'JDLink'])),
            site: clean(getVal(r, 'Site')),
            yearReceived: clean(getVal(r, 'Tahun Penerimaan')) || clean(getVal(r, 'Year Received')),
            userCategory: clean(getVal(r, 'User Category')),
            // Same rules as the licence ledger import: canonical spelling, and
            // dates as YYYY-MM-DD with D/M/YYYY read day-first. Stored raw,
            // '01/10/2026' (1 Oct) was read as 10 Jan — "expired" — and the
            // auto-downgrade then wrote a valid SF-RTK down to SF-1.
            gpsLicense: canonicalLicenseType(clean(getVal(r, 'GPS License'))),
            licenseDisplay: canonicalLicenseType(clean(getValAny(r, ['License Display', 'Display License']))),
            // New dual columns. Fall back to the legacy single-pair columns so
            // importing an old export still works — legacy dates map to GPS.
            gpsLicenseStartDate: csvLicenseDate(clean(getVal(r, 'GPS License Start Date')) || clean(getVal(r, 'License Start Date'))),
            gpsLicenseEndDate:   csvLicenseDate(clean(getVal(r, 'GPS License Expiration Date')) || clean(getVal(r, 'License Expiration Date'))),
            displayLicenseStartDate: csvLicenseDate(clean(getVal(r, 'Display License Start Date'))),
            displayLicenseEndDate:   csvLicenseDate(clean(getVal(r, 'Display License Expiration Date'))),
            remarks: clean(getVal(r, 'Remarks')),
            breakdownReason: clean(getValAny(r, ['Breakdown Reason', 'Alasan Breakdown'])),
            downtimeHistory: [],
            breakdownStartedAt: null
        };
        // Heavy columns are attached only when they carry a value, so a
        // tractor row is exactly today's object.
        Object.keys(CSV_HEAVY_COLUMNS).forEach(k => {
            const v = clean(getValAny(r, CSV_HEAVY_COLUMNS[k]));
            if (v) unit[k] = v;
        });
        const raw = clean(getVal(r, 'Unit Group'));
        const explicit = normalizeGroupKey(raw);
        unit.unitGroup = explicit || fileGroup || fallback;
        // The group it actually lands in — the file's, when the headers say
        // so, not necessarily the open tab.
        if (explicit === null) groupWarnings.push({ row: idx + 2, name: unit.name, sn: unit.sn, value: raw, group: unit.unitGroup });
        if (explicit) csvExplicitGroup.add(unit);
        else if (fileGroup) csvInferredGroup.add(unit);
        if (!unit.sn && !unit.name) {
            rejected.push({ row: idx + 2, reason: 'Missing both nickname and serial number' });
        } else if (!unit.sn) {
            rejected.push({ row: idx + 2, reason: 'Missing serial number', name: unit.name });
        } else {
            valid.push(unit);
        }
    });
    return { valid, rejected, groupWarnings };
}

// 'Unit' when the status is not Good, then the components OF THE UNIT'S GROUP.
// For a tractor the result is identical, in content and order, to the old
// hard-coded Display/GPS/Steering/JDLink list; for a heavy unit it reads
// Camera AI / Telematic Box / Switch Limiter / Rotary Lamp instead of four
// phantom John Deere faults.
function detectIssues(d) {
    const issues = [];
    if (!isGood(d.status)) issues.push('Unit');
    groupDef(unitGroupOf(d)).components.forEach(c => { if (!compOk(d[c.key])) issues.push(c.label); });
    return issues;
}

// With the default groups (['tractor']) this returns today's object in today's
// key order.
function countIssues(data, groups) {
    const counts = { Unit: 0 };
    (groups || ['tractor']).forEach(g => groupDef(g).components.forEach(c => { counts[c.label] = 0; }));
    let totalWithIssues = 0;
    data.forEach(d => {
        const issues = detectIssues(d);
        if (issues.length > 0) totalWithIssues++;
        issues.forEach(i => { if (i in counts) counts[i]++; });
    });
    return { total: totalWithIssues, counts };
}

// ============================================================
// DASHBOARD RENDERING
// ============================================================

// A date that records when something happened cannot be in the future, and a
// mistyped year (2026 → 2062) is the common way it ends up there. Such a row
// then sorts to the top of every table and falls outside every date-range
// filter. Licence dates are deliberately NOT capped — those are meant to be
// in the future. Refreshed rather than hardcoded so a session running past
// midnight still gets the right ceiling.
function capEventDatesToToday() {
    const today = toISODate();
    document.querySelectorAll('input[data-nofuture]').forEach(el => { el.max = today; });
}

function onDataLoaded() {
    document.getElementById('emptyState').style.display = 'none';
    document.getElementById('dashboardContent').style.display = 'block';
    capEventDatesToToday();

    populateFilters();
    populateEditFilters();
    // Keeps the search box and the filters: this runs on every snapshot.
    filteredData = applyFilterLogic();
    updateDashboard(filteredData);
    updateNavGroups();

    const now = new Date().toLocaleString();
    document.getElementById('lastUpdated').textContent = `Updated: ${now}`;

    document.getElementById('connectionDot').classList.add('connected');
    updateConnectionLabel();

    updateEditCount();
    scheduleDecisionRefresh();

    // Persist any premium licence that has expired into its fallback tier.
    scheduleExpiredLicenseDowngrades();

    document.dispatchEvent(new CustomEvent('ot:data'));
}

// ---- Dashboard group scope: Pertanian / Alat Berat / Semua ----
function _issueOptions(scope, withUnit) {
    const opts = [];
    const add = (g, grp) => groupDef(g).components.forEach(c => opts.push({ v: c.label, t: c.label, grp }));
    if (scope === 'all') { add('tractor', UNIT_GROUPS.tractor.shortLabel); add('heavy', UNIT_GROUPS.heavy.shortLabel); }
    else add(scope, '');
    return withUnit ? [{ v: 'Unit', t: 'Unit', grp: '' }].concat(opts) : opts;
}
// Rebuild a filter <select> only when its option list actually differs, so a
// database with no heavy equipment never has its static markup rewritten.
function _syncSelect(sel, allLabel, opts, suffix) {
    if (!sel) return;
    const want = [['', allLabel]].concat(opts.map(o => [o.v, o.t + suffix, o.grp]));
    const have = [...sel.options].map(o => [o.value, o.textContent, o.parentElement.tagName === 'OPTGROUP' ? o.parentElement.label : '']);
    const same = want.length === have.length && want.every((w, i) => w[0] === have[i][0] && w[1] === have[i][1] && (w[2] || '') === have[i][2]);
    if (same) return;
    const cur = sel.value;
    let html = `<option value="">${escapeHtml(allLabel)}</option>`;
    let open = '';
    opts.forEach(o => {
        if ((o.grp || '') !== open) {
            if (open) html += '</optgroup>';
            if (o.grp) html += `<optgroup label="${escapeHtml(o.grp)}">`;
            open = o.grp || '';
        }
        html += `<option value="${escapeHtml(o.v)}">${escapeHtml(o.t + suffix)}</option>`;
    });
    if (open) html += '</optgroup>';
    sel.innerHTML = html;
    sel.value = opts.some(o => o.v === cur) ? cur : '';
}

function syncDashGroupUI() {
    const both = hasHeavyUnits() && hasTractorUnits();
    const scope = effectiveDashGroup();
    const cap = document.getElementById('dashScopeCaption');
    if (cap) {
        cap.hidden = !both;
        if (both) {
            const nH = unitsOfGroup(globalData, 'heavy').length;
            cap.textContent = scope === 'all'
                ? `Scope: all units (${globalData.length - nH} ${UNIT_GROUPS.tractor.label}, ${nH} ${UNIT_GROUPS.heavy.label})`
                : `Scope: ${groupDef(scope).label} · ${unitsOfGroup(globalData, scope).length} units`;
        }
    }
    _syncSelect(document.getElementById('componentFilter'), 'All Components', _issueOptions(scope, false), ' Issues');
    _syncSelect(document.getElementById('issueFilter'), 'All Issues', _issueOptions(scope, true), '');
    syncDashHead();
}

// ---- Page head: date, equipment-group switch, Overview | Reliability ----
// The head also shows on an empty dashboard and follows the account's group
// limit, so it re-syncs on ot:view and ot:gating as well as on every render.
function syncDashHead() {
    const dateEl = document.getElementById('dashDate');
    if (dateEl) {
        const d = new Date();
        dateEl.textContent = d.toLocaleDateString('en-GB', { weekday: 'long' }) + ', '
            + d.toLocaleDateString('en-GB', { day: 'numeric', month: 'long', year: 'numeric' });
    }
    const seg = document.getElementById('dashGroupSeg');
    if (seg) {
        // A switch only where there is somewhere to go: both groups in the
        // fleet, and an account that may see both. A limited account never
        // sees a way to the other group (the sidebar hides it the same way).
        const show = effectiveUnitScope() === 'all' && !document.body.dataset.unitScope
            && hasHeavyUnits() && hasTractorUnits();
        seg.hidden = !show;
        if (show) {
            const cur = effectiveDashGroup();
            seg.querySelectorAll('[data-dash-group]').forEach(b =>
                b.setAttribute('aria-pressed', String(b.dataset.dashGroup === cur)));
        }
    }
    syncDashTabs();
}

// The open tab lasts for the session (a fresh tab opens on Overview). Print
// never hides a pane, so a printed dashboard still carries everything.
const DASH_TAB_KEY = 'ot.dashTab';
let dashTab = (() => {
    try { return sessionStorage.getItem(DASH_TAB_KEY) === 'reliability' ? 'reliability' : 'overview'; }
    catch (_) { return 'overview'; }
})();
function setDashTab(tab, opts) {
    dashTab = tab === 'reliability' ? 'reliability' : 'overview';
    try { sessionStorage.setItem(DASH_TAB_KEY, dashTab); } catch (_) {}
    syncDashTabs();
    const btn = document.querySelector(`#viewDashboard [data-dash-tab="${dashTab}"]`);
    if (opts && opts.focus && btn) {
        btn.focus();
        // From the summary strip further down: bring the tabs back into view.
        const bar = btn.closest('.dash-tabs');
        if (bar && bar.getBoundingClientRect().top < 0) bar.scrollIntoView({ block: 'start' });
    }
    // A chart drawn while its tab was hidden has no size until measured.
    if (dashTab === 'reliability' && charts.downtimeChart) charts.downtimeChart.resize();
}
function syncDashTabs() {
    const host = document.getElementById('dashboardContent');
    if (!host) return;
    if (host.dataset.tab !== 'print') host.dataset.tab = dashTab;
    host.querySelectorAll('[data-dash-tab]').forEach(b => {
        const on = b.dataset.dashTab === dashTab;
        b.classList.toggle('active', on);
        b.setAttribute('aria-selected', String(on));
        b.tabIndex = on ? 0 : -1;
    });
}
// Arrow keys, Home and End move between the two tabs (ARIA tabs pattern).
function dashTabKey(e) {
    const order = ['overview', 'reliability'];
    let i = order.indexOf(dashTab);
    if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') i = (i + 1) % order.length;
    else if (e.key === 'Home') i = 0;
    else if (e.key === 'End') i = order.length - 1;
    else return;
    e.preventDefault();
    setDashTab(order[i], { focus: true });
}
document.addEventListener('ot:view', e => { if (e.detail && e.detail.view === 'dashboard') syncDashHead(); });
document.addEventListener('ot:gating', () => syncDashHead());
// Both panes go on paper. The chart in the hidden one was drawn at no size,
// so every chart is measured again before the page is laid out.
window.addEventListener('beforeprint', () => {
    const host = document.getElementById('dashboardContent');
    if (!host || currentView !== 'dashboard') return;
    host.dataset.tab = 'print';
    Object.values(charts).forEach(c => { try { if (c) c.resize(); } catch (_) {} });
});
window.addEventListener('afterprint', () => {
    const host = document.getElementById('dashboardContent');
    if (host && host.dataset.tab === 'print') { host.dataset.tab = dashTab; syncDashTabs(); }
});

function setDashGroup(g, opts) {
    const sc = effectiveUnitScope();
    if (sc === 'tractor' || sc === 'heavy') { g = sc; opts = { ...(opts || {}), persist: false }; }
    if (!DASH_GROUP_KEYS.includes(g)) return;
    dashGroupPref = g;
    if (!opts || opts.persist !== false) writePref('dashUnitGroup', g);
    sortState.key = null;
    ['componentFilter', 'issueFilter'].forEach(id => { const el = document.getElementById(id); if (el) el.value = ''; });
    populateFilters();
    filteredData = applyFilterLogic();
    updateDashboard(filteredData);
    markActiveNav();
}

function updateDashboard(data) {
    syncDashGroupUI();
    renderNarrative(data);
    renderKPI(data);
    renderDashOverview(data);
    renderStatusChart(data);
    renderSiteChart(data);
    renderLicenseAlerts(data);
    renderStockAlerts();
    renderComponentHealth(data);
    renderDowntimeKPIs();
    renderTable(data);
    renderRepair();
    renderDamageStats();
    updateFilterCount(data);
}

// ---- Narrative summary sentence (editorial style) ----
function renderNarrative(data) {
    const el = document.getElementById('dashNarrative');
    if (!el) return;
    if (!data.length) { el.style.display = 'none'; return; }

    const total = data.length;
    const sites = [...new Set(data.map(d => d.site).filter(Boolean))].length || 1;
    const breakdown = data.filter(d => !isGood(d.status)).length;
    const issues = data.filter(d => detectIssues(d).length > 0).length;
    // Only licences still running out count here. Expired ones are listed in
    // the Units table (GPS / Display Expiry), not on the dashboard (v171).
    const soon = _buildAlertList(scopeDashUnits()).soonCount || 0;

    const clauses = [
        breakdown === 0 ? 'all units are operating today' : `${breakdown} unit${breakdown === 1 ? ' is' : 's are'} in breakdown`
    ];
    if (issues > 0) clauses.push(`${issues} running with component issues`);
    if (soon > 0) clauses.push(`${soon} license${soon === 1 ? '' : 's'} expiring in the next 30 days`);

    let tail;
    if (clauses.length === 1) tail = clauses[0];
    else tail = clauses.slice(0, -1).join(', ') + ', and ' + clauses[clauses.length - 1];

    // The noun names the group only when the dashboard is not the plain
    // agricultural view, so that sentence reads exactly as it always has.
    const scope = effectiveDashGroup();
    let noun = total === 1 ? 'unit' : 'units';
    if (scope === 'heavy') noun = `${UNIT_GROUPS.heavy.shortLabel} units`;
    else if (scope === 'all') {
        const nH = data.filter(isHeavy).length;
        noun = `units (${total - nH} ${UNIT_GROUPS.tractor.shortLabel}, ${nH} ${UNIT_GROUPS.heavy.shortLabel})`;
    }
    el.textContent = `${total} ${noun} across ${sites} site${sites === 1 ? '' : 's'} — ${tail}.`;
    el.style.display = '';
}

// ---- KPI Cards ----
function renderKPI(data) {
    const total = data.length;
    const good = data.filter(d => isGood(d.status)).length;
    const breakdown = total - good;
    const withIssues = data.filter(d => detectIssues(d).length > 0).length;
    const healthRate = pct(good, total);

    document.getElementById('kpiTotal').textContent = total;
    document.getElementById('kpiGood').textContent = good;
    document.getElementById('kpiBreakdown').textContent = breakdown;
    document.getElementById('kpiIssue').textContent = withIssues;
    document.getElementById('kpiHealth').textContent = healthRate + '%';

    document.getElementById('kpiGoodPct').textContent = pct(good, total) + '% of total';
    document.getElementById('kpiBreakdownPct').textContent = pct(breakdown, total) + '% of total';
    document.getElementById('kpiIssuePct').textContent = pct(withIssues, total) + '% of total';

    document.getElementById('kpiGoodBar').style.width = pct(good, total) + '%';
    document.getElementById('kpiBreakdownBar').style.width = pct(breakdown, total) + '%';
    document.getElementById('kpiIssueBar').style.width = pct(withIssues, total) + '%';
    document.getElementById('kpiHealthBar').style.width = healthRate + '%';
}

// ---- Overview cards (design F) ----
// Everything here is read from the same list as the KPI cards (the scope and
// the filter bar), and only ever adds markup of its own: the captured tables,
// chips and rings above and below keep rendering exactly as they did.
function renderDashOverview(data) {
    const now = Date.now();
    const scope = effectiveDashGroup();
    const total = data.length;
    const good = data.filter(d => isGood(d.status)).length;
    const down = data.filter(d => !isGood(d.status));

    // Breakdown card: how long the longest running breakdown has lasted.
    const starts = down.map(d => d.breakdownStartedAt).filter(t => typeof t === 'number' && t > 0 && t <= now);
    const longest = document.getElementById('dashBreakdownLongest');
    if (longest) {
        longest.hidden = !starts.length;
        longest.textContent = starts.length ? `Longest ${dashSpan(now - Math.min(...starts))}` : '';
    }

    // Licences card: John Deere only, so not on the Heavy dashboard.
    const lic = _buildAlertList(data);
    const licCard = document.getElementById('dashLicCard');
    if (licCard) licCard.hidden = scope === 'heavy';
    const due = document.getElementById('dashLicDue');
    if (due) due.textContent = lic.soonCount;

    // Fleet health ring: the health rate, as the arc of a circle r=38.
    const rate = pct(good, total);
    const arc = document.getElementById('dashHealthArc');
    const C = 2 * Math.PI * 38;
    if (arc) arc.setAttribute('stroke-dasharray', `${(C * rate / 100).toFixed(1)} ${C.toFixed(1)}`);
    const sub = document.getElementById('dashHealthSub');
    if (sub) sub.textContent = `${good} of ${total} unit${total === 1 ? '' : 's'} in good condition`;

    renderDashAttention(data, now);
    renderDashSites(data);
    renderDashParts(data, scope);
    loadAgriFacts(); startAgriTicker();
}

// ---- Sugarcane knowledge (2.22.0) ----
// One fact at a time on the Dashboard, a new one every AGRI_ROTATE_MS. Held
// down (pointer or touch), the fact stays until released. Built-in facts are
// general and each cites where it comes from; Learning editors add their own
// (agriFacts, with a source link) and can turn the built-in ones off.
const AGRI_ROTATE_MS = 60 * 1000;   // 2.23.3: one minute per fact
// 2.23.0: the daily facts live in data/agri-facts.json — one is added each
// day by a scheduled task (rules in CLAUDE.md), never from Wikipedia.
let agriAuto = [];           // from data/agri-facts.json
let agriHidden = [];         // settings/agri.hidden: daily facts taken off the card
let agriFacts = [];          // custom, from agriFacts
let agriBuiltIns = true;     // settings/agri.builtIns
let _agriLoaded = false;
let _agriOrder = [], _agriPos = 0, _agriLeft = AGRI_ROTATE_MS, _agriHeld = false, _agriTimer = null, _agriLast = 0;
function agriPool() {
    const hidden = new Set(agriHidden);
    return (agriBuiltIns ? agriAuto.filter(f => !hidden.has(f.id)) : []).concat(agriFacts);
}
const _agriOkUrl = u => /^https:\/\/[^\s"'<>]+$/.test(u || '');
async function loadAgriFacts(force) {
    if (_agriLoaded && !force) return;
    _agriLoaded = true;
    try {
        const res = await fetch('data/agri-facts.json', { cache: 'no-cache' });
        const json = res.ok ? await res.json() : {};
        agriAuto = (Array.isArray(json.facts) ? json.facts : [])
            .filter(f => f && f.id && f.term && f.text && f.source && _agriOkUrl(f.url));
    } catch (err) { console.warn('[agri] daily facts not loaded:', err && err.message); }
    try {
        if (window.cloud && window.cloud.listAgriFacts) {
            const r = await window.cloud.listAgriFacts();
            agriFacts = r.facts || []; agriBuiltIns = r.builtIns !== false;
            agriHidden = Array.isArray(r.hidden) ? r.hidden : [];
        }
    } catch (err) { console.warn('[agri] facts not loaded:', err && err.code); }
    _agriOrder = [];
    renderAgriFact();
}
// Today's new fact first, then the rest in a random order.
function _agriShuffle() {
    const pool = agriPool();
    const today = toISODate();
    const fresh = pool.map((f, i) => (f.addedAt === today ? i : -1)).filter(i => i >= 0);
    const rest = pool.map((_, i) => i).filter(i => !fresh.includes(i)).sort(() => Math.random() - 0.5);
    _agriOrder = fresh.concat(rest);
    _agriPos = 0;
}
function renderAgriFact() {
    const text = document.getElementById('dashKnowText'), src = document.getElementById('dashKnowSrc');
    if (!text || !src) return;
    const pool = agriPool();
    const count = document.getElementById('dashKnowCount');
    if (!pool.length) { text.textContent = 'No facts yet — add one with Manage.'; src.textContent = ''; src.removeAttribute('href'); if (count) count.textContent = ''; _agriDots(0, 0); return; }
    if (_agriOrder.length !== pool.length) _agriShuffle();
    const idx = ((_agriPos % pool.length) + pool.length) % pool.length;
    const f = pool[_agriOrder[idx]];
    if (count) count.textContent = `${idx + 1} / ${pool.length}`;
    _agriDots(idx, pool.length);
    const isNew = f.addedAt && f.addedAt === toISODate();
    text.innerHTML = `${isNew ? '<span class="dash-know__new">New today</span> ' : ''}<b>${escapeHtml(f.term || '')}</b> ${escapeHtml(f.text || '')}`;
    const safe = _agriOkUrl(f.url) ? f.url : '';
    src.textContent = `Source: ${f.source || (safe ? new URL(safe).hostname : '—')}`;
    if (safe) src.href = safe; else src.removeAttribute('href');
}
function agriStep(dir) {
    _agriPos += dir;
    _agriLeft = AGRI_ROTATE_MS;
    renderAgriFact();
    _agriBar();
}
function agriHold(on) {
    _agriHeld = !!on;
    document.getElementById('dashKnow')?.classList.toggle('is-held', _agriHeld);
}
// 2.23.2: dots under the fact — at most AGRI_DOTS, sliding with the current
// one; the current dot is a pill that fills over AGRI_ROTATE_MS. A tap on a
// dot jumps to that fact.
const AGRI_DOTS = 7;
function _agriDots(idx, n) {
    const box = document.getElementById('dashKnowDots');
    if (!box) return;
    const k = Math.min(n, AGRI_DOTS);
    const start = Math.max(0, Math.min(idx - Math.floor(k / 2), n - k));
    let html = '';
    for (let i = start; i < start + k; i++) {
        const edge = n > k && ((i === start && start > 0) || (i === start + k - 1 && start + k < n));
        html += i === idx
            ? `<button type="button" class="dash-know__dot is-on" aria-current="true" aria-label="Fact ${i + 1} of ${n}"><span id="dashKnowProgress"></span></button>`
            : `<button type="button" class="dash-know__dot${edge ? ' is-small' : ''}" onclick="agriStep(${i - idx})" aria-label="Fact ${i + 1} of ${n}"></button>`;
    }
    box.innerHTML = html;
    _agriBar();
}
function _agriBar() {
    const bar = document.getElementById('dashKnowProgress');
    if (bar) bar.style.width = `${Math.round(100 * (1 - _agriLeft / AGRI_ROTATE_MS))}%`;
}
// One timer, counting only while the Dashboard is on screen and nothing is held.
function startAgriTicker() {
    if (_agriTimer) return;
    _agriLast = Date.now();
    _agriTimer = setInterval(() => {
        const now = Date.now(), dt = now - _agriLast;
        _agriLast = now;
        if (_agriHeld || currentView !== 'dashboard' || document.hidden) return;
        _agriLeft -= dt;
        if (_agriLeft <= 0) { _agriPos++; _agriLeft = AGRI_ROTATE_MS; renderAgriFact(); }
        _agriBar();
    }, 1000);
}

// -- Manage (Learning editors) --
function canEditAgri() { return isOwner() || hasAccess('learning', 'edit'); }
function openAgriFacts() {
    if (!canEditAgri()) { showToast('You do not have edit access to the Learning Center', 'warning'); return; }
    resetAgriForm();
    renderAgriList();
    document.getElementById('agriBuiltIns').checked = agriBuiltIns;
    document.getElementById('agriBuiltInCount').textContent = `${agriAuto.length}, one more each day`;
    document.getElementById('agriFactsModal').classList.add('open');
}
function closeAgriFacts() { document.getElementById('agriFactsModal').classList.remove('open'); }
function resetAgriForm() {
    ['agriEditId', 'agriTerm', 'agriText', 'agriSource', 'agriUrl'].forEach(id => { document.getElementById(id).value = ''; });
    document.getElementById('agriSaveBtn').innerHTML = '<i class="fas fa-plus"></i> Add fact';
    document.getElementById('agriCancelEdit').hidden = true;
}
function renderAgriAutoList() {
    const hidden = new Set(agriHidden);
    const box = document.getElementById('agriAutoList');
    if (!box) return;
    const list = agriAuto.slice().sort((a, b) => String(b.addedAt || '').localeCompare(String(a.addedAt || '')));
    document.getElementById('agriAutoCount').textContent = list.length;
    box.innerHTML = list.length ? list.map(f => `<li class="lcv-row agri-row${hidden.has(f.id) ? ' is-hidden' : ''}">
        <span class="lcv-row__who"><strong>${escapeHtml(f.term)}</strong><small>${escapeHtml(f.text)}</small>
            <small>${escapeHtml(f.addedAt || '')} · Source: <a href="${escapeHtml(f.url)}" target="_blank" rel="noopener noreferrer">${escapeHtml(f.source)}</a></small></span>
        <span class="row-actions"><button type="button" class="btn btn-secondary btn-sm" onclick="toggleAgriHidden(${jsArg(f.id)})">${hidden.has(f.id) ? 'Show' : 'Hide'}</button></span>
    </li>`).join('') : '<li class="category-empty">No daily facts yet.</li>';
}
async function toggleAgriHidden(id) {
    if (!canEditAgri()) return;
    const next = agriHidden.includes(id) ? agriHidden.filter(x => x !== id) : agriHidden.concat(id);
    try { await window.cloud.saveAgriSettings({ builtIns: agriBuiltIns, hidden: next }); }
    catch (err) { showToast('Failed to save — publish the latest firestore.rules', 'error'); return; }
    agriHidden = next; _agriOrder = [];
    renderAgriAutoList(); renderAgriFact();
}
function renderAgriList() {
    renderAgriAutoList();
    document.getElementById('agriCustomCount').textContent = agriFacts.length;
    document.getElementById('agriList').innerHTML = agriFacts.length ? agriFacts.map(f => `<li class="lcv-row agri-row">
        <span class="lcv-row__who"><strong>${escapeHtml(f.term)}</strong><small>${escapeHtml(f.text)}</small><small>Source: ${escapeHtml(f.source || '')} · ${escapeHtml(f.url || '')}</small></span>
        <span class="row-actions"><button type="button" class="btn btn-secondary btn-sm" onclick="editAgriFact(${jsArg(f.id)})">Edit</button>
            <button type="button" class="btn btn-secondary btn-sm" onclick="deleteAgriFact(${jsArg(f.id)})" aria-label="Delete ${escapeHtml(f.term)}"><i class="fas fa-trash" style="color:var(--danger)"></i></button></span>
    </li>`).join('') : '<li class="category-empty">No facts of your own yet.</li>';
}
function editAgriFact(id) {
    const f = agriFacts.find(x => x.id === id);
    if (!f) return;
    document.getElementById('agriEditId').value = id;
    document.getElementById('agriTerm').value = f.term || '';
    document.getElementById('agriText').value = f.text || '';
    document.getElementById('agriSource').value = f.source || '';
    document.getElementById('agriUrl').value = f.url || '';
    document.getElementById('agriSaveBtn').innerHTML = '<i class="fas fa-check"></i> Save changes';
    document.getElementById('agriCancelEdit').hidden = false;
}
async function saveAgriFact() {
    if (!canEditAgri()) return;
    const v = id => (document.getElementById(id).value || '').trim();
    const rec = { term: v('agriTerm'), text: v('agriText'), source: v('agriSource'), url: v('agriUrl') };
    if (!rec.term || !rec.text) { showToast('Fill in the term and the explanation', 'warning'); return; }
    if (!rec.source) { showToast('Name the source — every fact needs one', 'warning'); return; }
    if (!/^https:\/\/[^\s"'<>]+\.[^\s"'<>]+$/.test(rec.url)) { showToast('Add the source link (starting with https://)', 'warning'); return; }
    const id = v('agriEditId') || 'af_' + generateId();
    const prev = agriFacts.find(x => x.id === id);
    const full = { ...rec, id, createdAt: prev ? (prev.createdAt || Date.now()) : Date.now(), updatedAt: Date.now(), by: (currentUser && currentUser.email) || '' };
    try { await window.cloud.saveAgriFact(full); }
    catch (err) { showToast(err && err.code === 'permission-denied' ? 'Refused by the server — publish the latest firestore.rules' : 'Failed to save the fact', 'error'); return; }
    agriFacts = prev ? agriFacts.map(x => (x.id === id ? full : x)) : agriFacts.concat(full);
    logEvent({ action: prev ? 'update' : 'create', unitName: '[Sugarcane knowledge] ' + rec.term, field: 'Fact', before: prev ? prev.text : '', after: rec.text });
    _agriOrder = [];
    resetAgriForm(); renderAgriList(); renderAgriFact();
    showToast(prev ? 'Fact updated' : 'Fact added', 'success');
}
async function deleteAgriFact(id) {
    const f = agriFacts.find(x => x.id === id);
    if (!f || !canEditAgri() || !confirm(`Delete "${f.term}"?`)) return;
    try { await window.cloud.deleteAgriFact(id); }
    catch (err) { showToast('Failed to delete the fact', 'error'); return; }
    agriFacts = agriFacts.filter(x => x.id !== id);
    logEvent({ action: 'delete', unitName: '[Sugarcane knowledge] ' + f.term, field: 'Fact', before: f.text, after: '' });
    _agriOrder = [];
    renderAgriList(); renderAgriFact();
}
async function saveAgriBuiltIns() {
    const on = document.getElementById('agriBuiltIns').checked;
    if (!on && !agriFacts.length) { document.getElementById('agriBuiltIns').checked = true; showToast('Add a fact of your own first — the card needs at least one', 'warning'); return; }
    try { await window.cloud.saveAgriSettings({ builtIns: on, hidden: agriHidden }); }
    catch (err) { document.getElementById('agriBuiltIns').checked = agriBuiltIns; showToast('Failed to save — publish the latest firestore.rules', 'error'); return; }
    agriBuiltIns = on; _agriOrder = []; renderAgriFact();
}

// "3 days", "5 hours": how long something has been going on.
function dashSpan(ms) {
    const h = Math.floor(ms / 3600000);
    if (h < 1) return 'under 1 hour';
    if (h < 24) return `${h} hour${h === 1 ? '' : 's'}`;
    const d = Math.floor(h / 24);
    return `${d} day${d === 1 ? '' : 's'}`;
}

// Needs attention: units in breakdown (longest first), then licences that
// expired or expire within 30 days — the same licences as License Alerts.
const DASH_ATTENTION_ROWS = 8;
const DASH_ICON_STOP = '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m15 9-6 6"></path><path d="m9 9 6 6"></path><polygon points="7.86 2 16.14 2 22 7.86 22 16.14 16.14 22 7.86 22 2 16.14 2 7.86 7.86 2"></polygon></svg>';
const DASH_ICON_KEY = '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="7.5" cy="15.5" r="5.5"></circle><path d="m21 2-9.6 9.6"></path><path d="m15.5 7.5 3 3L22 7l-3-3"></path></svg>';
// 2.24.0: every row is listed; the table scrolls inside the card (its height
// follows the side column on wide screens), no more "Show all".
function renderDashAttention(data, now) {
    const host = document.getElementById('dashAttention');
    if (!host) return;
    const inbox = document.getElementById('dashAttnInbox');
    if (inbox) inbox.hidden = !canViewView('leader');

    // The newest open damage record says what broke when the unit itself
    // carries no breakdown reason. Matched by id or SN first, so liveUnitFor
    // (a search of every unit) only runs on the few records that may fit.
    const open = (globalDamages || []).filter(r => !r.resolved);
    const openDamage = u => {
        const sn = String(u.sn || '').toLowerCase();
        const recs = open.filter(r => (r.unitId === u.id || (sn && String(r.sn || '').toLowerCase() === sn))
            && liveUnitFor(r) === u);
        recs.sort((a, b) => String(b.date || '').localeCompare(String(a.date || '')));
        return recs.length ? (recs[0].description || recs[0].component || '') : '';
    };
    const rows = [];
    data.filter(d => !isGood(d.status)).forEach(u => {
        const t = u.breakdownStartedAt;
        const ms = typeof t === 'number' && t > 0 && t <= now ? now - t : null;
        rows.push({ u, kind: 'down', order: 0, rank: ms == null ? 0 : -ms,
            issue: u.breakdownReason || openDamage(u) || '—', status: u.status || 'Breakdown',
            since: ms == null ? '—' : dashSpan(ms) });
    });
    // 2.33.0: a precision device fault keeps the unit running — it is listed
    // here (after the breakdowns) for as long as its record is open.
    const today0 = toISODate();
    const devSeen = new Set();
    open.filter(r => isDeviceDamageType(r.damageType)).sort((a, b) => String(a.date || '').localeCompare(String(b.date || ''))).forEach(r => {
        const u = liveUnitFor(r);
        if (!u || !isGood(u.status) || devSeen.has(u.id) || !data.includes(u)) return;
        devSeen.add(u.id);
        const days = Math.max(0, daysFromTo(r.date, today0));
        rows.push({ u, kind: 'device', order: 1, rank: -days,
            issue: `${r.component || r.damageType}: ${r.description || '-'}`, status: 'Device',
            since: `${days} day${days === 1 ? '' : 's'}` });
    });
    // Same selection as renderLicenseAlerts: licences running out in the next
    // 30 days. Expired ones stay in the Units table only.
    data.filter(u => !isHeavy(u)).forEach(u => ['gps', 'display'].forEach(kind => {
        const end = licenseExpiryEnd(u, kind);
        if (!end) return;
        const s = getExpiryStatus(end);
        if (effectiveLicense(u, kind).downgraded) return;
        if (s.kind !== 'soon') return;
        const what = kind === 'gps' ? 'GPS' : 'Display';
        const type = kind === 'gps' ? u.gpsLicense : u.licenseDisplay;
        const days = Math.abs(s.daysLeft);
        const n = `${days} day${days === 1 ? '' : 's'}`;
        rows.push({ u, kind: 'license', order: 2, rank: s.daysLeft,
            issue: `${what} license${type ? ' ' + type : ''} expires`,
            status: 'License', since: s.daysLeft === 0 ? 'today' : `in ${n}` });
    }));
    rows.sort((a, b) => a.order - b.order || a.rank - b.rank);

    if (!rows.length) {
        host.innerHTML = `<p class="dash-empty">Nothing needs attention: no unit is in breakdown${
            effectiveDashGroup() === 'heavy' ? '' : ' and no license is due in the next 30 days'}.</p>`;
        return;
    }
    const shown = rows;
    const site = r => escapeHtml(r.u.site || '—');
    host.innerHTML = `
        <div class="dash-table-wrap dash-attn__scroll" tabindex="0" aria-label="Units that need attention (scrolls)">
        <table class="dash-table dash-attn__table">
            <thead><tr><th scope="col">Unit</th><th scope="col">Issue</th><th scope="col">Site</th>
                <th scope="col">Status</th><th scope="col" class="dash-num">Since</th></tr></thead>
            <tbody>${shown.map(r => `
                <tr class="dash-attn__row dash-attn__row--${r.kind}" onclick="if (!event.target.closest('button')) showUnitProfile(${jsArg(r.u.id)})">
                    <td class="dash-attn__unit"><button type="button" class="dash-unit" title="View unit profile"
                        onclick="showUnitProfile(${jsArg(r.u.id)})">${escapeHtml(r.u.name || r.u.sn || 'Unnamed')}</button></td>
                    <td class="dash-attn__issue">${escapeHtml(r.issue)}<span class="dash-attn__site-inline"> · ${site(r)}</span></td>
                    <td class="dash-attn__site">${site(r)}</td>
                    <td class="dash-attn__status"><span class="dash-chip dash-chip--${r.kind === 'down' ? 'bad' : r.kind === 'device' ? 'warn' : 'info'}">${
                        r.kind === 'down' ? DASH_ICON_STOP : r.kind === 'device' ? '' : DASH_ICON_KEY}${escapeHtml(r.status)}</span></td>
                    <td class="dash-attn__since dash-num">${escapeHtml(r.since)}</td>
                </tr>`).join('')}
            </tbody>
        </table>
        </div>
        ${rows.length > DASH_ATTENTION_ROWS ? `<p class="dash-card__foot">${rows.length} items<span class="dash-attn__hint"><i class="fas fa-arrows-up-down" aria-hidden="true"></i> Scroll to see all</span></p>` : ''}`;
}

// Sites: good units out of all units per site, largest site first.
function renderDashSites(data) {
    const host = document.getElementById('dashSites');
    if (!host) return;
    const map = new Map();
    data.forEach(d => {
        const s = d.site || 'Unknown';
        const e = map.get(s) || { good: 0, total: 0 };
        e.total++;
        if (isGood(d.status)) e.good++;
        map.set(s, e);
    });
    const sites = [...map.entries()].sort((a, b) => b[1].total - a[1].total || a[0].localeCompare(b[0]));
    host.innerHTML = sites.length ? sites.map(([s, e]) => `
        <div class="dash-site">
            <div class="dash-site__row"><span class="dash-site__name">${escapeHtml(s)}</span>
                <span class="dash-site__count">${e.good} / ${e.total} good</span></div>
            <div class="dash-bar" aria-hidden="true"><span style="width:${pct(e.good, e.total)}%"></span></div>
        </div>`).join('') : '<p class="dash-empty">No units.</p>';
}

// Faulty parts: units whose component is not Good, per component of each
// group in scope (the same reading as detectIssues), in the component's colour.
const DASH_PART_ICONS = {
    display: '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="3" y="4" width="18" height="12" rx="2"></rect><path d="M8 20h8"></path><path d="M12 16v4"></path></svg>',
    gps: '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="7"></circle><circle cx="12" cy="12" r="2.5"></circle><path d="M12 2v3"></path><path d="M12 19v3"></path><path d="M2 12h3"></path><path d="M19 12h3"></path></svg>',
    steering: '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="9"></circle><circle cx="12" cy="12" r="2.5"></circle><path d="M9.5 12H3.2"></path><path d="M14.5 12h6.3"></path><path d="M12 14.5v6.3"></path></svg>',
    jdlink: '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="10" r="2"></circle><path d="M12 12v9"></path><path d="M8.5 6.5a5 5 0 0 0 0 7"></path><path d="M15.5 6.5a5 5 0 0 1 0 7"></path></svg>',
    cameraAi: '<i class="fas fa-camera" aria-hidden="true"></i>',
    telematicBox: '<i class="fas fa-satellite-dish" aria-hidden="true"></i>',
    switchLimiter: '<i class="fas fa-toggle-on" aria-hidden="true"></i>',
    rotaryLamp: '<i class="fas fa-lightbulb" aria-hidden="true"></i>'
};
function renderDashParts(data, scope) {
    const host = document.getElementById('dashParts');
    if (!host) return;
    let groups = scope === 'all' ? UNIT_GROUP_KEYS.filter(g => data.some(u => unitGroupOf(u) === g)) : [scope];
    if (!groups.length) groups = groupsInScope(scope);
    host.innerHTML = groups.map(g => {
        const members = data.filter(u => unitGroupOf(u) === g);
        return groupDef(g).components.map(c => {
            const n = members.filter(u => !compOk(u[c.key])).length;
            const token = '--color-' + c.key.replace(/[A-Z]/g, m => '-' + m.toLowerCase());
            return `<span class="dash-part${n ? '' : ' dash-part--none'}" style="--part:var(${token})">${
                DASH_PART_ICONS[c.key] || ''}<span class="dash-part__name">${escapeHtml(c.label)}</span><span class="dash-part__n">${n}</span></span>`;
        }).join('');
    }).join('');
}

// ---- Status Chart (Donut) ----
function renderStatusChart(data) {
    const good = data.filter(d => isGood(d.status)).length;
    const breakdown = data.length - good;

    destroyChart('statusChart');
    charts.statusChart = makeChart('statusChart', {
        type: 'doughnut',
        data: {
            labels: ['Good', 'Breakdown'],
            datasets: [{ data: [good, breakdown], backgroundColor: [themeColor('--dot-good', '#17B26A'), themeColor('--dot-bad', '#F04438')], borderWidth: 0, hoverOffset: 6 }]
        },
        options: {
            responsive: true, maintainAspectRatio: false, cutout: '70%',
            plugins: {
                legend: { position: 'bottom', labels: { padding: 16, usePointStyle: true, pointStyle: 'circle', color: dashChartInk(), font: dashChartFont(13) } },
                tooltip: { callbacks: { label: ctx => { const t = ctx.dataset.data.reduce((a, b) => a + b, 0); return ` ${ctx.label}: ${ctx.parsed} (${pct(ctx.parsed, t)}%)`; } } }
            }
        }
    });
}

// ---- Site Chart (Horizontal Bar) ----
function renderSiteChart(data) {
    const siteMap = {};
    data.forEach(d => {
        const s = d.site || 'Unknown';
        if (!siteMap[s]) siteMap[s] = { good: 0, breakdown: 0 };
        if (isGood(d.status)) siteMap[s].good++; else siteMap[s].breakdown++;
    });

    const labels = Object.keys(siteMap).sort();

    destroyChart('siteChart');
    charts.siteChart = makeChart('siteChart', {
        type: 'bar',
        data: {
            labels,
            datasets: [
                { label: 'Good', data: labels.map(s => siteMap[s].good), backgroundColor: themeColor('--dot-good', '#17B26A'), borderRadius: 4, barPercentage: 0.6 },
                { label: 'Breakdown', data: labels.map(s => siteMap[s].breakdown), backgroundColor: themeColor('--dot-bad', '#F04438'), borderRadius: 4, barPercentage: 0.6 }
            ]
        },
        options: {
            responsive: true, maintainAspectRatio: false, indexAxis: 'y',
            scales: {
                x: { stacked: true, beginAtZero: true, ticks: { stepSize: 1, color: dashChartInk(), font: dashChartFont(12) }, grid: dashChartGrid(), border: { display: false } },
                y: { stacked: true, ticks: { color: dashChartInk(), font: dashChartFont(12) }, grid: { display: false } }
            },
            plugins: {
                legend: { position: 'top', align: 'end', labels: { usePointStyle: true, pointStyle: 'circle', padding: 12, color: dashChartInk(), font: dashChartFont(12) } },
                tooltip: { callbacks: { label: ctx => ` ${ctx.dataset.label}: ${ctx.parsed.x} units` } }
            }
        }
    });
}

// ---- License Alerts ----
function renderLicenseAlerts(data) {
    const section = document.getElementById('licenseAlertsSection');
    const container = document.getElementById('licenseAlertsCards');
    const summary = document.getElementById('licenseAlertsSummary');

    const SOON_DAYS = 30;
    const alerts = [];

    data.filter(u => !isHeavy(u)).forEach(unit => {
        ['gps', 'display'].forEach(kind => {
            const end = licenseExpiryEnd(unit, kind);
            if (!end) return;
            const s = getExpiryStatus(end);
            // Auto-downgraded premium (expired SF-RTK/G5 Advance) is now on its
            // stable fallback tier — no action needed, so drop it from alerts.
            if (effectiveLicense(unit, kind).downgraded) return;
            // Expired licences are not dashboard alerts: the Units table shows
            // them (GPS / Display Expiry). Only the next 30 days are listed here.
            if (s.kind === 'soon') {
                const licName = kind === 'display'
                    ? (unit.licenseDisplay || 'Display')
                    : (unit.gpsLicense || 'GPS');
                alerts.push({
                    unit,
                    kind,
                    licName,
                    endDate: end,
                    status: 'soon',
                    daysLeft: s.daysLeft,
                    label: s.label
                });
            }
        });
    });

    if (alerts.length === 0) {
        section.style.display = 'none';
        return;
    }

    alerts.sort((a, b) => a.daysLeft - b.daysLeft);

    section.style.display = '';
    summary.innerHTML = `<span class="la-chip soon"><i class="fas fa-triangle-exclamation"></i> ${alerts.length} Expiring ≤${SOON_DAYS}d</span>`;

    container.innerHTML = alerts.map(a => {
        const meta = [a.licName, a.unit.model, a.unit.site, `Exp: ${a.endDate}`]
            .filter(Boolean).map(escapeHtml).join(' · ');
        return `
        <div class="la-card ${a.status}">
            <div class="la-card__icon">
                <i class="fas fa-triangle-exclamation"></i>
            </div>
            <div class="la-card__body">
                <div class="la-card__name">${escapeHtml(a.unit.name || a.unit.sn)}</div>
                <div class="la-card__meta">${meta}</div>
            </div>
            <div class="la-card__badge">${escapeHtml(a.label)}</div>
        </div>
    `;
    }).join('');
}

// ---- License stock to buy (dashboard) ----
// 2.49.0: the premium types are measured against what is due — licences ending in the next
// LICENSE_PLAN_DAYS plus the ones not renewed yet; other types keep the fixed low-stock line.
// The server's lowStockList (functions/licenseReport.js) gives the same list.
const LICENSE_PLAN_DAYS = 60;
function licenseNotRenewedEnd(unit, kind) {
    const raw = kind === 'display' ? (unit.licenseDisplay || '') : (unit.gpsLicense || '');
    const prem = kind === 'display' ? 'G5 Advance' : 'SF-RTK';
    const end = getLicenseEndDate(unit, kind);
    if (licenseTypeKey(raw) === licenseTypeKey(prem) && getExpiryStatus(end).kind === 'expired') return end;
    const eff = effectiveLicense(unit, kind);
    const archived = kind === 'display' ? unit.displayLicenseExpiredAt : unit.gpsLicenseExpiredAt;
    return eff.downgraded && archived ? archived : '';
}
function licenseDemand(units) {
    const due = { 'SF-RTK': 0, 'G5 Advance': 0 };
    (units || globalData).filter(u => !isHeavy(u)).forEach(unit => ['gps', 'display'].forEach(kind => {
        const prem = kind === 'display' ? 'G5 Advance' : 'SF-RTK';
        if (licenseNotRenewedEnd(unit, kind)) { due[prem]++; return; }
        if (licenseTypeKey(kind === 'display' ? unit.licenseDisplay : unit.gpsLicense) !== licenseTypeKey(prem)) return;
        const s = getExpiryStatus(getLicenseEndDate(unit, kind));
        if (s.daysLeft != null && s.daysLeft >= 0 && s.daysLeft <= LICENSE_PLAN_DAYS) due[prem]++;
    }));
    return due;
}
function _lowStockList() {
    const sum = computeLicenseSummary();
    const demand = licenseDemand();
    Object.keys(demand).forEach(t => { if (demand[t] && !sum[t]) sum[t] = { in: 0, out: 0, sisa: 0 }; });
    return Object.keys(sum)
        .map(t => ({ type: t, sisa: sum[t].sisa, due: demand[t] || 0, short: Math.max(0, (demand[t] || 0) - Math.max(0, sum[t].sisa)) }))
        .filter(l => l.short > 0 || ((sum[l.type].in > 0 || sum[l.type].out > 0) && l.sisa <= LICENSE_LOW_STOCK_THRESHOLD && !(l.type in demand)))
        .sort((a, b) => b.short - a.short || a.sisa - b.sisa);
}

function renderStockAlerts() {
    const section = document.getElementById('stockAlertsSection');
    const cards = document.getElementById('stockAlertsCards');
    if (!section || !cards) return;
    // Licence stock is about John Deere licences; nothing to say about it on
    // a heavy-equipment dashboard.
    if (effectiveDashGroup() === 'heavy') { section.style.display = 'none'; return; }
    const low = _lowStockList();
    if (!low.length) { section.style.display = 'none'; return; }
    section.style.display = '';
    cards.innerHTML = low.map(l => `
        <div class="stock-alert-card ${l.sisa <= 0 ? 'empty' : ''}" onclick="navigateTo('licenseStock')" title="Open License Stock">
            <i class="fas fa-${l.sisa <= 0 ? 'circle-xmark' : 'triangle-exclamation'}"></i>
            <span class="stock-alert-card__type">${escapeHtml(l.type)}</span>
            <span class="stock-alert-card__n">${l.due ? `${l.due} due · ${l.sisa} in stock${l.short ? ` · <b>buy ${l.short}</b>` : ''}` : `${l.sisa} left`}</span>
        </div>`).join('');
}

// ---- Email Alert (2.14.0: sent by the server, Cloud Functions) ----
// The owner keeps the recipients and the daily switch in settings/email; the
// server (functions/index.js) builds the same report as _buildAlertList and
// sends it through Gmail — every day when the daily email
// is on (at the hour chosen here, 2.14.2), or now from the Email Report
// button. No email key in the browser.
const EMAIL_RE = /^[^\s@<>"',;]+@[^\s@<>"',;]+\.[^\s@<>"',;]+$/;
function _parseRecipients(text) {
    return [...new Set(String(text || '').split(/[\s,;]+/).map(x => x.trim().toLowerCase()).filter(Boolean))];
}
// 2.14.2 / 2.15.0: Notification Settings — License Alert (daily, at an hour),
// Breakdown & damage alerts (each new record) and the Daily Report reminder
// (daily, at an hour), each with its own recipients. The server
// (functions/index.js, notificationTick) checks every 10 minutes.
const EMAIL_DEFAULT_HOUR = 7, REMINDER_DEFAULT_HOUR = 17;
const NOTIF_HOURS = Array.from({ length: 24 }, (_, h) => `<option value="${h}">${String(h).padStart(2, '0')}:00</option>`).join('');
// 2.20.0: each scheduled notice — Daily, Weekly (a day) or Monthly (a date), at an hour.
const NOTIF_WEEKDAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
const NOTIF_SCHED = [['email', 'emailDaily', 'send', 'daily'], ['reminder', 'reminderEnabled', 'reminder', 'daily'], ['monthly', 'monthlyEnabled', 'monthly', 'monthly']];
function syncEmailDaily() {
    NOTIF_SCHED.forEach(([p, box]) => {
        const on = document.getElementById(box).checked;
        const freq = document.getElementById(p + 'Freq').value;
        document.getElementById(p + 'HourGroup').style.display = on ? '' : 'none';
        document.getElementById(p + 'WeekdayGroup').style.display = freq === 'weekly' ? '' : 'none';
        document.getElementById(p + 'MonthdayGroup').style.display = freq === 'monthly' ? '' : 'none';
    });
    document.getElementById('mgrHourGroup').style.display = document.getElementById('mgrEnabled').checked ? '' : 'none';
    const sf = document.getElementById('monthlyFreq').value;
    document.getElementById('monthlySendNote').textContent = sf === 'daily' ? "Yesterday's summary" : sf === 'weekly' ? 'The last full week (Saturday–Friday)' : "Last month's report";
}
// The Admin menu entry: the owner, and License Stock viewers (read only) —
// a team-only account keeps its menu to Dashboard + Team.
function canSeeNotifications() {
    return isOwner() || hasAccess('licenseStock', 'view');
}
function _notifLastText(m, what) {
    if (!m || !m.at) return `No ${what} sent yet`;
    const how = m.trigger === 'manual' ? 'by ' + (m.by || 'someone') : 'automatic';
    return `Last ${what} ${toLocalDateTime(m.at)} (${how}) — ${m.items || 0} item(s) to ${(m.recipients || []).length} recipient(s)`;
}
// What the screen last loaded or saved — "Send" uses the saved settings on the
// server, so unsaved changes are pointed out first.
let _notifSaved = null;
function _notifForm() {
    const el = id => document.getElementById(id);
    return JSON.stringify(['emailRecipients', 'damageRecipients', 'reminderRecipients', 'monthlyRecipients', 'mgrRecipients'].map(id => _parseRecipients(el(id).value))
        .concat([el('emailDaily').checked, el('emailHour').value, el('damageEnabled').checked, el('reminderEnabled').checked, el('reminderHour').value,
                 el('monthlyEnabled').checked, el('monthlyHour').value, el('pushDamage').checked, el('pushApprovals').checked, el('pushTickets').checked,
                 el('mgrEnabled').checked, el('mgrHour').value,
                 ...NOTIF_SCHED.flatMap(([p]) => [el(p + 'Freq').value, el(p + 'Weekday').value, el(p + 'Monthday').value])]));
}
function _notifUnsaved() { return _notifSaved !== null && _notifForm() !== _notifSaved; }
async function sendNotificationNow(kind, btn) {
    if (!isOwner()) { showToast('Only the Super Admin can send these', 'warning'); return; }
    if (_notifUnsaved()) { showToast('Save the settings first — sending uses the saved recipients', 'warning'); return; }
    if (!window.cloud || !window.cloud.callFunction) { showToast('Not connected — try again in a moment', 'warning'); return; }
    const label = btn ? btn.innerHTML : '';
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Sending…'; }
    try {
        const r = await window.cloud.callFunction('sendNotificationNow', { kind });
        const what = kind === 'damage' ? 'Test alert' : kind === 'monthly' ? 'Summary report' : kind === 'mgrDaily' ? 'Daily Report' : 'Reminder';
        if (r && r.sent) showToast(`${what} sent to ${r.recipients} recipient${r.recipients === 1 ? '' : 's'}`, 'success');
        else if (r && r.reason === 'no-recipients') showToast('Add recipients and save first', 'warning');
        else if (r && r.reason === 'no-records') showToast('There is no damage record yet to use as an example', 'info');
        else if (r && r.reason === 'all-sent') showToast('Everyone has sent their Daily Report — nothing to send', 'info');
        else showToast('Nothing to send', 'info');
    } catch (err) {
        console.error('[notify]', err);
        const code = String(err && err.code || '');
        showToast(/failed-precondition/.test(code) && /gmail-auth/.test(String(err.message)) ? 'Gmail refused the sign-in — the App Password on the server is wrong (see functions/README.md)'
            : /not-found|unavailable/.test(code) ? 'This needs the latest server update — deploy the functions'
            : /permission-denied/.test(code) ? 'Only the Super Admin can send these'
            : 'Failed to send the email — try again later', 'error');
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = label; }
    }
}
async function openEmailSettingsModal() {
    const owner = isOwner();
    _notifSaved = null;
    const ids = ['emailRecipients', 'emailDaily', 'emailHour', 'damageRecipients', 'damageEnabled', 'reminderRecipients', 'reminderEnabled', 'reminderHour',
                 'monthlyRecipients', 'monthlyEnabled', 'monthlyHour', 'pushDamage', 'pushApprovals', 'pushTickets', 'mgrRecipients', 'mgrEnabled', 'mgrHour'];
    const el = id => document.getElementById(id);
    ['emailHour', 'reminderHour', 'monthlyHour', 'mgrHour'].forEach(id => { if (!el(id).options.length) el(id).innerHTML = NOTIF_HOURS; });
    NOTIF_SCHED.forEach(([p, , , dfreq]) => {
        if (!el(p + 'Weekday').options.length) el(p + 'Weekday').innerHTML = NOTIF_WEEKDAYS.map((d, i) => `<option value="${i}">${d}</option>`).join('');
        if (!el(p + 'Monthday').options.length) el(p + 'Monthday').innerHTML = Array.from({ length: 28 }, (_, i) => `<option value="${i + 1}">${i + 1}</option>`).join('');
        el(p + 'Freq').value = dfreq; el(p + 'Weekday').value = '1'; el(p + 'Monthday').value = '1';
        [p + 'Freq', p + 'Weekday', p + 'Monthday'].forEach(id => { el(id).disabled = !owner; });
    });
    ['emailRecipients', 'damageRecipients', 'reminderRecipients', 'monthlyRecipients', 'mgrRecipients'].forEach(id => { el(id).value = ''; });
    ['emailDaily', 'damageEnabled', 'reminderEnabled', 'monthlyEnabled', 'mgrEnabled'].forEach(id => { el(id).checked = false; });
    el('monthlyHour').value = String(EMAIL_DEFAULT_HOUR);
    el('mgrHour').value = String(EMAIL_DEFAULT_HOUR);
    el('pushDamage').checked = true; el('pushApprovals').checked = true; el('pushTickets').checked = true;
    el('emailHour').value = String(EMAIL_DEFAULT_HOUR);
    el('reminderHour').value = String(REMINDER_DEFAULT_HOUR);
    ids.forEach(id => { el(id).disabled = !owner; });
    el('emailSaveBtn').hidden = !owner;
    ['damageSendBtn', 'reminderSendBtn', 'monthlySendBtn', 'mgrSendBtn'].forEach(id => { el(id).hidden = !owner; });
    el('emailOwnerNote').hidden = owner;
    ['emailLast', 'damageLast', 'reminderLast', 'monthlyLast', 'mgrLast'].forEach(id => { el(id).textContent = ''; });
    syncEmailDaily();
    el('emailSettingsModal').classList.add('open');
    try {
        const s = await window.cloud.getEmailSettings();
        el('emailRecipients').value = (s.recipients || []).join('\n');
        el('emailDaily').checked = !!s.dailyEnabled;
        el('emailHour').value = String(Number.isInteger(s.sendHour) ? s.sendHour : EMAIL_DEFAULT_HOUR);
        el('damageRecipients').value = (s.damageRecipients || []).join('\n');
        el('damageEnabled').checked = !!s.damageEnabled;
        el('reminderRecipients').value = (s.reminderRecipients || []).join('\n');
        el('reminderEnabled').checked = !!s.reminderEnabled;
        el('reminderHour').value = String(Number.isInteger(s.reminderHour) ? s.reminderHour : REMINDER_DEFAULT_HOUR);
        el('monthlyRecipients').value = (s.monthlyRecipients || []).join('\n');
        el('monthlyEnabled').checked = !!s.monthlyEnabled;
        el('monthlyHour').value = String(Number.isInteger(s.monthlyHour) ? s.monthlyHour : EMAIL_DEFAULT_HOUR);
        el('mgrRecipients').value = (s.mgrRecipients || []).join('\n');
        el('mgrEnabled').checked = !!s.mgrEnabled;
        el('mgrHour').value = String(Number.isInteger(s.mgrHour) ? s.mgrHour : EMAIL_DEFAULT_HOUR);
        el('pushDamage').checked = s.pushDamage !== false;
        el('pushApprovals').checked = s.pushApprovals !== false;
        el('pushTickets').checked = s.pushTickets !== false;
        NOTIF_SCHED.forEach(([p, , key, dfreq]) => {
            el(p + 'Freq').value = ['daily', 'weekly', 'monthly'].includes(s[key + 'Freq']) ? s[key + 'Freq'] : dfreq;
            el(p + 'Weekday').value = String(Number.isInteger(s[key + 'Weekday']) ? s[key + 'Weekday'] : 1);
            el(p + 'Monthday').value = String(Number.isInteger(s[key + 'Monthday']) ? s[key + 'Monthday'] : 1);
        });
        syncEmailDaily();
        _notifSaved = _notifForm();
    } catch (err) {
        console.warn('[email] settings not read:', err);
    }
    try {
        // 2.45.0: the mail log names breakdowns of every unit group — firestore.rules
        // keeps it from a limited account, so it is not asked for (the lines stay empty).
        if (isUnitScoped()) return;
        const last = window.cloud.lastMails ? await window.cloud.lastMails() : {};
        el('emailLast').textContent = _notifLastText(last.licenseAlert, 'report');
        el('damageLast').textContent = _notifLastText(last.damageAlert, 'alert');
        el('reminderLast').textContent = _notifLastText(last.reportReminder, 'reminder');
        el('monthlyLast').textContent = _notifLastText(last.monthlyReport, 'summary report');
        el('mgrLast').textContent = _notifLastText(last.mgrDaily, 'daily report');
    } catch (_) { /* the history line is a nicety */ }
}
function closeEmailSettingsModal() {
    document.getElementById('emailSettingsModal').classList.remove('open');
}
async function saveEmailSettings() {
    if (!isOwner()) { showToast('Only the Super Admin changes notification settings', 'warning'); return; }
    const el = id => document.getElementById(id);
    const lists = {};
    for (const [key, id, label] of [['recipients', 'emailRecipients', 'License Alert'], ['damageRecipients', 'damageRecipients', 'Breakdown alerts'],
        ['reminderRecipients', 'reminderRecipients', 'Daily Report reminder'], ['monthlyRecipients', 'monthlyRecipients', 'Summary Report'],
        ['mgrRecipients', 'mgrRecipients', 'Daily Report for the manager']]) {
        const list = _parseRecipients(el(id).value);
        const bad = list.filter(r => !EMAIL_RE.test(r));
        if (bad.length) { showToast(`${label}: not an email address — ${bad[0]}`, 'warning'); el(id).focus(); return; }
        if (list.length > 10) { showToast(`${label}: up to 10 recipients`, 'warning'); el(id).focus(); return; }
        lists[key] = list;
    }
    const hour = id => Math.max(0, Math.min(23, parseInt(el(id).value, 10) || 0));
    const rec = {
        recipients: lists.recipients, dailyEnabled: el('emailDaily').checked, sendHour: hour('emailHour'),
        damageRecipients: lists.damageRecipients, damageEnabled: el('damageEnabled').checked,
        reminderRecipients: lists.reminderRecipients, reminderEnabled: el('reminderEnabled').checked, reminderHour: hour('reminderHour'),
        monthlyRecipients: lists.monthlyRecipients, monthlyEnabled: el('monthlyEnabled').checked, monthlyHour: hour('monthlyHour'),
        pushDamage: el('pushDamage').checked, pushApprovals: el('pushApprovals').checked, pushTickets: el('pushTickets').checked,
        mgrRecipients: lists.mgrRecipients, mgrEnabled: el('mgrEnabled').checked, mgrHour: hour('mgrHour'),
        ...Object.fromEntries(NOTIF_SCHED.flatMap(([p, , key]) => [[key + 'Freq', el(p + 'Freq').value],
            [key + 'Weekday', parseInt(el(p + 'Weekday').value, 10) || 0], [key + 'Monthday', parseInt(el(p + 'Monthday').value, 10) || 1]])),
        updatedAt: Date.now(), updatedBy: (currentUser && currentUser.email) || ''
    };
    if (rec.dailyEnabled && !rec.recipients.length) { showToast('License Alert: add at least one recipient for the daily email', 'warning'); return; }
    if (rec.damageEnabled && !rec.damageRecipients.length) { showToast('Breakdown alerts: add at least one recipient', 'warning'); return; }
    if (rec.reminderEnabled && !rec.reminderRecipients.length) { showToast('Daily Report reminder: add at least one recipient', 'warning'); return; }
    if (rec.monthlyEnabled && !rec.monthlyRecipients.length) { showToast('Summary Report: add at least one recipient', 'warning'); return; }
    if (rec.mgrEnabled && !rec.mgrRecipients.length) { showToast('Daily Report for the manager: add at least one recipient', 'warning'); return; }
    try {
        await window.cloud.saveEmailSettings(rec);
    } catch (err) {
        console.error('[email] save failed:', err);
        showToast(err && err.code === 'permission-denied' ? 'Refused by the server — publish the latest firestore.rules' : 'Failed to save the notification settings', 'error');
        return;
    }
    const when = (on, key, h) => {
        if (!on) return 'off';
        const f = rec[key + 'Freq'], t = `${String(h).padStart(2, '0')}:00`;
        return f === 'weekly' ? `${NOTIF_WEEKDAYS[rec[key + 'Weekday']]} ${t}` : f === 'monthly' ? `day ${rec[key + 'Monthday']} ${t}` : `daily ${t}`;
    };
    logEvent({ action: 'update', unitName: '[Settings] Notifications', field: 'Email',
        before: '', after: `License ${when(rec.dailyEnabled, 'send', rec.sendHour)} · Breakdown ${rec.damageEnabled ? 'on' : 'off'} · Reminder ${when(rec.reminderEnabled, 'reminder', rec.reminderHour)} · Summary ${when(rec.monthlyEnabled, 'monthly', rec.monthlyHour)} · Manager daily ${rec.mgrEnabled ? `${String(rec.mgrHour).padStart(2, '0')}:00` : 'off'} · Push ${[rec.pushDamage && 'damage', rec.pushApprovals && 'approvals', rec.pushTickets && 'tickets'].filter(Boolean).join('+') || 'off'}` });
    _notifSaved = _notifForm();
    showToast('Notification settings saved', 'success');
}

// SF/G5 licences are John Deere only, so heavy units never produce an alert.
// Called with no argument (the email report, the decision inbox) it stays
// fleet-wide.
// opts.soonOnly leaves expired licences out (the email report, v171).
function _buildAlertList(units, opts) {
    const SOON_DAYS = 30;
    const soonOnly = !!(opts && opts.soonOnly);
    const lines = [];
    let expiredCount = 0, soonCount = 0;

    (units || globalData).filter(u => !isHeavy(u)).forEach(unit => {
        ['gps', 'display'].forEach(kind => {
            // 2.49.0: a premium licence that ran out (the unit fell back to SF-1 / G5 Basic) stays
            // listed as NOT RENEWED until a distribution renews it (functions/licenseReport.js too).
            const gone = licenseNotRenewedEnd(unit, kind);
            if (gone) {
                // 2.49.1: the dashboard leaves them out (opts.notRenewed === false); the email and the
                // stock plan keep them.
                if (soonOnly || (opts && opts.notRenewed === false)) return;
                const s = getExpiryStatus(gone);
                expiredCount++;
                const prem = kind === 'display' ? 'G5 Advance' : 'SF-RTK';
                lines.push({ daysLeft: s.daysLeft == null ? -99999 : s.daysLeft,
                    text: `NOT RENEWED | ${unit.name || '-'} | ${unit.model || '-'} | ${unit.sn || '-'} | ${prem} | ${unit.site || '-'} | ${gone} | ${s.kind === 'expired' ? `${s.label} · now ${kind === 'display' ? 'G5 Basic' : 'SF-1'}` : s.label}` });
                return;
            }
            const end = licenseExpiryEnd(unit, kind);
            if (!end) return;
            const s = getExpiryStatus(end);
            if (soonOnly && s.kind === 'expired') return;
            // (a premium one never gets here expired: it is NOT RENEWED above; other types keep EXPIRED)
            if (s.kind === 'expired' || s.kind === 'soon' || (s.kind === 'ok' && s.daysLeft <= SOON_DAYS)) {
                const licName = kind === 'display' ? (unit.licenseDisplay || 'Display') : (unit.gpsLicense || 'GPS');
                const tag = s.kind === 'expired' ? 'EXPIRED' : 'EXPIRING';
                if (s.kind === 'expired') expiredCount++; else soonCount++;
                lines.push({
                    daysLeft: s.daysLeft,
                    text: `${tag} | ${unit.name || '-'} | ${unit.model || '-'} | ${unit.sn || '-'} | ${licName} | ${unit.site || '-'} | ${end} | ${s.label}`
                });
            }
        });
    });
    lines.sort((a, b) => a.daysLeft - b.daysLeft);
    return { expiredCount, soonCount, total: lines.length, lines: lines.map(l => l.text) };
}

async function sendLicenseAlertEmail() {
    // Expired licences are in the Units table; the email lists what is still
    // running out — the server applies the same rule.
    const report = _buildAlertList(undefined, { soonOnly: true });
    if (report.total === 0) { showToast('No license alerts to send', 'info'); return; }
    if (!window.cloud || !window.cloud.callFunction) { showToast('Not connected — try again in a moment', 'warning'); return; }
    if (document.getElementById('emailSettingsModal')?.classList.contains('open') && _notifUnsaved()) {
        showToast('Save the settings first — sending uses the saved recipients', 'warning'); return;
    }
    const btn = document.getElementById('btnEmailAlert');
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Sending…'; }
    try {
        const r = await window.cloud.callFunction('sendLicenseAlert');
        if (r && r.sent) showToast(`Alert report sent to ${r.recipients} recipient${r.recipients === 1 ? '' : 's'}`, 'success');
        else if (r && r.reason === 'no-recipients') {
            showToast('No recipients yet — set them with the gear icon', 'warning');
            if (isOwner()) openEmailSettingsModal();
        } else showToast('No license alerts to send', 'info');
    } catch (err) {
        console.error('[email]', err);
        const code = String(err && err.code || '');
        // 2.45.0: the server limits how often the report is sent by hand and says when it can go again.
        if (/resource-exhausted/.test(code)) { showToast(String(err.message || '').slice(0, 200) || 'The License Alert was sent recently — try again later', 'warning'); return; }
        showToast(/failed-precondition/.test(code) && /gmail-auth/.test(String(err.message)) ? 'Gmail refused the sign-in — the App Password on the server is wrong (see functions/README.md)'
            : /not-found|unavailable/.test(code) ? 'The email service is not set up on the server yet'
            : /permission-denied/.test(code) ? 'You do not have access to License Stock'
            : 'Failed to send the email — try again later', 'error');
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = '<i class="fas fa-envelope"></i> Email Report'; }
    }
}

// ---- Component Health ----
// Each group's rings are measured against that group's own units. The old
// denominator was every unit, so a single excavator — which has no Display or
// GPS at all — pulled a fully healthy tractor fleet below 100%.
function renderComponentHealth(data) {
    const grid = document.getElementById('componentGrid');
    const scope = effectiveDashGroup();
    let groups = scope === 'all'
        ? UNIT_GROUP_KEYS.filter(g => data.some(u => unitGroupOf(u) === g))
        : [scope];
    if (!groups.length) groups = scope === 'all' ? UNIT_GROUP_KEYS.slice() : [scope];
    const captions = groups.length > 1;

    grid.innerHTML = groups.map(g => {
        const members = data.filter(u => unitGroupOf(u) === g);
        const rings = groupDef(g).components.map(c => {
            // Units without this component fitted are left out of its rate.
            const fitted = members.filter(d => !isNotInstalled(d[c.key]));
            const total = fitted.length, na = members.length - total;
            const goodCount = fitted.filter(d => isGood(d[c.key])).length;
            const rate = pct(goodCount, total);
            const color = COMPONENT_COLORS[c.key];
            const circumference = 2 * Math.PI * 28;
            const offset = circumference - (rate / 100) * circumference;
            return `
        <div class="component-stat">
            <div class="component-stat__name">${c.label}</div>
            <div class="component-stat__ring">
                <svg width="72" height="72" viewBox="0 0 72 72">
                    <circle cx="36" cy="36" r="28" fill="none" style="stroke:var(--border-light)" stroke-width="6"/>
                    <circle cx="36" cy="36" r="28" fill="none" stroke="${color}" stroke-width="6"
                        stroke-dasharray="${circumference}" stroke-dashoffset="${offset}" stroke-linecap="round"/>
                </svg>
                <div class="component-stat__ring-text" style="color:${color}">${rate}%</div>
            </div>
            <div class="component-stat__detail">${goodCount} / ${total} Good${na ? ` · ${na} not installed` : ''}</div>
        </div>`;
        }).join('');
        return (captions ? `<div class="component-grid__group">${escapeHtml(groupDef(g).label)}</div>` : '') + rings;
    }).join('');
}

// ---- Detail Table ----
// True when anything is narrowing the dashboard list. Used to tell "there is
// no data" apart from "your filter matched nothing" — the second needs a way
// back out, the first does not.
function dashboardFilterActive() {
    const val = id => (document.getElementById(id) || {}).value || '';
    return !!(val('searchInput') || val('statusFilter') || val('siteFilter') || val('componentFilter'));
}

// ---- Dashboard table per scope ----
// Agricultural: today's 17 columns, header captured from the static markup.
// Heavy: its own 15. "Semua": 10 columns with a Kelompok column and one
// "Komponen" cell summarising whatever each unit's group monitors.
const DETAIL_COLSPAN = { tractor: 17, heavy: 16, all: 10 };
function renderDetailHead(scope) {
    const head = document.querySelector('#detailTable thead');
    if (!head || _detailHeadGroup === scope) return;
    const s = (k, l) => sortTh(k, l, 'sortTable');
    if (scope === 'tractor') head.innerHTML = DETAIL_HEADS.tractor;
    else if (scope === 'heavy') head.innerHTML = `<tr>${s('no', 'No')}${s('name', 'Nickname')}${s('brand', 'Brand')}${s('model', 'Model')}${s('sn', 'Serial Number')}
        ${s('machineType', 'Machine Type')}${s('assetCode', 'Asset No.')}${s('workTool', 'Work Tool')}${s('status', 'Status')}
        ${UNIT_GROUPS.heavy.components.map(c => s(c.key, c.label)).join('')}
        ${s('site', 'Site')}${s('yearReceived', 'Year Received')}${s('userCategory', 'User Category')}</tr>`;
    else head.innerHTML = `<tr>${s('no', 'No')}${s('name', 'Nickname')}${s('unitGroup', 'Group')}${s('model', 'Model')}
        ${s('sn', 'Serial Number')}${s('status', 'Status')}<th>Components</th>
        ${s('site', 'Site')}${s('yearReceived', 'Year Received')}${s('userCategory', 'User Category')}</tr>`;
    _detailHeadGroup = scope;
    markSortedHeader('#detailTable thead', sortState.key, sortState.asc);
}
function _statusCell(d) {
    return !isGood(d.status) && d.breakdownReason
        ? `<span class="badge badge-breakdown bd-clickable" data-reason="${escapeHtml(d.breakdownReason)}" onclick="showBreakdownPopover(event, this.dataset.reason)"><i class="fas fa-xmark"></i> ${escapeHtml(d.status)}</span>`
        : `<span class="badge ${isGood(d.status) ? 'badge-good' : 'badge-breakdown'}"><i class="fas fa-${isGood(d.status) ? 'check' : 'xmark'}"></i> ${escapeHtml(d.status)}</span>`;
}
function _dash(v) { return escapeHtml(v || '') || '<span style="color:var(--text-light);font-size:11px">—</span>'; }
function _catCell(d) {
    return d.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.userCategory)}</span>` : '<span style="color:var(--text-light);font-size:11px">—</span>';
}
function _detailRowHeavy(d, i) {
    return `
        <tr class="${!isGood(d.status) ? 'row-breakdown' : ''}">
            <td>${i + 1}</td>
            <td><strong class="unit-link" title="View unit profile" onclick="showUnitProfile(${jsArg(d.id)})">${escapeHtml(d.name)}</strong>${openDamageChipFor(d)}</td>
            <td>${_dash(d.brand)}</td>
            <td>${escapeHtml(d.model)}</td>
            <td style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            <td>${_dash(d.machineType)}</td><td>${_dash(d.assetCode)}</td><td>${_dash(d.workTool)}</td>
            <td>${_statusCell(d)}</td>
            ${UNIT_GROUPS.heavy.components.map(c => `<td class="${compCellClass(d[c.key])}">${escapeHtml(d[c.key] || '') || '—'}</td>`).join('')}
            <td>${escapeHtml(d.site)}</td><td>${_dash(d.yearReceived)}</td><td>${_catCell(d)}</td>
        </tr>`;
}
function _detailRowAll(d, i) {
    const comp = detectIssues(d).filter(x => x !== 'Unit');
    return `
        <tr class="${!isGood(d.status) ? 'row-breakdown' : ''}">
            <td>${i + 1}</td>
            <td><strong class="unit-link" title="View unit profile" onclick="showUnitProfile(${jsArg(d.id)})">${escapeHtml(d.name)}</strong>${openDamageChipFor(d)}</td>
            <td>${escapeHtml(groupDef(unitGroupOf(d)).shortLabel)}</td>
            <td>${escapeHtml(d.model)}</td>
            <td style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            <td>${_statusCell(d)}</td>
            <td>${comp.length ? comp.map(x => `<span class="badge-component ${issueBadgeClass(x)}">${escapeHtml(x)}</span>`).join(' ') : '<span class="cell-good">All good</span>'}</td>
            <td>${escapeHtml(d.site)}</td><td>${_dash(d.yearReceived)}</td><td>${_catCell(d)}</td>
        </tr>`;
}

function renderTable(data) {
    _openDmgIdx = null;
    const scope = effectiveDashGroup();
    renderDetailHead(scope);
    const tbody = document.getElementById('detailBody');
    // An empty tbody under a 17-column header used to be the whole answer when
    // a filter matched nothing: no row, no message, and #emptyState does not
    // help because it is gated on globalData.length, not on the filtered list.
    if (!data || data.length === 0) {
        const span = DETAIL_COLSPAN[scope];
        tbody.innerHTML = dashboardFilterActive()
            ? `<tr><td colspan="${span}" style="text-align:center;padding:24px;color:var(--text-secondary)">
                   No units match the filter.
                   <button class="btn btn-secondary btn-sm" style="margin-left:8px" onclick="clearFilter()">
                       <i class="fas fa-filter-circle-xmark"></i> Clear filter</button>
               </td></tr>`
            : `<tr><td colspan="${span}" style="text-align:center;padding:24px;color:var(--text-secondary)">No units yet.</td></tr>`;
        return;
    }
    if (scope === 'heavy') { tbody.innerHTML = data.map(_detailRowHeavy).join(''); return; }
    if (scope === 'all') { tbody.innerHTML = data.map(_detailRowAll).join(''); return; }
    tbody.innerHTML = data.map((d, i) => {
        const isBD = !isGood(d.status);
        return `
        <tr class="${isBD ? 'row-breakdown' : ''}">
            <td>${i + 1}</td>
            <td><strong class="unit-link" title="View unit profile" onclick="showUnitProfile(${jsArg(d.id)})">${escapeHtml(d.name)}</strong></td>
            <td>${escapeHtml(d.model)}</td>
            <td style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            <td>${escapeHtml(d.implement || '')}</td>
            <td>${!isGood(d.status) && d.breakdownReason
                ? `<span class="badge badge-breakdown bd-clickable" data-reason="${escapeHtml(d.breakdownReason)}" onclick="showBreakdownPopover(event, this.dataset.reason)"><i class="fas fa-xmark"></i> ${escapeHtml(d.status)}</span>`
                : `<span class="badge ${isGood(d.status) ? 'badge-good' : 'badge-breakdown'}"><i class="fas fa-${isGood(d.status) ? 'check' : 'xmark'}"></i> ${escapeHtml(d.status)}</span>`
            }</td>
            <td class="${compCellClass(d.display)}">${escapeHtml(d.display)}</td>
            <td class="${compCellClass(d.gps)}">${escapeHtml(d.gps)}</td>
            <td class="${compCellClass(d.steering)}">${escapeHtml(d.steering)}</td>
            <td class="${compCellClass(d.jdlink)}">${escapeHtml(d.jdlink)}</td>
            <td>${escapeHtml(d.site)}</td>
            <td>${escapeHtml(d.yearReceived || '') || '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td>${d.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.userCategory)}</span>` : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td>${licenseTypeBadge(d, 'gps')}</td>
            <td>${licenseBadgeFor(d, 'gps')}</td>
            <td>${licenseTypeBadge(d, 'display')}</td>
            <td>${licenseBadgeFor(d, 'display')}</td>
        </tr>`;
    }).join('');
}

// ---- Sorting ----
function _resolveSortValue(d, key) {
    if (key === 'gpsExpiry') return getLicenseEndDate(d, 'gps');
    if (key === 'displayExpiry') return getLicenseEndDate(d, 'display');
    if (key === 'unitGroup') return groupDef(unitGroupOf(d)).shortLabel;
    return d[key] || '';
}

function sortTable(key) {
    if (sortState.key === key) { sortState.asc = !sortState.asc; } else { sortState.key = key; sortState.asc = true; }
    if (key === 'no') { sortState.key = null; filteredData = [...applyFilterLogic()]; }
    else {
        filteredData.sort((a, b) => {
            const va = String(_resolveSortValue(a, key) ?? "").toLowerCase(), vb = String(_resolveSortValue(b, key) ?? "").toLowerCase();
            if (va < vb) return sortState.asc ? -1 : 1;
            if (va > vb) return sortState.asc ? 1 : -1;
            return 0;
        });
    }
    markSortedHeader('#detailTable thead', sortState.key, sortState.asc);
    renderTable(filteredData);
    updateFilterCount(filteredData);
}

// ---- Repair & Maintenance ----
// ---- Damage statistics (dashboard) ----
// Which group a damage record belongs to: its live unit's group, or — for a
// record whose unit is gone — the group stamped on the record itself.
function damageInScope(r) {
    const scope = effectiveDashGroup();
    if (scope === 'all') return true;
    const u = liveUnitFor(r);
    const g = u ? unitGroupOf(u) : (normalizeGroupKey(r.unitGroup) === 'heavy' ? 'heavy' : 'tractor');
    return g === scope;
}

function renderDamageStats() {
    const recs = globalDamages.filter(damageInScope);
    const section = document.getElementById('damageStatsSection');
    if (!section) return;
    if (!recs.length) {
        section.style.display = 'none';
        destroyChart('damageTrendChart');
        return;
    }
    section.style.display = '';

    const open = recs.filter(r => !r.resolved).length;
    const totalEl = document.getElementById('damageStatsTotal');
    if (totalEl) totalEl.textContent = `${recs.length} records · ${open} open`;

    // Counts per damage type
    const typeColors = { 'Mekanis': 'var(--danger)', 'Software': 'var(--info)', 'Device Precision': 'var(--warning)' };
    const counts = {};
    recs.forEach(r => { const t = r.damageType || 'Lainnya'; counts[t] = (counts[t] || 0) + 1; });
    const typeOrder = DAMAGE_TYPES.concat(Object.keys(counts).filter(t => !DAMAGE_TYPES.includes(t)));
    document.getElementById('damageTypeChips').innerHTML = typeOrder
        .filter(t => counts[t])
        .map(t => `<div class="damage-type-chip"><span class="dot" style="background:${typeColors[t] || 'var(--text-light)'}"></span>${escapeHtml(damageTypeLabel(t))}<strong>${counts[t]}</strong></div>`)
        .join('');

    // Monthly trend, last 6 months
    const months = [];
    const now = new Date();
    for (let i = 5; i >= 0; i--) {
        const d = new Date(now.getFullYear(), now.getMonth() - i, 1);
        months.push({
            key: `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`,
            label: d.toLocaleDateString('en-GB', { month: 'short' })
        });
    }
    const byMonth = months.map(m => recs.filter(r => (r.date || '').startsWith(m.key)).length);
    destroyChart('damageTrendChart');
    charts.damageTrendChart = makeChart('damageTrendChart', {
        type: 'bar',
        data: { labels: months.map(m => m.label), datasets: [{ data: byMonth, backgroundColor: themeColor('--accent', '#0F766E'), borderRadius: 4, barPercentage: 0.55 }] },
        options: {
            plugins: { legend: { display: false } },
            scales: { y: { beginAtZero: true, ticks: { precision: 0, color: dashChartInk(), font: dashChartFont(12) }, grid: dashChartGrid(), border: { display: false } },
                      x: { ticks: { color: dashChartInk(), font: dashChartFont(12) }, grid: { display: false } } },
            maintainAspectRatio: false
        }
    });

    // Top-5 most frequently damaged units (live name via liveUnitFor)
    const perUnit = {};
    recs.forEach(r => {
        const lu = liveUnitFor(r);
        const name = (lu ? lu.name : r.unitName) || '(no name)';
        perUnit[name] = (perUnit[name] || 0) + 1;
    });
    const top = Object.entries(perUnit).sort((a, b) => b[1] - a[1]).slice(0, 5);
    const max = top.length ? top[0][1] : 1;
    document.getElementById('damageTopUnits').innerHTML = top.map(([name, n]) => `
        <div class="damage-top-row">
            <span class="damage-top-row__name" title="${escapeHtml(name)}">${escapeHtml(name)}</span>
            <span class="damage-top-row__bar"><span style="width:${Math.round(n / max * 100)}%"></span></span>
            <span class="damage-top-row__n">${n}</span>
        </div>`).join('');
}

// Reads the dashboard's scope, not every unit: with a group selected, the
// repair chips, charts and table describe that group only.
function renderRepair(scope) {
    const list = scope || scopeDashUnits();
    const issueFilterVal = document.getElementById('issueFilter').value;
    const issueData = countIssues(list, groupsInScope(effectiveDashGroup()));
    const chipColors = {
        Unit: themeColor('--danger', '#BF4D43'), Display: COMPONENT_COLORS.display,
        GPS: COMPONENT_COLORS.gps, Steering: COMPONENT_COLORS.steering,
        JDLink: COMPONENT_COLORS.jdlink
    };
    UNIT_GROUPS.heavy.components.forEach(c => { chipColors[c.label] = COMPONENT_COLORS[c.key]; });

    document.getElementById('issueSummary').innerHTML = Object.entries(issueData.counts).map(([key, count]) => `
        <div class="issue-chip">
            <span class="issue-chip__dot" style="background:${chipColors[key]}"></span>
            <span class="issue-chip__label">${key}</span>
            <span class="issue-chip__count">${count}</span>
        </div>`).join('');

    // Top Issue Chart
    const sorted = Object.entries(issueData.counts).filter(([, v]) => v > 0).sort((a, b) => b[1] - a[1]);
    destroyChart('topIssueChart');
    charts.topIssueChart = makeChart('topIssueChart', {
        type: 'bar',
        data: { labels: sorted.map(x => x[0]), datasets: [{ data: sorted.map(x => x[1]), backgroundColor: sorted.map(x => chipColors[x[0]]), borderRadius: 4, barPercentage: 0.5 }] },
        options: { responsive: true, maintainAspectRatio: false, indexAxis: 'y',
            scales: { x: { beginAtZero: true, ticks: { stepSize: 1, color: dashChartInk(), font: dashChartFont(12) }, grid: dashChartGrid(), border: { display: false } }, y: { ticks: { color: dashChartInk(), font: dashChartFont(12, 600) }, grid: { display: false } } },
            plugins: { legend: { display: false } } }
    });

    // Issues by Site Chart
    const siteCounts = {};
    list.forEach(d => { if (detectIssues(d).length > 0) { const s = d.site || 'Unknown'; siteCounts[s] = (siteCounts[s] || 0) + 1; } });
    const siteLabels = Object.keys(siteCounts).sort();
    destroyChart('issueBySiteChart');
    charts.issueBySiteChart = makeChart('issueBySiteChart', {
        type: 'bar',
        data: { labels: siteLabels, datasets: [{ data: siteLabels.map(s => siteCounts[s]), backgroundColor: themeColor('--dot-warn', '#F79009'), borderRadius: 4, barPercentage: 0.5 }] },
        options: { responsive: true, maintainAspectRatio: false,
            scales: { y: { beginAtZero: true, ticks: { stepSize: 1, color: dashChartInk(), font: dashChartFont(12) }, grid: dashChartGrid(), border: { display: false } }, x: { ticks: { color: dashChartInk(), font: dashChartFont(12) }, grid: { display: false } } },
            plugins: { legend: { display: false } } }
    });

    // Repair Table
    let repairRows = list.filter(d => detectIssues(d).length > 0);
    if (issueFilterVal) repairRows = repairRows.filter(d => detectIssues(d).includes(issueFilterVal));
    const repairBody = document.getElementById('repairBody');
    if (repairRows.length === 0) {
        repairBody.innerHTML = issueFilterVal
            ? `<tr><td colspan="6" style="text-align:center;padding:24px;color:var(--text-secondary)">
                   No units with <strong>${escapeHtml(issueFilterVal)}</strong> issues.
                   <button class="btn btn-secondary btn-sm" style="margin-left:8px"
                           onclick="document.getElementById('issueFilter').value='';renderRepair()">
                       <i class="fas fa-filter-circle-xmark"></i> Show all</button>
               </td></tr>`
            : `<tr><td colspan="6" style="text-align:center;padding:24px;color:var(--text-secondary)">
                   No units with issues. All components read normal.</td></tr>`;
        return;
    }
    repairBody.innerHTML = repairRows.map((d, i) => `
        <tr>
            <td>${i + 1}</td>
            <td><strong>${escapeHtml(d.name)}</strong></td>
            <td>${escapeHtml(d.model)}</td>
            <td style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            <td>${detectIssues(d).map(x => `<span class="badge-component ${issueBadgeClass(x)}">${escapeHtml(x)}</span>`).join(' ')}</td>
            <td>${escapeHtml(d.site)}</td>
        </tr>`).join('');
}

// ============================================================
// FILTERS
// ============================================================

function populateFilters(units) {
    const pool = units || scopeDashUnits();
    const statuses = [...new Set(pool.map(d => d.status))].filter(Boolean).sort();
    const sites = [...new Set(pool.map(d => d.site))].filter(Boolean).sort();
    // Rebuilt on every snapshot, so the choice is carried across — otherwise
    // a teammate's edit silently reset someone's Breakdown filter.
    const fill = (id, head, list) => {
        const el = document.getElementById(id);
        const keep = el.value;
        el.innerHTML = head + list.map(s => `<option value="${escapeHtml(s)}">${escapeHtml(s)}</option>`).join('');
        if (keep && list.includes(keep)) el.value = keep;
    };
    fill('statusFilter', `<option value="">All Status</option>`, statuses);
    fill('siteFilter', `<option value="">All Sites</option>`, sites);
}

function applyFilterLogic() {
    const keyword = document.getElementById('searchInput').value.toLowerCase();
    const statusVal = document.getElementById('statusFilter').value;
    const siteVal = document.getElementById('siteFilter').value;
    const compVal = document.getElementById('componentFilter').value;

    // The group scope is applied here, inside the filter, so every re-render —
    // a snapshot, a reset, a restore — keeps the group the user chose.
    return scopeDashUnits().filter(d => {
        if (statusVal && d.status !== statusVal) return false;
        if (siteVal && d.site !== siteVal) return false;
        const hay = isHeavy(d) ? `${d.name} ${d.brand || ''} ${d.model} ${d.sn} ${d.machineType || ''} ${d.assetCode || ''}` : `${d.name} ${d.model} ${d.sn}`;
        if (keyword && !hay.toLowerCase().includes(keyword)) return false;
        if (compVal && !detectIssues(d).includes(compVal)) return false;
        return true;
    });
}

function applyFilter() {
    filteredData = applyFilterLogic();
    sortState.key = null;
    updateDashboard(filteredData);
}

function clearFilter() {
    document.getElementById('searchInput').value = '';
    document.getElementById('statusFilter').value = '';
    document.getElementById('siteFilter').value = '';
    document.getElementById('componentFilter').value = '';
    filteredData = scopeDashUnits();
    sortState.key = null;
    updateDashboard(filteredData);
}

function updateFilterCount(data) {
    const el = document.getElementById('filterCount');
    const total = scopeDashUnits().length;
    el.textContent = data.length === total ? `${total} units` : `${data.length} of ${total} units`;
}

// ============================================================
// EXPORT
// ============================================================

// filtered: whether the rows are a filtered view (the Edit Units table passes its own).
async function exportCSV(data, filtered) {
    if (!canCsv('export')) return;
    const exportData = Array.isArray(data) ? data : filteredData;
    if (filtered == null) filtered = filtersActive(['searchInput', 'statusFilter', 'siteFilter', 'componentFilter']);
    if (exportData.length === 0) { showToast('No data to export', 'warning'); return; }
    // Three shapes. No heavy rows: today's file, verbatim. Heavy only: its own
    // columns. Mixed: today's 21 columns plus the heavy ones. Every shape that
    // holds heavy rows carries "Unit Group", so exporting and re-importing as
    // new units keeps each unit in its group.
    const heavyN = exportData.filter(isHeavy).length;
    if (heavyN) { await exportUnitsCSVGrouped(exportData, heavyN === exportData.length, filtered); return; }
    const headers = ['No', 'Nickname', 'Model', 'Serial Number', 'Implement', 'Implement Group', 'Status', 'Display', 'GPS', 'Steering', 'JDLink', 'Site',
                     'Year Received', 'User Category', 'GPS License', 'Display License',
                     'GPS License Start Date', 'GPS License Expiration Date',
                     'Display License Start Date', 'Display License Expiration Date', 'Remarks', 'Breakdown Reason'];
    const rows = exportData.map((d, i) => [i + 1, d.name, d.model, d.sn, d.implement || '', unitImplementGroup(d), d.status, d.display, d.gps, d.steering, d.jdlink, d.site,
                     d.yearReceived || '', d.userCategory || '',
                     effectiveLicense(d, 'gps').type || '', effectiveLicense(d, 'display').type || '',
                     d.gpsLicenseStartDate || d.licenseStartDate || '',
                     d.gpsLicenseEndDate   || d.licenseEndDate   || '',
                     d.displayLicenseStartDate || '',
                     d.displayLicenseEndDate   || '',
                     d.remarks || '',
                     (!isGood(d.status) && d.breakdownReason) ? d.breakdownReason : '']);
    if (!await exportXlsx(otFileName('Units', { scope: 'Tractor', filtered }), headers, rows, 'Units', { area: 'Units', filtered })) return;
    showToast(`${exportData.length} unit(s) exported to Excel`, 'success');
}

async function exportUnitsCSVGrouped(exportData, heavyOnly, filtered) {
    const HEAVY_COLS = ['Brand', 'Machine Type', 'Asset Code', 'Work Tool', ...UNIT_GROUPS.heavy.components.map(c => c.label)];
    const heavyCells = d => [d.brand || '', d.machineType || '', d.assetCode || '', d.workTool || '',
                             ...UNIT_GROUPS.heavy.components.map(c => d[c.key] || '')];
    let headers, rows, prefix;
    if (heavyOnly) {
        headers = ['No', 'Unit Group', 'Nickname', 'Brand', 'Model', 'Serial Number', 'Machine Type', 'Asset Code', 'Work Tool', 'Status',
                   ...UNIT_GROUPS.heavy.components.map(c => c.label),
                   'Site', 'Year Received', 'User Category', 'Remarks', 'Breakdown Reason'];
        rows = exportData.map((d, i) => [i + 1, 'heavy', d.name, d.brand || '', d.model, d.sn, d.machineType || '', d.assetCode || '', d.workTool || '',
                   d.status, ...UNIT_GROUPS.heavy.components.map(c => d[c.key] || ''),
                   d.site, d.yearReceived || '', d.userCategory || '', d.remarks || '',
                   (!isGood(d.status) && d.breakdownReason) ? d.breakdownReason : '']);
        prefix = 'Heavy';
    } else {
        headers = ['No', 'Nickname', 'Model', 'Serial Number', 'Implement', 'Implement Group', 'Status', 'Display', 'GPS', 'Steering', 'JDLink', 'Site',
                   'Year Received', 'User Category', 'GPS License', 'Display License',
                   'GPS License Start Date', 'GPS License Expiration Date',
                   'Display License Start Date', 'Display License Expiration Date', 'Remarks', 'Breakdown Reason',
                   'Unit Group', ...HEAVY_COLS];
        rows = exportData.map((d, i) => {
            const h = isHeavy(d);
            // A row never reads the other group's fields.
            return [i + 1, d.name, d.model, d.sn, h ? '' : (d.implement || ''), h ? '' : unitImplementGroup(d), d.status,
                h ? '' : d.display, h ? '' : d.gps, h ? '' : d.steering, h ? '' : d.jdlink, d.site,
                d.yearReceived || '', d.userCategory || '',
                h ? '' : (effectiveLicense(d, 'gps').type || ''), h ? '' : (effectiveLicense(d, 'display').type || ''),
                h ? '' : (d.gpsLicenseStartDate || d.licenseStartDate || ''),
                h ? '' : (d.gpsLicenseEndDate || d.licenseEndDate || ''),
                h ? '' : (d.displayLicenseStartDate || ''), h ? '' : (d.displayLicenseEndDate || ''),
                d.remarks || '', (!isGood(d.status) && d.breakdownReason) ? d.breakdownReason : '',
                unitGroupOf(d), ...(h ? heavyCells(d) : HEAVY_COLS.map(() => ''))];
        });
        prefix = 'All';
    }
    if (!await exportXlsx(otFileName('Units', { scope: prefix, filtered: !!filtered }), headers, rows, 'Units', { area: 'Units', filtered: !!filtered })) return;
    showToast(`${exportData.length} unit(s) exported to Excel`, 'success');
}

// Export the units currently visible in the Edit Units table (honors its
// search + status/site filters and sort). Falls back to all units when no
// filter is active.
function exportEditCSV() {
    return exportCSV(getEditTableRows(), filtersActive(['editSearch', 'editStatusFilter', 'editSiteFilter']));
}

// ============================================================
// CHART UTILITIES
// ============================================================

function destroyChart(id) {
    if (charts[id]) { charts[id].destroy(); delete charts[id]; }
    const oldCanvas = document.getElementById(id);
    if (oldCanvas) {
        const newCanvas = document.createElement('canvas');
        newCanvas.id = id;
        oldCanvas.parentNode.replaceChild(newCanvas, oldCanvas);
    }
}

// ============================================================
// EDIT UNITS PAGE
// ============================================================

function updateEditCount() {
    const el = document.getElementById('editUnitCount');
    if (!el) return;
    // Unchanged until heavy equipment exists.
    if (!hasHeavyUnits()) { el.textContent = `${globalData.length} unit(s) in database`; return; }
    const g = effectiveEditGroup();
    el.textContent = `${unitsOfGroup(globalData, g).length} ${groupDef(g).label} · ${globalData.length} unit(s) in database`;
}

function toggleImportPanel() {
    document.getElementById('importPanel').classList.toggle('open');
}

function handleEditCSVImport(file) {
    if (!canCsv('full')) return;
    if (!requireEdit('editUnits')) return;
    showLoading(true);
    parseTableFile(file, {
        header: true,
        skipEmptyLines: true,
        complete: result => {
            const tab = effectiveEditGroup();
            const { valid, rejected, groupWarnings } = processData(result.data,
                { fallbackGroup: tab, fileGroup: inferCsvGroup(result.meta && result.meta.fields) });

            // Split rows into brand-new units vs updates to existing SNs
            const existingSNs = new Set(globalData.map(d => (d.sn || '').toLowerCase()).filter(Boolean));
            const newUnits = [];
            const updateCandidates = [];
            valid.forEach(u => {
                if (existingSNs.has((u.sn || '').toLowerCase())) updateCandidates.push(u);
                else newUnits.push(u);
            });

            // Asked BEFORE anything is written: new units about to land in the
            // group other than the open tab. Cancel aborts the whole import.
            const offTab = newUnits.filter(u => u.unitGroup !== tab);
            if (offTab.length && !confirm(
                `${offTab.length} new unit(s) will be added as ${groupDef(otherGroup(tab).key).label}, not ${groupDef(tab).label}. Continue?\n\n` +
                `Cancel = cancel the whole import (nothing is written).`)) {
                showLoading(false);
                document.getElementById('importPanel').classList.remove('open');
                showToast('Import cancelled — nothing was written', 'info');
                return;
            }
            const notes = [];
            // Implements list: the list's spelling, or nothing. A new unit
            // lands with no implement; an update leaves the old one.
            if (implementListActive()) valid.forEach(u => {
                if (unitGroupOf(u) !== 'tractor' || !u.implement) return;
                const r = checkImplementValue(u.implement, null);
                if (r.ok) { u.implement = r.value; return; }
                notes.push({ name: u.name, sn: u.sn, reason: `Implement "${r.value}" is not in the Implements list — `
                    + (existingSNs.has((u.sn || '').toLowerCase()) ? 'left unchanged' : 'left empty') });
                u.implement = '';
            });
            if (masterListActive('heavyBrand')) valid.forEach(u => {
                if (unitGroupOf(u) !== 'heavy' || !u.brand) return;
                const r = checkMasterValue('heavyBrand', u.brand, null);
                if (r.ok) { u.brand = r.value; return; }
                notes.push({ name: u.name, sn: u.sn, reason: `Brand "${r.value}" is not in the Heavy Equipment Brand list — `
                    + (existingSNs.has((u.sn || '').toLowerCase()) ? 'left unchanged' : 'left empty') });
                delete u.brand;
            });
            if (masterListActive('site')) valid.forEach(u => {
                if (!u.site) return;
                const r = checkMasterValue('site', u.site, null);
                if (r.ok) { u.site = r.value; return; }
                notes.push({ name: u.name, sn: u.sn, reason: `Site "${r.value}" is not in the Site list — `
                    + (existingSNs.has((u.sn || '').toLowerCase()) ? 'left unchanged' : 'left empty') });
                u.site = '';
            });
            groupWarnings.forEach(w => notes.push({ name: w.name, sn: w.sn,
                reason: `Unknown Unit Group "${w.value}" — read as ${groupDef(w.group || tab).label}` }));
            valid.forEach(u => {
                const g = unitGroupOf(u);
                // Tractor sheets keep their own "Nomor Lambung" and "Jenis
                // Alat" columns (see inferCsvGroup). Dropping them is right;
                // calling it a mistake on every row is not.
                const ignored = otherGroup(g).onlyFields.filter(f => !sameStoredValue(u[f], ''))
                    .filter(f => !(g === 'tractor' && CSV_SHARED_HEADER_FIELDS.includes(f)));
                if (ignored.length) notes.push({ name: u.name, sn: u.sn,
                    reason: `column(s) ${ignored.join(', ')} ignored: not used by ${groupDef(g).shortLabel}` });
            });
            const blank = newUnits.filter(u => u.unitGroup === 'heavy' && HEAVY_COMPONENT_KEYS.every(k => sameStoredValue(u[k], ''))).length;
            if (blank) notes.push({ name: `${blank} unit`, sn: '-',
                reason: `${UNIT_GROUPS.heavy.shortLabel} with no component status — counted as having issues until filled in` });

            let updateResult = { updated: 0, unchanged: 0, failed: [] };
            let updatesAsSkipped = [];
            if (updateCandidates.length > 0) {
                const bySn = new Map(globalData.map(u => [(u.sn || '').toLowerCase(), u]));
                const goodHeld = updateCandidates.filter(p => {
                    const u = bySn.get((p.sn || '').toLowerCase());
                    if (!u || !isHeavy(u)) return false;
                    return ['status', ...HEAVY_COMPONENT_KEYS].some(f => {
                        const v = p[f];
                        return v !== undefined && v !== null && String(v).trim() !== '' && !sameStoredValue(v, u[f])
                            && isGood(v) && !isGood(u[f]) && openDamageHolders(u, f).length > 0;
                    });
                }).length;
                const doUpdate = confirm(
                    `${updateCandidates.length} unit(s) with the same Serial Number already exist in the database.\n\n` +
                    (goodHeld ? `${goodHeld} heavy unit(s) would be set Good (status or a component) while damage records still hold them in Breakdown — those records stay open.\n\n` : '') +
                    `OK = UPDATE the fields filled in the CSV\n` +
                    `Cancel = SKIP (only add new units)`
                );
                if (doUpdate) {
                    updateResult = bulkUpdateUnitsFromCSV(updateCandidates);
                } else {
                    updatesAsSkipped = updateCandidates.map(u => ({ name: u.name, sn: u.sn, reason: 'Duplicate serial number' }));
                }
            }

            const { added, skipped, skippedDetails } = addUnits(newUnits);
            showImportReport({
                total: result.data.length, added,
                skipped: skipped + updatesAsSkipped.length,
                skippedDetails: [...skippedDetails, ...updatesAsSkipped],
                rejected,
                updated: updateResult.updated,
                unchanged: updateResult.unchanged,
                updateFailed: updateResult.failed,
                notes
            });
            renderEditTable();
            showLoading(false);
            document.getElementById('importPanel').classList.remove('open');
        },
        error: err => {
            showToast('Failed to read CSV: ' + err.message, 'error');
            showLoading(false);
        }
    });
}

// `notes` carries the unit-group warnings (unknown Unit Group values, columns
// of the other group that were ignored, heavy units with no component status).
// A tractor CSV produces none, so its toast and report are unchanged.
function showImportReport({ total, added, skipped, skippedDetails, rejected, updated = 0, unchanged = 0, updateFailed = [], notes = [] }) {
    const hasIssues = skipped > 0 || rejected.length > 0 || updateFailed.length > 0 || notes.length > 0;
    const type = (added > 0 || updated > 0) ? (hasIssues ? 'warning' : 'success') : 'warning';

    const parts = [`${added} added`];
    if (updated > 0) parts.push(`${updated} updated`);
    if (unchanged > 0) parts.push(`${unchanged} unchanged`);
    if (skipped > 0) parts.push(`${skipped} duplicate(s) skipped`);
    if (rejected.length > 0) parts.push(`${rejected.length} rejected`);
    if (updateFailed.length > 0) parts.push(`${updateFailed.length} update failed`);
    const summary = parts.join(' · ');
    showToast(`Import: ${summary} (from ${total} rows)`, type);

    if (!hasIssues) return;

    const rows = [
        ...skippedDetails.map(d => `<tr><td>${escapeHtml(d.name || '-')}</td><td style="font-family:monospace">${escapeHtml(d.sn || '-')}</td><td>${escapeHtml(d.reason)}</td></tr>`),
        ...updateFailed.map(f => `<tr><td>-</td><td style="font-family:monospace">${escapeHtml(f.sn || '-')}</td><td>${escapeHtml(f.reason)}</td></tr>`),
        ...rejected.map(r => `<tr><td>${escapeHtml(r.name || '-')}</td><td>Row ${r.row}</td><td>${escapeHtml(r.reason)}</td></tr>`),
        ...notes.map(n => `<tr><td>${escapeHtml(n.name || '-')}</td><td style="font-family:monospace">${escapeHtml(n.sn || '-')}</td><td>${escapeHtml(n.reason)}</td></tr>`)
    ].join('');

    document.getElementById('importReportBody').innerHTML = rows;
    document.getElementById('importReportSummary').textContent = summary;
    document.getElementById('importReportModal').classList.add('open');
}

// A restore used to end with one toast naming the collections it had written.
// Anything absent from the file produced no line at all, so a v3 backup looked
// like a complete restore. This lists every collection the app knows about,
// including the ones that were not in the file and the ones skipped for lack
// of rights — the two outcomes people most need to see.
function showRestoreReport(rows, version, merge) {
    const missing = rows.filter(r => r.note === 'not in this file').length;
    const done = rows.filter(r => /^(merged|replaced)/.test(r.note)).length;
    const summary = `${done} collection(s) ${merge ? 'merged' : 'replaced'}`
        + (missing ? ` · ${missing} collection(s) not in this file` : '');

    const excluded = BACKUP_EXCLUDED.map(e =>
        `<tr><td>${escapeHtml(e.label)}</td><td>—</td><td>never backed up — ${escapeHtml(e.why)}</td></tr>`).join('');
    const body = rows.map(r =>
        `<tr><td data-label="Collection">${escapeHtml(r.label)}</td>`
        + `<td data-label="Count">${escapeHtml(String(r.count))}</td>`
        + `<td data-label="Details">${escapeHtml(r.note)}</td></tr>`).join('');

    const note = document.getElementById('restoreReportNote');
    if (note) {
        note.innerHTML = version < 4
            ? `<strong>Old backup (v${version || '?'}).</strong> This file was made before Team and Inventory data were included in backups, so that data is not in it and was not changed at all.`
            : '';
        note.style.display = version < 4 ? '' : 'none';
    }
    const sum = document.getElementById('restoreReportSummary');
    if (sum) sum.textContent = summary;
    const tbody = document.getElementById('restoreReportBody');
    if (tbody) tbody.innerHTML = body + excluded;
    const modal = document.getElementById('restoreReportModal');
    if (modal) modal.classList.add('open');
    else showToast(summary, missing ? 'warning' : 'success');
}

// ---- Auto backup ring ----
// writeAutoBackup() has pushed a full copy of the units array into
// localStorage on every save since the first version, keeping three. Nothing
// in the repo ever read it: the quota — the same quota the damage photos were
// moved out of — was paying for three rollback points nobody could reach.
// These three functions are that missing half.
function readAutoBackups() {
    try {
        const ring = JSON.parse(localStorage.getItem(BACKUP_RING_KEY) || '[]');
        return Array.isArray(ring) ? ring.slice().reverse() : [];   // newest first
    } catch (e) { return []; }
}

function showAutoBackups() {
    if (!isOwner || !isOwner()) { showToast('Only the owner can restore automatic backups', 'warning'); return; }
    const ring = readAutoBackups();
    const list = document.getElementById('autoBackupList');
    if (list) {
        list.innerHTML = ring.length === 0
            ? '<li style="color:var(--text-secondary);padding:8px 0">No automatic backups on this device yet.</li>'
            : ring.map((b, i) => {
                const when = b.at ? new Date(b.at).toLocaleString('en-GB',
                    { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }) : '—';
                return `<li>
                    <span><strong>${escapeHtml(when)}</strong>
                        <span style="color:var(--text-secondary)"> · ${Number(b.count) || 0} units</span></span>
                    <button class="btn btn-secondary btn-sm" onclick="restoreAutoBackup(${i})">
                        <i class="fas fa-rotate-left"></i> Restore</button>
                </li>`;
            }).join('');
    }
    document.getElementById('autoBackupModal').classList.add('open');
}

// ---- Server backups (2.35.0, owner) ----
// Made every night by the dailyMaintenance function (functions/backup.js):
// one file per collection under backups/<date>/ in Cloud Storage. Listed,
// started by hand and restored through the serverBackups callable. A restore
// adds the records a collection is missing; it never overwrites.
const SB_LABELS = { units: 'Units', implements: 'Implements', damageRecords: 'Damage records', workLogs: 'Daily Reports', workLogPhotos: 'Daily Report photo lists',
    tickets: 'Tickets', otJobs: 'Jobs & activities', projects: 'Projects', purchaseRequests: 'Purchase requests', stockItems: 'Stock items', devices: 'Inventory devices',
    inspections: 'Inspection reports', teamMembers: 'Team members', shifts: 'Shift schedule', leaveRequests: 'Leave / sick', users: 'Accounts & access', history: 'Audit history' };
let _sbOpen = '';
const _sbSize = n => n >= 1048576 ? `${(n / 1048576).toFixed(1)} MB` : `${Math.max(1, Math.round((n || 0) / 1024))} KB`;
function _sbCall(data, ms) { return window.cloud.callFunction('serverBackups', data, ms || 120000); }
function _sbError(err) {
    const code = String((err && err.code) || '');
    return /not-found/.test(code) && !/functions\/not-found/.test(code) ? 'That backup is no longer there'
        : /unavailable|deadline|internal|functions\/not-found/.test(code) ? 'The server backup function is not deployed yet, or did not answer — deploy the Cloud Functions (functions/README.md)'
        : /permission-denied|unauthenticated/.test(code) ? 'Only the owner can use server backups'
        : 'The server did not answer — try again';
}
async function showServerBackups() {
    if (!isOwner()) { showToast('Only the owner can open server backups', 'warning'); return; }
    document.getElementById('serverBackupModal').classList.add('open');
    _sbOpen = '';
    const status = document.getElementById('sbStatus'), body = document.getElementById('sbBody');
    status.innerHTML = '<span class="adm-muted"><i class="fas fa-spinner fa-spin" aria-hidden="true"></i> Reading the backups…</span>';
    body.innerHTML = '';
    if (!window.cloud || !window.cloud.callFunction) { status.textContent = 'Server backups need the cloud connection.'; return; }
    try {
        renderServerBackups(await _sbCall({ action: 'list' }));
    } catch (err) {
        console.warn('[backup] list failed:', err);
        status.innerHTML = `<span class="sb-bad"><i class="fas fa-triangle-exclamation" aria-hidden="true"></i> ${escapeHtml(_sbError(err))}</span>`;
    }
}
function renderServerBackups(r) {
    const status = document.getElementById('sbStatus'), body = document.getElementById('sbBody');
    const last = r && r.last, dates = (r && r.dates) || [];
    const today = toISODate(), yesterday = addDaysISO(today, -1);
    if (!last || !last.date) status.innerHTML = '<span class="sb-warn"><i class="fas fa-circle-info" aria-hidden="true"></i> No backup has been made yet. The first one runs tonight at 02:00 — or press <b>Back up now</b>.</span>';
    else {
        const fresh = last.date >= yesterday && last.result !== 'failed';
        status.innerHTML = `<span class="${fresh ? 'sb-ok' : 'sb-bad'}"><i class="fas fa-${fresh ? 'circle-check' : 'triangle-exclamation'}" aria-hidden="true"></i>
            Last backup <b>${escapeHtml(last.date)}</b>${last.at ? ' at ' + escapeHtml(new Date(last.at).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' })) : ''}
            · ${Number(last.docs || 0).toLocaleString('en-US')} records in ${Number(last.collections) || 0} collections · ${_sbSize(last.bytes)}${
            last.result === 'failed' ? ' — <b>the last run failed</b>' : fresh ? '' : ' — <b>older than a day: check the Cloud Functions</b>'}</span>`;
    }
    body.innerHTML = dates.length ? `<ul class="sb-list">${dates.map(d => `<li class="sb-day" data-date="${escapeHtml(d)}">
            <button type="button" class="sb-day__head" onclick="toggleServerBackup(${jsArg(d)})" aria-expanded="false"><i class="fas fa-chevron-right" aria-hidden="true"></i>
                <b>${escapeHtml(d)}</b><span class="adm-sub" style="display:inline">${d === today ? 'today' : d === yesterday ? 'yesterday' : d.endsWith('-01') ? 'monthly copy' : ''}</span></button>
            <div class="sb-day__body" hidden></div></li>`).join('')}</ul>` : '';
}
async function toggleServerBackup(date) {
    const li = document.querySelector(`.sb-day[data-date="${date}"]`);
    if (!li) return;
    const box = li.querySelector('.sb-day__body'), head = li.querySelector('.sb-day__head');
    const open = box.hidden;
    box.hidden = !open; head.setAttribute('aria-expanded', String(open)); li.classList.toggle('is-open', open);
    if (!open || box.dataset.loaded) return;
    box.innerHTML = '<span class="adm-muted"><i class="fas fa-spinner fa-spin" aria-hidden="true"></i> Reading…</span>';
    try {
        const { manifest } = await _sbCall({ action: 'detail', date });
        if (!manifest) { box.innerHTML = '<span class="adm-muted">This backup has no contents list.</span>'; return; }
        box.dataset.loaded = '1';
        box.innerHTML = `<table class="sb-table"><thead><tr><th>Collection</th><th class="num">Records</th><th class="num">Size</th><th></th></tr></thead><tbody>${
            manifest.collections.map(c => `<tr><td><b>${escapeHtml(SB_LABELS[c.name] || c.name)}</b>${SB_LABELS[c.name] ? `<span class="adm-sub">${escapeHtml(c.name)}</span>` : ''}</td>
                <td class="num">${Number(c.docs).toLocaleString('en-US')}</td><td class="num">${_sbSize(c.bytes)}</td>
                <td class="sb-acts"><button type="button" class="btn btn-secondary btn-sm" title="Download this collection (JSON, gzip)" aria-label="Download ${escapeHtml(c.name)}" onclick="downloadServerBackup(${jsArg(date)}, ${jsArg(c.name)})"><i class="fas fa-download" aria-hidden="true"></i></button>
                ${c.name === 'users' ? '<span class="adm-sub" title="Accounts and access are managed on the Users page">not restorable</span>'
                    : `<button type="button" class="btn btn-secondary btn-sm" onclick="restoreServerBackup(${jsArg(date)}, ${jsArg(c.name)}, this)"><i class="fas fa-rotate-left" aria-hidden="true"></i> Restore missing</button>`}</td></tr>`).join('')}</tbody></table>`;
    } catch (err) {
        console.warn('[backup] detail failed:', err);
        box.innerHTML = `<span class="sb-bad">${escapeHtml(_sbError(err))}</span>`;
    }
}
async function serverBackupNow() {
    if (!isOwner()) return;
    const btn = document.getElementById('sbNowBtn');
    btn.disabled = true;
    showToast('Backing up the database — this can take a minute…', 'info');
    try {
        const r = await _sbCall({ action: 'now' }, 540000);
        logEvent({ action: 'backup', unitName: '[Server backup]', field: r.date, before: '', after: `${r.docs} records in ${r.collections} collections` });
        showToast(`Backup made: ${Number(r.docs).toLocaleString('en-US')} records`, 'success');
        renderServerBackups(await _sbCall({ action: 'list' }));
    } catch (err) {
        console.warn('[backup] now failed:', err);
        showToast(_sbError(err), 'error');
    } finally { btn.disabled = false; }
}
async function restoreServerBackup(date, name, btn) {
    if (!isOwner()) return;
    const label = SB_LABELS[name] || name;
    if (!confirm(`Restore the missing ${label} from the backup of ${date}?\n\nOnly records that do not exist now are added. Records that exist — also ones changed since — stay exactly as they are.`)) return;
    if (btn) btn.disabled = true;
    try {
        const r = await _sbCall({ action: 'restore', date, collection: name }, 540000);
        logEvent({ action: 'restore', unitName: `[Server backup] ${label}`, field: date, before: '', after: `${r.added} missing record(s) added, ${r.kept} already there` });
        showToast(r.added ? `${r.added} ${label} record(s) restored — ${r.kept} were already there` : `Nothing missing: all ${r.kept} ${label} records are there`, r.added ? 'success' : 'info');
    } catch (err) {
        console.warn('[backup] restore failed:', err);
        showToast(/failed-precondition/.test(String(err && err.code)) ? 'This collection cannot be restored from a file' : _sbError(err), 'error');
    } finally { if (btn) btn.disabled = false; }
}
async function downloadServerBackup(date, name) {
    try {
        const url = await window.cloud.serverBackupUrl(date, name);
        const a = document.createElement('a');
        a.href = url; a.download = `${name}_${date}.json.gz`; a.target = '_blank'; a.rel = 'noopener';
        document.body.appendChild(a); a.click(); a.remove();
    } catch (err) {
        console.warn('[backup] download failed:', err);
        showToast(/unauthorized/.test(String(err && err.code)) ? 'Downloading needs the new storage.rules — publish them first' : 'The file could not be opened', 'error');
    }
}
function closeServerBackups() { document.getElementById('serverBackupModal').classList.remove('open'); }

function closeAutoBackups() {
    document.getElementById('autoBackupModal').classList.remove('open');
}

// Goes through the same cloud-mirrored replace as a file restore. A local-only
// rollback would be undone by the next units snapshot, and the units it
// removed would come straight back.
// A unit's group never changes, so a backup copy and the live copy of the
// same id always agree on it — unless something went wrong. A REPLACE restore
// that would change a live unit's group is refused before anything is written:
// the write is set(merge:true), so the old group would come back alongside
// fields of the new one.
// opts.auto: the rollback ring, which is this device's own earlier state.
function _refuseCrossGroupRestore(units, opts) {
    const auto = !!(opts && opts.auto);
    // A group this version cannot read, coming in from a FILE, would land as a
    // tractor that is not one — and GANTI writes every row, so refuse before
    // anything moves. GABUNG goes through addUnits, which skips such rows and
    // names them. The rollback ring is exempt: every entry is a copy of what
    // was live, so refusing it would make rollback impossible for as long as
    // one such unit exists — and a restored one is fenced exactly like a live
    // one (guardUnitFields, Periksa Data → Tetapkan kelompok).
    const unreadable = auto ? [] : (units || []).filter(hasUnreadableGroup);
    if (unreadable.length) {
        const kinds = [...new Set(unreadable.map(u => String(u.unitGroup)))].slice(0, 3)
            .map(v => `"${v}"`).join(', ');
        showToast(`Restore cancelled: ${unreadable.length} unit(s) in the backup have an unknown group (${kinds}). `
            + `Change the value in the file to "tractor" or "heavy", or choose MERGE — those units will be skipped.`, 'error');
        return true;
    }
    // Only two READABLE groups can conflict. A side whose group is unreadable
    // is not a group to protect: restoring over it (or back to it) changes
    // nothing the firewall does not already fence.
    const live = new Map(globalData.map(u => [u.id, u]));
    const conflicts = (units || []).filter(u => u && u.id && live.has(u.id)
        && !hasUnreadableGroup(u) && !hasUnreadableGroup(live.get(u.id))
        && unitGroupOf(live.get(u.id)) !== unitGroupOf(u));
    if (!conflicts.length) return false;
    showToast(`Restore cancelled: ${conflicts.length} unit(s) in the backup have a different group from the current data (same id). `
        + (auto ? 'Delete those units first, or restore from a backup file.' : 'Delete those units first, or choose MERGE.'), 'error');
    return true;
}

function restoreAutoBackup(index) {
    if (!isOwner || !isOwner()) return;
    if (!canWriteUnits('restore cadangan otomatis')) return;
    const ring = readAutoBackups();
    const entry = ring[index];
    if (!entry || !Array.isArray(entry.units)) { showToast('That backup cannot be read', 'error'); return; }

    if (_refuseCrossGroupRestore(entry.units, { auto: true })) return;
    const when = entry.at ? new Date(entry.at).toLocaleString('en-GB') : 'unknown time';
    if (!confirm(`Restore ${entry.units.length} unit(s) to their state at ${when}?\n\n`
        + `The ${globalData.length} current unit(s) will be replaced. Other data (damage, licenses, team, inventory) is not changed.`)) return;

    const previousIds = globalData.map(u => u.id);
    globalData = entry.units.map(u => ({ ...u, id: u.id || generateId(), unitGroup: storedUnitGroup(u) }));
    const keptIds = new Set(globalData.map(u => u.id));
    saveToStorage(globalData);
    cloudDeleteUnits(previousIds.filter(id => !keptIds.has(id)));
    cloudPushUnits(globalData);
    logEvent({ action: 'restore', unitName: '-', after: `${globalData.length} unit(s) restored from automatic backup (${when})` });
    closeAutoBackups();
    renderEditTable();
    filteredData = scopeDashUnits();
    updateDashboard(filteredData);
    showToast(`${globalData.length} unit(s) restored to their state at ${when}`, 'success');
}

function closeRestoreReport() {
    const m = document.getElementById('restoreReportModal');
    if (m) m.classList.remove('open');
}

function closeImportReport() {
    document.getElementById('importReportModal').classList.remove('open');
}

// ---- Edit Table ----
// Compute the rows shown in the Edit Units table — honors the search box,
// status/site filters and the active sort. Shared by renderEditTable() and
// the Export CSV button so both stay in sync.
// ---- Units per implement / work tool ----
// Agricultural units carry an implement, heavy units a work tool (Alat
// Kerja). The summary counts the open tab's units by that field, under the
// status and site filters but not the search box, and a row of it filters
// the table. Spellings that differ only in case or spacing count together.
//
// An implement reads "Type — Brand" (implementOptionLabel), so the summary
// counts per TYPE and lists the brands under each one: "Bed Ripper 2 —
// Gessner 1 · ISJ 1". Clicking the type filters every unit of that type,
// clicking a brand only that brand's. Work tools have no brand.
let editToolFilter = '';           // '' = all, TOOL_NONE = none set, typeKey, or typeKey + TOOL_SEP + brandKey
const TOOL_NONE = '__none__';
const TOOL_SEP = '\u0001';
let _toolSummaryOpen = false;
let editMissingFilter = '';        // a REQUIRED_UNIT_FIELDS key: only units missing it
// Key fields per group: what a unit needs for the summaries, the per-company
// split and the inspection list to be right.
const REQUIRED_UNIT_FIELDS = {
    tractor: ['model', 'implement', 'site', 'yearReceived'],
    heavy:   ['brand', 'model', 'machineType', 'assetCode', 'workTool', 'site', 'yearReceived']
};
const REQUIRED_FIELD_LABEL = {
    brand: 'brand', model: 'model', implement: 'implement', site: 'site', yearReceived: 'year received',
    machineType: 'machine type', assetCode: 'asset no.', workTool: 'work tool'
};

function toolFieldOf(g) { return g === 'heavy' ? 'workTool' : 'implement'; }
const _toolNorm = v => String(v || '').trim().replace(/\s+/g, ' ');

const _splitTool = raw => raw.split(/\s+[—–]\s+|\s+-\s+/).map(_toolNorm).filter(Boolean);

// How "brand-like" each name is: + each time it is the brand half of a
// unit's "Type — Brand", − each time it is the type half, and decisively so
// when the Implements database says. Used to recognise an old "Brand — Type"
// value written the other way round ("ISS — Final Cultivator").
function _knownImplementBrands() {
    const score = new Map();
    const add = (name, n) => { const k = _toolNorm(name).toLowerCase(); if (k) score.set(k, (score.get(k) || 0) + n); };
    globalImplements.forEach(i => { add(i.brand, 1000); add(i.equipmentType, -1000); });
    // Each distinct spelling counts once, so ten units sharing one reversed
    // value do not outvote the rest of the fleet.
    const pairs = new Set();
    new Set(globalData.map(u => _toolNorm(u && u.implement).toLowerCase())).forEach(raw => {
        const parts = _splitTool(raw);
        if (parts.length === 2) { add(parts[0], -1); add(parts[1], 1); pairs.add(parts[0] + '|' + parts[1]); }
    });
    score.pairs = pairs;
    return score;
}

// { type, brand } of one unit's implement / work tool. Prefers the
// Implements record the text refers to; otherwise splits "Type — Brand".
function toolPartsOf(u, g, brands) {
    const raw = _toolNorm(u && u[toolFieldOf(g)]);
    if (!raw) return { type: '', brand: '' };
    if (g === 'heavy') return { type: raw, brand: '' };
    const imp = matchImplementForUnit(raw);
    if (imp && _toolNorm(imp.equipmentType)) return { type: _toolNorm(imp.equipmentType), brand: _toolNorm(imp.brand) };
    const parts = _splitTool(raw);
    if (parts.length < 2) return { type: raw, brand: '' };
    let [type, brand] = [parts[0], parts.slice(1).join(' — ')];
    const known = brands || _knownImplementBrands();
    // Judged on the OTHER spellings only: "A — B" and "B — A" vote for
    // opposite answers about this very pair, so both are left out.
    const a = type.toLowerCase(), b = brand.toLowerCase();
    const pairs = known.pairs || new Set();
    const ab = pairs.has(a + '|' + b) ? 1 : 0, ba = pairs.has(b + '|' + a) ? 1 : 0;
    const scType = (known.get(a) || 0) + ab - ba;
    const scBrand = (known.get(b) || 0) - ab + ba;
    if (scType > 0 && scType > scBrand) [type, brand] = [brand, type];
    return { type, brand };
}

function toolKeyOf(u, g, brands) {
    const t = toolPartsOf(u, g, brands).type.toLowerCase();
    return t || TOOL_NONE;
}
function _toolFullKey(u, g, brands) {
    const p = toolPartsOf(u, g, brands);
    if (!p.type) return TOOL_NONE;
    return p.type.toLowerCase() + TOOL_SEP + p.brand.toLowerCase();
}
// Does unit u pass the summary filter?
function toolFilterMatch(u, g, filter, brands) {
    if (!filter) return true;
    return filter.includes(TOOL_SEP) ? _toolFullKey(u, g, brands) === filter : toolKeyOf(u, g, brands) === filter;
}

// Most common spelling wins as the label.
function _pickLabel(spellings) {
    return [...spellings.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))[0][0];
}

function toolSummaryRows(g) {
    const statusVal = document.getElementById('editStatusFilter')?.value || '';
    const siteVal = document.getElementById('editSiteFilter')?.value || '';
    const units = unitsOfGroup(globalData, g)
        .filter(d => (!statusVal || d.status === statusVal) && (!siteVal || d.site === siteVal));
    const known = _knownImplementBrands();
    const map = new Map();
    units.forEach(u => {
        const p = toolPartsOf(u, g, known);
        const k = p.type ? p.type.toLowerCase() : TOOL_NONE;
        const cur = map.get(k) || { key: k, spell: new Map(), count: 0, brands: new Map() };
        cur.count++;
        if (p.type) {
            cur.spell.set(p.type, (cur.spell.get(p.type) || 0) + 1);
            const bk = p.brand.toLowerCase();
            const b = cur.brands.get(bk) || { key: k + TOOL_SEP + bk, spell: new Map(), count: 0, none: !p.brand };
            b.count++;
            if (p.brand) b.spell.set(p.brand, (b.spell.get(p.brand) || 0) + 1);
            cur.brands.set(bk, b);
        }
        map.set(k, cur);
    });
    const rows = [...map.values()].map(r => ({
        key: r.key, count: r.count,
        label: r.key === TOOL_NONE ? '' : _pickLabel(r.spell),
        brands: [...r.brands.values()].map(b => ({ key: b.key, count: b.count, none: b.none, label: b.none ? '' : _pickLabel(b.spell) }))
            .sort((a, b) => a.none - b.none || b.count - a.count || a.label.localeCompare(b.label))
    })).sort((a, b) =>
        (a.key === TOOL_NONE) - (b.key === TOOL_NONE) || b.count - a.count || a.label.localeCompare(b.label));
    return { rows, total: units.length };
}

function renderToolSummary() {
    const box = document.getElementById('toolSummary');
    if (!box) return;
    const g = effectiveEditGroup();
    const { rows, total } = toolSummaryRows(g);
    if (!total) { box.style.display = 'none'; box.innerHTML = ''; return; }
    const nounEn = g === 'heavy' ? 'Work Tool' : 'Implement';
    const named = rows.filter(r => r.key !== TOOL_NONE);
    const none = rows.filter(r => r.key === TOOL_NONE);
    const withTool = named.reduce((n, r) => n + r.count, 0);
    const kinds = named.length;
    const brandCount = new Set(named.flatMap(r => r.brands.filter(b => !b.none).map(b => b.label.toLowerCase()))).size;
    const LIMIT = 8;
    // "No …" always shows: units missing the field are the thing to fix.
    const shown = (_toolSummaryOpen || named.length <= LIMIT ? named : named.slice(0, LIMIT)).concat(none);
    const max = Math.max(...rows.map(r => r.count));
    const brandLine = r => {
        // A type nobody gave a brand has nothing to break down.
        if (!r.brands.length || (r.brands.length === 1 && r.brands[0].none)) return '';
        return `<div class="tool-brands">${r.brands.map(b => {
            const on = editToolFilter === b.key;
            return `<button type="button" class="tool-brand${on ? ' is-on' : ''}${b.none ? ' tool-brand--none' : ''}" aria-pressed="${on}"
                title="${on ? 'Click again to show all' : 'Show only these units in the table'}" onclick="setEditToolFilter(${jsArg(b.key)})">${
                escapeHtml(b.none ? 'No brand' : b.label)} <b>${b.count}</b></button>`;
        }).join('')}</div>`;
    };
    box.innerHTML = `
        <div class="tool-summary__head">
            <div class="tool-summary__title"><i class="fas ${g === 'heavy' ? 'fa-screwdriver-wrench' : 'fa-trailer'}"></i>
                Units per ${nounEn}${g === 'heavy' ? '' : ' Type'}</div>
            <div class="tool-summary__meta">${withTool} of ${total} units have ${nounEn === 'Implement' ? 'an implement' : 'a work tool'} · ${kinds} ${kinds === 1 ? 'type' : 'types'}${
                brandCount ? ` · ${brandCount} ${brandCount === 1 ? 'brand' : 'brands'}` : ''}
                ${editToolFilter ? `<button type="button" class="btn btn-secondary btn-sm" onclick="setEditToolFilter('')">
                    <i class="fas fa-filter-circle-xmark"></i> Show all</button>` : ''}</div>
        </div>
        <div class="tool-summary__list">
            ${shown.map(r => {
                const pct = Math.round(r.count / total * 100);
                const on = editToolFilter === r.key;
                const name = r.key === TOOL_NONE ? `No ${nounEn.toLowerCase()}` : r.label;
                return `<div class="tool-item">
                    <button type="button" class="tool-row${on ? ' is-on' : ''}${r.key === TOOL_NONE ? ' tool-row--none' : ''}"
                        aria-pressed="${on}" title="${on ? 'Click again to show all' : 'Show only these units in the table'}"
                        onclick="setEditToolFilter(${jsArg(r.key)})">
                    <span class="tool-row__name">${escapeHtml(name)}</span>
                    <span class="tool-row__bar"><span style="width:${Math.max(3, Math.round(r.count / max * 100))}%"></span></span>
                    <span class="tool-row__count">${r.count}<small>${pct}%</small></span>
                </button>${brandLine(r)}</div>`;
            }).join('')}
        </div>
        ${named.length > LIMIT ? `<button type="button" class="tool-summary__more" onclick="toggleToolSummary()">
            ${_toolSummaryOpen ? 'Show less' : `+${named.length - LIMIT} more types`}</button>` : ''}`;
    box.style.display = '';
}

function setEditToolFilter(key) {
    editToolFilter = editToolFilter === key ? '' : (key || '');
    renderEditTable();
}

function toggleToolSummary() {
    _toolSummaryOpen = !_toolSummaryOpen;
    renderToolSummary();
}

function getEditTableRows() {
    const query = (document.getElementById('editSearch')?.value || '').toLowerCase().trim();
    const statusVal = (document.getElementById('editStatusFilter')?.value || '');
    const siteVal = (document.getElementById('editSiteFilter')?.value || '');

    const g = effectiveEditGroup();
    let rows = unitsOfGroup(globalData, g);
    if (query) rows = rows.filter(d => (g === 'heavy'
        ? `${d.name} ${d.brand || ''} ${d.model} ${d.sn} ${d.machineType || ''} ${d.assetCode || ''} ${d.workTool || ''} ${d.site}`
        : `${d.name} ${d.model} ${d.sn} ${d.implement || ''} ${unitImplementGroup(d)} ${d.site}`).toLowerCase().includes(query));
    if (statusVal) rows = rows.filter(d => d.status === statusVal);
    if (siteVal) rows = rows.filter(d => d.site === siteVal);
    if (editMissingFilter === MISSING_ANY) {
        const fields = REQUIRED_UNIT_FIELDS[g] || [];
        rows = rows.filter(d => fields.some(f => isFieldMissing(d, f)));
    } else if (editMissingFilter) rows = rows.filter(d => isFieldMissing(d, editMissingFilter));
    if (editQuickFilter && !(editQuickFilter === 'license' && !groupDef(g).hasLicences)) {
        rows = rows.filter(d => quickFilterMatch(d, editQuickFilter));
    }
    if (editToolFilter) {
        const known = _knownImplementBrands();
        rows = rows.filter(d => toolFilterMatch(d, g, editToolFilter, known));
    }

    if (editSortState.key && editSortState.key !== 'no') {
        const k = editSortState.key;
        rows.sort((a, b) => {
            const va = String(_resolveSortValue(a, k) ?? "").toLowerCase(), vb = String(_resolveSortValue(b, k) ?? "").toLowerCase();
            if (va < vb) return editSortState.asc ? -1 : 1;
            if (va > vb) return editSortState.asc ? 1 : -1;
            return 0;
        });
    }
    return rows;
}

function toggleCompactMode() {
    const table = document.getElementById('editTable');
    if (!table) return;
    const isCompact = table.classList.toggle('compact');
    localStorage.setItem('editTableCompact', isCompact ? '1' : '');
    const icon = document.querySelector('#compactToggle i');
    if (icon) {
        icon.className = isCompact ? 'fas fa-expand' : 'fas fa-compress';
    }
}

// ---- Edit Units: one table per group ----
// The tractor header is captured from the static markup at startup and put
// back verbatim; only the heavy tab gets a header built here.
const EDIT_COLSPAN = { tractor: 21, heavy: 20 };
function sortTh(key, label, fn) {
    return `<th tabindex="0" role="button" onclick="${fn}('${key}')">${label} <span class="sort-icon"><i class="fas fa-sort"></i></span></th>`;
}
function heavyEditHead() {
    const s = (k, l) => sortTh(k, l, 'sortEditTable');
    return `<tr>
        <th class="col-check"><input type="checkbox" id="selectAll" aria-label="Select all units" onchange="toggleSelectAll()"></th>
        ${s('no', 'No')}${s('name', 'Nickname')}${s('brand', 'Brand')}${s('model', 'Model')}${s('sn', 'Serial Number')}
        ${s('machineType', 'Machine Type')}${s('assetCode', 'Asset No.')}${s('workTool', 'Work Tool')}${s('status', 'Status')}
        ${UNIT_GROUPS.heavy.components.map(c => s(c.key, c.label)).join('')}
        ${s('site', 'Site')}${s('yearReceived', 'Year Received')}${s('userCategory', 'User Category')}
        <th>Remarks</th><th>Attachments</th><th class="col-actions">Actions</th>
    </tr>`;
}
// ---- Column views (2.10.4) ----
// About twenty columns do not fit a laptop screen, and dragging the table
// sideways to reach the licences was the daily annoyance. Each view shows
// the columns for one question; "All" is the old wide table. Columns are
// hidden by position (CSS), so rows, sorting and inline edits are untouched.
// Positions count from 1, the checkbox column included.
const UNIT_COL_VIEWS = {
    tractor: [
        { key: 'overview',   label: 'Overview',   show: [1, 2, 3, 4, 5, 6, 7, 12, 14, 21] },
        { key: 'components', label: 'Components', show: [1, 2, 3, 7, 8, 9, 10, 11, 12, 21] },
        { key: 'licenses',   label: 'Licenses',   show: [1, 2, 3, 7, 12, 15, 16, 17, 18, 21] },
        { key: 'all',        label: 'All',        show: null }
    ],
    heavy: [
        { key: 'overview',   label: 'Overview',   show: [1, 2, 3, 4, 6, 7, 10, 15, 20] },
        { key: 'components', label: 'Components', show: [1, 2, 3, 10, 11, 12, 13, 14, 15, 20] },
        { key: 'all',        label: 'All',        show: null }
    ]
};
function unitColView(group) {
    const views = UNIT_COL_VIEWS[group] || UNIT_COL_VIEWS.tractor;
    let k = '';
    try { k = localStorage.getItem('unitsColView') || ''; } catch (_) {}
    return views.find(v => v.key === k) || views[0];
}
function setUnitColView(key) {
    try { localStorage.setItem('unitsColView', key); } catch (_) {}
    applyUnitColView();
}
function applyUnitColView() {
    const g = effectiveEditGroup();
    const views = UNIT_COL_VIEWS[g] || UNIT_COL_VIEWS.tractor;
    const cur = unitColView(g);
    const seg = document.getElementById('unitsColView');
    if (seg) seg.innerHTML = views.map(v => `<button type="button" class="units-colview__btn" aria-pressed="${v.key === cur.key}"
        onclick="setUnitColView(${jsArg(v.key)})">${escapeHtml(v.label)}</button>`).join('');
    let st = document.getElementById('unitsColViewStyle');
    if (!st) { st = document.createElement('style'); st.id = 'unitsColViewStyle'; document.head.appendChild(st); }
    const total = EDIT_COLSPAN[g] || 21;
    const hide = cur.show ? Array.from({ length: total }, (_, i) => i + 1).filter(n => !cur.show.includes(n)) : [];
    // Only where the table is a table: on a phone rows are stacked cards
    // (max-width 700px) and every field stays.
    st.textContent = hide.length
        ? `@media (min-width: 701px) { ${hide.map(n => `#editTable > thead > tr > :nth-child(${n}), #editTable > tbody > tr > td:nth-child(${n}):not([colspan])`).join(',\n')} { display: none !important; } }`
        : '';
    const t = document.getElementById('editTable');
    if (t) t.dataset.colView = cur.key;
    // The card follows the view: see style.css "one scroll" (2.10.6).
    const card = t && t.closest('.units-table-card');
    if (card) card.dataset.colView = cur.key;
}

function renderEditHead() {
    const g = effectiveEditGroup();
    const head = document.querySelector('#editTable thead');
    if (head && _editHeadGroup !== g) {
        head.innerHTML = g === 'heavy' ? heavyEditHead() : EDIT_HEADS.tractor;
        _editHeadGroup = g;
    }
    markSortedHeader('#editTable thead', editSortState.key, editSortState.asc);
    applyUnitColView();
}

// The group is picked in the sidebar (Agricultural / Heavy Equipment) or in
// the page head's switch, and the page says which one it is showing.
function renderEditGroupTabs() {
    const g = effectiveEditGroup();
    const title = document.getElementById('editTableTitle');
    if (title) title.textContent = `Unit Database — ${groupDef(g).label}`;
    const hint = document.getElementById('importHint');
    if (hint) {
        if (!hint.dataset.tractor) hint.dataset.tractor = hint.innerHTML;
        hint.innerHTML = g === 'heavy'
            ? `New units go into ${escapeHtml(UNIT_GROUPS.heavy.label)} unless the "Unit Group" column says otherwise. Duplicate serial numbers are skipped.`
            : hint.dataset.tractor;
    }
    syncUnitsHead();
}

// ---- Units page head (design F) ----
// "24 agricultural units across 3 sites", counted from the group on screen.
// The group switch is only for accounts that may see both groups: a limited
// account is never offered the other one.
const UNITS_NOUN = { tractor: 'agricultural', heavy: 'heavy equipment' };
function syncUnitsHead() {
    const g = effectiveEditGroup();
    const sub = document.getElementById('unitsHeadSub');
    if (sub) {
        const units = unitsOfGroup(globalData, g);
        const sites = new Set(units.map(u => _toolNorm(u.site)).filter(Boolean)).size;
        const n = units.length;
        sub.textContent = !n ? `No ${UNITS_NOUN[g]} units yet`
            : `${n} ${UNITS_NOUN[g]} unit${n === 1 ? '' : 's'}`
              + (sites ? ` ${sites === 1 ? 'at' : 'across'} ${sites} site${sites === 1 ? '' : 's'}` : '');
    }
    const seg = document.getElementById('unitsGroupSeg');
    if (seg) {
        seg.hidden = isUnitScoped();
        seg.querySelectorAll('[data-units-group]').forEach(b =>
            b.setAttribute('aria-pressed', String(b.dataset.unitsGroup === g)));
    }
}

// ---- Units: missing key details ----
// One line above the table when units of the group lack a key field
// (REQUIRED_UNIT_FIELDS). "Show them" uses the missing-field filter: the one
// field when only one is short, otherwise any of them (MISSING_ANY).
const MISSING_ANY = '*';
function _missingTarget(g) {
    const units = unitsOfGroup(globalData, g);
    const per = (REQUIRED_UNIT_FIELDS[g] || []).map(f => ({ f, n: units.filter(u => isFieldMissing(u, f)).length }))
        .filter(m => m.n).sort((a, b) => b.n - a.n);
    const unitsShort = units.filter(u => per.some(m => isFieldMissing(u, m.f))).length;
    return { per, unitsShort, target: per.length === 1 ? per[0].f : MISSING_ANY };
}
function renderUnitsMissingBanner() {
    const box = document.getElementById('unitsMissingBanner');
    if (!box) return;
    const { per, unitsShort, target } = _missingTarget(effectiveEditGroup());
    if (!unitsShort) { box.hidden = true; return; }
    const list = per.map(m => `${m.n} ${m.n === 1 ? 'has' : 'have'} no ${escapeHtml(REQUIRED_FIELD_LABEL[m.f])}`).join(', ');
    document.getElementById('unitsMissingText').innerHTML =
        `<strong>${unitsShort} unit${unitsShort === 1 ? ' is' : 's are'} missing key details</strong> — ${list}.`;
    const on = editMissingFilter === target;
    const link = document.getElementById('unitsMissingShow');
    link.textContent = on ? 'Show all units' : 'Show them';
    link.setAttribute('aria-pressed', String(on));
    box.hidden = false;
}
function toggleMissingUnits() {
    const { target } = _missingTarget(effectiveEditGroup());
    setEditMissingFilter(editMissingFilter === target ? '' : target, true);
}

// ---- Units: quick filters ----
// All · Breakdown · Faulty part · License due, each with its count among the
// group's units at the chosen site. Breakdown is the Status filter's own
// "Breakdown"; Faulty part (a component not Good, as the dashboard counts
// issues) and License due (a GPS or display licence expired or within 30
// days, as the table's red and amber badges say) are editQuickFilter. One
// chip at a time. "All" is lit only while nothing narrows the list (search
// and site aside), and clears the status, part, licence, implement and
// missing-field filters.
let editQuickFilter = '';          // '' | 'faulty' | 'license'
function unitHasFaultyPart(u) {
    return groupDef(unitGroupOf(u)).components.some(c => !compOk(u[c.key]));
}
function unitLicenseDue(u) {
    if (isHeavy(u)) return false;
    return ['gps', 'display'].some(kind => {
        const s = getExpiryStatus(licenseExpiryEnd(u, kind));
        return (s.kind === 'expired' || s.kind === 'soon') && !effectiveLicense(u, kind).downgraded;
    });
}
function quickFilterMatch(u, key) {
    return key === 'faulty' ? unitHasFaultyPart(u) : key === 'license' ? unitLicenseDue(u) : true;
}
function renderUnitsQuickFilters() {
    const box = document.getElementById('unitsQuick');
    if (!box) return;
    const g = effectiveEditGroup();
    const siteVal = document.getElementById('editSiteFilter')?.value || '';
    const statusVal = document.getElementById('editStatusFilter')?.value || '';
    const units = unitsOfGroup(globalData, g).filter(d => !siteVal || d.site === siteVal);
    if (editQuickFilter === 'license' && !groupDef(g).hasLicences) editQuickFilter = '';
    const chips = [
        { key: 'all', label: 'All', n: units.length, on: !statusVal && !editQuickFilter && !editToolFilter && !editMissingFilter },
        { key: 'breakdown', label: 'Breakdown', n: units.filter(u => u.status === 'Breakdown').length, on: statusVal === 'Breakdown' },
        { key: 'faulty', label: 'Faulty part', n: units.filter(unitHasFaultyPart).length, on: editQuickFilter === 'faulty' }
    ];
    if (groupDef(g).hasLicences) chips.push({ key: 'license', label: 'License due', n: units.filter(unitLicenseDue).length, on: editQuickFilter === 'license' });
    // The chips are redrawn by the click they handle: keep keyboard focus on
    // the one that was pressed.
    const had = document.activeElement && document.activeElement.closest && document.activeElement.closest('#unitsQuick [data-key]');
    box.innerHTML = chips.map(c => `<button type="button" class="units-chip${c.on ? ' is-on' : ''}" data-key="${c.key}" aria-pressed="${c.on}"
        ${!c.n && !c.on && c.key !== 'all' ? 'disabled' : ''} onclick="setUnitsQuickFilter('${c.key}')">${c.label} · ${c.n}</button>`).join('');
    if (had) box.querySelector(`[data-key="${had.dataset.key}"]:not(:disabled)`)?.focus();
}
function setUnitsQuickFilter(key) {
    const sf = document.getElementById('editStatusFilter');
    if (key === 'all') {
        editQuickFilter = ''; editToolFilter = ''; editMissingFilter = '';
        if (sf) sf.value = '';
    } else if (key === 'breakdown') {
        editQuickFilter = '';
        if (sf) sf.value = sf.value === 'Breakdown' ? '' : 'Breakdown';
    } else {
        editQuickFilter = editQuickFilter === key ? '' : key;
        if (sf) sf.value = '';
    }
    renderEditTable();
}

// ---- Units: the More menu (Import CSV, Backup, Restore, Auto Backups) ----
// A disclosure button and a short list of buttons: arrow keys move through
// it, Escape or a tap outside closes it, and an item closes it as it runs.
function _unitsMoreItems() {
    return [...document.querySelectorAll('#unitsMoreMenu > button')].filter(b => b.offsetParent !== null && !b.disabled);
}
function toggleUnitsMore(open) {
    const menu = document.getElementById('unitsMoreMenu');
    const btn = document.getElementById('unitsMoreBtn');
    if (!menu || !btn) return;
    const show = open === undefined ? menu.hidden : !!open;
    if (show === !menu.hidden) return;
    menu.hidden = !show;
    btn.setAttribute('aria-expanded', String(show));
    if (show) { const first = _unitsMoreItems()[0]; if (first) first.focus(); }
}
document.addEventListener('keydown', e => {
    const more = e.target && e.target.closest && e.target.closest('#unitsMore');
    if (!more) return;
    const menu = document.getElementById('unitsMoreMenu');
    const btn = document.getElementById('unitsMoreBtn');
    if (e.key === 'Escape' && !menu.hidden) {
        // Only the menu: the page-wide Escape (a later listener on document)
        // closes the top dialog.
        e.stopImmediatePropagation();
        toggleUnitsMore(false);
        btn.focus();
        return;
    }
    if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(e.key)) return;
    e.preventDefault();
    if (menu.hidden) { toggleUnitsMore(true); return; }
    const items = _unitsMoreItems();
    if (!items.length) return;
    const i = items.indexOf(document.activeElement);
    const next = e.key === 'Home' ? 0 : e.key === 'End' ? items.length - 1
        : e.key === 'ArrowDown' ? (i + 1) % items.length : (i <= 0 ? items.length - 1 : i - 1);
    items[next].focus();
});
document.addEventListener('pointerdown', e => {
    const menu = document.getElementById('unitsMoreMenu');
    if (menu && !menu.hidden && !(e.target.closest && e.target.closest('#unitsMore'))) toggleUnitsMore(false);
});
document.addEventListener('focusout', e => {
    if (!(e.target.closest && e.target.closest('#unitsMore'))) return;
    // Tabbing out of the menu closes it; moving between its items does not.
    if (!(e.relatedTarget && e.relatedTarget.closest && e.relatedTarget.closest('#unitsMore'))) {
        const menu = document.getElementById('unitsMoreMenu');
        if (menu && !menu.hidden && e.relatedTarget) toggleUnitsMore(false);
    }
});
document.addEventListener('click', e => {
    const item = e.target.closest && e.target.closest('#unitsMoreMenu > button');
    if (!item) return;
    // The item's own onclick has run by now (it is on the button itself).
    // Import CSV hands focus to the upload area it just opened.
    toggleUnitsMore(false);
    const drop = document.getElementById('editDropZone');
    if (/toggleImportPanel/.test(item.getAttribute('onclick') || '') && document.getElementById('importPanel')?.classList.contains('open')) drop?.focus();
    else if (!document.querySelector('.modal-overlay.open')) document.getElementById('unitsMoreBtn')?.focus({ preventScroll: true });
});
// The upload area is a button to the keyboard too.
document.addEventListener('keydown', e => {
    if (e.target && e.target.id === 'editDropZone' && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); e.target.click(); }
});

// ---- Units: Good / Breakdown in colour ----
// The rows' markup is fixed (the golden tests compare it byte for byte), so
// the status and part cells are coloured without touching it: the CSS Custom
// Highlight API paints ranges over their text, styled by ::highlight(units-
// good / units-bad) in f-theme/units.css. Repainted whenever the rows change
// or a cell is typed into. A browser without the API shows plain text.
const UNIT_STATE_FIELDS = new Set(['status', ...COMPONENT_KEYS, ...HEAVY_COMPONENT_KEYS]);
function paintUnitStates() {
    if (!(window.CSS && CSS.highlights && typeof Highlight === 'function')) return;
    const good = new Highlight(), bad = new Highlight();
    document.querySelectorAll('#editBody .inline-edit[data-field]').forEach(el => {
        if (!UNIT_STATE_FIELDS.has(el.dataset.field) || !clean(el.textContent)) return;
        const r = document.createRange();
        r.selectNodeContents(el);
        (isGood(el.textContent) ? good : bad).add(r);
    });
    CSS.highlights.set('units-good', good);
    CSS.highlights.set('units-bad', bad);
}
(() => {
    const body = document.getElementById('editBody');
    if (!body || typeof MutationObserver !== 'function') return;
    new MutationObserver(paintUnitStates).observe(body, { subtree: true, childList: true, characterData: true });
})();

// ---- Units: data completeness and units per implement, folded ----
// Both cards filter the table but are not what the page is read for, so they
// sit behind one line ("Data 96% complete · 5 implement types") until
// opened. The choice is remembered on this device; a filter set from either
// card (or from the Decision inbox) opens it, so what narrows the table is
// always on screen.
function unitsInsightsOpen() {
    if (editToolFilter || (editMissingFilter && editMissingFilter !== MISSING_ANY)) return true;
    try { return localStorage.getItem('unitsInsightsOpen') === '1'; } catch (_) { return false; }
}
function syncUnitsInsights() {
    const btn = document.getElementById('unitsInsightsBtn');
    const body = document.getElementById('unitsInsightsBody');
    if (!btn || !body) return;
    const dq = document.getElementById('dataQuality');
    const ts = document.getElementById('toolSummary');
    const hasDq = dq && dq.style.display !== 'none';
    const hasTs = ts && ts.style.display !== 'none';
    document.getElementById('unitsInsights').hidden = !hasDq && !hasTs;
    const g = effectiveEditGroup();
    const parts = [];
    const pct = hasDq && dq.querySelector('.dq__pct');
    if (pct) parts.push(`Data ${pct.textContent} complete`);
    if (hasTs) {
        const kinds = toolSummaryRows(g).rows.filter(r => r.key !== TOOL_NONE).length;
        parts.push(`${kinds} ${g === 'heavy' ? 'work tool' : 'implement'} type${kinds === 1 ? '' : 's'}`);
    }
    document.getElementById('unitsInsightsMeta').textContent = parts.join(' · ');
    const open = unitsInsightsOpen();
    body.hidden = !open;
    btn.setAttribute('aria-expanded', String(open));
}
function toggleUnitsInsights() {
    const open = document.getElementById('unitsInsightsBody').hidden;
    try { localStorage.setItem('unitsInsightsOpen', open ? '1' : ''); } catch (_) {}
    // Folding it away also drops a filter it was holding, or the table
    // would stay narrowed by something no longer on screen.
    if (!open && (editToolFilter || (editMissingFilter && editMissingFilter !== MISSING_ANY))) {
        editToolFilter = '';
        if (editMissingFilter !== MISSING_ANY) editMissingFilter = '';
        renderEditTable();
        return;
    }
    syncUnitsInsights();
}

// The page head follows the account (its group limit) and the data; a
// change of limit drops the quick filter with the other filters
// (applyRoleGating clears those). The menu closes when the page is left.
let _unitsScopeSeen = null;
document.addEventListener('ot:gating', () => {
    const sc = effectiveUnitScope();
    if (_unitsScopeSeen !== null && sc !== _unitsScopeSeen) editQuickFilter = '';
    _unitsScopeSeen = sc;
    syncUnitsHead();
});
document.addEventListener('ot:data', syncUnitsHead);
document.addEventListener('ot:view', () => toggleUnitsMore(false));

function switchEditUnitsGroup(g, opts) {
    const sc = effectiveUnitScope();
    if (sc === 'tractor' || sc === 'heavy') { g = sc; opts = { ...(opts || {}), persist: false }; }
    if (!UNIT_GROUP_KEYS.includes(g)) return;
    editUnitsGroup = g;
    _editGroupPicked = true;
    if (!opts || opts.persist !== false) writePref('editUnitsGroup', g);
    editSortState = { key: null, asc: true };
    editToolFilter = '';
    editMissingFilter = '';
    editQuickFilter = '';
    ['editSearch', 'editStatusFilter', 'editSiteFilter'].forEach(id => {
        const el = document.getElementById(id); if (el) el.value = '';
    });
    populateEditFilters();
    renderEditTable();
    markActiveNav();
}

function _editRowHeavy(d, i, ce) {
    const remarks = d.remarks || '';
    const remarksShort = remarks.length > 40 ? remarks.slice(0, 40) + '…' : remarks;
    const id = escapeHtml(d.id);
    const cell = (label, field, style) =>
        `<td data-label="${label}"${style ? ` style="${style}"` : ''}><span class="inline-edit" contenteditable="${ce}" data-id="${id}" data-field="${field}" onblur="saveInlineEdit(this)">${escapeHtml(d[field] == null ? '' : d[field])}</span></td>`;
    return `
        <tr>
            <td class="col-check"><input type="checkbox" class="unit-check" data-id="${id}" onchange="updateSelectedCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Nickname"><span class="inline-edit" contenteditable="${ce}" data-id="${id}" data-field="name" onblur="saveInlineEdit(this)">${escapeHtml(d.name == null ? '' : d.name)}</span>${inspectionChipFor(d)}${openDamageChipFor(d)}</td>${cell('Brand', 'brand')}${cell('Model', 'model')}
            <td data-label="SN" style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            ${cell('Machine Type', 'machineType')}${cell('Asset No.', 'assetCode')}${cell('Work Tool', 'workTool')}
            ${cell('Status', 'status')}
            ${UNIT_GROUPS.heavy.components.map(c => cell(c.label, c.key)).join('')}
            ${cell('Site', 'site')}${cell('Year Received', 'yearReceived')}
            <td data-label="User Category">${d.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.userCategory)}</span>` : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="Remarks" style="max-width:180px;font-size:12px;color:var(--text-secondary)" title="${escapeHtml(remarks)}">${escapeHtml(remarksShort) || '<span style="color:var(--text-light)">—</span>'}</td>
            <td class="col-attach" data-label="Attachments">${renderAttachCell(d)}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Profile" onclick="showUnitProfile(${jsArg(d.id)})"><i class="fas fa-eye"></i></button>
                    <button class="btn btn-secondary" title="History" onclick="showHistory(${jsArg(d.id)})"><i class="fas fa-clock-rotate-left"></i></button>
                    <button class="btn btn-secondary" title="Edit" onclick="editUnit(${jsArg(d.id)})"><i class="fas fa-pen"></i></button>
                    <button class="btn btn-secondary" title="Delete" onclick="deleteUnit(${jsArg(d.id)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button>
                </div>
            </td>
        </tr>`;
}

// While someone is typing in a Unit Database cell, the table is NOT rebuilt.
// Rebuilding replaced the focused cell, the browser fired its blur, and the
// half-typed value was saved (or, during a units snapshot, kept only on this
// device under a success toast). The rebuild runs once the cell is left.
let _editRenderPending = false;
let _rebuildingEditTable = false;
function _editCellFocused() {
    const a = document.activeElement;
    return !!(a && a.isContentEditable && a.closest && a.closest('#editBody'));
}
document.addEventListener('focusout', e => {
    if (!_editRenderPending || !(e.target && e.target.closest && e.target.closest('#editBody'))) return;
    // After the cell's own onblur save; and not while focus just moved to the
    // next cell (Tab).
    setTimeout(() => {
        if (_editRenderPending && !_editCellFocused()) { _editRenderPending = false; renderEditTable(); }
    }, 0);
});

function renderEditTable() {
    if (_editCellFocused()) { _editRenderPending = true; return; }
    _openDmgIdx = null;
    // A blur fired by the rebuild itself must not count as an edit.
    _rebuildingEditTable = true;
    try { _renderEditTable(); } finally { _rebuildingEditTable = false; }
}

function _renderEditTable() {
    renderEditHead();
    renderEditGroupTabs();
    renderUnitsMissingBanner();
    renderUnitsQuickFilters();
    renderDataCompleteness();
    renderToolSummary();
    syncUnitsInsights();
    updateEditCount();
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.unit-check').forEach(cb => { cb.checked = false; });
    selectedUnitIds.clear();
    updateSelectedCount();

    const selectAllBox = document.getElementById('selectAll');
    if (selectAllBox) selectAllBox.checked = false;

    const query = (document.getElementById('editSearch')?.value || '').toLowerCase().trim();
    const statusVal = (document.getElementById('editStatusFilter')?.value || '');
    const siteVal = (document.getElementById('editSiteFilter')?.value || '');

    const rows = getEditTableRows();

    const tbody = document.getElementById('editBody');
    const group = effectiveEditGroup();
    const shown = document.getElementById('unitsShownCount');
    if (shown) {
        const all = unitsOfGroup(globalData, group).length;
        shown.textContent = !all ? '' : rows.length === all ? `Showing all ${all}` : `Showing ${rows.length} of ${all}`;
    }
    if (rows.length === 0) {
        const empty = group === 'heavy'
            ? `No ${escapeHtml(UNIT_GROUPS.heavy.label)} units yet. Click <strong>Add unit</strong>, or <strong>Import CSV</strong> from the More menu, to get started.`
            : 'No units yet. Click <strong>Add unit</strong>, or <strong>Import CSV</strong> from the More menu, to get started.';
        tbody.innerHTML = `<tr><td colspan="${EDIT_COLSPAN[group]}" style="text-align:center;padding:24px;color:var(--text-secondary)">${(query || statusVal || siteVal || editToolFilter || editMissingFilter || editQuickFilter) ? 'No units match the filter' : empty}</td></tr>`;
        return;
    }

    const _ceEdit = hasAccess('editUnits', 'edit') ? 'true' : 'false'; // inline editing off for view-only
    if (group === 'heavy') {
        tbody.innerHTML = rows.map((d, i) => _editRowHeavy(d, i, _ceEdit)).join('');
        return;
    }
    tbody.innerHTML = rows.map((d, i) => {
        const remarks = d.remarks || '';
        const remarksShort = remarks.length > 40 ? remarks.slice(0, 40) + '…' : remarks;
        // A cell without data-label is display:none in card mode
        // (style.css). Two here stay unlabelled on purpose: the row number
        // means nothing once rows are stacked as cards, and bulk-select is a
        // desktop action — a checkbox column on a phone mostly produces
        // accidental selections. Everything else must carry a label, or the
        // column silently vanishes on the device the field team actually uses.
        return `
        <tr>
            <td class="col-check"><input type="checkbox" class="unit-check" data-id="${escapeHtml(d.id)}" onchange="updateSelectedCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Nickname"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="name" onblur="saveInlineEdit(this)">${escapeHtml(d.name)}</span></td>
            <td data-label="Model"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="model" onblur="saveInlineEdit(this)">${escapeHtml(d.model)}</span></td>
            <td data-label="SN" style="font-family:monospace;font-size:12px">${escapeHtml(d.sn)}</td>
            <td data-label="Implement"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="implement" onblur="saveInlineEdit(this)">${escapeHtml(d.implement || '')}</span>${(() => {
                const grp = unitImplementGroup(d);
                return grp ? `<span class="unit-impl-group" title="Implement Group">${escapeHtml(grp)}</span>` : '';
            })()}</td>
            <td data-label="Status"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="status" onblur="saveInlineEdit(this)">${escapeHtml(d.status)}</span></td>
            <td data-label="Display"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="display" onblur="saveInlineEdit(this)">${escapeHtml(d.display)}</span></td>
            <td data-label="GPS"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="gps" onblur="saveInlineEdit(this)">${escapeHtml(d.gps)}</span></td>
            <td data-label="Steering"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="steering" onblur="saveInlineEdit(this)">${escapeHtml(d.steering)}</span></td>
            <td data-label="JDLink"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="jdlink" onblur="saveInlineEdit(this)">${escapeHtml(d.jdlink)}</span></td>
            <td data-label="Site"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="site" onblur="saveInlineEdit(this)">${escapeHtml(d.site)}</span></td>
            <td data-label="Year Received"><span class="inline-edit" contenteditable="${_ceEdit}" data-id="${escapeHtml(d.id)}" data-field="yearReceived" onblur="saveInlineEdit(this)">${escapeHtml(d.yearReceived || '')}</span></td>
            <td data-label="User Category">${d.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.userCategory)}</span>` : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="GPS License">${licenseTypeBadge(d, 'gps')}</td>
            <td data-label="GPS Expiry">${licenseBadgeFor(d, 'gps')}</td>
            <td data-label="Display License">${licenseTypeBadge(d, 'display')}</td>
            <td data-label="Display Expiry">${licenseBadgeFor(d, 'display')}</td>
            <td data-label="Remarks" style="max-width:180px;font-size:12px;color:var(--text-secondary)" title="${escapeHtml(remarks)}">${escapeHtml(remarksShort) || '<span style="color:var(--text-light)">—</span>'}</td>
            <td class="col-attach" data-label="Attachments">${renderAttachCell(d)}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Profile" onclick="showUnitProfile(${jsArg(d.id)})"><i class="fas fa-eye"></i></button>
                    <button class="btn btn-secondary" title="History" onclick="showHistory(${jsArg(d.id)})"><i class="fas fa-clock-rotate-left"></i></button>
                    <button class="btn btn-secondary" title="Edit" onclick="editUnit(${jsArg(d.id)})"><i class="fas fa-pen"></i></button>
                    <button class="btn btn-secondary" title="Delete" onclick="deleteUnit(${jsArg(d.id)})"><i class="fas fa-trash" style="color:var(--danger)"></i></button>
                </div>
            </td>
        </tr>`; }).join('');
}

function sortEditTable(key) {
    if (key === 'no') { editSortState.key = null; }
    else if (editSortState.key === key) { editSortState.asc = !editSortState.asc; }
    else { editSortState.key = key; editSortState.asc = true; }
    markSortedHeader('#editTable thead', editSortState.key, editSortState.asc);
    renderEditTable();
}

function populateEditFilters() {
    const pool = unitsOfGroup(globalData, effectiveEditGroup());
    const statuses = [...new Set(pool.map(d => d.status))].filter(Boolean).sort();
    const sites = [...new Set(pool.map(d => d.site))].filter(Boolean).sort();
    const sf = document.getElementById('editStatusFilter');
    const sif = document.getElementById('editSiteFilter');
    if (sf) {
        const cur = sf.value;
        sf.innerHTML = '<option value="">All Status</option>' + statuses.map(s => `<option value="${escapeHtml(s)}">${escapeHtml(s)}</option>`).join('');
        sf.value = cur;
    }
    if (sif) {
        const cur = sif.value;
        sif.innerHTML = '<option value="">All Sites</option>' + sites.map(s => `<option value="${escapeHtml(s)}">${escapeHtml(s)}</option>`).join('');
        sif.value = cur;
    }
}

// ---- Inline Edit ----
// A heavy unit set back to Good by hand (status or a component) while open
// damage records still hold that place in Breakdown. Asked, not refused — the
// unit may really run again — but the records stay open, and Data Check keeps
// listing the unit until they are marked done. changes: [{ unit, fields }].
function confirmGoodWithOpenDamage(changes) {
    const hits = [];
    changes.forEach(({ unit, fields }) => {
        if (!unit || !isHeavy(unit) || !fields) return;
        ['status', ...HEAVY_COMPONENT_KEYS].forEach(f => {
            if (fields[f] === undefined || !isGood(fields[f]) || isGood(unit[f])) return;
            const held = openDamageHolders(unit, f);
            if (held.length) hits.push({ unit, f, held });
        });
    });
    if (!hits.length) return true;
    const units = new Set(hits.map(h => h.unit.id));
    if (units.size === 1) {
        const h = hits[0];
        const all = [...new Map(hits.flatMap(x => x.held).map(d => [d.id, d])).values()];
        const list = all.slice(0, 3).map(d => `${d.damageType}${d.component ? ' / ' + d.component : ''} (${d.date})`).join('; ');
        return confirm(`"${h.unit.name || h.unit.sn}" has ${all.length} open damage record(s): ${list}${all.length > 3 ? '; …' : ''}.\n\n`
            + 'Setting it Good does not close them — mark them done in Damage instead.\n\nSet Good anyway?');
    }
    return confirm(`${units.size} heavy unit(s) still have open damage records holding them in Breakdown.\n\n`
        + 'Setting them Good does not close those records — mark them done in Damage instead.\n\nSet Good anyway?');
}

function saveInlineEdit(el) {
    // A blur caused by redrawing the table, or one that lands while a cloud
    // snapshot is being applied, is not the person finishing an edit.
    if (_rebuildingEditTable || suppressCloudWrites) return;
    if (!hasAccess('editUnits', 'edit')) {
        // Revert the DOM if a view-only user somehow triggered this
        const id = el.dataset.id;
        const field = el.dataset.field;
        const unit = globalData.find(d => d.id === id);
        if (unit) el.textContent = unit[field] || '';
        return;
    }
    const id = el.dataset.id;
    const field = el.dataset.field;
    const newValue = clean(el.textContent);
    const unit = globalData.find(d => d.id === id);

    // Tractor rows keep the strict comparison verbatim — including the writes it
    // makes today to normalise whitespace or a numeric year. For a heavy unit
    // an absent field left empty is not a change: comparing undefined !== ''
    // used to write '' to Firestore and toast "diperbarui" on a mere click.
    const changed = unit && (isHeavy(unit) ? !sameStoredValue(unit[field], newValue) : unit[field] !== newValue);
    // Same reason as editUnit: the firewall would drop the write anyway, but
    // silently, leaving the cell showing a value that was never saved.
    if (changed && hasUnreadableGroup(unit)
        && (TRACTOR_ONLY_FIELDS.includes(field) || HEAVY_ONLY_FIELDS.includes(field))) {
        el.textContent = unit[field] || '';
        showToast(`This unit's group ("${plainText(unit.unitGroup)}") is unknown — set it first via Data Check`, 'warning');
        return;
    }
    if (changed && (field === 'site' || field === 'brand') && !hasUnreadableGroup(unit)) {
        const kind = field === 'brand' ? 'heavyBrand' : 'site';
        const label = field === 'brand' ? 'Brand' : 'Site';
        const r = checkMasterValue(kind, newValue, unit[field]);
        if (!r.ok) {
            el.textContent = unit[field] || '';
            showToast(`${label} "${r.value}" ${masterNotInList(kind)}`, 'warning');
            return;
        }
        if (r.value !== newValue) el.textContent = r.value;
        if (r.value === (unit[field] || '')) return;
        if (updateUnit(id, { [field]: r.value })) showToast(`${label} updated`, 'success');
        return;
    }
    if (changed && field === 'implement') {
        const r = checkImplementValue(newValue, unit.implement);
        if (!r.ok) {
            el.textContent = unit.implement || '';
            showToast(`Implement "${r.value}" ${IMPLEMENT_NOT_IN_LIST}`, 'warning');
            return;
        }
        if (r.value !== newValue) el.textContent = r.value;
        if (r.value === unit.implement) return;
        if (updateUnit(id, { implement: r.value })) showToast('Implement updated', 'success');
        return;
    }
    if (changed) {
        // Intercept status changing TO Breakdown → prompt for reason
        if (field === 'status' && !isGood(newValue) && isGood(unit.status)) {
            _pendingBreakdown = { unitId: id, fields: { status: newValue }, isInline: true, el };
            document.getElementById('breakdownReasonText').value = '';
            document.getElementById('breakdownReasonModal').classList.add('open');
            return;
        }
        if (!confirmGoodWithOpenDamage([{ unit, fields: { [field]: newValue } }])) {
            el.textContent = unit[field] || '';
            return;
        }
        if (updateUnit(id, { [field]: newValue })) {
            showToast(`${COMPONENT_LABELS[field] || UNIT_FIELD_LABELS[field] || field.charAt(0).toUpperCase() + field.slice(1)} updated`, 'success');
        }
    }
}

// ---- Breakdown reason modal ----
function confirmBreakdownReason() {
    const reason = (document.getElementById('breakdownReasonText').value || '').trim();
    if (!reason) {
        showToast('Enter a breakdown reason', 'warning');
        document.getElementById('breakdownReasonText').focus();
        return;
    }
    const p = _pendingBreakdown;
    if (!p) return;
    _pendingBreakdown = null;
    document.getElementById('breakdownReasonModal').classList.remove('open');

    p.fields.breakdownReason = reason;
    if (p.isInline) {
        updateUnit(p.unitId, p.fields);
        showToast('Status updated — breakdown reason recorded', 'success');
    } else {
        _commitSaveUnit(p.unitId, p.fields);
    }
}

function cancelBreakdownReason() {
    const p = _pendingBreakdown;
    _pendingBreakdown = null;
    document.getElementById('breakdownReasonModal').classList.remove('open');
    // Revert inline edit cell if it was an inline change
    if (p && p.isInline && p.el) {
        const unit = globalData.find(d => d.id === p.unitId);
        if (unit) p.el.textContent = unit.status || 'Good';
    }
}

// ---- Breakdown popover (dashboard) ----
function showBreakdownPopover(event, reason) {
    event.stopPropagation();
    const pop = document.getElementById('breakdownPopover');
    pop.textContent = reason;
    pop.style.display = 'block';
    const rect = event.currentTarget.getBoundingClientRect();
    pop.style.top = (rect.bottom + window.scrollY + 8) + 'px';
    pop.style.left = (rect.left + window.scrollX + rect.width / 2) + 'px';

    const dismiss = (e) => {
        if (!pop.contains(e.target)) {
            pop.style.display = 'none';
            document.removeEventListener('click', dismiss);
        }
    };
    setTimeout(() => document.addEventListener('click', dismiss), 0);
}

// ---- Select / Delete ----
function toggleSelectAll() {
    const checked = document.getElementById('selectAll').checked;
    document.querySelectorAll('.unit-check').forEach(cb => { cb.checked = checked; });
    updateSelectedCount();
}

function updateSelectedCount() {
    selectedUnitIds.clear();
    document.querySelectorAll('.unit-check:checked').forEach(cb => selectedUnitIds.add(cb.dataset.id));
    const count = selectedUnitIds.size;
    document.getElementById('selectedCount').textContent = count;
    document.getElementById('btnDeleteSelected').style.display = count > 0 ? '' : 'none';
    const bulk = document.getElementById('btnBulkEdit');
    const bulkCount = document.getElementById('bulkEditCount');
    if (bulkCount) bulkCount.textContent = count;
    if (bulk) bulk.style.display = count > 0 ? '' : 'none';
    // The table card shows its action bar only while rows are ticked.
    document.querySelector('.units-table-card')?.classList.toggle('has-selection', count > 0);
}

// ---- Bulk edit selected units ----
function openBulkEdit() {
    if (!requireEdit('editUnits')) return;
    if (selectedUnitIds.size === 0) return;
    document.getElementById('bulkEditTitle').textContent = `${selectedUnitIds.size} unit(s)`;
    ['bulkChkSite', 'bulkChkStatus', 'bulkChkCategory', 'bulkChkYear', 'bulkChkImplement', 'bulkChkWorkTool', 'bulkChkBrand'].forEach(id => {
        const el = document.getElementById(id); if (el) el.checked = false;
    });
    document.getElementById('bulkSite').value = '';
    document.getElementById('bulkYear').value = '';
    document.getElementById('bulkImplement').value = '';
    const wt = document.getElementById('bulkWorkTool'); if (wt) wt.value = '';
    const br = document.getElementById('bulkBrand'); if (br) br.value = '';
    // The selection is always one tab's rows (renderEditTable clears it), so
    // only that group's own field is offered: Implement for agricultural units,
    // Alat Kerja for heavy equipment.
    const g = effectiveEditGroup();
    document.querySelectorAll('#bulkEditModal [data-group-only]').forEach(el => {
        el.style.display = el.dataset.groupOnly === g ? '' : 'none';
    });
    if (g === 'heavy') populateHeavySuggestionLists();
    // Category options
    const cat = document.getElementById('bulkCategory');
    cat.innerHTML = '<option value="">—</option>' +
        (userCategories || []).map(c => `<option value="${escapeHtml(c.name)}">${escapeHtml(c.name)}</option>`).join('');
    populateImplementUnitList();
    populateMasterDatalists();
    document.getElementById('bulkEditModal').classList.add('open');
}

function closeBulkEdit() {
    document.getElementById('bulkEditModal').classList.remove('open');
}

function applyBulkEdit() {
    if (!requireEdit('editUnits')) return;
    const ids = [...selectedUnitIds];
    if (ids.length === 0) { closeBulkEdit(); return; }

    const fields = {};
    if (document.getElementById('bulkChkSite').checked)     fields.site = document.getElementById('bulkSite').value.trim();
    if (document.getElementById('bulkChkStatus').checked)   fields.status = document.getElementById('bulkStatus').value;
    if (document.getElementById('bulkChkCategory').checked) fields.userCategory = document.getElementById('bulkCategory').value;
    if (document.getElementById('bulkChkYear').checked)     fields.yearReceived = document.getElementById('bulkYear').value.trim();
    const bg = effectiveEditGroup();
    if (bg !== 'heavy' && document.getElementById('bulkChkImplement').checked) fields.implement = document.getElementById('bulkImplement').value.trim();
    if (bg === 'heavy' && document.getElementById('bulkChkWorkTool')?.checked) fields.workTool = document.getElementById('bulkWorkTool').value.trim();
    if (bg === 'heavy' && document.getElementById('bulkChkBrand')?.checked) fields.brand = document.getElementById('bulkBrand').value.trim();

    if (Object.keys(fields).length === 0) { showToast('Tick at least one field to change', 'warning'); return; }
    if (fields.site) {
        const r = checkMasterValue('site', fields.site, null);
        if (!r.ok) { showToast(`Site "${r.value}" ${masterNotInList('site')}`, 'warning'); return; }
        fields.site = r.value;
    }
    if (fields.brand) {
        const r = checkMasterValue('heavyBrand', fields.brand, null);
        if (!r.ok) { showToast(`Brand "${r.value}" ${masterNotInList('heavyBrand')}`, 'warning'); return; }
        fields.brand = r.value;
    }
    if (fields.implement) {
        const r = checkImplementValue(fields.implement, null);
        if (!r.ok) { showToast(`Implement "${r.value}" ${IMPLEMENT_NOT_IN_LIST}`, 'warning'); return; }
        fields.implement = r.value;
    }

    // A ticked box with an empty input clears that field on every selected unit
    // and there is no undo, so make the destructive part explicit rather than
    // hiding it behind the generic confirm.
    const labels = { site: 'Site', status: 'Status', userCategory: 'User Category',
                     yearReceived: 'Year Received', implement: 'Implement', workTool: 'Work Tool', brand: 'Brand' };
    const cleared = Object.keys(fields).filter(k => fields[k] === '');
    if (cleared.length) {
        const names = cleared.map(k => labels[k] || k).join(', ');
        if (!confirm(`The following fields will be CLEARED on ${ids.length} unit(s): ${names}.\n\n` +
                     `This cannot be undone. Continue?`)) return;
    }
    if (!confirm(`Apply changes to ${ids.length} unit(s)?`)) return;
    if (fields.status !== undefined && !confirmGoodWithOpenDamage(ids.map(id => ({ unit: globalData.find(u => u.id === id), fields })))) return;

    let n = 0;
    ids.forEach(id => {
        const unit = globalData.find(u => u.id === id);
        const perUnit = { ...fields };
        // Only stamp a placeholder reason on units that were actually running;
        // never overwrite an existing diagnosis on a unit already broken down.
        if (perUnit.status === 'Breakdown') {
            if (unit && !isGood(unit.status) && unit.breakdownReason) {
                // keep the real reason
            } else {
                perUnit.breakdownReason = 'Diset massal (bulk edit)';
            }
        }
        if (updateUnit(id, perUnit)) n++;
    });
    closeBulkEdit();
    renderEditTable();
    showToast(`${n} unit(s) updated`, 'success');
}

function deleteUnit(id) {
    if (!requireEdit('editUnits')) return;
    const unit = globalData.find(d => d.id === id);
    if (!unit) return;
    if (!confirm(`Delete unit "${unit.name || unit.sn}"${unit.sn ? ` (SN ${unit.sn})` : ''}?\n\nIt is removed on every device. You can undo for 10 seconds.`)) return;
    const { removed } = deleteUnits([id]);
    renderEditTable();
    showUndoToast(`Unit "${unit.name || unit.sn}" deleted`, removed);
}

function deleteSelected() {
    if (!requireEdit('editUnits')) return;
    const count = selectedUnitIds.size;
    if (count === 0) return;
    // Implements and damage records already asked; units — the largest, and
    // the ones every other record points at — went in one tap, on every
    // device, with a 10-second undo on this one only.
    const g = groupDef(effectiveEditGroup()).label;
    if (!confirm(`Delete ${count} ${g} unit(s)?\n\nThey are removed on every device. You can undo for 10 seconds.`)) return;
    if (count > 10) {
        const typed = prompt(`To delete ${count} units, type the number ${count}:`, '');
        if (String(typed == null ? '' : typed).trim() !== String(count)) { showToast('Not deleted — the number did not match', 'info'); return; }
    }
    const { removed } = deleteUnits([...selectedUnitIds]);
    renderEditTable();
    showUndoToast(`${count} unit(s) deleted`, removed);
}

// ---- Undo Toast ----
function showUndoToast(message, units) {
    if (!units || units.length === 0) return;
    lastDeletedUnits = units;
    if (undoTimer) clearTimeout(undoTimer);
    document.querySelectorAll('.undo-toast').forEach(t => t.remove());

    const container = document.getElementById('toastContainer');
    const toast = document.createElement('div');
    toast.className = 'toast info undo-toast';
    toast.innerHTML = `<i class="fas fa-trash"></i> <span>${escapeHtml(message)}</span> <button class="toast-undo-btn" onclick="undoDelete()">UNDO</button>`;
    container.appendChild(toast);

    undoTimer = setTimeout(() => {
        toast.style.opacity = '0';
        setTimeout(() => toast.remove(), 300);
        lastDeletedUnits = null;
        undoTimer = null;
        if (_pendingAttachPurge.length > 0) {
            attachDbDelete(_pendingAttachPurge).catch(() => {});
            _pendingAttachPurge = [];
        }
    }, 10000);
}

function undoDelete() {
    if (!lastDeletedUnits || lastDeletedUnits.length === 0) return;
    if (!requireEdit('editUnits')) return;
    _pendingAttachPurge = [];
    const restored = lastDeletedUnits;
    globalData = [...globalData, ...restored];
    saveToStorage(globalData);
    cloudPushUnits(restored);
    restored.forEach(u => logEvent({ action: 'restore', unitId: u.id, unitName: u.name, after: 'undelete' }));
    recordChange({ type: 'restored', detail: `${restored.length} unit(s) restored` });
    renderEditTable();
    showToast(`${restored.length} unit(s) restored`, 'success');
    lastDeletedUnits = null;
    if (undoTimer) { clearTimeout(undoTimer); undoTimer = null; }
    document.querySelectorAll('.undo-toast').forEach(t => t.remove());
}

// ---- Modal: Add / Edit ----
// ---- Implement picker (unit form ↔ Implements database) ----
// Options read "equipmentType — brand" (e.g. "HDR Ripper — Gessner"). Free
// text is still allowed, so legacy values, inline edits and CSV imports keep
// working unchanged.
function implementOptionLabel(imp) {
    const parts = [imp.equipmentType, imp.brand].map(v => (v || '').trim()).filter(Boolean);
    return parts.length ? parts.join(' — ') : (imp.profileName || '').trim();
}

// The previous "profileName — equipmentType" label, kept so units saved with
// the old format still resolve back to their implement.
function _implementLegacyLabel(imp) {
    return `${imp.profileName || ''}${imp.equipmentType ? ' — ' + imp.equipmentType : ''}`.trim();
}

function populateImplementUnitList() {
    const list = document.getElementById('implementUnitList');
    if (!list) return;
    const labels = [...new Set(globalImplements
        .map(implementOptionLabel)
        .filter(Boolean))]
        .sort((a, b) => a.localeCompare(b));
    list.innerHTML = labels.map(l => `<option value="${escapeHtml(l)}"></option>`).join('');
    const input = document.getElementById('formImplement');
    if (input) input.placeholder = implementListActive() ? 'Pick from the Implements list…' : 'Type the implement…';
    populateMasterDatalists();
}

// Find the implement record a unit's free-text implement value refers to.
function matchImplementForUnit(text) {
    const t = (text || '').toLowerCase().trim();
    if (!t) return null;
    return globalImplements.find(imp =>
        implementOptionLabel(imp).toLowerCase() === t ||
        _implementLegacyLabel(imp).toLowerCase() === t ||
        (imp.profileName || '').toLowerCase() === t) || null;
}

// ---- Implement must come from the Implements list ----
// Once the Implements list has entries, a unit's implement is one of them:
// the form, Bulk Edit, inline edit and CSV import all refuse anything else,
// and save the list's own spelling ("bed ripper - gessner" is stored as
// "Bed Ripper — Gessner"). A value already on a unit is never forced off it —
// it stays until someone changes it; Data Check lists those.
function implementListActive() { return globalImplements.length > 0; }

// The list record a typed value means: exact label first, then by type and
// brand (any case, either order, "-" or "—").
// The Implement Group (2.10.7) of the implement a unit carries, or ''.
function unitImplementGroup(u) {
    const rec = u && u.implement ? findImplementRecord(u.implement) : null;
    return rec ? _toolNorm(rec.group) : '';
}
function findImplementRecord(text) {
    const t = _toolNorm(text);
    if (!t) return null;
    const exact = matchImplementForUnit(t);
    if (exact) return exact;
    const p = toolPartsOf({ implement: t }, 'tractor');
    const type = p.type.toLowerCase(), brand = p.brand.toLowerCase();
    return globalImplements.find(imp => _toolNorm(imp.equipmentType).toLowerCase() === type
        && _toolNorm(imp.brand).toLowerCase() === brand) || null;
}

// { ok, value } for a new implement value. `previous` is what the unit holds
// now: keeping an old off-list value is allowed, choosing a new one is not.
function checkImplementValue(text, previous) {
    const t = _toolNorm(text);
    if (!t) return { ok: true, value: '' };
    if (!implementListActive()) return { ok: true, value: t };
    const imp = findImplementRecord(t);
    if (imp) return { ok: true, value: implementOptionLabel(imp) };
    if (previous != null && _toolNorm(previous) === t) return { ok: true, value: previous };
    return { ok: false, value: t };
}

const IMPLEMENT_NOT_IN_LIST = 'is not in the Implements list — pick one from the list, or add it in the Implements menu first';

function updateImplementHint() {
    const hint = document.getElementById('formImplementHint');
    const input = document.getElementById('formImplement');
    if (!hint || !input) return;
    const t = _toolNorm(input.value);
    if (!implementListActive()) {
        hint.className = 'form-hint';
        hint.textContent = 'The Implements list is empty, so any text is accepted.';
        return;
    }
    const id = document.getElementById('editUnitId').value;
    const unit = id ? globalData.find(u => u.id === id) : null;
    const r = checkImplementValue(t, unit ? unit.implement : null);
    const imp = t ? findImplementRecord(t) : null;
    hint.className = 'form-hint' + (r.ok ? (imp ? ' form-hint--ok' : '') : ' form-hint--bad');
    hint.textContent = !t ? 'Pick from the Implements list, or leave empty.'
        : imp ? `In the Implements list${imp.code ? ' · code ' + imp.code : ''}${r.value !== t ? ' · saved as "' + r.value + '"' : ''}`
        : r.ok ? 'Current value — not in the Implements list. Pick one from the list when you can.'
        : `"${t}" ${IMPLEMENT_NOT_IN_LIST}.`;
}

// One form, two groups. The other group's sections are hidden AND disabled,
// so they are neither validated nor read. A heavy unit therefore never reaches
// the John Deere component selects — whose "isGood(x) ? 'Good' : 'Breakdown'"
// preselect turned every blank field into 'Breakdown' and wrote it on Save.
function setUnitFormGroup(g) {
    document.getElementById('formUnitGroup').value = g;
    document.querySelectorAll('#unitForm [data-group-only]').forEach(el => {
        const match = el.dataset.groupOnly === g;
        el.style.display = match ? '' : 'none';
        el.querySelectorAll('input, select, textarea').forEach(i => { i.disabled = !match; });
    });
    document.querySelectorAll('#unitForm option[data-temp]').forEach(o => o.remove());
    const legend = document.getElementById('unitFormLegend');
    if (legend) legend.textContent = g === 'heavy' ? 'Category & Notes' : 'Category, License & Notes';
    if (g === 'heavy') populateHeavySuggestionLists();
}

function populateHeavySuggestionLists() {
    const heavy = globalData.filter(isHeavy);
    const fill = (id, items) => {
        const el = document.getElementById(id);
        if (el) el.innerHTML = items.map(v => `<option value="${escapeHtml(v)}"></option>`).join('');
    };
    fill('heavyMachineTypeList', _mergeSuggestions(HEAVY_MACHINE_TYPES, heavy.map(u => u.machineType)));
    fill('heavyWorkToolList', _mergeSuggestions(HEAVY_WORK_TOOLS, heavy.map(u => u.workTool)));
}

// A heavy component with no value shows "— belum diisi —" and is not sent,
// instead of being silently turned into 'Breakdown' (or written as '').
function setHealthSelect(el, v) {
    if (isGood(v)) { el.value = 'Good'; return; }
    if (isNotInstalled(v) && [...el.options].some(o => o.value === NOT_INSTALLED)) { el.value = NOT_INSTALLED; return; }
    if (!sameStoredValue(v, '')) { el.value = 'Breakdown'; return; }
    el.insertAdjacentHTML('afterbegin', '<option value="" data-temp>— not set —</option>');
    el.value = '';
}

function showAddForm() {
    if (!requireEdit('editUnits')) return;
    _unitFormShown = null;
    const g = effectiveEditGroup();
    document.getElementById('modalTitle').textContent = g === 'heavy' ? `Add ${UNIT_GROUPS.heavy.label}` : 'Add Unit';
    document.getElementById('editUnitId').value = '';
    document.getElementById('unitForm').reset();
    setUnitFormGroup(g);
    renderUserCategoryOptions();
    populateImplementUnitList();
    updateImplementHint();
    document.getElementById('unitModal').classList.add('open');
}

function editUnit(id) {
    if (!requireEdit('editUnits')) return;
    const unit = globalData.find(d => d.id === id);
    if (!unit) return;
    // The tractor form would read its absent components as 'Breakdown' and
    // write them back on Save — the damage the unit's group exists to stop.
    if (hasUnreadableGroup(unit)) {
        // showToast renders HTML, and this value is by definition one nobody
        // vetted — escape it.
        showToast(`This unit's group ("${plainText(unit.unitGroup)}") is unknown. Set it first via Decision Inbox → Data Check.`, 'warning');
        return;
    }

    const g = unitGroupOf(unit);
    setUnitFormGroup(g);
    if (g === 'heavy') { editHeavyUnit(unit); return; }

    document.getElementById('modalTitle').textContent = 'Edit Unit';
    document.getElementById('editUnitId').value = id;
    // `|| ''`: an absent field assigned as-is shows — and saves — "undefined".
    document.getElementById('formName').value = unit.name || '';
    document.getElementById('formModel').value = unit.model || '';
    document.getElementById('formSN').value = unit.sn || '';
    populateImplementUnitList();
    document.getElementById('formImplement').value = unit.implement || '';
    document.getElementById('formSite').value = unit.site || '';
    document.getElementById('formYearReceived').value = unit.yearReceived || '';
    document.getElementById('formStatus').value = isGood(unit.status) ? 'Good' : 'Breakdown';
    document.getElementById('formDisplay').value = healthSelectValue(unit.display);
    document.getElementById('formGPS').value = healthSelectValue(unit.gps);
    document.getElementById('formSteering').value = healthSelectValue(unit.steering);
    document.getElementById('formJDLink').value = healthSelectValue(unit.jdlink);

    // License & notes
    renderUserCategoryOptions();
    document.getElementById('formUserCategory').value   = unit.userCategory || '';
    document.getElementById('formGpsLicense').value     = unit.gpsLicense || '';
    document.getElementById('formLicenseDisplay').value = unit.licenseDisplay || '';
    // New dual-license date pairs; fall back to legacy licenseStartDate /
    // licenseEndDate (which were GPS-license dates historically) if the new
    // GPS-specific fields are empty.
    document.getElementById('formGpsLicenseStart').value =
        unit.gpsLicenseStartDate || unit.licenseStartDate || '';
    document.getElementById('formGpsLicenseEnd').value =
        unit.gpsLicenseEndDate || unit.licenseEndDate || '';
    document.getElementById('formDisplayLicenseStart').value = unit.displayLicenseStartDate || '';
    document.getElementById('formDisplayLicenseEnd').value   = unit.displayLicenseEndDate || '';
    document.getElementById('formRemarks').value        = unit.remarks || '';

    // Show breakdown reason if this unit is currently in Breakdown
    const bdBox = document.getElementById('breakdownReasonDisplay');
    const bdInfo = document.getElementById('breakdownReasonInfo');
    if (!isGood(unit.status) && unit.breakdownReason) {
        bdInfo.textContent = unit.breakdownReason;
        bdBox.style.display = '';
    } else {
        bdInfo.textContent = '';
        bdBox.style.display = 'none';
    }

    _unitFormShown = readUnitForm('tractor');
    updateImplementHint();
    document.getElementById('unitModal').classList.add('open');
}

function editHeavyUnit(unit) {
    const set = (id, v) => { document.getElementById(id).value = v == null ? '' : v; };
    document.getElementById('modalTitle').textContent = `Edit ${UNIT_GROUPS.heavy.label}`;
    set('editUnitId', unit.id);
    set('formName', unit.name); set('formModel', unit.model); set('formSN', unit.sn);
    set('formHeavyBrand', unit.brand);
    set('formMachineType', unit.machineType); set('formAssetCode', unit.assetCode); set('formWorkTool', unit.workTool);
    set('formSite', unit.site); set('formYearReceived', unit.yearReceived);
    document.getElementById('formStatus').value = isGood(unit.status) ? 'Good' : 'Breakdown';
    HEAVY_FORM_SELECTS.forEach(([key, elId]) => setHealthSelect(document.getElementById(elId), unit[key]));
    renderUserCategoryOptions();
    set('formUserCategory', unit.userCategory);
    set('formRemarks', unit.remarks);
    const bdBox = document.getElementById('breakdownReasonDisplay');
    const bdInfo = document.getElementById('breakdownReasonInfo');
    const show = !isGood(unit.status) && unit.breakdownReason;
    bdInfo.textContent = show ? unit.breakdownReason : '';
    bdBox.style.display = show ? '' : 'none';
    _unitFormShown = readUnitForm('heavy');
    updateImplementHint();
    document.getElementById('unitModal').classList.add('open');
}
const HEAVY_FORM_SELECTS = [['cameraAi', 'formCameraAi'], ['telematicBox', 'formTelematicBox'],
                            ['switchLimiter', 'formSwitchLimiter'], ['rotaryLamp', 'formRotaryLamp']];

// Checked on the form, not inside updateUnit, so the message appears once and
// a bulk CSV import is not stopped row by row.
//
// addUnits has always rejected a duplicate serial number; updateUnit never
// looked at it, so the edit form could quietly create a second unit with the
// same SN. That matters more than it sounds: SN is the key a CSV import
// matches on, so a duplicate makes every later import ambiguous about which
// unit it is updating. saveDevice already does this correctly.
function checkUnitFields(id, fields) {
    if (fields.implement !== undefined) {
        const unit = id ? globalData.find(u => u.id === id) : null;
        const r = checkImplementValue(fields.implement, unit ? unit.implement : null);
        if (!r.ok) {
            showToast(`Implement "${r.value}" ${IMPLEMENT_NOT_IN_LIST}`, 'warning');
            const el = document.getElementById('formImplement');
            if (el) el.focus();
            return false;
        }
        fields.implement = r.value;
    }
    if (fields.brand !== undefined) {
        const unit = id ? globalData.find(u => u.id === id) : null;
        const r = checkMasterValue('heavyBrand', fields.brand, unit ? unit.brand : null);
        if (!r.ok) {
            showToast(`Brand "${r.value}" ${masterNotInList('heavyBrand')}`, 'warning');
            const el = document.getElementById('formHeavyBrand');
            if (el) el.focus();
            return false;
        }
        fields.brand = r.value;
    }
    if (fields.site !== undefined) {
        const unit = id ? globalData.find(u => u.id === id) : null;
        const r = checkMasterValue('site', fields.site, unit ? unit.site : null);
        if (!r.ok) {
            showToast(`Site "${r.value}" ${masterNotInList('site')}`, 'warning');
            const el = document.getElementById('formSite');
            if (el) el.focus();
            return false;
        }
        fields.site = r.value;
    }
    const sn = (fields.sn || '').trim();
    if (sn) {
        const clash = globalData.find(u => u.id !== id && (u.sn || '').toLowerCase() === sn.toLowerCase());
        if (clash) {
            // Serial numbers are unique across BOTH groups. Name the group only
            // when the clash is in the other one, so the tractor message is
            // unchanged.
            const self = id ? globalData.find(u => u.id === id) : null;
            const mine = self ? unitGroupOf(self) : normalizeGroupKey(fields.unitGroup) || 'tractor';
            const where = unitGroupOf(clash) !== mine ? ` (${groupDef(unitGroupOf(clash)).shortLabel})` : '';
            showToast(`SN "${sn}" is already used by unit "${clash.name || '-'}"${where}`, 'warning');
            return false;
        }
    }
    // A duplicate asset code is unusual but not impossible (a re-painted hull),
    // so it asks rather than refuses.
    const code = (fields.assetCode || '').trim();
    if (code) {
        const dup = globalData.find(u => u.id !== id && isHeavy(u) && (u.assetCode || '').trim().toLowerCase() === code.toLowerCase());
        if (dup && !confirm(`Asset number "${code}" is already used by "${dup.name || '-'}". Save anyway?`)) return false;
    }
    // An end date before its start date leaves the unit reading "expired" while
    // its licence has not begun — and applyExpiredLicenseDowngrades acts on it.
    const ranges = [
        ['GPS', fields.gpsLicenseStartDate, fields.gpsLicenseEndDate],
        ['Display', fields.displayLicenseStartDate, fields.displayLicenseEndDate]
    ];
    for (const [label, from, to] of ranges) {
        if (from && to && to < from) {
            showToast(`The ${label} license expiry date is earlier than its start date`, 'warning');
            return false;
        }
    }
    return true;
}

function heavyFormFields() {
    const val = id => document.getElementById(id).value.trim();
    const f = {
        name: val('formName'), model: val('formModel'), sn: val('formSN'), brand: val('formHeavyBrand'),
        machineType: val('formMachineType'), assetCode: val('formAssetCode'), workTool: val('formWorkTool'),
        site: val('formSite'), yearReceived: val('formYearReceived'),
        status: document.getElementById('formStatus').value,
        userCategory: document.getElementById('formUserCategory').value,
        remarks: val('formRemarks')
    };
    // A component left on "— belum diisi —" is simply not sent.
    HEAVY_FORM_SELECTS.forEach(([key, elId]) => {
        const v = document.getElementById(elId).value;
        if (v !== '') f[key] = v;
    });
    return f;
}

function saveUnit(event) {
    event.preventDefault();
    if (!requireEdit('editUnits')) return;

    const id = document.getElementById('editUnitId').value;
    // The group of an existing unit comes from the unit — it cannot change.
    const existing = id ? globalData.find(d => d.id === id) : null;
    const g = existing ? unitGroupOf(existing)
                       : (document.getElementById('formUnitGroup').value === 'heavy' ? 'heavy' : 'tractor');
    const full = readUnitForm(g);
    // Editing writes only what the person CHANGED on the form, compared with
    // what it showed when it opened. Writing the whole form rewrote fields
    // nobody touched: a category not in the list became '', a blank
    // component became 'Breakdown', and a status another device set while
    // the form was open was quietly set back.
    let fields = full;
    if (existing && _unitFormShown) {
        fields = {};
        Object.keys(full).forEach(k => { if (full[k] !== _unitFormShown[k]) fields[k] = full[k]; });
        if (!Object.keys(fields).length) {
            showToast('No changes', 'info');
            closeModal(true);
            return;
        }
    }
    // Stamped here — BEFORE the breakdown-reason stash below. A new unit saved
    // as Breakdown goes through that stash and is committed later from it, so
    // stamping afterwards would be lost and the unit would land as a tractor.
    if (!id) fields.unitGroup = g;

    const checked = { ...full, ...fields };
    if (!checkUnitFields(id, checked)) return;
    // checkUnitFields stores the Implements list's own spelling.
    if (fields.implement !== undefined) fields.implement = checked.implement;
    if (fields.site !== undefined) fields.site = checked.site;
    if (fields.brand !== undefined) fields.brand = checked.brand;

    if (existing && !confirmGoodWithOpenDamage([{ unit: existing, fields }])) return;

    // If status is changing TO Breakdown, prompt for a reason first.
    if (fields.status !== undefined && !isGood(fields.status)) {
        const existingUnit = id ? globalData.find(d => d.id === id) : null;
        const wasGood = existingUnit ? isGood(existingUnit.status) : true;
        if (wasGood) {
            _pendingBreakdown = { unitId: id, fields, isInline: false };
            document.getElementById('breakdownReasonText').value = '';
            document.getElementById('breakdownReasonModal').classList.add('open');
            return;
        }
    }

    _commitSaveUnit(id, fields);
}

let _unitFormShown = null;   // the edit form's values when it opened

function readUnitForm(g) {
    return g === 'heavy' ? heavyFormFields() : {
        name: document.getElementById('formName').value.trim(),
        model: document.getElementById('formModel').value.trim(),
        sn: document.getElementById('formSN').value.trim(),
        implement: document.getElementById('formImplement').value.trim(),
        site: document.getElementById('formSite').value.trim(),
        yearReceived: document.getElementById('formYearReceived').value.trim(),
        status: document.getElementById('formStatus').value,
        display: document.getElementById('formDisplay').value,
        gps: document.getElementById('formGPS').value,
        steering: document.getElementById('formSteering').value,
        jdlink: document.getElementById('formJDLink').value,
        userCategory: document.getElementById('formUserCategory').value,
        gpsLicense: document.getElementById('formGpsLicense').value,
        licenseDisplay: document.getElementById('formLicenseDisplay').value,
        gpsLicenseStartDate: document.getElementById('formGpsLicenseStart').value || '',
        gpsLicenseEndDate:   document.getElementById('formGpsLicenseEnd').value   || '',
        displayLicenseStartDate: document.getElementById('formDisplayLicenseStart').value || '',
        displayLicenseEndDate:   document.getElementById('formDisplayLicenseEnd').value   || '',
        remarks: document.getElementById('formRemarks').value.trim()
    };
}

function _commitSaveUnit(id, fields) {
    if (!requireEdit('editUnits')) return;
    if (id) {
        const nm = fields.name || ((globalData.find(d => d.id === id) || {}).name) || '';
        if (updateUnit(id, fields)) showToast(`Unit "${nm}" updated`, 'success');
        else showToast(`Unit "${nm}" not saved — no changes you are allowed to write`, 'warning');
    } else {
        const firstHeavy = fields.unitGroup === 'heavy' && !hasHeavyUnits();
        const newUnit = { id: generateId(), ...fields, downtimeHistory: [], breakdownStartedAt: null };
        const { added, skippedDetails } = addUnits([newUnit]);
        const reason = skippedDetails && skippedDetails[0] && skippedDetails[0].reason;
        if (added > 0) {
            showToast(`Unit "${fields.name}" added`, 'success');
            // The scope selector exists only when both groups do; with
            // heavy units alone the dashboard simply shows them.
            if (firstHeavy) showToast(hasTractorUnits()
                ? `${UNIT_GROUPS.heavy.label} shows on the Dashboard via the ${UNIT_GROUPS.heavy.label} / All scope`
                : `${UNIT_GROUPS.heavy.label} now shows on the Dashboard`, 'info');
        } else if (!reason || reason === 'Duplicate serial number') {
            showToast(`Duplicate serial number "${fields.sn}" — unit not added`, 'warning');
        } else {
            showToast(`${reason} — unit not added`, 'warning');
        }
    }

    closeModal(true);
    renderEditTable();
}

// Auto-fill expiration to start + 1 year (still editable). One helper per
// license kind so the onchange on each start-date input targets the right
// expiration field.
function autoFillGpsLicenseEnd()     { _autoFillEnd('formGpsLicenseStart',     'formGpsLicenseEnd'); }
function autoFillDisplayLicenseEnd() { _autoFillEnd('formDisplayLicenseStart', 'formDisplayLicenseEnd'); }
function _autoFillEnd(startId, endId) {
    const startEl = document.getElementById(startId);
    const endEl = document.getElementById(endId);
    if (!startEl || !endEl) return;
    if (!startEl.value) return;
    if (endEl.value) return;
    const end = addOneYearISO(startEl.value);
    if (!end) return;
    endEl.value = end;
}

// Compute expiry status for a single end-date string.
// Returns one of: { kind: 'none'|'expired'|'soon'|'ok', label, daysLeft }
function getExpiryStatus(endDate) {
    if (!endDate) return { kind: 'none', label: '—' };
    const end = parseLocalDate(endDate);
    if (!end) return { kind: 'none', label: '—' };
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    end.setHours(0, 0, 0, 0);
    const days = Math.round((end - today) / 86400000);
    // Valid through the whole end date (2.49.0: that day reads "Last day").
    if (days < 0)  return { kind: 'expired', label: `Expired ${-days}d ago`, daysLeft: days };
    if (days <= 30) return { kind: 'soon',    label: days === 0 ? 'Last day' : `${days}d left`, daysLeft: days };
    return { kind: 'ok', label: `${days}d left`, daysLeft: days };
}

// Auto-downgrade: a premium license that has EXPIRED falls back to the lower
// tier (GPS SF-RTK → SF-1, Display G5 Advance → G5 Basic). Display-only —
// the stored value stays as-is; renewing the date brings the premium tier back.
function effectiveLicense(unit, kind) {
    const rawType = kind === 'display' ? (unit.licenseDisplay || '') : (unit.gpsLicense || '');
    const end = getLicenseEndDate(unit, kind);
    const status = getExpiryStatus(end);
    const premium  = kind === 'display' ? 'G5 Advance' : 'SF-RTK';
    const fallback = kind === 'display' ? 'G5 Basic'   : 'SF-1';
    const downgraded = rawType === premium && status.kind === 'expired';
    // Already written down to the fallback tier by applyExpiredLicenseDowngrades:
    // rawType and end carry no trace of that any more, so the archived expiry is
    // what says it happened. Requiring an empty end date keeps a unit that was
    // simply issued a fresh fallback licence from being mislabelled.
    const archived = kind === 'display' ? unit.displayLicenseExpiredAt : unit.gpsLicenseExpiredAt;
    if (!downgraded && rawType === fallback && archived && !end) {
        return { type: fallback, rawType, premium, fallback, downgraded: true, status, end: archived };
    }
    return { type: downgraded ? fallback : rawType, rawType, premium, fallback, downgraded, status, end };
}

// Once a premium licence's expiry has passed the receiver really is running on
// the lower tier, so write that into the data instead of only painting it:
// SF-RTK → SF-1, G5 Advance → G5 Basic, clearing the expiry date because the
// fallback tier has none. The premium tier is not lost — it stays in the
// licence-stock ledger, and recording a new Distribusi restores it with fresh
// dates. Idempotent: once a unit reads SF-1 it no longer matches.
let _downgradeScanQueued = false;
function scheduleExpiredLicenseDowngrades() {
    if (_downgradeScanQueued) return;
    _downgradeScanQueued = true;
    // Deferred so it runs outside applyCloudUnitsSnapshot's suppressCloudWrites
    // window — otherwise the change would never reach Firestore.
    setTimeout(() => { _downgradeScanQueued = false; applyExpiredLicenseDowngrades(); }, 0);
}

function applyExpiredLicenseDowngrades() {
    // Viewers must not write; their session would just fail against the rules.
    if (!hasAccess('editUnits', 'edit')) return 0;
    // A device copy reloaded when an account limit changed may be weeks old:
    // writing whole units from it would undo newer changes in the cloud.
    if (_unitsFromDeviceOnly) return 0;
    let n = 0;
    globalData.slice().forEach(u => {
        // SF/G5 licences are John Deere only — and a unit of unreadable group
        // is not known to be one.
        if (isHeavy(u) || hasUnreadableGroup(u)) return;
        const fields = {};
        // Only a date written as YYYY-MM-DD is trusted enough to act on: a
        // stored '01/10/2026' reads month-first, looks expired, and would
        // downgrade a licence that is still valid — permanently.
        if (u.gpsLicense === 'SF-RTK' && isoDistributionDate(getLicenseEndDate(u, 'gps')) &&
            getExpiryStatus(getLicenseEndDate(u, 'gps')).kind === 'expired') {
            fields.gpsLicense = 'SF-1';
            // Keep the expiry that caused the downgrade. Blanking it outright
            // destroyed the only record of when the premium tier ran out, and
            // the only way to tell a unit that was downgraded from one that
            // never held a premium licence at all.
            fields.gpsLicenseExpiredAt = getLicenseEndDate(u, 'gps');
            fields.gpsLicenseEndDate = '';
            // getLicenseEndDate falls back to the legacy field, so clear it too.
            if (u.licenseEndDate) fields.licenseEndDate = '';
        }
        if (u.licenseDisplay === 'G5 Advance' && isoDistributionDate(getLicenseEndDate(u, 'display')) &&
            getExpiryStatus(getLicenseEndDate(u, 'display')).kind === 'expired') {
            fields.licenseDisplay = 'G5 Basic';
            fields.displayLicenseExpiredAt = getLicenseEndDate(u, 'display');
            fields.displayLicenseEndDate = '';
        }
        if (Object.keys(fields).length && updateUnit(u.id, fields)) n++;
    });
    if (n > 0) {
        showToast(`${n} unit(s) automatically moved to the fallback tier (license expired)`, 'info');
        if (currentView === 'editUnits') renderEditTable();
        else if (currentView === 'dashboard') updateDashboard(filteredData);
    }
    return n;
}

// Render the license-type badge for a table cell, showing the effective tier
// (with a small marker + tooltip when auto-downgraded).
function licenseTypeBadge(unit, kind) {
    const eff = effectiveLicense(unit, kind);
    if (!eff.type) return '<span style="color:var(--text-light);font-size:11px">—</span>';
    if (eff.downgraded) {
        const tt = `Auto-downgraded from ${eff.premium} (expired ${eff.end})`;
        return `<span class="badge badge-cat" style="font-size:10px" title="${escapeHtml(tt)}"><i class="fas fa-arrow-turn-down" style="font-size:9px;opacity:.7"></i> ${escapeHtml(eff.type)}</span>`;
    }
    return `<span class="badge badge-good" style="font-size:10px">${escapeHtml(eff.type)}</span>`;
}

// Pick the effective end date for a license kind. Falls back to the legacy
// `licenseEndDate` for `gps` only, since historically that single field
// stored the GPS-license expiry. Display kind has no legacy fallback.
function getLicenseEndDate(unit, kind) {
    if (!unit) return '';
    if (kind === 'display') return unit.displayLicenseEndDate || '';
    return unit.gpsLicenseEndDate || unit.licenseEndDate || '';
}

// The end date that can make a licence expire. SF-1 and G5 Basic are the base
// tiers and do not run out, so a date stored on them (an old one-off import,
// a CSV column) is ignored here: no "Expired" badge, alert or count. The
// stored date itself is left alone — getLicenseEndDate still returns it.
function licenseExpiryEnd(unit, kind) {
    if (!unit) return '';
    const type = canonicalLicenseType(kind === 'display' ? unit.licenseDisplay : unit.gpsLicense);
    if (type === (kind === 'display' ? 'G5 Basic' : 'SF-1')) return '';
    return getLicenseEndDate(unit, kind);
}

// Render an expiry badge for either 'gps' or 'display' license.
function licenseBadgeFor(unit, kind) {
    const end = licenseExpiryEnd(unit, kind);
    const s = getExpiryStatus(end);
    if (s.kind === 'none') return '<span style="color:var(--text-light);font-size:11px">—</span>';
    // Auto-downgraded premium → show a neutral "on fallback tier" badge instead
    // of a red expired one (the receiver still works on SF-1 / G5 Basic).
    const eff = effectiveLicense(unit, kind);
    if (eff.downgraded) {
        const tt = `Auto-fallback from ${eff.premium} (expired ${end})`;
        return `<span class="license-badge license-badge--ok" title="${escapeHtml(tt)}"><i class="fas fa-circle-check"></i> ${escapeHtml(eff.fallback)}</span>`;
    }
    const cls = `license-badge license-badge--${s.kind}`;
    const icon = s.kind === 'expired' ? 'circle-xmark'
               : s.kind === 'soon'    ? 'triangle-exclamation'
               : 'circle-check';
    const labelName = kind === 'display' ? (unit.licenseDisplay || 'Display') : (unit.gpsLicense || 'GPS');
    const tt = `${labelName} · Expires: ${end}`;
    return `<span class="${cls}" title="${escapeHtml(tt)}"><i class="fas fa-${icon}"></i> ${escapeHtml(s.label)}</span>`;
}

// force: after a save, when nothing typed is being thrown away.
function closeModal(force) {
    if (!force && document.getElementById('unitModal').classList.contains('open') && !okToDiscardTyping('unitForm')) return;
    document.getElementById('unitModal').classList.remove('open');
}

// ============================================================
// IMPLEMENTS — CRUD, storage, render, modal
// ============================================================

const IMPLEMENT_FIELDS = [
    { key: 'profileName',        inputId: 'implProfileName',        label: 'Profile Name' },
    { key: 'brand',              inputId: 'implBrand',              label: 'Brand' },
    { key: 'equipmentType',      inputId: 'implEquipmentType',      label: 'Type of Equipment' },
    { key: 'group',              inputId: 'implGroup',              label: 'Implement Group' },
    { key: 'code',               inputId: 'implCode',               label: 'Code' },
    { key: 'lateralOffset',      inputId: 'implLateralOffset',      label: 'Lateral Offset' },
    { key: 'centerOfRotation',   inputId: 'implCenterOfRotation',   label: 'Center of Rotation' },
    { key: 'rearConnection',     inputId: 'implRearConnection',     label: 'Rear Connection' },
    { key: 'operation',          inputId: 'implOperation',          label: 'Operation' },
    { key: 'workingWidth',       inputId: 'implWorkingWidth',       label: 'Working Width' },
    { key: 'workPoint',          inputId: 'implWorkPoint',          label: 'Work Point' },
    { key: 'workRecording',      inputId: 'implWorkRecording',      label: 'Work Recording' },
    { key: 'connectingType',     inputId: 'implConnectingType',     label: 'Connecting Type' },
    { key: 'implementReceiver',  inputId: 'implImplementReceiver',  label: 'Implement Receiver' }
];

function generateImplementId() {
    return 'imp_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

// ---- Chart of Account dynamic list ----
function renderChartOfAccountsInputs(values) {
    const container = document.getElementById('implChartOfAccountsList');
    if (!container) return;
    const list = (Array.isArray(values) && values.length) ? values : [''];
    container.innerHTML = list.map(v => `
        <div class="coa-row">
            <input type="text" class="form-input coa-input" value="${escapeHtml(v)}" placeholder="e.g. 5100-001 Spare Parts">
            <button type="button" class="btn btn-secondary coa-remove" onclick="removeChartOfAccountRow(this)" title="Remove">
                <i class="fas fa-xmark"></i>
            </button>
        </div>
    `).join('');
}

function addChartOfAccountRow() {
    const container = document.getElementById('implChartOfAccountsList');
    if (!container) return;
    const row = document.createElement('div');
    row.className = 'coa-row';
    row.innerHTML = `
        <input type="text" class="form-input coa-input" placeholder="e.g. 5100-001 Spare Parts">
        <button type="button" class="btn btn-secondary coa-remove" onclick="removeChartOfAccountRow(this)" title="Remove">
            <i class="fas fa-xmark"></i>
        </button>
    `;
    container.appendChild(row);
    row.querySelector('input').focus();
}

function removeChartOfAccountRow(btn) {
    const row = btn.closest('.coa-row');
    if (row) row.remove();
    // Always keep at least one empty row so the UI never looks empty.
    const container = document.getElementById('implChartOfAccountsList');
    if (container && container.children.length === 0) {
        renderChartOfAccountsInputs(['']);
    }
}

function collectChartOfAccounts() {
    return Array.from(document.querySelectorAll('#implChartOfAccountsList .coa-input'))
        .map(i => i.value.trim())
        .filter(Boolean);
}

// ---- Storage ----
function loadImplements() {
    // Agricultural only: not for a heavy-equipment-only account.
    if (!unitScopeAllows('tractor')) { globalImplements = []; updateImplementCount(); return false; }
    try {
        const raw = localStorage.getItem(IMPLEMENTS_STORAGE_KEY);
        globalImplements = raw ? JSON.parse(raw) : [];
    } catch (e) {
        globalImplements = [];
    }
    updateImplementCount();
    return globalImplements.length > 0;
}

function saveImplements() {
    try {
        localStorage.setItem(IMPLEMENTS_STORAGE_KEY, JSON.stringify(globalImplements));
    } catch (e) {
        showToast('Storage is full. Implement not saved.', 'error');
    }
}

function updateImplementCount() {
    const el = document.getElementById('implementCount');
    const n = globalImplements.length;
    if (el) el.textContent = `${n} ${n === 1 ? 'profile' : 'profiles'}`;
}

// ---- Tractors per implement type (Unit Database) ----
// Keys match the Unit Database's implement filter (toolKeyOf): the type in
// lower case, or TOOL_NONE for tractors with no implement.
let _implUseAll = false;
const IMPL_USE_LIMIT = 11;

function implementUseRows() {
    const known = _knownImplementBrands();
    const map = new Map();
    let none = 0;
    const tractors = unitsOfGroup(globalData, 'tractor');
    tractors.forEach(u => {
        const t = toolPartsOf(u, 'tractor', known).type;
        if (!t) { none++; return; }
        const k = t.toLowerCase();
        const cur = map.get(k) || { key: k, spell: new Map(), count: 0 };
        cur.count++;
        cur.spell.set(t, (cur.spell.get(t) || 0) + 1);
        map.set(k, cur);
    });
    const rows = [...map.values()].map(r => ({ key: r.key, count: r.count, label: _pickLabel(r.spell) }))
        .sort((a, b) => b.count - a.count || a.label.localeCompare(b.label));
    return { rows, none, total: tractors.length };
}

function toggleImplementUseAll() {
    _implUseAll = !_implUseAll;
    renderImplementUseTiles();
}

function renderImplementUseTiles() {
    const sec = document.getElementById('implUseSection');
    const box = document.getElementById('implUseTiles');
    if (!sec || !box) return;
    const { rows, none, total } = implementUseRows();
    sec.hidden = !total;
    if (!total) { box.innerHTML = ''; return; }
    // A tile opens Units filtered to those tractors — for whoever may open Units.
    const canOpen = canViewView('editUnits');
    const cut = rows.length > IMPL_USE_LIMIT + 1 && !_implUseAll;
    const tile = (key, n, label, extra) => {
        const inner = `<span class="fp-use__n">${n}</span><span class="fp-use__label">${escapeHtml(label)}</span>`;
        return canOpen
            ? `<button type="button" class="fp-use__tile${extra}" aria-label="${escapeHtml(label)}: ${n} ${n === 1 ? 'tractor' : 'tractors'}, show them in Units"
                onclick="openUnitsForImplement(${jsArg(key)})">${inner}</button>`
            : `<div class="fp-use__tile${extra}">${inner}</div>`;
    };
    box.innerHTML = (cut ? rows.slice(0, IMPL_USE_LIMIT) : rows).map(r => tile(r.key, r.count, r.label, '')).join('')
        + (none ? tile(TOOL_NONE, none, 'No implement set', ' fp-use__tile--warn') : '')
        + (rows.length > IMPL_USE_LIMIT + 1 ? `<button type="button" class="fp-use__tile fp-use__tile--more" aria-expanded="${_implUseAll}" onclick="toggleImplementUseAll()">${
            _implUseAll ? 'Show fewer' : `+${rows.length - IMPL_USE_LIMIT} more types`}</button>` : '');
}

function openUnitsForImplement(key) {
    navigateTo('editUnits');
    if (currentView !== 'editUnits') return;   // no access to Units
    switchEditUnitsGroup('tractor', { persist: false });
    setEditToolFilter(key);
}

// Unit snapshots change the tractor counts.
document.addEventListener('ot:data', () => { if (currentView === 'implements') { renderImplementUseTiles(); if (!_implOwnEdit) renderImplementOwned(); } });

// ---- Actual implements per PT (2.21.0) ----
// Each implement profile records how many units every PT owns (owned:
// { site: n }). Against that, the tractors at the PT that use the profile:
// owned − on tractor = free (in the yard). A negative "free" means more
// tractors use it than were entered — the count needs updating.
function implSites() {
    const set = new Map();
    const add = v => { v = _toolNorm(v); if (v && !set.has(v.toLowerCase())) set.set(v.toLowerCase(), v); };
    (masterListActive('site') ? masterLists.site : unitsOfGroup(globalData, 'tractor').map(u => u.site)).forEach(add);
    globalImplements.forEach(d => Object.keys(d.owned || {}).forEach(add));
    return [...set.values()].sort((a, b) => a.localeCompare(b));
}
// "PT. Global Papua Abadi" → "GPA", the way the teams write it.
function siteShort(s) {
    const words = _toolNorm(s).replace(/^PT\.?\s+/i, '').split(/\s+/).filter(Boolean);
    return words.length > 1 ? words.map(w => w[0].toUpperCase()).join('') : (words[0] || s || '');
}
function ownedOf(d, site) {
    const o = d && d.owned && typeof d.owned === 'object' ? d.owned : {};
    const k = Object.keys(o).find(x => x.toLowerCase() === _toolNorm(site).toLowerCase());
    const n = k ? Number(o[k]) : 0;
    return Number.isFinite(n) && n > 0 ? Math.floor(n) : 0;
}
// 2.21.1: one row per type AND brand ("Offset Harrow — Grizzly" and
// "Offset Harrow — Baldan" are counted apart).
function implementOwnedRows(opts) {
    const all = !!(opts && opts.all);   // 2.26.0: every profile's type + brand, for filling in
    const sites = implSites();
    const byType = new Map();
    const typeSpell = new Map();   // one spelling per type, the first seen
    const row = (t, b) => {
        if (!typeSpell.has(t.toLowerCase())) typeSpell.set(t.toLowerCase(), t);
        const k = `${t.toLowerCase()}|${(b || '').toLowerCase()}`;
        if (!byType.has(k)) byType.set(k, { key: k, label: typeSpell.get(t.toLowerCase()), brand: b || '', ids: [], per: Object.fromEntries(sites.map(s => [s, { owned: 0, attached: 0 }])) });
        return byType.get(k);
    };
    globalImplements.forEach(d => {
        const t = _toolNorm(d.equipmentType) || _toolNorm(d.profileName);
        if (!t) return;
        const r = row(t, _toolNorm(d.brand));
        r.ids.push(d.id);
        sites.forEach(s => { r.per[s].owned += ownedOf(d, s); });
    });
    unitsOfGroup(globalData, 'tractor').forEach(u => {
        if (!u.implement) return;
        const rec = findImplementRecord(u.implement);
        const parts = rec ? null : toolPartsOf(u, 'tractor', _knownImplementBrands());
        const t = rec ? (_toolNorm(rec.equipmentType) || _toolNorm(rec.profileName)) : parts.type;
        const b = rec ? _toolNorm(rec.brand) : _toolNorm(parts.brand);
        const s = sites.find(x => x.toLowerCase() === _toolNorm(u.site).toLowerCase());
        if (!t || !s) return;
        row(t, b).per[s].attached += 1;
    });
    const rows = [...byType.values()].filter(r => (all && r.ids.length) || sites.some(s => r.per[s].owned || r.per[s].attached))
        .sort((a, b) => a.label.toLowerCase().localeCompare(b.label.toLowerCase()) || a.brand.localeCompare(b.brand));
    return { sites, rows };
}
// 2.26.0: the Implements page has two tabs, Profiles and Actual per PT.
let implementTab = 'profiles';
let _implOwnEdit = false;
function switchImplementTab(tab) {
    if (_implOwnEdit && tab !== 'actual' && !confirm('Leave without saving the counts?')) return;
    if (tab !== 'actual') _implOwnEdit = false;
    implementTab = tab === 'actual' ? 'actual' : 'profiles';
    try { sessionStorage.setItem('ot.implTab', implementTab); } catch (_) {}
    document.querySelectorAll('#viewImplements .impl-tab').forEach(btn => {
        const on = btn.dataset.tab === implementTab;
        btn.classList.toggle('active', on);
        btn.setAttribute('aria-selected', on ? 'true' : 'false');
    });
    const show = (id, on) => { const el = document.getElementById(id); if (el) el.style.display = on ? '' : 'none'; };
    show('implProfilesPanel', implementTab === 'profiles');
    show('implActualPanel', implementTab === 'actual');
    renderImplementOwned();
}
function startImplementOwnedEdit() {
    if (!requireEdit('implements')) return;
    _implOwnEdit = true;
    renderImplementOwned();
    document.querySelector('#implOwnTable input')?.focus();
}
function cancelImplementOwnedEdit() {
    _implOwnEdit = false;
    renderImplementOwned();
}
// Free follows what is typed, before anything is saved.
function _implOwnLive(input) {
    const tr = input.closest('tr');
    const n = Math.max(0, Math.min(9999, parseInt(input.value, 10) || 0));
    const cell = tr && tr.querySelector(`td[data-free="${CSS.escape(input.dataset.site)}"]`);
    if (cell) {
        const free = n - Number(cell.dataset.attached || 0);
        cell.textContent = free;
        cell.classList.toggle('impl-own__bad', free < 0);
    }
    const tot = tr && tr.querySelector('td[data-total]');
    if (tot) tot.innerHTML = `<b>${[...tr.querySelectorAll('input[data-site]')].reduce((a, el) => a + Math.max(0, parseInt(el.value, 10) || 0), 0)}</b>`;
}
// One count per type + brand per PT. It is kept on the row's first profile;
// any other profile of the same type + brand has that PT's count cleared, so
// the row adds up to what was typed.
function saveImplementOwnedEdit() {
    if (!requireEdit('implements')) return;
    const { rows } = implementOwnedRows({ all: true });
    const byKey = new Map(rows.map(r => [r.key, r]));
    const changed = new Map();   // id -> { before, owned }
    const ownedOfId = id => {
        if (!changed.has(id)) {
            const d = globalImplements.find(x => x.id === id);
            changed.set(id, { d, before: { ...(d.owned || {}) }, owned: { ...(d.owned || {}) } });
        }
        return changed.get(id).owned;
    };
    const setSite = (o, site, n) => {
        Object.keys(o).forEach(k => { if (k.toLowerCase() === site.toLowerCase()) delete o[k]; });
        if (n) o[site] = n;
    };
    document.querySelectorAll('#implOwnTable input[data-site]').forEach(el => {
        const r = byKey.get(el.dataset.row);
        if (!r || !r.ids.length) return;
        const site = el.dataset.site;
        const n = Math.max(0, Math.min(9999, parseInt(el.value, 10) || 0));
        if (n === r.per[site].owned) return;
        r.ids.forEach((id, i) => setSite(ownedOfId(id), site, i === 0 ? n : 0));
    });
    const ownTxt = o => Object.entries(o || {}).map(([s, n]) => `${siteShort(s)} ${n}`).join(', ') || '—';
    let n = 0;
    changed.forEach(({ d, before, owned }) => {
        if (ownTxt(before) === ownTxt(owned)) return;
        const idx = globalImplements.indexOf(d);
        if (idx < 0) return;
        globalImplements[idx] = { ...d, owned, updatedAt: Date.now() };
        cloudPushImplement(globalImplements[idx]);
        logEvent({ action: 'update', unitId: d.id, unitName: `[Implement] ${d.profileName}`, field: 'Actual units',
                   before: ownTxt(before), after: ownTxt(owned) });
        n++;
    });
    if (n) saveImplements();
    _implOwnEdit = false;
    renderImplementOwned();
    showToast(n ? `Counts saved (${n} implement profile${n === 1 ? '' : 's'})` : 'No count changed', n ? 'success' : 'info');
}
function renderImplementOwned() {
    const sec = document.getElementById('implOwnSection');
    if (!sec) return;
    const canEdit = hasAccess('implements', 'edit');
    if (!canEdit) _implOwnEdit = false;
    const edit = _implOwnEdit;
    const { sites, rows } = implementOwnedRows({ all: edit });
    const bad = rows.filter(r => sites.some(s => r.per[s].owned - r.per[s].attached < 0)).length;
    const pill = document.getElementById('implActualBad');
    if (pill) { pill.style.display = bad ? '' : 'none'; pill.textContent = bad; }
    // style.display, not hidden: .btn sets its own display.
    const btn = (id, on) => { const el = document.getElementById(id); if (el) el.style.display = on ? '' : 'none'; };
    btn('implOwnEditBtn', canEdit && !edit && sites.length);
    btn('implOwnCancelBtn', edit);
    btn('implOwnSaveBtn', edit);
    const help = document.getElementById('implOwnHelp');
    if (help) {
        help.hidden = !edit;
        help.innerHTML = edit ? 'Type how many units of each implement every PT owns, then <b>Save counts</b>. '
            + 'Every implement profile is listed; a type that tractors use but has no profile yet needs one first (<b>Profiles → Add implement</b>).' : '';
    }
    if (!sites.length) {
        document.getElementById('implOwnCards').innerHTML = '';
        document.getElementById('implOwnTable').innerHTML = '<tbody><tr><td class="fp-muted" style="text-align:center;padding:16px">Add the PTs first (Master lists → Sites).</td></tr></tbody>';
        return;
    }
    const tot = s => rows.reduce((a, r) => ({ owned: a.owned + r.per[s].owned, attached: a.attached + r.per[s].attached }), { owned: 0, attached: 0 });
    document.getElementById('implOwnCards').innerHTML = sites.map(s => {
        const t = tot(s), free = t.owned - t.attached;
        return `<div class="impl-own__card"><span class="impl-own__site" title="${escapeHtml(s)}">${escapeHtml(s)}</span>
            <span class="impl-own__n">${t.owned}</span><span class="impl-own__lbl">implements owned</span>
            <span class="impl-own__split"><b>${t.attached}</b> on tractor · <b class="${free < 0 ? 'impl-own__bad' : ''}">${free}</b> free</span></div>`;
    }).join('');
    const head = `<thead><tr><th rowspan="2">Implement type</th><th rowspan="2">Brand</th>${sites.map(s => `<th colspan="3" class="impl-own__sitehead" title="${escapeHtml(s)}">${escapeHtml(siteShort(s))}</th>`).join('')}<th rowspan="2" class="num">Total owned</th></tr>
        <tr>${sites.map(() => '<th class="num">Owned</th><th class="num">On tractor</th><th class="num">Free</th>').join('')}</tr></thead>`;
    const body = rows.length ? rows.map(r => `<tr${edit && !r.ids.length ? ' class="impl-own__noprof"' : ''}><td>${escapeHtml(r.label)}${edit && !r.ids.length ? ' <span class="fp-muted" title="Add an implement profile for this type and brand to enter its count">· no profile</span>' : ''}</td><td class="fp-muted">${escapeHtml(r.brand || '—')}</td>${sites.map(s => {
        const p = r.per[s], free = p.owned - p.attached;
        const owned = edit && r.ids.length
            ? `<input class="form-input impl-own__in" type="number" min="0" max="9999" step="1" inputmode="numeric" data-row="${escapeHtml(r.key)}" data-site="${escapeHtml(s)}"
                   value="${p.owned || ''}" placeholder="0" aria-label="${escapeHtml(r.label)} ${escapeHtml(r.brand)} owned at ${escapeHtml(s)}" oninput="_implOwnLive(this)">`
            : p.owned;
        return `<td class="num">${owned}</td><td class="num">${p.attached}</td><td class="num${free < 0 ? ' impl-own__bad' : ''}" data-free="${escapeHtml(s)}" data-attached="${p.attached}" title="${free < 0 ? 'More tractors use it than the units entered — update the count' : ''}">${free}</td>`;
    }).join('')}<td class="num" data-total><b>${sites.reduce((n, s) => n + r.per[s].owned, 0)}</b></td></tr>`).join('')
        : `<tr><td colspan="${sites.length * 3 + 3}" class="fp-muted" style="text-align:center;padding:16px">${canEdit
            ? 'No actual units entered yet — press <b>Fill in counts</b>.' : 'No actual units entered yet.'}</td></tr>`;
    document.getElementById('implOwnTable').innerHTML = head + `<tbody>${body}</tbody>`;
}
function renderImplementOwnedInputs(imp) {
    const box = document.getElementById('implOwnedBox');
    if (!box) return;
    const sites = implSites();
    box.innerHTML = sites.length ? sites.map((s, i) => `<label class="impl-owned__f"><span>${escapeHtml(s)}</span>
        <input class="form-input" type="number" min="0" max="9999" step="1" inputmode="numeric" id="implOwned_${i}" data-site="${escapeHtml(s)}" value="${imp ? ownedOf(imp, s) || '' : ''}" placeholder="0"></label>`).join('')
        : '<span class="fp-muted">Add the PTs first (Master lists → Sites).</span>';
}
function collectImplementOwned() {
    const out = {};
    document.querySelectorAll('#implOwnedBox input[data-site]').forEach(el => {
        const n = Math.max(0, Math.min(9999, parseInt(el.value, 10) || 0));
        if (n) out[el.dataset.site] = n;
    });
    return out;
}

// Equipment types in the Implements list, for the Type filter.
// 2.10.7: the Group filter lists the groups in use (and the master list).
function populateImplementGroupFilter() {
    const sel = document.getElementById('implementGroupFilter');
    if (!sel) return;
    const byKey = new Map();
    (masterLists.implGroup || []).concat(globalImplements.map(d => d.group)).forEach(g => {
        g = _toolNorm(g);
        if (g && !byKey.has(g.toLowerCase())) byKey.set(g.toLowerCase(), g);
    });
    const cur = sel.value;
    sel.innerHTML = '<option value="">All groups</option>' + [...byKey.entries()]
        .sort((a, b) => a[1].localeCompare(b[1]))
        .map(([k, g]) => `<option value="${escapeHtml(k)}">${escapeHtml(g)}</option>`).join('')
        + (globalImplements.some(d => !_toolNorm(d.group)) ? '<option value="__none__">No group yet</option>' : '');
    sel.value = byKey.has(cur) || cur === '__none__' ? cur : '';
}
function populateImplementTypeFilter() {
    const sel = document.getElementById('implementTypeFilter');
    if (!sel) return;
    const byKey = new Map();
    globalImplements.forEach(d => {
        const t = _toolNorm(d.equipmentType);
        if (t && !byKey.has(t.toLowerCase())) byKey.set(t.toLowerCase(), t);
    });
    const cur = sel.value;
    sel.innerHTML = '<option value="">All types</option>' + [...byKey.entries()]
        .sort((a, b) => a[1].localeCompare(b[1]))
        .map(([k, t]) => `<option value="${escapeHtml(k)}">${escapeHtml(t)}</option>`).join('');
    sel.value = byKey.has(cur) ? cur : '';
}

// ---- Render ----
function renderImplementsTable() {
    updateImplementCount();
    renderImplementUseTiles();
    if (!_implOwnEdit) renderImplementOwned();   // typed counts survive a redraw
    populateImplementTypeFilter();
    populateImplementGroupFilter();
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.impl-check').forEach(cb => { cb.checked = false; });
    selectedImplementIds.clear();
    updateSelectedImplementCount();

    const selectAllBox = document.getElementById('selectAllImpl');
    if (selectAllBox) selectAllBox.checked = false;

    const query = (document.getElementById('implementSearch')?.value || '').toLowerCase().trim();
    const typeVal = document.getElementById('implementTypeFilter')?.value || '';
    const groupVal = document.getElementById('implementGroupFilter')?.value || '';
    const rows = globalImplements.filter(d =>
        (!typeVal || _toolNorm(d.equipmentType).toLowerCase() === typeVal)
        && (!groupVal || (groupVal === '__none__' ? !_toolNorm(d.group) : _toolNorm(d.group).toLowerCase() === groupVal))
        && (!query || `${d.profileName} ${d.brand || ''} ${d.equipmentType} ${d.group || ''} ${d.code || ''} ${d.operation} ${d.connectingType} ${d.workingWidth}`
            .toLowerCase().includes(query)));
    const shown = document.getElementById('implementShown');
    if (shown) shown.textContent = rows.length === globalImplements.length ? '' : `${rows.length} of ${globalImplements.length}`;

    const tbody = document.getElementById('implementBody');
    if (!tbody) return;

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="13" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            query || typeVal || groupVal ? 'No implements match your search'
                  : 'No implements yet. Click <strong>Add implement</strong> to get started.'
        }</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((d, i) => {
        const coaList = Array.isArray(d.chartOfAccounts) ? d.chartOfAccounts.filter(Boolean) : [];
        let coaCell;
        if (!coaList.length) {
            coaCell = '<span style="color:var(--text-light);font-size:11px">—</span>';
        } else if (coaList.length === 1) {
            coaCell = `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(coaList[0])}</span>`;
        } else {
            const first = `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(coaList[0])}</span>`;
            const rest = coaList.slice(1).map(c => `<span class="badge badge-cat" style="font-size:10px;margin:2px 0">${escapeHtml(c)}</span>`).join('');
            coaCell = `<div class="coa-cell">${first}<span class="coa-more" onclick="this.parentElement.classList.toggle('open');event.stopPropagation()">+${coaList.length - 1} more</span><div class="coa-dropdown">${rest}</div></div>`;
        }
        return `
        <tr>
            <td class="col-check"><input type="checkbox" class="impl-check" data-id="${escapeHtml(d.id)}" onchange="updateSelectedImplementCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Profile Name"><strong>${escapeHtml(d.profileName)}</strong>${typeof m3ImplementChip === 'function' ? m3ImplementChip(d) : ''}</td>
            <td data-label="Brand" class="fp-muted">${escapeHtml(d.brand || '') || '—'}</td>
            <td data-label="Equipment Type">${_toolNorm(d.equipmentType) ? `<span class="fp-chip fp-chip--neutral">${escapeHtml(_toolNorm(d.equipmentType))}</span>` : '<span class="fp-muted">—</span>'}</td>
            <td data-label="Implement Group">${_toolNorm(d.group) ? `<span class="fp-chip impl-group-chip">${escapeHtml(_toolNorm(d.group))}</span>` : '<span class="fp-muted">—</span>'}</td>
            <td data-label="Code">${escapeHtml(d.code || '')}</td>
            <td data-label="Working Width">${escapeHtml(d.workingWidth)}</td>
            <td data-label="Units" class="impl-units-cell">${(() => {
                const parts = implSites().map(s => [s, ownedOf(d, s)]).filter(x => x[1]);
                return parts.length ? parts.map(([s, n]) => `<span class="fp-chip fp-chip--neutral" title="${escapeHtml(s)}">${escapeHtml(siteShort(s))} ${n}</span>`).join(' ') : '<span class="fp-muted">—</span>';
            })()}</td>
            <td data-label="Operation">${escapeHtml(d.operation)}</td>
            <td data-label="Connecting Type">${escapeHtml(d.connectingType)}</td>
            <td data-label="Chart of Account" style="max-width:240px;white-space:nowrap">${coaCell}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Edit" aria-label="Edit ${escapeHtml(d.profileName || 'implement')}" onclick="editImplement(${jsArg(d.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                    <button class="btn btn-secondary" title="Delete" aria-label="Delete ${escapeHtml(d.profileName || 'implement')}" onclick="deleteImplement(${jsArg(d.id)})"><i class="fas fa-trash" style="color:var(--danger)" aria-hidden="true"></i></button>
                </div>
            </td>
        </tr>`;
    }).join('');
}

// ---- Selection ----
function toggleSelectAllImplements() {
    const checked = document.getElementById('selectAllImpl').checked;
    document.querySelectorAll('.impl-check').forEach(cb => { cb.checked = checked; });
    updateSelectedImplementCount();
}

function updateSelectedImplementCount() {
    selectedImplementIds.clear();
    document.querySelectorAll('.impl-check:checked').forEach(cb => selectedImplementIds.add(cb.dataset.id));
    const count = selectedImplementIds.size;
    const countEl = document.getElementById('selectedImplCount');
    const btn = document.getElementById('btnDeleteSelectedImpl');
    if (countEl) countEl.textContent = count;
    if (btn) btn.style.display = count > 0 ? '' : 'none';
    const gb = document.getElementById('btnGroupSelectedImpl');
    if (gb) gb.style.display = count > 0 && hasAccess('implements', 'edit') ? '' : 'none';
    const gc = document.getElementById('groupImplCount');
    if (gc) gc.textContent = count;
}

// Puts the ticked implements in one group at once (2.10.7).
function setGroupForSelectedImplements() {
    if (!requireEdit('implements')) return;
    const imps = globalImplements.filter(d => selectedImplementIds.has(d.id));
    if (!imps.length) return;
    const choices = masterListActive('implGroup') ? masterLists.implGroup : [...masterUsage('implGroup').keys()].sort((a, b) => a.localeCompare(b));
    const raw = prompt(`Group for ${imps.length} implement(s)` + (choices.length ? `:\n\n${choices.join('\n')}\n\nType one of the groups above` : '') + ' (leave empty to clear):', '');
    if (raw == null) return;
    const r = checkMasterValue('implGroup', raw);
    if (!r.ok) { showToast(`Implement Group "${r.value}" ${masterNotInList('implGroup')}`, 'warning'); return; }
    imps.forEach(imp => {
        const idx = globalImplements.findIndex(d => d.id === imp.id);
        if (_toolNorm(imp.group) === r.value) return;
        globalImplements[idx] = { ...imp, group: r.value, updatedAt: Date.now() };
        cloudPushImplement(globalImplements[idx]);
        logEvent({ action: 'update', unitId: imp.id, unitName: `[Implement] ${imp.profileName || ''}`, field: 'Implement Group', before: imp.group || '', after: r.value });
    });
    saveImplements();
    renderImplementsTable();
    showToast(r.value ? `${imps.length} implement(s) put in "${r.value}"` : `Group cleared on ${imps.length} implement(s)`, 'success');
}

// ---- Modal: Add / Edit ----
function showAddImplementForm() {
    if (!requireEdit('implements')) return;
    document.getElementById('implementModalTitle').textContent = 'Add Implement';
    document.getElementById('editImplementId').value = '';
    document.getElementById('implementForm').reset();
    renderChartOfAccountsInputs(['']);
    renderImplementOwnedInputs(null);
    populateMasterDatalists();
    document.getElementById('implementModal').classList.add('open');
}

function editImplement(id) {
    if (!requireEdit('implements')) return;
    const imp = globalImplements.find(d => d.id === id);
    if (!imp) return;

    document.getElementById('implementModalTitle').textContent = 'Edit Implement';
    document.getElementById('editImplementId').value = id;
    IMPLEMENT_FIELDS.forEach(f => {
        const el = document.getElementById(f.inputId);
        if (el) el.value = imp[f.key] || '';
    });
    renderChartOfAccountsInputs(imp.chartOfAccounts || ['']);
    renderImplementOwnedInputs(imp);
    populateMasterDatalists();
    document.getElementById('implementModal').classList.add('open');
}

function saveImplement(event) {
    event.preventDefault();
    if (!requireEdit('implements')) return;

    const id = document.getElementById('editImplementId').value;
    const data = {};
    IMPLEMENT_FIELDS.forEach(f => {
        const el = document.getElementById(f.inputId);
        data[f.key] = el ? el.value.trim() : '';
    });
    data.chartOfAccounts = collectChartOfAccounts();
    data.owned = collectImplementOwned();
    {
        const prev = id ? (globalImplements.find(d => d.id === id) || {}).brand : null;
        const r = checkMasterValue('brand', data.brand, prev);
        if (!r.ok) {
            showToast(`Brand "${r.value}" ${masterNotInList('brand')}`, 'warning');
            const el = document.getElementById('implBrand');
            if (el) el.focus();
            return;
        }
        data.brand = r.value;
    }
    {
        const prev = id ? (globalImplements.find(d => d.id === id) || {}).group : null;
        const r = checkMasterValue('implGroup', data.group, prev);
        if (!r.ok) {
            showToast(`Implement Group "${r.value}" ${masterNotInList('implGroup')}`, 'warning');
            document.getElementById('implGroup')?.focus();
            return;
        }
        data.group = r.value;
    }

    if (id) {
        // Update existing
        const idx = globalImplements.findIndex(d => d.id === id);
        if (idx !== -1) {
            const before = { ...globalImplements[idx] };
            // Units name an implement by its "Type — Brand" label. Found
            // BEFORE the record changes: afterwards their text no longer
            // resolves to it, and they would read as off-list.
            const oldRec = globalImplements[idx];
            const followers = (_toolNorm(before.equipmentType) !== _toolNorm(data.equipmentType) || _toolNorm(before.brand) !== _toolNorm(data.brand))
                ? unitsOfGroup(globalData, 'tractor').filter(u => u.implement && findImplementRecord(u.implement) === oldRec) : [];
            globalImplements[idx] = { ...before, ...data, updatedAt: Date.now() };
            saveImplements();
            cloudPushImplement(globalImplements[idx]);
            if (followers.length && hasAccess('editUnits', 'edit')) {
                const label = implementOptionLabel(globalImplements[idx]);
                updateUnitsBatch(new Map(followers.map(u => [u.id, { implement: label }])));
            }
            const moved = _toolNorm(before.equipmentType) !== _toolNorm(data.equipmentType)
                ? _carryLicenseRequirement(before.equipmentType, data.equipmentType) : '';
            if (followers.length || moved) showToast([followers.length ? `${followers.length} unit(s) now use the new name` : '', moved].filter(Boolean).join(' · '), 'info');
            // Audit log per changed field
            IMPLEMENT_FIELDS.forEach(f => {
                if (before[f.key] !== data[f.key]) {
                    logEvent({
                        action: 'update',
                        unitId: id,
                        unitName: `[Implement] ${data.profileName}`,
                        field: f.label,
                        before: before[f.key],
                        after: data[f.key]
                    });
                }
            });
            const ownTxt = o => Object.entries(o || {}).map(([s, n]) => `${siteShort(s)} ${n}`).join(', ') || '—';
            if (ownTxt(before.owned) !== ownTxt(data.owned)) {
                logEvent({ action: 'update', unitId: id, unitName: `[Implement] ${data.profileName}`, field: 'Actual units',
                           before: ownTxt(before.owned), after: ownTxt(data.owned) });
            }
            const beforeCoa = JSON.stringify(before.chartOfAccounts || []);
            const afterCoa = JSON.stringify(data.chartOfAccounts);
            if (beforeCoa !== afterCoa) {
                logEvent({
                    action: 'update',
                    unitId: id,
                    unitName: `[Implement] ${data.profileName}`,
                    field: 'Chart of Account',
                    before: (before.chartOfAccounts || []).join(', '),
                    after: data.chartOfAccounts.join(', ')
                });
            }
            showToast(`Implement "${data.profileName}" updated`, 'success');
        }
    } else {
        // Create new
        const newImp = {
            id: generateImplementId(),
            ...data,
            createdAt: Date.now(),
            updatedAt: Date.now()
        };
        globalImplements.push(newImp);
        saveImplements();
        cloudPushImplement(newImp);
        logEvent({
            action: 'add',
            unitId: newImp.id,
            unitName: `[Implement] ${newImp.profileName}`,
            after: newImp.equipmentType || newImp.profileName
        });
        showToast(`Implement "${newImp.profileName}" added`, 'success');
    }

    closeImplementModal();
    renderImplementsTable();
}

function closeImplementModal() {
    document.getElementById('implementModal').classList.remove('open');
}

// ---- Delete ----
function deleteImplement(id) {
    if (!requireEdit('implements')) return;
    const imp = globalImplements.find(d => d.id === id);
    if (!imp) return;
    if (!confirm(`Delete implement "${imp.profileName}"?`)) return;

    globalImplements = globalImplements.filter(d => d.id !== id);
    saveImplements();
    cloudDeleteImplement(id);
    logEvent({
        action: 'delete',
        unitId: imp.id,
        unitName: `[Implement] ${imp.profileName}`,
        before: imp.equipmentType || imp.profileName
    });
    renderImplementsTable();
    showToast(`Implement "${imp.profileName}" deleted`, 'success');
}

function deleteSelectedImplements() {
    if (!requireEdit('implements')) return;
    const count = selectedImplementIds.size;
    if (count === 0) return;
    if (!confirm(`Delete ${count} selected implement(s)?`)) return;

    const idSet = new Set(selectedImplementIds);
    const removed = globalImplements.filter(d => idSet.has(d.id));
    globalImplements = globalImplements.filter(d => !idSet.has(d.id));
    saveImplements();
    removed.forEach(imp => cloudDeleteImplement(imp.id));
    removed.forEach(imp => logEvent({
        action: 'delete',
        unitId: imp.id,
        unitName: `[Implement] ${imp.profileName}`,
        before: imp.equipmentType || imp.profileName
    }));
    renderImplementsTable();
    showToast(`${count} implement(s) deleted`, 'success');
}

// ---- Implements CSV: export / template / import ----
// Header aliases accepted on import (besides the canonical label).
function _implementColAliases(field) {
    const map = {
        equipmentType: ['Type of Equipment', 'Equipment Type'],
        profileName:   ['Profile Name', 'Profile'],
        workingWidth:  ['Working Width'],
        connectingType:['Connecting Type']
    };
    return map[field.key] || [field.label];
}

async function exportImplementsCSV() {
    if (!canCsv('export')) return;
    if (globalImplements.length === 0) { showToast('No implements to export', 'warning'); return; }
    const sites = implSites();
    const headers = ['No', ...IMPLEMENT_FIELDS.map(f => f.label), 'Chart of Account', ...sites.map(s => `Units ${s}`)];
    const rows = globalImplements.map((d, i) => [
        i + 1,
        ...IMPLEMENT_FIELDS.map(f => d[f.key] || ''),
        (Array.isArray(d.chartOfAccounts) ? d.chartOfAccounts.filter(Boolean) : []).join('; '),
        ...sites.map(s => ownedOf(d, s))
    ]);
    if (!await exportXlsx(otFileName('Implements'), headers, rows, 'Implements', { area: 'Implements' })) return;
    showToast(`${globalImplements.length} implement(s) exported to Excel`, 'success');
}

function downloadImplementTemplate() {
    if (!canCsv('export')) return;
    const headers = ['No', ...IMPLEMENT_FIELDS.map(f => f.label), 'Chart of Account'];
    // One example row (No is ignored on import).
    const sample = [1, 'JNR Leopard E 10.0', 'John Deere', 'Scooping', 'IMP-001', '0 m', '1.2 m', '0.8 m',
        'Tillage', '3', 'Center', 'Manual', 'Drawbar', 'iGrade',
        '159361_Scooping; 159201_Offset Harrow'];
    return exportXlsx('OT_Template_Implements-Import.xlsx', headers, [sample], 'Implements', { area: 'Implements (import template)', rows: 0 });
}

function handleImplementCSVImport(file) {
    if (!canCsv('full')) return;
    if (!requireEdit('implements')) return;
    showLoading(true);
    parseTableFile(file, {
        header: true,
        skipEmptyLines: true,
        complete: result => {
            const added = [];
            let rejected = 0;
            let duplicates = 0;
            let badBrand = 0;
            // Profile name + code identify an implement. Without this,
            // re-importing an export doubled the whole list.
            const implKey = o => `${String(o.profileName || '').trim().toLowerCase()}|${String(o.code || '').trim().toLowerCase()}`;
            const seenImpl = new Set(globalImplements.map(implKey));
            result.data.forEach(row => {
                const obj = { id: generateImplementId() };
                IMPLEMENT_FIELDS.forEach(f => {
                    obj[f.key] = (getValAny(row, _implementColAliases(f)) || '').toString().trim();
                });
                if (!obj.profileName) { rejected++; return; }
                if (obj.brand) {
                    const r = checkMasterValue('brand', obj.brand, null);
                    if (!r.ok) { badBrand++; return; }
                    obj.brand = r.value;
                }
                if (seenImpl.has(implKey(obj))) { duplicates++; return; }
                seenImpl.add(implKey(obj));
                const coaRaw = (getValAny(row, ['Chart of Account', 'Chart of Accounts', 'COA']) || '').toString();
                obj.chartOfAccounts = coaRaw.split(/[;\n]/).map(s => s.trim()).filter(Boolean);
                obj.createdAt = Date.now();
                obj.updatedAt = Date.now();
                added.push(obj);
            });

            if (added.length > 0) {
                globalImplements.push(...added);
                saveImplements();
                if (!suppressCloudWrites && window.cloud?.isReady) {
                    // A rejected import used to survive only on the importer's
                    // device: the rows rendered as normal implements, existed
                    // nowhere else, and vanished on the next snapshot with no
                    // explanation. Roll the rows back out and say so instead.
                    const addedIds = new Set(added.map(o => o.id));
                    window.cloud.saveImplements(added).catch(err => {
                        globalImplements = globalImplements.filter(o => !addedIds.has(o.id));
                        saveImplements();
                        renderImplementsTable();
                        cloudWriteFailed(err, {
                            what: `import of ${added.length} implement(s)`,
                            label: '[Implement] Import CSV',
                            resync: resyncImplements
                        });
                    });
                }
                logEvent({ action: 'add', unitName: '[Implement] Import CSV', after: `${added.length} implement(s)` });
                renderImplementsTable();
            }

            showLoading(false);
            const msg = `Implement import: ${added.length} added` + (rejected ? `, ${rejected} skipped (Profile Name empty)` : '')
                + (duplicates ? `, ${duplicates} skipped (Profile Name + Code already exist)` : '')
                + (badBrand ? `, ${badBrand} skipped (brand not in the Brand list)` : '');
            showToast(msg, added.length ? 'success' : 'warning');
        },
        error: err => {
            showToast('Failed to read CSV: ' + err.message, 'error');
            showLoading(false);
        }
    });
}

// ============================================================
// DAMAGE LOG (KERUSAKAN)
// ============================================================

function generateDamageId() {
    return 'dmg_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

// ---- Photo: compress/resize an image File to a JPEG data URL ----
// Resizes to DAMAGE_PHOTO_MAX_DIM on the longest side, then lowers quality
// until the data URL fits under DAMAGE_PHOTO_MAX_BYTES (Firestore 1MB doc cap).
// opts lets a caller ask for a tighter budget than the damage-photo defaults —
// a work log holds several photos in one document, so each gets less room.
function compressImageToDataURL(file, opts = {}) {
    const maxDim = opts.maxDim || DAMAGE_PHOTO_MAX_DIM;
    const maxBytes = opts.maxBytes || DAMAGE_PHOTO_MAX_BYTES;
    const startQuality = opts.quality || DAMAGE_PHOTO_QUALITY;
    return new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onerror = () => reject(new Error('Failed to read the file'));
        reader.onload = () => {
            const img = new Image();
            img.onerror = () => reject(new Error('The file is not a valid image'));
            img.onload = () => {
                let { width, height } = img;
                const max = maxDim;
                if (width > height && width > max) { height = Math.round(height * max / width); width = max; }
                else if (height > max) { width = Math.round(width * max / height); height = max; }
                const canvas = document.createElement('canvas');
                canvas.width = width; canvas.height = height;
                canvas.getContext('2d').drawImage(img, 0, 0, width, height);
                let q = startQuality;
                let out = canvas.toDataURL('image/jpeg', q);
                while (out.length > maxBytes && q > 0.3) {
                    q -= 0.1;
                    out = canvas.toDataURL('image/jpeg', q);
                }
                resolve(out);
            };
            img.src = reader.result;
        };
        reader.readAsDataURL(file);
    });
}

// The damage form has two photo slots: 'before' — the photo of the damage,
// the one every record has always had — and 'after', taken once it is
// repaired. Each has its own input, preview and loading line.
const DMG_PHOTO_SLOTS = {
    before: { input: 'dmgPhotoInput', wrap: 'dmgPhotoPreviewWrap', img: 'dmgPhotoPreview', loading: 'dmgPhotoLoading' },
    after:  { input: 'dmgAfterInput', wrap: 'dmgAfterPreviewWrap', img: 'dmgAfterPreview', loading: 'dmgAfterLoading' }
};

async function handleDamagePhotoChange(event, side) {
    const file = event.target.files && event.target.files[0];
    event.target.value = '';
    if (!file) return;
    if (!file.type.startsWith('image/')) {
        showToast('The file must be an image (photo)', 'warning');
        return;
    }
    const gen = _dmgFormGen;
    _dmgPhotoBusy++;
    try {
        const data = await compressImageToDataURL(file);
        // The form was closed, or opened for another record, meanwhile.
        if (gen !== _dmgFormGen || !document.getElementById('damageModal').classList.contains('open')) return;
        if (side === 'after') { _dmgAfterData = data; _dmgAfterDirty = true; _dmgAfterLoading = false; }
        else { _dmgPhotoData = data; _dmgPhotoDirty = true; _dmgPhotoLoading = false; }
        setDamagePhotoPreview(side === 'after' ? 'after' : 'before');
    } catch (err) {
        showToast(err.message || 'Failed to process the photo', 'error');
    } finally {
        if (gen === _dmgFormGen) _dmgPhotoBusy = Math.max(0, _dmgPhotoBusy - 1);
    }
}

// No side = both slots.
function setDamagePhotoPreview(side) {
    if (!side) { setDamagePhotoPreview('before'); setDamagePhotoPreview('after'); return; }
    const ids = DMG_PHOTO_SLOTS[side];
    const data = side === 'after' ? _dmgAfterData : _dmgPhotoData;
    const busy = side === 'after' ? _dmgAfterLoading : _dmgPhotoLoading;
    const wrap = document.getElementById(ids.wrap);
    const img = document.getElementById(ids.img);
    if (!wrap || !img) return;
    const loading = document.getElementById(ids.loading);
    if (loading) loading.style.display = (busy && !data) ? '' : 'none';
    if (data) {
        img.src = data;
        wrap.style.display = '';
    } else {
        img.removeAttribute('src');
        wrap.style.display = 'none';
    }
}

function removeDamagePhoto(side) {
    side = side === 'after' ? 'after' : 'before';
    // Removing also ends any wait for the old one: its load is ignored now.
    if (side === 'after') { _dmgAfterData = ''; _dmgAfterDirty = true; _dmgAfterLoading = false; }
    else { _dmgPhotoData = ''; _dmgPhotoDirty = true; _dmgPhotoLoading = false; }
    const input = document.getElementById(DMG_PHOTO_SLOTS[side].input);
    if (input) input.value = '';
    setDamagePhotoPreview(side);
}

// ============================================================
// DAMAGE PHOTOS — stored apart from the record, fetched on demand
// ------------------------------------------------------------
// Same arrangement as work-log photos, for the same reason and with the same
// three rules. damageRecords is subscribed whole with no limit(), so an inline
// data URL was pulled down by every device on every app open — roughly 150 KB
// per photo, never expiring. It also rode along into localStorage through
// saveDamages(), where a few dozen photos exhausted the ~5 MB origin quota and
// took unit saves and the automatic backup ring down with it.
//
// The record keeps only hasPhoto. The image lives in damagePhotos/{recordId}
// and is read one document at a time, when somebody opens it. This collection
// must never be subscribed.
// ============================================================

const _dmgPhotoCache = new Map();   // damage record id -> data URL
// The photo after the repair: damagePhotos/{recordId}__after, flagged on the
// record by hasAfterPhoto. Same rules, same fetch-on-open.
const _dmgAfterCache = new Map();   // damage record id -> data URL

function damageHasPhoto(rec) {
    if (!rec) return false;
    // Records written before the split still carry the image inline. An empty
    // string means the inline copy was cleared on migration, so fall through to
    // hasPhoto rather than reporting none.
    if (rec.photo) return true;
    return !!rec.hasPhoto;
}

function damageHasAfterPhoto(rec) {
    return !!(rec && rec.hasAfterPhoto);
}

// A miss is not remembered: a photo sent from another phone that has not
// reached the server yet would otherwise read "not found" until a reload.
// 2.43.2: the placeholder a form shows for a photo still on another phone (see
// firebase-init.js isWaitingPhoto): never cached, copied or put in a report.
const _isWaitingPh = s => !!(s && window.cloud && window.cloud.isWaitingPhoto && window.cloud.isWaitingPhoto(s));
async function loadDamagePhoto(id) {
    const rec = globalDamages.find(d => d.id === id);
    if (rec && rec.photo) return rec.photo;
    if (_dmgPhotoCache.get(id)) return _dmgPhotoCache.get(id);
    if (!window.cloud || !window.cloud.getDamagePhoto) return '';
    const photo = await window.cloud.getDamagePhoto(id);
    if (photo && !_isWaitingPh(photo)) _dmgPhotoCache.set(id, photo);
    return photo;
}

async function loadDamageAfterPhoto(id) {
    if (_dmgAfterCache.get(id)) return _dmgAfterCache.get(id);
    if (!window.cloud || !window.cloud.getDamageAfterPhoto) return '';
    const photo = await window.cloud.getDamageAfterPhoto(id);
    if (photo && !_isWaitingPh(photo)) _dmgAfterCache.set(id, photo);
    return photo;
}

function damagePhotoCaption(rec, side) {
    if (side === 'after') return rec && rec.resolvedAt ? `After · repaired ${rec.resolvedAt}` : 'After repair';
    return rec && rec.date ? `Before · ${rec.date}` : 'Before';
}

// Opens a damage record's photos at the side that was tapped. That side shows
// as soon as it is here — on a weak signal it used to wait for the other
// side's download too. The other side (each lives in its own document) is
// fetched after and joins the open viewer, so the two can be flipped or put
// side by side. The tapped side failing is said, and nothing opens; the other
// side failing only leaves it out.
async function openDamagePhotos(id, side, btn) {
    const want = side === 'after' ? 'after' : 'before';
    const other = want === 'after' ? 'before' : 'after';
    const rec = globalDamages.find(d => d.id === id) || null;
    const load = s => (s === 'after' ? loadDamageAfterPhoto : loadDamagePhoto)(id);
    const original = btn ? btn.innerHTML : '';
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i>'; }
    let first = '';
    try {
        first = await load(want);
    } catch (err) {
        console.error('[damage] photo load failed:', err);
        showToast(navigator.onLine
            ? 'Failed to load the damage photo'
            : 'The photo needs a signal to load', 'error');
        return;
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = original; }
    }
    if (!first) { showToast('Photo not found', 'warning'); return; }
    openPhotoLightbox(first, 0, { captions: [damagePhotoCaption(rec, want)] });

    if (!(other === 'after' ? damageHasAfterPhoto(rec) : damageHasPhoto(rec))) return;
    let second = '';
    try { second = await load(other); } catch (err) { console.warn('[damage] other photo load failed:', err); }
    // Only while the viewer still shows just the tapped photo.
    if (!second || _lightboxPhotos.length !== 1 || _lightboxPhotos[0] !== first) return;
    openPhotoLightbox(want === 'after' ? [second, first] : [first, second], want === 'after' ? 1 : 0,
        { captions: [damagePhotoCaption(rec, 'before'), damagePhotoCaption(rec, 'after')], compare: true });
}

// One-shot move of inline photos into damagePhotos, mirroring the work-log
// migration that has already run in production.
//
// Order matters and is deliberate: the photo document is written FIRST and the
// inline copy cleared only after that write is confirmed. Interrupted halfway,
// the photo exists in two places — never in none. The flag is only set once the
// whole pass succeeds, so a failure simply retries on the next snapshot instead
// of leaving records stranded.
let _dmgPhotoMigrationRunning = false;
function migrateDamagePhotosIfNeeded() {
    if (_dmgPhotoMigrationRunning) return;
    if (!isOwner || !isOwner()) return;
    if (localStorage.getItem(DAMAGE_PHOTOS_SPLIT_KEY) === '1') return;
    if (!window.cloud || !window.cloud.saveDamagePhoto) return;
    if (!Array.isArray(globalDamages) || globalDamages.length === 0) return;

    const pending = globalDamages.filter(d => d.photo);
    if (pending.length === 0) {
        localStorage.setItem(DAMAGE_PHOTOS_SPLIT_KEY, '1');
        return;
    }
    if (!navigator.onLine) return;   // retried on the next snapshot

    _dmgPhotoMigrationRunning = true;
    console.log(`[dmg-photos] moving photos out of ${pending.length} damage records...`);
    (async () => {
        let moved = 0;
        for (const d of pending) {
            const photo = d.photo;
            await window.cloud.saveDamagePhoto(d.id, photo);
            _dmgPhotoCache.set(d.id, photo);
            await window.cloud.saveDamage({ ...d, photo: '', hasPhoto: true });
            moved++;
        }
        return moved;
    })().then(moved => {
        localStorage.setItem(DAMAGE_PHOTOS_SPLIT_KEY, '1');
        try {
            logEvent({
                action: 'migrate',
                unitName: '-',
                field: 'damage photo',
                after: `${moved} record(s) moved to the damagePhotos collection`
            });
        } catch (e) {}
        console.log(`[dmg-photos] done — ${moved} damage records migrated`);
    }).catch(err => {
        console.error('[dmg-photos] migration failed:', err);
        if (err && err.code === 'permission-denied') showDamageRulesBanner();
    }).finally(() => {
        _dmgPhotoMigrationRunning = false;
    });
}

// Renders a damage record's photos: Before (the damage) and After (the
// repair), each a button carrying the fetch — never an <img> holding the image
// itself. opts.addAfter adds a "+ After" button on a repaired record that has
// no After photo yet, for whoever may edit damage records.
function damagePhotoButtons(rec, opts) {
    const dash = '<span style="color:var(--text-light);font-size:11px">—</span>';
    if (!rec) return dash;
    // Carries a word, not just the icon: a one-glyph button is a poor tap
    // target on a phone, and it disappears entirely if the icon font does not
    // load — which is exactly when a field device is on a bad connection.
    const btns = [];
    if (damageHasPhoto(rec)) {
        btns.push(`<button type="button" class="wl-photo-btn dmg-ph dmg-ph--before" title="Photo of the damage (before repair)"
            aria-label="View the photo before repair"
            onclick="event.stopPropagation();openDamagePhotos(${jsArg(rec.id)}, 'before', this)"><i class="fas fa-image"></i> Before</button>`);
    }
    if (damageHasAfterPhoto(rec)) {
        btns.push(`<button type="button" class="wl-photo-btn dmg-ph dmg-ph--after" title="Photo after repair"
            aria-label="View the photo after repair"
            onclick="event.stopPropagation();openDamagePhotos(${jsArg(rec.id)}, 'after', this)"><i class="fas fa-image"></i> After</button>`);
    } else if (opts && opts.addAfter && rec.resolved && hasAccess('damage', 'edit')) {
        btns.push(`<button type="button" class="wl-photo-btn dmg-ph dmg-ph--add" title="Add a photo of the repaired unit"
            aria-label="Add the photo after repair"
            onclick="event.stopPropagation();openDamageRepair(${jsArg(rec.id)})">+ After</button>`);
    }
    return btns.length ? `<span class="dmg-ph-group">${btns.join('')}</span>` : dash;
}

// ---- Lightbox (view full-size photo) ----
// Takes one photo or a whole set. A work log can hold four, and they are now
// fetched together, so paging through them beats opening each separately.
// opts.captions labels each photo (Before / After); opts.compare offers a
// side-by-side view of the set.
let _lightboxPhotos = [];
let _lightboxIndex = 0;
let _lightboxCaptions = [];
let _lightboxCanCompare = false;
let _lightboxCompare = false;

function openPhotoLightbox(src, index, opts) {
    const raw = Array.isArray(src) ? src : [src];
    const caps = (opts && Array.isArray(opts.captions)) ? opts.captions : [];
    // Captions stay paired with their photo when an empty one is dropped.
    const pairs = raw.map((s, i) => [s, caps[i] || '']).filter(p => p[0]);
    if (!pairs.length) return;
    const box = document.getElementById('photoLightbox');
    if (!box) return;
    _lightboxPhotos = pairs.map(p => p[0]);
    _lightboxCaptions = pairs.map(p => p[1]);
    _lightboxIndex = Math.min(Math.max(Number(index) || 0, 0), pairs.length - 1);
    _lightboxCanCompare = !!(opts && opts.compare) && pairs.length > 1;
    _lightboxCompare = false;
    renderPhotoLightbox();
    box.classList.add('open');
}

function renderPhotoLightbox() {
    const compare = _lightboxCompare && _lightboxCanCompare;
    const box = document.getElementById('photoLightbox');
    if (box) box.classList.toggle('photo-lightbox--compare', compare);
    const img = document.getElementById('photoLightboxImg');
    if (img) {
        img.src = _lightboxPhotos[_lightboxIndex] || '';
        img.alt = _lightboxCaptions[_lightboxIndex] || 'Photo';
        img.style.display = compare ? 'none' : '';
    }
    // Built as nodes, not markup: a caption carries a date typed by a person.
    const cmp = document.getElementById('photoLightboxCompare');
    if (cmp) {
        cmp.textContent = '';
        cmp.style.display = compare ? '' : 'none';
        if (compare) _lightboxPhotos.forEach((src, i) => {
            const fig = document.createElement('figure');
            fig.className = 'photo-lightbox__fig';
            fig.title = 'Show this photo on its own';
            fig.onclick = e => { e.stopPropagation(); _lightboxCompare = false; _lightboxIndex = i; renderPhotoLightbox(); };
            const im = document.createElement('img');
            im.src = src;
            im.alt = _lightboxCaptions[i] || 'Photo';
            fig.appendChild(im);
            if (_lightboxCaptions[i]) {
                const cap = document.createElement('figcaption');
                cap.textContent = _lightboxCaptions[i];
                fig.appendChild(cap);
            }
            cmp.appendChild(fig);
        });
    }
    const caption = document.getElementById('photoLightboxCaption');
    if (caption) {
        const text = compare ? '' : (_lightboxCaptions[_lightboxIndex] || '');
        caption.textContent = text;
        caption.style.display = text ? '' : 'none';
    }
    const many = _lightboxPhotos.length > 1 && !compare;
    ['photoLightboxPrev', 'photoLightboxNext'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.style.display = many ? '' : 'none';
    });
    const count = document.getElementById('photoLightboxCount');
    if (count) {
        count.style.display = many ? '' : 'none';
        count.textContent = `${_lightboxIndex + 1} / ${_lightboxPhotos.length}`;
    }
    const mode = document.getElementById('photoLightboxMode');
    if (mode) {
        mode.style.display = _lightboxCanCompare ? '' : 'none';
        mode.innerHTML = compare ? '<i class="fas fa-square"></i> One at a time'
                                 : '<i class="fas fa-table-columns"></i> Side by side';
    }
}

function togglePhotoLightboxCompare() {
    if (!_lightboxCanCompare) return;
    _lightboxCompare = !_lightboxCompare;
    renderPhotoLightbox();
}

// Wraps around, so holding one arrow never dead-ends.
function stepPhotoLightbox(delta) {
    if (_lightboxPhotos.length < 2 || _lightboxCompare) return;
    const n = _lightboxPhotos.length;
    _lightboxIndex = (_lightboxIndex + delta + n) % n;
    renderPhotoLightbox();
}

function closePhotoLightbox() {
    const box = document.getElementById('photoLightbox');
    if (box) box.classList.remove('open', 'photo-lightbox--compare');
    const cmp = document.getElementById('photoLightboxCompare');
    if (cmp) cmp.textContent = '';
    _lightboxPhotos = [];
    _lightboxCaptions = [];
    _lightboxCanCompare = false;
    _lightboxCompare = false;
}

document.addEventListener('keydown', e => {
    const box = document.getElementById('photoLightbox');
    if (!box || !box.classList.contains('open')) return;
    // Stopped here: the global Escape handler runs next and would close the
    // dialog underneath too — with an unsaved photo in it.
    if (e.key === 'Escape')     { closePhotoLightbox(); e.stopImmediatePropagation(); return; }
    if (e.key === 'ArrowLeft')  { stepPhotoLightbox(-1); }
    if (e.key === 'ArrowRight') { stepPhotoLightbox(1); }
});

// ============================================================
// UNIT PROFILE (Profil Unit) — one panel with everything about a unit
// ============================================================

function closeUnitProfile() {
    document.getElementById('unitProfileModal').classList.remove('open');
}

// ---- Global unit search (topbar) — jumps straight to a unit's profile ----
function closeGlobalSearch() {
    const box = document.getElementById('globalSearchResults');
    if (box) { box.innerHTML = ''; box.style.display = 'none'; }
    document.body.classList.remove('gsearch-open');
}

function renderGlobalSearchResults() {
    const input = document.getElementById('globalSearch');
    const box = document.getElementById('globalSearchResults');
    if (!input || !box) return;
    const q = input.value.toLowerCase().trim();
    if (!q) { closeGlobalSearch(); return; }
    const hits = globalData.filter(u => (isHeavy(u)
        ? `${u.name} ${u.sn} ${u.brand || ''} ${u.model} ${u.site} ${u.machineType || ''} ${u.assetCode || ''}`
        : `${u.name} ${u.sn} ${u.model} ${u.site}`).toLowerCase().includes(q)).slice(0, 8);
    if (!hits.length) {
        box.innerHTML = '<div class="global-search__empty">No matching units</div>';
        // 'block', not '': the stylesheet hides the box by default, so
        // clearing the inline style kept every result invisible.
        box.style.display = 'block';
        document.body.classList.add('gsearch-open');
        return;
    }
    // Buttons, so Tab and the arrow keys reach every result, not only the first.
    box.innerHTML = hits.map(u => `
        <button type="button" class="global-search__item" onclick="openUnitFromSearch(${jsArg(u.id)})">
            <span class="global-search__name">${escapeHtml(u.name || '(unnamed)')}</span>
            <span class="global-search__meta"><span class="mono">${escapeHtml(u.sn || '')}</span>${u.site ? ' · ' + escapeHtml(u.site) : ''}${isHeavy(u) ? ' · ' + escapeHtml(UNIT_GROUPS.heavy.shortLabel) : ''}</span>
        </button>`).join('');
    box.style.display = 'block';
    document.body.classList.add('gsearch-open');
}

function openUnitFromSearch(id) {
    closeGlobalSearch();
    const input = document.getElementById('globalSearch');
    if (input) input.value = '';
    showUnitProfile(id);
}

function showUnitProfile(id) {
    const u = globalData.find(d => d.id === id);
    if (!u) { showToast(unitOutsideScope(id) ? 'This unit is outside your access (or no longer exists)' : 'Unit not found', 'warning'); return; }
    document.getElementById('unitProfileModal').dataset.unitId = id;

    document.getElementById('unitProfileTitle').textContent = u.name || u.sn || 'Unit Profile';
    const profSub = document.getElementById('unitProfileSub');
    if (profSub) profSub.textContent = [isHeavy(u) ? [u.brand, u.model].filter(Boolean).join(' ') : u.model, u.site].filter(Boolean).join(' · ');
    document.getElementById('unitProfileEditBtn').onclick = () => { closeUnitProfile(); editUnit(id); };
    document.getElementById('unitProfileHistoryBtn').onclick = () => showHistory(id);
    if (typeof m3SetUnitButton === 'function') m3SetUnitButton(u);   // 2.44.0: its 3D model, when one shows it

    const snLc = (u.sn || '').toLowerCase();
    const dash = '<span style="color:var(--text-light)">—</span>';
    const val = v => v ? escapeHtml(v) : dash;

    // When the unit's implement text matches a record in the Implements
    // database, show its key specs under the value.
    const impMatch = matchImplementForUnit(u.implement);
    const impDetail = impMatch
        ? [impMatch.brand, impMatch.code, impMatch.workingWidth ? `WW ${impMatch.workingWidth}` : '']
            .filter(Boolean).map(escapeHtml).join(' · ')
        : '';
    const impVal = u.implement
        ? `<span style="text-align:right">${escapeHtml(u.implement)}${impDetail ? `<div style="font-size:11px;color:var(--text-light);margin-top:2px">${impDetail}</div>` : ''}</span>`
        : dash;

    const heavyUnit = isHeavy(u);
    const snCell = u.sn ? `<span style="font-family:var(--font-mono);font-size:12px">${escapeHtml(u.sn)}</span>` : dash;
    const catCell = u.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(u.userCategory)}</span>` : dash;
    const identity = (heavyUnit ? [
        ['Group', `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(UNIT_GROUPS.heavy.label)}</span>`],
        ['Brand', val(u.brand)],
        ['Model', val(u.model)],
        ['Serial Number', snCell],
        ['Machine Type', val(u.machineType)],
        ['Asset No.', val(u.assetCode)],
        ['Work Tool', val(u.workTool)],
        ['Site', val(u.site)],
        ['Year Received', val(u.yearReceived)],
        ['User Category', catCell]
    ] : [
        ['Model', val(u.model)],
        ['Serial Number', u.sn ? `<span style="font-family:var(--font-mono);font-size:12px">${escapeHtml(u.sn)}</span>` : dash],
        ['Implement', impVal],
        ['Site', val(u.site)],
        ['Year Received', val(u.yearReceived)],
        ['User Category', u.userCategory ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(u.userCategory)}</span>` : dash]
    ]).map(([l, v]) => `<div class="profile-row"><dt class="profile-row__label">${l}</dt><dd>${v}</dd></div>`).join('');

    const statusBadge = isGood(u.status)
        ? '<span class="badge badge-good"><i class="fas fa-check"></i> Good</span>'
        : `<span class="badge badge-breakdown"><i class="fas fa-xmark"></i> ${escapeHtml(u.status || 'Breakdown')}</span>`;
    // The unit's own group's components: an excavator used to show four red
    // John Deere chips it never had.
    const compRow = groupDef(unitGroupOf(u)).components.map(c => {
        const label = c.label;
        const good = isGood(u[c.key]), na = isNotInstalled(u[c.key]);
        const state = good ? 'Good' : (clean(u[c.key]) ? escapeHtml(clean(u[c.key])) : 'Not set');
        return `<div class="profile-comp ${good ? 'ok' : na ? 'na' : 'bad'}"><i class="fas fa-${good ? 'circle-check' : na ? 'circle-minus' : 'circle-xmark'}" aria-hidden="true"></i> ${label}<span class="profile-comp__state">${state}</span></div>`;
    }).join('');
    const dmg = globalDamages
        .filter(r => r.unitId === id || (snLc && (r.sn || '').toLowerCase() === snLc))
        .sort((a, b) => (b.date || '').localeCompare(a.date || ''));
    // A unit in breakdown leads with why, for how long, and a way to its open
    // damage records (design F callout).
    const downFor = !isGood(u.status) && u.breakdownStartedAt ? `Down ${formatDuration(Date.now() - u.breakdownStartedAt)}` : '';
    const openDmg = dmg.filter(r => !r.resolved).length;
    const dmgLink = openDmg && hasAccess('damage', 'view')
        ? `<button type="button" class="profile-note__link" onclick="closeUnitProfile(); goDecision(${jsArg(`damage:${unitGroupOf(u)}:unit:${id}`)})">${
            openDmg === 1 ? 'Open damage record' : `Open ${openDmg} damage records`}</button>` : '';
    const bdReason = !isGood(u.status)
        ? `<div class="profile-note profile-note--bad"><i class="fas fa-triangle-exclamation" aria-hidden="true"></i>
            <div><strong>${escapeHtml(u.status || 'Breakdown')}${u.breakdownReason ? ' — ' + escapeHtml(u.breakdownReason) : ''}</strong>${downFor ? `<span class="profile-note__sub">${downFor}</span>` : ''}${dmgLink}</div></div>` : '';
    const stray = strayGroupFields(u);
    const strayNote = stray.length
        ? `<div class="profile-note"><i class="fas fa-triangle-exclamation"></i> This unit carries ${stray.length} field(s) belonging to another group — see Decision Inbox → Data Check.</div>` : '';

    const licenses = ['gps', 'display'].map(kind => {
        const label = kind === 'gps' ? 'GPS License' : 'Display License';
        const end = licenseExpiryEnd(u, kind);
        return `<div class="profile-row profile-row--lic"><span class="profile-row__label">${label}</span>
            <span style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;justify-content:flex-end">${licenseTypeBadge(u, kind)} ${licenseBadgeFor(u, kind)}${end ? ` <span style="font-size:11.5px;color:var(--text-secondary)">exp ${escapeHtml(end)}</span>` : ''}</span></div>`;
    }).join('');

    const dmgHtml = dmg.length ? dmg.map(r => `
        <div class="profile-item">
            <span class="profile-item__date">${escapeHtml(r.date || '')}</span>
            <span class="badge badge-breakdown" style="font-size:10px">${escapeHtml(damageTypeLabel(r.damageType))}</span>
            ${r.component ? `<span class="badge badge-cat" style="font-size:10px">${escapeHtml(r.component)}</span>` : ''}
            <span class="profile-item__text" title="${escapeHtml(r.description || '')}">${escapeHtml((r.description || '').slice(0, 60))}</span>
            ${damageHasPhoto(r) || damageHasAfterPhoto(r) ? damagePhotoButtons(r) : ''}
        </div>`).join('')
        : '<div class="profile-empty">No damage records yet.</div>';

    const dist = globalLicenseStock
        .filter(r => r.txnType === 'OUT' && (r.unitId === id || (snLc && (r.sn || '').toLowerCase() === snLc)))
        .sort((a, b) => (b.date || '').localeCompare(a.date || ''));
    const distHtml = dist.length ? dist.map(r => `
        <div class="profile-item">
            <span class="profile-item__date">${escapeHtml(r.date || '')}</span>
            <span class="badge badge-good" style="font-size:10px">${escapeHtml(r.licenseType || '')}</span>
            <span style="font-size:12px">× ${Number(r.qty) || 0}</span>
            ${r.note ? `<span class="profile-item__text" title="${escapeHtml(r.note)}">${escapeHtml(r.note.slice(0, 40))}</span>` : ''}
        </div>`).join('')
        : '<div class="profile-empty">No license distributions yet.</div>';

    const hist = u.downtimeHistory || [];
    const downParts = hist.slice(-5).reverse().map(iv =>
        `<div class="profile-item"><span class="profile-item__date">${new Date(iv.start).toLocaleDateString()}</span><span style="font-size:12px">${formatDuration(iv.durationMs)}</span></div>`);
    if (u.breakdownStartedAt) {
        downParts.unshift(`<div class="profile-item"><span class="badge badge-breakdown" style="font-size:10px">In breakdown</span><span style="font-size:12px">${formatDuration(Date.now() - u.breakdownStartedAt)}</span></div>`);
    }
    const downHtml = downParts.length ? downParts.join('') : '<div class="profile-empty">No downtime history.</div>';

    // Who has worked on this machine — newest first, capped like the other lists.
    const work = workLogsForUnit(u.id, u.sn);
    const workHtml = work.length ? work.slice(0, 8).map(w => `
        <div class="profile-item">
            <span class="profile-item__date">${escapeHtml(w.date || '')}</span>
            <span style="font-size:12px"><strong>${escapeHtml(memberNameOf(w))}</strong></span>
            <span style="font-size:12px;color:var(--text-light)">${escapeHtml(formatMinutes(workLogMinutes(w)))}</span>
            ${w.task ? `<span class="profile-item__text" title="${escapeHtml(w.task)}">${escapeHtml(w.task.slice(0, 40))}</span>` : ''}
        </div>`).join('')
        : '<div class="profile-empty">No work reports for this unit yet.</div>';

    // Devices from the warehouse currently fitted to this machine.
    const fitted = devicesForUnit(u.id);
    const fittedHtml = fitted.length ? fitted.map(d => `
        <div class="profile-item">
            <span class="badge badge-cat" style="font-size:10px">${escapeHtml(d.type || 'Device')}</span>
            <span style="font-family:monospace;font-size:12px">${escapeHtml(d.sn || '')}</span>
            ${d.note ? `<span class="profile-item__text" title="${escapeHtml(d.note)}">${escapeHtml(d.note.slice(0, 30))}</span>` : ''}
        </div>`).join('')
        : '<div class="profile-empty">No warehouse devices registered to this unit.</div>';

    // Design F: status and parts first (with the breakdown callout), then
    // licences, then the identity as a two-column list; the record lists
    // follow as cards.
    document.getElementById('unitProfileBody').innerHTML = `
        <div class="profile-grid">
            <div class="profile-section profile-section--status">
                <div class="profile-section__title">Status</div>
                ${bdReason || `<div class="profile-status">${statusBadge}</div>`}
                <div class="profile-section__title profile-section__title--sub">${heavyUnit ? 'Components' : 'Parts'}</div>
                <div class="profile-comps">${compRow}</div>
                ${strayNote}
                ${heavyUnit ? '' : `<div class="profile-section__title profile-section__title--sub">Licenses</div>
                ${licenses}`}
            </div>
            <div class="profile-section profile-section--identity">
                <div class="profile-section__title">Identity</div>
                <dl class="profile-dl">${identity}</dl>
                ${u.remarks ? `<div class="profile-note">${escapeHtml(u.remarks)}</div>` : ''}
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Damage History (${dmg.length})</div>
                <div class="profile-list">${dmgHtml}</div>
            </div>
            ${heavyUnit ? '' : `<div class="profile-section">
                <div class="profile-section__title">License Distribution (${dist.length})</div>
                <div class="profile-list">${distHtml}</div>
            </div>`}
            <div class="profile-section">
                <div class="profile-section__title">Attachments</div>
                <div class="profile-attach">${renderAttachCell(u)}</div>
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Downtime</div>
                <div class="profile-list">${downHtml}</div>
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Team Work (${work.length})</div>
                <div class="profile-list">${workHtml}</div>
            </div>
            <div class="profile-section">
                <div class="profile-section__title">Installed Devices (${fitted.length})</div>
                <div class="profile-list">${fittedHtml}</div>
            </div>
            ${typeof unitJobsProfileHtml === 'function' ? unitJobsProfileHtml(u) : ''}
        </div>`;

    document.getElementById('unitProfileModal').classList.add('open');
}

// ---- Storage ----
function loadDamages() {
    try {
        const raw = localStorage.getItem(DAMAGE_STORAGE_KEY);
        applyUnitScopeToData({ damages: raw ? JSON.parse(raw) : [] });
    } catch (e) {
        applyUnitScopeToData({ damages: [] });
    }
    updateDamageCount();
    return globalDamages.length > 0;
}

function saveDamages() {
    if (isUnitScoped()) return;
    try {
        localStorage.setItem(DAMAGE_STORAGE_KEY, JSON.stringify(globalDamages));
        checkStorageUsage(); // photos are the main storage driver
    } catch (e) {
        showToast('Storage is full. Damage record not saved.', 'error');
    }
}

function updateDamageCount() {
    const el = document.getElementById('damageCount');
    if (el) el.textContent = `${globalDamages.length} damage records`;
}

// Apply the current search + type filter and sort newest-first. Shared by the
// table renderer and the CSV export so both stay in sync.
// Kerusakan opens per equipment group from the sidebar. '' = both.
let damageGroup = '';

// A record follows its live unit; one whose unit is gone keeps the group it
// was stamped with (heavy records carry unitGroup:'heavy', tractor ones none).
function damageGroupOfRecord(d) {
    const u = liveUnitFor(d);
    if (u) return unitGroupOf(u);
    return d && d.unitGroup === 'heavy' ? 'heavy' : 'tractor';
}

function setDamageGroup(g) {
    const sc = effectiveUnitScope();
    if (sc === 'tractor' || sc === 'heavy') g = sc;
    damageGroup = (g === 'tractor' || g === 'heavy') ? g : '';
    const sel = document.getElementById('damageGroupFilter');
    if (sel && sel.value !== damageGroup) sel.value = damageGroup;
    if (currentView === 'damage') { populateDamageUnitSelect(); renderDamageTable(); }
    markActiveNav();
}

// One unit's records, opened from its "N open damage" chip or Data Check —
// matched by the live unit, as the chip counts them, not by search text (a
// corrected SN, or SN1 also matching SN10). Typing a search drops it.
let damageUnitFilter = '';
function clearDamageUnitFilter() {
    damageUnitFilter = '';
    renderDamageTable();
}

// The Repair filter: '' any, 'open', 'repaired'.
function damageRepairMatch(d, val) {
    if (val === 'open') return !d.resolved;
    if (val === 'repaired') return !!d.resolved;
    return true;
}

// opts.anyRepair leaves the Repair filter out — the summary tiles count both
// sides of it.
function getFilteredDamages(opts) {
    const query = (document.getElementById('damageSearch')?.value || '').toLowerCase().trim();
    const typeVal = (document.getElementById('damageTypeFilter')?.value || '');
    const repairVal = opts && opts.anyRepair ? '' : (document.getElementById('damageRepairFilter')?.value || '');

    let rows = [...globalDamages];
    if (damageUnitFilter) rows = rows.filter(d => (liveUnitFor(d) || {}).id === damageUnitFilter);
    if (damageGroup) rows = rows.filter(d => damageGroupOfRecord(d) === damageGroup);
    if (typeVal) rows = rows.filter(d => d.damageType === typeVal);
    if (repairVal) rows = rows.filter(d => damageRepairMatch(d, repairVal));
    if (query) rows = rows.filter(d => {
        const lu = liveUnitFor(d);
        return `${lu ? (lu.name || '') + ' ' + (lu.sn || '') : ''} ${d.unitName} ${d.sn} ${d.site} ${d.damageType} ${d.component} ${d.description}`
            .toLowerCase().includes(query);
    });

    rows.sort((a, b) => {
        const da = a.date || '', db = b.date || '';
        if (da !== db) return da < db ? 1 : -1;          // date desc
        return (b.createdAt || 0) - (a.createdAt || 0);   // tie-break newest-first
    });
    return rows;
}

// ---- Unit picker ----
// Single source of truth for how a unit is shown/typed in the damage picker.
function damageUnitLabel(u) {
    return `${u.name || '(no name)'}${u.sn ? ' — ' + u.sn : ''}`;
}

// Fill the searchable datalist behind the #dmgUnit input. With selectedId, also
// pre-fill the input with that unit's label (used when editing).
function populateDamageUnitSelect(selectedId) {
    const input = document.getElementById('dmgUnit');
    const list = document.getElementById('dmgUnitList');
    if (!input || !list) return;
    // Opened from one group's menu, the suggestions are that group's units.
    // Typing any other unit still works — this narrows the list, not the form.
    const units = [...globalData]
        .filter(u => !damageGroup || unitGroupOf(u) === damageGroup || u.id === selectedId)
        .sort((a, b) => (a.name || '').localeCompare(b.name || ''));
    list.innerHTML = units.map(u =>
        `<option value="${escapeHtml(damageUnitLabel(u))}"></option>`
    ).join('');
    if (selectedId) {
        const u = globalData.find(x => x.id === selectedId);
        input.value = u ? damageUnitLabel(u) : '';
    } else {
        input.value = '';
    }
}

// Resolve the free-typed picker text back to a unit: exact label match first,
// then fall back to matching the serial number after the "—" separator.
function resolveDamageUnit(val) {
    val = (val || '').trim();
    if (!val) return null;
    const lc = val.toLowerCase();

    // 1. Full "Nama — SN" label, as offered by the datalist.
    let u = globalData.find(x => damageUnitLabel(x).toLowerCase() === lc);
    // 2. Serial number after the "—" separator (partially typed label).
    if (!u && val.includes('—')) {
        const sn = val.split('—').pop().trim().toLowerCase();
        if (sn) u = globalData.find(x => (x.sn || '').toLowerCase() === sn);
    }
    // 3/4. Plain nickname or plain serial number — the field's own hint says
    // "ketik nama atau SN", so accept either on its own.
    if (!u) u = globalData.find(x => (x.name || '').toLowerCase() === lc);
    if (!u) u = globalData.find(x => (x.sn || '').toLowerCase() === lc);
    return u || null;
}

// Find the CURRENT unit for a saved record (damage / license distribution) so
// renames in the unit database reflect everywhere. Matches by unitId first,
// then by serial number; returns null if the unit no longer exists (caller
// falls back to the stored snapshot).
function liveUnitFor(rec) {
    if (!rec) return null;
    if (rec.unitId) {
        const u = globalData.find(x => x.id === rec.unitId);
        if (u) return u;
    }
    if (rec.sn) {
        const sn = (rec.sn || '').toLowerCase();
        const u = globalData.find(x => (x.sn || '').toLowerCase() === sn);
        if (u) return u;
    }
    return null;
}

// On a heavy unit: what this open record holds, and whether the unit agrees.
function damageUnitChip(d, unit) {
    if (d.resolved || !unit || !isHeavy(unit)) return '';
    const field = damageHeldField(d, unit);
    if (!field) return '';
    const what = field === 'status' ? 'Unit' : damageFieldLabel(field);
    return isBrokenValue(field === 'status' ? unit.status : unit[field])
        ? `<span class="dmg-unit-chip dmg-unit-chip--down" title="Held in Breakdown by this damage">${escapeHtml(what)}: Breakdown</span>`
        : `<span class="dmg-unit-chip dmg-unit-chip--off" title="The unit is Good while this damage is still open — see Data Check">${escapeHtml(what)} is Good</span>`;
}

// Open damage records per unit, counted once per render of a unit table
// (a per-row search over every record made a table of hundreds slow).
let _openDmgIdx = null;
function openDamageCountFor(unit) {
    if (!_openDmgIdx) {
        _openDmgIdx = new Map();
        (globalDamages || []).forEach(d => {
            if (d.resolved) return;
            const u = liveUnitFor(d);
            if (u) _openDmgIdx.set(u.id, (_openDmgIdx.get(u.id) || 0) + 1);
        });
    }
    return _openDmgIdx.get(unit.id) || 0;
}
// The Unit Database's "N open damage" chips, updated without rebuilding the
// table (a rebuild drops the ticked rows an open Bulk Edit works on).
function refreshOpenDamageChips() {
    _openDmgIdx = null;
    document.querySelectorAll('#editBody .inline-edit[data-field="name"][data-id]').forEach(el => {
        const unit = globalData.find(u => u.id === el.dataset.id);
        const td = el.closest('td');
        if (!unit || !td) return;
        td.querySelectorAll('.dmg-open-chip').forEach(c => c.remove());
        const html = openDamageChipFor(unit);
        if (html) td.insertAdjacentHTML('beforeend', html);
    });
}

function openDamageChipFor(unit) {
    if (!unit || !isHeavy(unit) || !hasAccess('damage', 'view')) return '';
    const n = openDamageCountFor(unit);
    if (!n) return '';
    return ` <button type="button" class="dmg-open-chip" title="Open damage records on this unit — open Damage"
        onclick="event.stopPropagation(); goDecision(${jsArg('damage:heavy:unit:' + unit.id)})"><i class="fas fa-screwdriver-wrench"></i> ${n} open damage</button>`;
}

// ---- Render ----
// "23 Oct" this year, "23 Oct 2025" before it. The ISO date stays in the
// cell's title, the CSV and the forms.
function damageDayLabel(iso) {
    const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(iso || '');
    if (!m) return iso || '';
    const label = `${+m[3]} ${MONTH_NAMES[+m[2] - 1]}`;
    return m[1] === toISODate().slice(0, 4) ? label : `${label} ${m[1]}`;
}

// Chip colour per stored damage type (the words come from damageTypeLabel).
const DAMAGE_TYPE_CHIP = { Mekanis: 'mech', Software: 'soft', 'Device Precision': 'device' };
// The row's "⋯" actions button, and the one whose menu is open now.
const DAMAGE_MORE_ICON = '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="5" cy="12" r="1"></circle><circle cx="12" cy="12" r="1"></circle><circle cx="19" cy="12" r="1"></circle></svg>';
let _dmgMenuBtn = null;

// The four tiles over the table, from the records in the current group,
// search, type and unit filter. Repair time counts whole days from the
// damage date to the repair date — both are calendar dates, no hours.
function renderDamageKpis(rows) {
    const set = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    const isDay = v => /^\d{4}-\d{2}-\d{2}$/.test(v || '');
    const month = toISODate().slice(0, 7);
    let open = 0, down = 0, doneMonth = 0, days = 0, timed = 0;
    rows.forEach(d => {
        if (!d.resolved) {
            open++;
            // Holding its unit (or one of its components) in Breakdown now.
            const u = liveUnitFor(d);
            const f = damageHeldField(d, u);
            if (f && isBrokenValue(f === 'status' ? u.status : u[f])) down++;
            return;
        }
        if (String(d.resolvedAt || '').slice(0, 7) === month) doneMonth++;
        if (isDay(d.date) && isDay(d.resolvedAt) && d.resolvedAt >= d.date) {
            days += (Date.parse(d.resolvedAt) - Date.parse(d.date)) / 86400000;
            timed++;
        }
    });
    set('dmgKpiOpen', open);
    set('dmgKpiDown', down);
    set('dmgKpiRepaired', doneMonth);
    set('dmgKpiRepairedLabel', `Repaired in ${new Date().toLocaleString('en-US', { month: 'long' })}`);
    let avg = '—';
    if (timed) {
        const v = days / timed;
        const r = v < 10 ? Math.round(v * 10) / 10 : Math.round(v);
        avg = r === 0 ? 'Same day' : `${r} ${r === 1 ? 'day' : 'days'}`;
    }
    set('dmgKpiAvg', avg);
    const tile = document.getElementById('dmgKpiAvgTile');
    if (tile) tile.title = timed
        ? `From the damage date to the repair date, over ${timed} repaired record${timed === 1 ? '' : 's'}`
        : 'No repaired record with both dates yet';
}

function renderDamageTable() {
    renderPrecisionFixBanner();
    populateDamageTypeOptions();
    closeDamageMenu();
    updateDamageCount();
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.damage-check').forEach(cb => { cb.checked = false; });
    selectedDamageIds.clear();
    updateSelectedDamageCount();

    const selectAllBox = document.getElementById('selectAllDamage');
    if (selectAllBox) selectAllBox.checked = false;

    // The tiles count both sides of the Repair filter; the table applies it.
    const base = getFilteredDamages({ anyRepair: true });
    renderDamageKpis(base);
    const repairVal = document.getElementById('damageRepairFilter')?.value || '';
    const rows = repairVal ? base.filter(d => damageRepairMatch(d, repairVal)) : base;
    const tbody = document.getElementById('damageBody');
    if (!tbody) return;
    const unitChip = document.getElementById('damageUnitFilterChip');
    if (unitChip) {
        const fu = damageUnitFilter ? globalData.find(u => u.id === damageUnitFilter) : null;
        unitChip.hidden = !damageUnitFilter;
        unitChip.innerHTML = damageUnitFilter
            ? `Unit: ${escapeHtml(fu ? fu.name || fu.sn || '' : '—')} <i class="fas fa-xmark" aria-hidden="true"></i>` : '';
    }

    const hasFilter = (document.getElementById('damageSearch')?.value || '') ||
                      (document.getElementById('damageTypeFilter')?.value || '') || repairVal || damageUnitFilter;

    // "14 damage records", or "Showing 3 of 14 records" of the group shown.
    const countEl = document.getElementById('damageCount');
    if (countEl && hasFilter) {
        const all = damageGroup ? globalDamages.filter(d => damageGroupOfRecord(d) === damageGroup).length : globalDamages.length;
        countEl.textContent = `Showing ${rows.length} of ${all} records`;
    } else if (countEl) {
        countEl.textContent = `${rows.length} damage record${rows.length === 1 ? '' : 's'}`;
    }

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="8" class="dmg-empty">${
            hasFilter ? 'No damage records match the filter'
                      : 'No damage records yet. Click <strong>Report damage</strong> to get started.'
        }</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((d, i) => {
        const lu = liveUnitFor(d);
        const uName = lu ? (lu.name || '') : (d.unitName || '');
        const uSn   = lu ? (lu.sn || '')   : (d.sn || '');
        const uSite = lu ? (lu.site || '') : (d.site || '');
        const id = jsArg(d.id);
        const meta = [uSite, uSn].filter(Boolean).map(escapeHtml).join(' · ');
        // A unit still in the database opens its profile; a deleted one is
        // just its stored name.
        const unitName = lu
            ? `<button type="button" class="dmg-unit__name dmg-unit__link" title="View unit profile" onclick="showUnitProfile(${jsArg(lu.id)})">${escapeHtml(uName || uSn) || '—'}</button>`
            : `<span class="dmg-unit__name">${escapeHtml(uName || uSn) || '—'}</span>`;
        const desc = d.description || '';
        const what = (d.component ? `<span class="dmg-what__comp">${escapeHtml(d.component)}</span>` : '')
            + (desc ? `<span class="dmg-what__desc" title="${escapeHtml(desc)}">${escapeHtml(desc)}</span>` : '');
        const repair = d.resolved
            ? `<span class="dmg-state badge dmg-state--done"${d.resolvedAt ? ` title="Repaired ${escapeHtml(d.resolvedAt)}"` : ''}><span class="dmg-state__dot" aria-hidden="true"></span>Repaired${
                d.resolvedAt ? ` <span class="dmg-state__when">${escapeHtml(damageDayLabel(d.resolvedAt))}</span>` : ''}</span>`
            : `<span class="dmg-state badge dmg-state--open"><span class="dmg-state__dot" aria-hidden="true"></span>Open</span>${damageUnitChip(d, lu)}`;
        const who = escapeHtml(`${uName || uSn || 'unit'}, ${d.date || ''}`);
        // Row actions: one "⋯" menu on a desktop row (design F), the same
        // buttons laid out in the card on a phone. Every one needs edit access.
        const act = (cls, icon, text, call, title) =>
            `<button type="button" class="dmg-menu__item${cls}"${title ? ` title="${title}"` : ''} onclick="closeDamageMenu();${call}(${id})"><i class="fas ${icon}" aria-hidden="true"></i><span class="dmg-menu__text">${text}</span></button>`;
        const actions = (d.resolved
                ? act(' dmg-menu__item--main', 'fa-rotate-left', 'Reopen', 'reopenDamage', 'Reopen — the repair did not hold')
                : act(' dmg-menu__item--main', 'fa-wrench', 'Mark as repaired', 'openDamageRepair', 'Mark as done &amp; restore unit status'))
            + act(' dmg-menu__item--icon', 'fa-pen', 'Edit', 'editDamage', '')
            + act(' dmg-menu__item--icon dmg-menu__item--danger', 'fa-trash', 'Delete', 'deleteDamage', '');
        return `
        <tr class="${d.resolved ? 'dmg-row dmg-row--done' : 'dmg-row'}">
            <td class="col-check"><input type="checkbox" class="damage-check" data-id="${escapeHtml(d.id)}" aria-label="Select damage record: ${who}" onchange="updateSelectedDamageCount()"></td>
            <td data-label="Date" class="dmg-date"><span title="${escapeHtml(d.date || '')}">${escapeHtml(damageDayLabel(d.date))}</span>${queuedTag('damages', d.id)}</td>
            <td data-label="Unit" class="dmg-unit">${unitName}${meta ? `<span class="dmg-unit__meta">${meta}</span>` : ''}</td>
            <td data-label="Type" class="dmg-type-cell"><span class="dmg-type badge dmg-type--${DAMAGE_TYPE_CHIP[d.damageType] || 'other'}">${escapeHtml(damageTypeLabel(d.damageType)) || '—'}</span></td>
            <td data-label="What happened" class="dmg-what">${what || '<span class="dmg-none">—</span>'}</td>
            <td data-label="Photos" class="dmg-photos">${damagePhotoButtons(d, { addAfter: true })}</td>
            <td data-label="Repair" class="dmg-repair-cell">${repair}</td>
            <td class="col-actions dmg-act-cell">
                <div class="dmg-actions editonly--damage">
                    <button type="button" class="dmg-more" aria-expanded="false" aria-controls="dmgMenu${i}"
                        aria-label="Actions for the damage on ${who}" title="Actions" onclick="toggleDamageMenu(this, event)">${DAMAGE_MORE_ICON}</button>
                    <div class="dmg-menu" id="dmgMenu${i}">${actions}</div>
                </div>
            </td>
        </tr>`;
    }).join('');
}

// ---- Row actions menu ----
// The "⋯" button on a desktop row opens its menu fixed to the screen, so the
// table's own scroll box does not clip it near the bottom. One is open at a
// time; Escape, a click or focus elsewhere, scrolling and a re-render close
// it. On a phone the button is hidden and the menu's buttons sit in the card.
// (DAMAGE_MORE_ICON and _dmgMenuBtn are declared with the render helpers.)

// Opened from the keyboard (Enter / Space: a click with no pointer detail),
// the first item takes the focus; a mouse click leaves it on the button.
function toggleDamageMenu(btn, ev) {
    const wasOpen = _dmgMenuBtn === btn;
    closeDamageMenu();
    const menu = btn && btn.nextElementSibling;
    if (wasOpen || !menu) return;
    _dmgMenuBtn = btn;
    btn.setAttribute('aria-expanded', 'true');
    menu.classList.add('is-open');
    const r = btn.getBoundingClientRect();
    const h = menu.offsetHeight, w = menu.offsetWidth;
    const below = r.bottom + 4 + h <= window.innerHeight - 8;
    menu.style.top = `${Math.max(8, below ? r.bottom + 4 : r.top - 4 - h)}px`;
    menu.style.left = `${Math.max(8, Math.min(r.right - w, window.innerWidth - w - 8))}px`;
    const first = menu.querySelector('button');
    if (first && !(ev && ev.detail > 0)) first.focus({ preventScroll: true });
}

function closeDamageMenu(refocus) {
    const btn = _dmgMenuBtn;
    if (!btn) return;
    _dmgMenuBtn = null;
    btn.setAttribute('aria-expanded', 'false');
    const menu = btn.nextElementSibling;
    if (menu) {
        menu.classList.remove('is-open');
        menu.style.top = '';
        menu.style.left = '';
    }
    if (refocus && btn.isConnected) btn.focus();
}

document.addEventListener('click', e => {
    if (_dmgMenuBtn && !_dmgMenuBtn.parentElement.contains(e.target)) closeDamageMenu();
});
document.addEventListener('focusin', e => {
    if (_dmgMenuBtn && !_dmgMenuBtn.parentElement.contains(e.target)) closeDamageMenu();
});
// Fixed to the screen, so it would float away from its row.
window.addEventListener('scroll', () => closeDamageMenu(), true);
window.addEventListener('resize', () => closeDamageMenu());
document.addEventListener('keydown', e => {
    if (!_dmgMenuBtn) return;
    const items = [..._dmgMenuBtn.nextElementSibling.querySelectorAll('button')];
    const at = items.indexOf(document.activeElement);
    if (e.key === 'Escape') {
        // Only the menu: the global handler would close a dialog as well.
        e.stopImmediatePropagation();
        closeDamageMenu(true);
    } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault();
        const step = e.key === 'ArrowDown' ? 1 : -1;
        items[(at + step + items.length) % items.length].focus({ preventScroll: true });
    } else if (e.key === 'Home' || e.key === 'End') {
        e.preventDefault();
        items[e.key === 'Home' ? 0 : items.length - 1].focus({ preventScroll: true });
    }
});

// The Repair filter starts at "Any" each time Damage is opened. A link from
// another page (an "N open damage" chip, Data Check) means "show this unit's
// records", and a "Repaired" left over from last time would hide them.
let _dmgLastView = '';
document.addEventListener('ot:view', e => {
    const view = e.detail && e.detail.view;
    if (view === 'damage' && _dmgLastView !== 'damage') {
        const sel = document.getElementById('damageRepairFilter');
        if (sel && sel.value) { sel.value = ''; renderDamageTable(); }
    }
    _dmgLastView = view;
});

// ---- Selection ----
function toggleSelectAllDamages() {
    const checked = document.getElementById('selectAllDamage').checked;
    // 2.42.0: only the rows on screen — never those still behind "Show more" (tables.js).
    document.querySelectorAll('.damage-check').forEach(cb => { cb.checked = checked && !cb.closest('tr.tw-hide'); });
    updateSelectedDamageCount();
}

function updateSelectedDamageCount() {
    selectedDamageIds.clear();
    document.querySelectorAll('.damage-check:checked').forEach(cb => selectedDamageIds.add(cb.dataset.id));
    const count = selectedDamageIds.size;
    const countEl = document.getElementById('selectedDamageCount');
    const btn = document.getElementById('btnDeleteSelectedDamage');
    if (countEl) countEl.textContent = count;
    if (btn) btn.style.display = count > 0 ? '' : 'none';
}

// ---- Component sub-field ----
// The component list applies to every damage type (mechanical, software,
// device precision), so the field stays visible; it is always optional.
// Built-in types first, then the owner's extra ones (Master Lists → Damage
// Types). A record keeps a type that has since left the list.
function damageTypeChoices(keep) {
    const list = DAMAGE_TYPES.concat((masterLists.damageType || []).filter(t => !DAMAGE_TYPES.includes(t)));
    if (keep && !list.includes(keep)) list.push(keep);
    return list;
}
function populateDamageTypeOptions(keep) {
    const form = document.getElementById('dmgType');
    if (form) {
        const cur = keep !== undefined ? keep : form.value;
        form.innerHTML = '<option value="">Select type…</option>' + damageTypeChoices(cur).map(t =>
            `<option value="${escapeHtml(t)}">${escapeHtml(damageTypeLabel(t))}</option>`).join('');
        form.value = cur || '';
    }
    const filter = document.getElementById('damageTypeFilter');
    if (filter) {
        const cur = filter.value;
        const used = [...new Set(globalDamages.map(d => d.damageType).filter(Boolean))];
        const opts = damageTypeChoices().concat(used.filter(t => !damageTypeChoices().includes(t)));
        filter.innerHTML = '<option value="">All types</option>' + opts.map(t =>
            `<option value="${escapeHtml(t)}">${escapeHtml(t === 'Device Precision' ? 'Device precision' : damageTypeLabel(t))}</option>`).join('');
        filter.value = opts.includes(cur) ? cur : '';
    }
}

function onDamageTypeChange() {
    const group = document.getElementById('dmgComponentGroup');
    if (group) group.style.display = '';
}

// ---- Modal: Add / Edit ----
function showAddDamageForm() {
    if (!requireEdit('damage')) return;
    document.getElementById('damageModalTitle').textContent = 'Report damage';
    document.getElementById('editDamageId').value = '';
    document.getElementById('damageForm').reset();
    document.getElementById('dmgDate').value = toISODate();
    populateDamageUnitSelect();
    renderDamageComponentOptions();
    populateDamageTypeOptions('');
    onDamageTypeChange();
    _dmgFormGen++;
    _dmgPhotoBusy = 0;
    _dmgPhotoData = '';
    _dmgPhotoDirty = false;
    _dmgPhotoLoading = false;
    // A new record is open, not repaired — its After photo comes with
    // "Mark done", so the slot is shown only when editing.
    _dmgAfterData = '';
    _dmgAfterDirty = false;
    _dmgAfterLoading = false;
    showDamageAfterSlot(false);
    setDamagePhotoPreview();
    const bdGroup = document.getElementById('dmgSetBreakdownGroup');
    if (bdGroup) bdGroup.style.display = '';
    // 2.15.4: a new open record always sets Breakdown (the box is hidden).
    const bdBox = document.getElementById('dmgSetBreakdown');
    if (bdBox) bdBox.checked = true;
    const bdLabel = document.querySelector('label[for="dmgSetBreakdown"]');
    if (bdLabel) bdLabel.style.display = 'none';
    const rep = document.getElementById('dmgAlreadyRepairedRow');
    if (rep) rep.style.display = '';
    onDamageAlreadyRepairedChange();
    document.getElementById('damageModal').classList.add('open');
}

// A damage that is fixed already is recorded as done and never puts the unit
// into Breakdown, so the "set Breakdown" box does not apply to it.
function onDamageAlreadyRepairedChange() {
    const on = !!document.getElementById('dmgAlreadyRepaired')?.checked;
    const date = document.getElementById('dmgRepairedDate');
    if (date) {
        date.disabled = !on;
        if (on && !date.value) date.value = toISODate();
    }
    const bd = document.getElementById('dmgSetBreakdown');
    if (bd) bd.disabled = on;
}

function editDamage(id) {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec) return;

    document.getElementById('damageModalTitle').textContent = 'Edit damage';
    document.getElementById('editDamageId').value = id;
    document.getElementById('dmgDate').value = rec.date || '';
    // Prefer the current unit (by id or serial) so a renamed unit shows its new
    // name; fall back to the stored snapshot if the unit was deleted.
    const liveDmg = liveUnitFor(rec);
    populateDamageUnitSelect(liveDmg ? liveDmg.id : rec.unitId);
    const dmgUnitInput = document.getElementById('dmgUnit');
    if (dmgUnitInput && !dmgUnitInput.value) {
        dmgUnitInput.value = `${rec.unitName || ''}${rec.sn ? ' — ' + rec.sn : ''}`;
    }
    populateDamageTypeOptions(rec.damageType || '');
    renderDamageComponentOptions();
    // Keep a component that was deleted from the list still selectable here.
    const compSel = document.getElementById('dmgComponent');
    if (rec.component && !Array.from(compSel.options).some(o => o.value === rec.component)) {
        compSel.insertAdjacentHTML('beforeend', `<option value="${escapeHtml(rec.component)}">${escapeHtml(rec.component)}</option>`);
    }
    compSel.value = rec.component || '';
    document.getElementById('dmgDescription').value = rec.description || '';
    onDamageTypeChange();
    _dmgFormGen++;
    _dmgPhotoBusy = 0;
    _dmgPhotoData = rec.photo || '';
    _dmgPhotoDirty = false;
    _dmgPhotoLoading = !_dmgPhotoData && damageHasPhoto(rec);
    _dmgAfterData = '';
    _dmgAfterDirty = false;
    _dmgAfterLoading = damageHasAfterPhoto(rec);
    showDamageAfterSlot(true);
    setDamagePhotoPreview();
    // An open record that says what it holds can be linked or unlinked here;
    // older records and repaired ones keep their link as it is.
    const bdGroup = document.getElementById('dmgSetBreakdownGroup');
    const linkable = !rec.resolved && Object.prototype.hasOwnProperty.call(rec, 'drove');
    if (bdGroup) bdGroup.style.display = linkable ? '' : 'none';
    const bd = document.getElementById('dmgSetBreakdown');
    // 2.15.4: Breakdown is automatic for NEW records. An existing record
    // keeps what it holds, so fixing a typo never changes the unit; the box
    // shows (only) for an open record that holds nothing, to link it.
    if (bd) { bd.checked = linkable && !!rec.drove; bd.disabled = false; }
    const bdLabel = document.querySelector('label[for="dmgSetBreakdown"]');
    if (bdLabel) bdLabel.style.display = linkable && !rec.drove ? '' : 'none';
    const rep = document.getElementById('dmgAlreadyRepairedRow');
    if (rep) rep.style.display = 'none';
    const repBox = document.getElementById('dmgAlreadyRepaired');
    if (repBox) repBox.checked = false;
    document.getElementById('damageModal').classList.add('open');

    if (_dmgPhotoLoading) loadDamageSlot('before', id);
    if (_dmgAfterLoading) loadDamageSlot('after', id);
}

// The photos live in documents of their own, so they arrive after the form
// does. A result is dropped once the form was closed or opened again (for
// this record or another), and never overwrites a photo the user already
// changed in that slot — their choice must not be undone by a fetch they
// started before making it.
function loadDamageSlot(side, id) {
    const gen = _dmgFormGen;
    const after = side === 'after';
    const current = () => gen === _dmgFormGen && document.getElementById('damageModal').classList.contains('open');
    (after ? loadDamageAfterPhoto : loadDamagePhoto)(id).then(photo => {
        if (!current()) return;
        if (after) { _dmgAfterLoading = false; if (!_dmgAfterDirty) _dmgAfterData = photo; }
        else { _dmgPhotoLoading = false; if (!_dmgPhotoDirty) _dmgPhotoData = photo; }
        setDamagePhotoPreview(side);
    }).catch(err => {
        console.error(`[damage] ${side} photo load failed:`, err);
        if (!current()) return;
        if (after) _dmgAfterLoading = false; else _dmgPhotoLoading = false;
        setDamagePhotoPreview(side);
        showToast(`Existing ${after ? 'After ' : ''}photo failed to load — it is still saved`, 'warning');
    });
}

function showDamageAfterSlot(show) {
    const g = document.getElementById('dmgAfterGroup');
    if (g) g.style.display = show ? '' : 'none';
}

function saveDamage(event) {
    event.preventDefault();
    if (!requireEdit('damage')) return;
    if (_dmgPhotoBusy > 0) { showToast('The photo is still being processed — save again in a moment', 'warning'); return; }
    // Refused before anything is written, so the record never says it has an
    // After photo that was not sent.
    const afterBlock = _dmgAfterDirty && document.getElementById('editDamageId').value ? damageAfterPhotoBlocker() : '';
    if (afterBlock) { showToast(afterBlock, 'warning'); return; }

    const id = document.getElementById('editDamageId').value;
    const unit = resolveDamageUnit(document.getElementById('dmgUnit').value);
    if (!unit) { showToast('Pick a unit from the list (type a name or SN)', 'warning'); return; }

    // A component of the other group is refused in both directions: GPS on an
    // excavator would flip a field it does not own, Camera AI on a tractor
    // would do the same the other way. Editing only the text of a legacy record
    // that is already like that stays allowed.
    const comp = document.getElementById('dmgComponent').value;
    const old = id ? globalDamages.find(d => d.id === id) : null;
    const moved = !old || comp !== (old.component || '') || ((liveUnitFor(old) || {}).id !== unit.id);
    if (comp && moved && componentGroupConflict(comp, unit)) {
        const own = groupDef(unitGroupOf(unit)).shortLabel;
        showToast(`Component "${comp}" does not belong to ${own} — pick a ${own} component`, 'warning');
        return;
    }

    const type = document.getElementById('dmgType').value;
    // Setting a COMPONENT to Breakdown needs to know which group's components
    // the unit has. For a unit whose group is unreadable nobody knows, so
    // refuse before the record is saved rather than save it half-linked.
    if (!id && !document.getElementById('dmgAlreadyRepaired')?.checked && hasUnreadableGroup(unit)
        && document.getElementById('dmgSetBreakdown')?.checked) {
        const f = damageTargetField(type, comp, unit);
        if (f && f !== DAMAGE_DRIVES_NOTHING && (TRACTOR_ONLY_FIELDS.includes(f) || HEAVY_ONLY_FIELDS.includes(f))) {
            showToast(`This unit's group ("${plainText(unit.unitGroup)}") is not recognised — set it first via Check Data`, 'warning');
            return;
        }
    }
    const data = {
        date: document.getElementById('dmgDate').value,
        unitId: unit.id,
        unitName: unit.name || '',
        sn: unit.sn || '',
        site: unit.site || '',
        damageType: type,
        component: document.getElementById('dmgComponent').value,
        description: document.getElementById('dmgDescription').value.trim(),
        // Only the flag lives on the record; the image goes to damagePhotos.
        hasPhoto: _dmgPhotoDirty ? !!_dmgPhotoData
                                 : damageHasPhoto(globalDamages.find(d => d.id === id))
    };
    // Untouched photos are left exactly as they are — not re-read, not
    // rewritten, not cleared. Writing photo:'' unconditionally would wipe a
    // legacy inline photo that has not been migrated yet, on a save that only
    // meant to fix a typo.
    if (_dmgPhotoDirty) data.photo = '';
    // Same for the After photo: the flag changes only when that slot did.
    if (_dmgAfterDirty && id) data.hasAfterPhoto = !!_dmgAfterData;
    // The unit's group, on every record (v167): accounts limited to one group
    // read only records that carry theirs. Restamped when a record moves.
    data.unitGroup = hasUnreadableGroup(unit) ? '' : unitGroupOf(unit);
    // What an edit does to the unit(s): give back what it held, take hold of
    // the new place. Worked out before anything is written.
    const link = id ? _planDamageEdit(old, data, unit) : null;
    if (link) Object.assign(data, link.recFields);
    // "Already repaired on …": a record of damage that is fixed already. It
    // never touches the unit — adding it open and marking it done would log a
    // breakdown of a few seconds that never happened.
    const repairedOn = !id && document.getElementById('dmgAlreadyRepaired')?.checked
        ? (document.getElementById('dmgRepairedDate').value || '') : '';
    if (!id && document.getElementById('dmgAlreadyRepaired')?.checked) {
        if (!repairedOn) { showToast('Fill in the date it was repaired', 'warning'); return; }
        if (repairedOn < data.date) { showToast('The repair date is before the damage date', 'warning'); return; }
        if (repairedOn > toISODate()) { showToast('The repair date is in the future', 'warning'); return; }
    }

    // Kept in case the server refuses the save — see rememberUnsent.
    const snap = _snapDamage();
    const unsentLabel = `damage record — ${data.unitName || data.sn || 'unit'}, ${data.date}`;
    const onFail = err => rememberUnsent(unsentLabel, err, () => _reopenDamage(snap));
    const idx = id ? globalDamages.findIndex(d => d.id === id) : -1;
    const savedId = id || generateDamageId();
    // A photo being added or replaced goes out BEFORE the record. Writes from
    // one phone reach the server in order, so no other device sees the record
    // change (and drop its copy of the photo) before the new photo is there,
    // and the record's "waiting to send" mark stays on until the photo is
    // through too. A removal goes AFTER, so the record never points at a
    // photo that is already gone.
    if (!id || idx !== -1) {
        if (_dmgPhotoDirty && _dmgPhotoData) sendDamageBeforePhoto(savedId, _dmgPhotoData);
        if (_dmgAfterDirty && id && _dmgAfterData) sendDamageAfterPhoto({ id, ...data }, _dmgAfterData);
    }
    if (id) {
        if (idx !== -1) {
            globalDamages[idx] = { ...globalDamages[idx], ...data, updatedAt: Date.now() };
            saveDamages();
            cloudPushDamage(globalDamages[idx], onFail);
            logEvent({
                action: 'update',
                unitId: unit.id,
                unitName: `[Damage] ${data.unitName}`,
                field: data.damageType + (data.component ? ` / ${data.component}` : ''),
                after: data.date
            });
            showToast('Damage record updated', 'success');
            _runDamageEdit(globalDamages[idx], link, unit);
        }
    } else {
        const newRec = { id: savedId, ...data, resolved: !!repairedOn, resolvedAt: repairedOn, createdAt: Date.now(), updatedAt: Date.now() };
        // What this record holds in Breakdown, if anything: 'status', a
        // component field, or ''. "Mark done" gives back exactly that — it
        // used to restore the unit's status even for a record that never set
        // it, clearing somebody else's breakdown and its reason.
        const setBd = !repairedOn && !!document.getElementById('dmgSetBreakdown')?.checked;
        const plan = setBd ? planDamageHold(newRec, unit) : null;
        newRec.drove = plan ? plan.field : '';
        // Left unticked on purpose: Data Check does not ask about it later.
        if (!setBd && !repairedOn) newRec.noHold = true;
        globalDamages.push(newRec);
        saveDamages();
        cloudPushDamage(newRec, onFail);
        logEvent({
            action: 'add',
            unitId: unit.id,
            unitName: `[Damage] ${data.unitName}`,
            field: data.damageType + (data.component ? ` / ${data.component}` : ''),
            after: data.date
        });
        if (repairedOn) logEvent({ action: 'update', unitId: unit.id, unitName: `[Damage] ${data.unitName}`,
                                   field: 'Repair', before: '', after: `Done (${repairedOn})` });
        showToast(repairedOn ? `Damage record added as repaired on ${repairedOn}` : 'Damage record added', 'success');

        // The record goes out first; then the unit (or the component) is put
        // into Breakdown so the dashboard and downtime tracking reflect it.
        if (plan && plan.fields && !_applyDamageLink(unit.id, plan.fields, _unlinkOnRefused(newRec.id, plan.field, unit.name || unit.sn))) {
            newRec.drove = '';
            saveDamages();
            cloudPushDamage(newRec);
            showToast(`"${unit.name || unit.sn}" was not set to Breakdown — this record is not linked to it`, 'warning');
        } else if (plan) {
            showDamageHoldToast(plan, unit, data.component);
        }
    }

    if (!id || idx !== -1) {
        if (_dmgPhotoDirty && !_dmgPhotoData) sendDamageBeforePhoto(savedId, '');
        if (_dmgAfterDirty && id && !_dmgAfterData) sendDamageAfterPhoto({ id, ...data }, '');
    }

    closeDamageModal(true);
    renderDamageTable();
}

// Editing an open record that says what it holds. The "set Breakdown" box is
// shown, ticked when it holds something. Moving the record to another unit,
// naming another place, or unticking gives back what it held; ticking, or the
// new place, takes hold. Older records (no drove) and repaired ones keep
// today's rule: moved to another unit, they hold nothing.
function _planDamageEdit(prev, data, unit) {
    const none = { recFields: {}, release: null, hold: null, reason: null };
    if (!prev) return none;
    const oldUnit = liveUnitFor(prev);
    if (prev.resolved) {
        return prev.drove && (oldUnit || {}).id !== unit.id ? { ...none, recFields: { drove: '' } } : none;
    }
    const draft = { ...prev, ...data };
    const t = damageTargetField(draft.damageType, draft.component, unit);
    const newField = t === DAMAGE_DRIVES_NOTHING ? '' : (t || 'status');
    if (!Object.prototype.hasOwnProperty.call(prev, 'drove')) {
        // An older record, read through the mapping. Same place: it stays as
        // it is. Moved, or naming another place: ask about the old place as
        // marking it done would, then it holds the new place like any record.
        const oldField = damageHeldField(prev, oldUnit);
        if (oldUnit && oldUnit.id === unit.id && oldField === newField) return none;
        let release = null;
        if (oldUnit && oldField) {
            const others = openDamageHolders(oldUnit, oldField, new Set([prev.id])).length;
            if (others) release = { unit: oldUnit, field: oldField };
            else if (isBrokenValue(oldField === 'status' ? oldUnit.status : oldUnit[oldField])
                && confirm(`Also restore the unit ${oldField === 'status' ? 'status' : 'component ' + (prev.component || oldField)} of "${oldUnit.name || oldUnit.sn}" to Good?\n\n`
                    + 'This older record does not say whether it put the unit into Breakdown. Cancel = leave the unit as is.')) {
                release = { unit: oldUnit, field: oldField };
            }
        }
        const hold = planDamageHold(draft, unit);
        return { recFields: { drove: hold.field, noHold: false }, release, hold, reason: null };
    }
    const want = !!document.getElementById('dmgSetBreakdown')?.checked;
    const oldField = prev.drove || '';
    // Unticked when the form opened and still unticked: a plain edit. The
    // record keeps its own link fields — it must not turn into "left
    // unticked on purpose", which Data Check never asks about.
    if (!want && !oldField) return none;
    if (want && oldField && oldUnit && oldUnit.id === unit.id && oldField === newField) {
        // Still holding the same place; only its reason may follow the new text.
        const reason = oldField === 'status' && unit.breakdownDamageId === prev.id ? damageBreakdownReason(draft) : '';
        return { ...none, reason: reason && reason !== unit.breakdownReason ? reason : null };
    }
    const release = oldField && oldUnit ? { unit: oldUnit, field: oldField } : null;
    if (!want) return { recFields: { drove: '', noHold: true }, release, hold: null, reason: null };
    // A different place or a different unit: planning it before the release
    // cannot be affected by it.
    const hold = planDamageHold(draft, unit);
    return { recFields: { drove: hold.field, noHold: false }, release, hold, reason: null };
}

function _runDamageEdit(rec, link, unit) {
    if (!link) return;
    if (link.release) {
        const r = releaseDamageOnUnit(rec, link.release.unit, link.release.field);
        const name = link.release.unit.name || link.release.unit.sn;
        if (r.outcome === 'restored') showToast(`"${name}" ${damageFieldLabel(link.release.field)} set back to Good`, 'info');
        else if (r.outcome === 'kept') showToast(`"${name}" stays Breakdown — ${r.others} other open damage record(s)`, 'info');
    }
    if (link.hold && link.hold.fields && !_applyDamageLink(unit.id, link.hold.fields,
            _unlinkOnRefused(rec.id, link.hold.field, unit.name || unit.sn))) {
        rec.drove = '';
        saveDamages();
        cloudPushDamage(rec);
        showToast(`"${unit.name || unit.sn}" was not set to Breakdown — this record is not linked to it`, 'warning');
    } else if (link.hold) {
        showDamageHoldToast(link.hold, unit, rec.component);
    }
    if (link.reason) _applyDamageLink(unit.id, { breakdownReason: link.reason });
}

function showDamageHoldToast(plan, unit, component) {
    const name = unit.name || unit.sn || '';
    if (plan.outcome === 'flipped') {
        showToast(`${plan.field === 'status' ? 'Unit status' : `Unit component ${component}`} "${name}" set to Breakdown`, 'info');
    } else if (plan.outcome === 'joined') {
        showToast(`"${name}" was already Breakdown — it stays Breakdown until this damage is done too`, 'info');
    } else if (plan.outcome === 'manual') {
        showToast(`"${name}" was already Breakdown (set by hand) — this record leaves it as it is`, 'info');
    } else if (plan.outcome === 'adopted') {
        showToast(`"${name}" was still Breakdown from a damage that is done — this record now holds it`, 'info');
    }
}

// Writes (or, with an empty photo, removes) a record's Before photo.
function sendDamageBeforePhoto(recId, photo) {
    _dmgPhotoCache.set(recId, photo);
    // Offline, the service worker can still be serving a firebase-init.js
    // from before this collection existed. Say so rather than failing
    // silently on a save that otherwise looks like it worked.
    if (!window.cloud.saveDamagePhoto) {
        showToast('Reload the page — an old version is still active, photo not sent yet', 'warning');
        return;
    }
    const write = photo
        ? window.cloud.saveDamagePhoto(recId, photo)
        : window.cloud.deleteDamagePhoto(recId);
    write.catch(err => {
        console.error('[damage] photo save failed:', err);
        if (err && err.code === 'permission-denied') showDamageRulesBanner();
        showToast('Record saved, but the photo failed to send', 'error');
    });
}

// Which place on the unit does a damage record drive? This is the contract the
// damage form states: "Device Precision → komponen terkait; tipe lain → status
// unit". A Mekanis/Software failure hits the unit itself even when a component
// is named, so its downtime is tracked and its description is kept as the
// breakdown reason. Returns a unit field name, or null meaning `status`.
// What a damage record drives on its unit: a component field, null (the unit's
// status), or DAMAGE_DRIVES_NOTHING. The last one exists for a legacy record
// that names a John Deere component on a heavy unit — flipping gps on an
// excavator is exactly the corruption this guards against, and flipping its
// status instead would claim a breakdown nobody reported.
// For a tractor the result is today's mapping, verbatim.
const DAMAGE_DRIVES_NOTHING = '__nothing__';
// 2.15.3: a damage type of its own from Master lists that is about devices
// ("Device", "Device Camera", "Devices") behaves like Device Precision — it
// puts the named component into Breakdown, not the whole unit.
// 2.35.0: Software is a precision fault too (a display or receiver that
// needs an update does not stop the machine).
function isDeviceDamageType(t) {
    const v = String(t || '').trim().toLowerCase();
    return v === 'device precision' || v === 'software' || /^devices?\b/.test(v);
}
// 2.33.0: a precision device that fails (Device Precision, or a device type
// of its own) never stops the unit: it puts its own component into Breakdown
// when the unit has one for it (GPS, Display, Steering, JDLink / Camera AI,
// Telematic Box, Switch Limiter, Rotary Lamp), and otherwise (Processor,
// antenna, a part with no field) changes nothing on the unit — the open record
// shows in Needs attention as a device fault. Only the other damage types
// (Mechanical, …) put the unit's status into Breakdown.
function damageTargetField(damageType, component, unit) {
    if (!isDeviceDamageType(damageType)) return null;
    const f = unit && isHeavy(unit) ? heavyComponentField(component) : componentUnitField(component);
    const ok = f && (unit && isHeavy(unit) ? HEAVY_COMPONENT_KEYS : COMPONENT_KEYS).includes(f);
    // A component the unit does not have fitted is never put into Breakdown.
    return ok && !(unit && isNotInstalled(unit[f])) ? f : DAMAGE_DRIVES_NOTHING;
}

// ---- 2.33.0: units still in Breakdown only because of a precision device ----
// Recorded before 2.33.0, a device fault on a part with no field of its own
// put the whole unit into Breakdown. Found here, and set right on request:
// the device record moves to its component (or to nothing), and the unit runs
// again unless another open record (a mechanical one) still holds it.
function _precisionHoldsStatus(rec, unit, closing) {
    if (!rec || (rec.resolved && !closing) || !unit || !isDeviceDamageType(rec.damageType) || !isBrokenValue(unit.status)) return false;
    if (Object.prototype.hasOwnProperty.call(rec, 'drove')) return rec.drove === 'status';
    return unit.breakdownDamageId === rec.id || clean(unit.breakdownReason) === clean(damageBreakdownReason(rec));
}
function precisionBreakdownUnits() {
    const out = new Map();
    (globalDamages || []).forEach(d => {
        const u = liveUnitFor(d);
        if (_precisionHoldsStatus(d, u)) { if (!out.has(u.id)) out.set(u.id, { unit: u, recs: [] }); out.get(u.id).recs.push(d); }
    });
    return [...out.values()];
}
function fixPrecisionBreakdowns() {
    if (!requireEdit('damage')) return;
    const list = precisionBreakdownUnits();
    if (!list.length) return;
    if (!confirm(`${list.length} unit(s) are in Breakdown only because a precision device failed:\n\n${list.slice(0, 12).map(x => `• ${x.unit.name || x.unit.sn} — ${x.recs[0].component || x.recs[0].damageType}`).join('\n')}${list.length > 12 ? '\n…' : ''}\n\nSet them running again? The device damage stays open, on its component where the unit has one.`)) return;
    let running = 0;
    list.forEach(({ unit, recs }) => {
        const ids = new Set(recs.map(r => r.id));
        recs.forEach(r => { r.drove = ''; });
        // Another open record (mechanical, …) still holding the status keeps it.
        const others = openDamageHolders(unit, 'status', ids);
        if (others.length) {
            if (!unit.breakdownDamageId || ids.has(unit.breakdownDamageId)) _applyDamageLink(unit.id, { breakdownReason: damageBreakdownReason(others[0]), breakdownDamageId: others[0].id });
        } else if (_applyDamageLink(unit.id, { status: 'Good', breakdownDamageId: null })) running++;
        recs.forEach(r => {
            const live = globalData.find(u => u.id === unit.id);
            const plan = planDamageHold(r, live);
            if (plan.fields) _applyDamageLink(unit.id, plan.fields);
            r.drove = plan.fields || plan.outcome === 'joined' ? plan.field : '';
            r.updatedAt = Date.now();
            cloudPushDamage(r);
        });
    });
    saveDamages();
    showToast(`${running} unit(s) running again — the device faults stay open`, 'success');
    renderDamageTable();
    if (typeof updateDashboard === 'function' && currentView === 'dashboard') updateDashboard();
}
function renderPrecisionFixBanner() {
    const host = document.getElementById('dmgPrecisionFix');
    if (!host) return;
    const list = hasAccess('damage', 'edit') ? precisionBreakdownUnits() : [];
    host.hidden = !list.length;
    if (!list.length) { host.innerHTML = ''; return; }
    host.innerHTML = `<i class="fas fa-circle-info" aria-hidden="true"></i>
        <span><b>${list.length} unit${list.length === 1 ? ' is' : 's are'} in Breakdown only because a precision device failed</b>
        (${escapeHtml(list.slice(0, 4).map(x => x.unit.name || x.unit.sn).join(', '))}${list.length > 4 ? '…' : ''}). A device fault no longer stops the unit.</span>
        <button type="button" class="btn btn-primary btn-sm" onclick="fixPrecisionBreakdowns()">Set them running</button>`;
}

// ---- Damage ↔ unit status ----
// A damage record holds one place on its unit in Breakdown — the status, or a
// component — while it is open, and gives it back when it is done. The unit
// returns to Good only when the LAST open record holding that place is done or
// deleted; a breakdown set by hand before the damage was recorded is never
// taken over, so marking the damage done does not set it Good.

// What a damage record may change on its unit, and all a Damage editor who
// cannot edit units may write there (firestore.rules, damageLinkOnly). Real
// unit edits keep going through updateUnit and its firewall.
const DAMAGE_LINK_FIELDS = ['status', 'breakdownReason', 'breakdownStartedAt', 'downtimeHistory',
    'breakdownDamageId', ...COMPONENT_KEYS, ...HEAVY_COMPONENT_KEYS];

function isBrokenValue(v) { return clean(v).toLowerCase() === 'breakdown'; }

function damageBreakdownReason(d) {
    return `${d.damageType}${d.component ? ' / ' + d.component : ''}: ${d.description || '-'}`.slice(0, 600);
}

// The place an OPEN record holds on its unit: 'status', a component field, or
// ''. Records since v120 say so in `drove`; older ones are read through
// today's mapping, as resolveDamage always read them.
function damageHeldField(d, unit) {
    if (!d || d.resolved || !unit) return '';
    if (Object.prototype.hasOwnProperty.call(d, 'drove')) return d.drove || '';
    const t = damageTargetField(d.damageType, d.component, unit);
    return t === DAMAGE_DRIVES_NOTHING ? '' : (t || 'status');
}

// Open records on this unit that hold `field`, oldest first.
function openDamageHolders(unit, field, excludeIds) {
    if (!unit || !field) return [];
    return globalDamages.filter(d => {
        if (d.resolved || (excludeIds && excludeIds.has(d.id))) return false;
        const u = liveUnitFor(d);
        return !!u && u.id === unit.id && damageHeldField(d, u) === field;
    }).sort((a, b) => String(a.date || '').localeCompare(String(b.date || '')) || (a.createdAt || 0) - (b.createdAt || 0));
}

// Is there ANOTHER still-open damage record on the same unit holding the same
// place (component field, or null for the unit's status)? If so, resolving
// this one must not flip that place back to Good. A record that never put
// anything into Breakdown (drove '') no longer counts.
function hasOtherOpenDamage(rec, unit, compField) {
    if (!unit || compField === DAMAGE_DRIVES_NOTHING) return false;
    return openDamageHolders(unit, compField || 'status', new Set([rec.id])).length > 0;
}

// Writes what a damage record changes on its unit. Allowed to a Damage editor
// who cannot edit units — the server lets them write exactly these fields —
// and sent as the changed fields only, so a copy of the unit hours old cannot
// put back anything else. Returns true when the unit changed here.
function _applyDamageLink(unitId, fields, onRefused) {
    if (!hasAccess('damage', 'edit') && !hasAccess('editUnits', 'edit')) return false;
    const idx = globalData.findIndex(u => u.id === unitId);
    if (idx === -1) return false;
    const before = { ...globalData[idx] };
    const allowed = {};
    Object.keys(fields || {}).forEach(k => {
        if (DAMAGE_LINK_FIELDS.includes(k)) allowed[k] = fields[k];
        else console.warn(`[damage] ${k} is not a damage-to-unit field — dropped`);
    });
    const guarded = guardUnitFields(before, allowed);
    if (!Object.keys(guarded).length) return false;
    const unit = { ...before, ...guarded };
    // Its own array: trackStatusChange appends the closed interval in place,
    // and on the shared one the diff below would see no change and leave the
    // interval out of the write — the next snapshot would then drop it.
    if (Array.isArray(unit.downtimeHistory)) unit.downtimeHistory = unit.downtimeHistory.slice();
    if (guarded.status !== undefined && guarded.status !== before.status) {
        trackStatusChange(unit, before.status, guarded.status);
    }
    const partial = { id: unitId };
    DAMAGE_LINK_FIELDS.forEach(k => {
        if (JSON.stringify(before[k] === undefined ? null : before[k]) !== JSON.stringify(unit[k] === undefined ? null : unit[k])) {
            partial[k] = unit[k] === undefined ? null : unit[k];
        }
    });
    if (Object.keys(partial).length === 1) return false;
    globalData[idx] = unit;
    saveToStorage(globalData);
    _sendDamageLink(partial, unit, onRefused);
    recordChange({ type: 'updated', detail: `Unit "${unit.name}" updated` });
    Object.keys(guarded).forEach(field => {
        if (field === 'downtimeHistory' || field === 'breakdownStartedAt' || field === 'breakdownDamageId') return;
        if (!sameStoredValue(before[field], unit[field])) {
            logEvent({ action: 'update', unitId, unitName: unit.name, field, before: before[field], after: unit[field] });
        }
    });
    return true;
}

// onRefused: run when the server refuses — a hold that never landed must not
// leave its record claiming it (it would later set a hand-set Breakdown Good).
function _sendDamageLink(partial, unit, onRefused) {
    if (suppressCloudWrites || !window.cloud?.isReady) return;
    const send = typeof window.cloud.updateUnitsFields === 'function'
        ? window.cloud.updateUnitsFields([partial]) : window.cloud.saveUnits([partial]);
    Promise.resolve(send).catch(err => {
        cloudWriteFailed(err, {
            what: 'unit status (from damage)',
            label: unit.name || unit.sn || '-',
            unitId: unit.id,
            resync: resyncUnits
        });
        if (onRefused) { try { onRefused(err); } catch (e) { console.error('[damage] unlink after refusal failed:', e); } }
    });
}

// The record a refused hold was for goes back to "not linked" (or to what it
// was before), if it still holds that place. Looked up by id: a snapshot has
// usually replaced the object by the time the answer comes.
function _unlinkOnRefused(recId, field, unitLabel, prev) {
    return () => {
        const r = globalDamages.find(d => d.id === recId);
        if (!r || r.resolved || r.drove !== field) return;
        r.drove = prev ? prev.drove || '' : '';
        r.noHold = prev ? !!prev.noHold : false;
        r.updatedAt = Date.now();
        saveDamages();
        cloudPushDamage(r);
        if (currentView === 'damage') renderDamageTable();
        showToast(`"${unitLabel}" was not set to Breakdown — this record is not linked to it`, 'warning');
    };
}

// What recording (or reopening) this record would do to its unit, without
// doing it: { field, fields, outcome }. field is the place the record will
// hold ('' = none); fields is the unit write, or null.
//   flipped — the place was running and goes into Breakdown;
//   joined  — other open records already hold it in Breakdown; it stays;
//   manual  — it is in Breakdown with no open record behind it (set by hand):
//             left alone, its reason kept, and not held by this record.
function planDamageHold(rec, unit) {
    if (!unit) return { field: '', fields: null, outcome: 'none' };
    const t = damageTargetField(rec.damageType, rec.component, unit);
    if (t === DAMAGE_DRIVES_NOTHING) return { field: '', fields: null, outcome: 'none' };
    const field = t || 'status';
    const cur = field === 'status' ? unit.status : unit[field];
    if (!isBrokenValue(cur)) {
        return { field, outcome: 'flipped', fields: field === 'status'
            ? { status: 'Breakdown', breakdownReason: damageBreakdownReason(rec), breakdownDamageId: rec.id }
            : { [field]: 'Breakdown' } };
    }
    if (openDamageHolders(unit, field, new Set([rec.id])).length) return { field, fields: null, outcome: 'joined' };
    // Still Breakdown from a damage record that is done, deleted or no longer
    // holds it (an older tab, or a release the server refused): not a
    // breakdown set by hand, so this record takes it over.
    if (field === 'status' && unit.breakdownDamageId) {
        const src = globalDamages.find(d => d.id === unit.breakdownDamageId);
        if (unit.breakdownDamageId === rec.id || !src || src.resolved || damageHeldField(src, liveUnitFor(src)) !== 'status') {
            const fields = {};
            const reason = damageBreakdownReason(rec);
            if (unit.breakdownReason !== reason) fields.breakdownReason = reason;
            if (unit.breakdownDamageId !== rec.id) fields.breakdownDamageId = rec.id;
            return { field, fields: Object.keys(fields).length ? fields : null, outcome: 'adopted' };
        }
    }
    return { field: '', fields: null, outcome: 'manual' };
}

// This record stops holding `field` on its unit (done, deleted, moved,
// unlinked). The place goes back to Good only when no other open record
// holds it; while others do, the unit's reason passes to the oldest of them
// if it was this record's. excludeIds: records leaving at the same time (a
// bulk delete). Returns { outcome: 'restored'|'kept'|'none'|'refused', others }.
function releaseDamageOnUnit(rec, unit, field, excludeIds) {
    if (!unit || !field) return { outcome: 'none', others: 0, field };
    const skip = new Set(excludeIds || []);
    skip.add(rec.id);
    const others = openDamageHolders(unit, field, skip);
    if (others.length) {
        if (field === 'status') {
            const leaving = id => (id === rec.id ? rec : globalDamages.find(d => d.id === id));
            // Put Breakdown before v162 no id was kept, but the reason is the
            // leaving record's own text; a reason typed by hand never matches.
            const owned = unit.breakdownDamageId
                ? skip.has(unit.breakdownDamageId)
                : [...skip].some(id => { const r = leaving(id); return !!r && clean(unit.breakdownReason) === clean(damageBreakdownReason(r)); });
            if (owned) _applyDamageLink(unit.id, { breakdownReason: damageBreakdownReason(others[0]), breakdownDamageId: others[0].id });
        }
        return { outcome: 'kept', others: others.length, field };
    }
    const cur = field === 'status' ? unit.status : unit[field];
    if (isGood(cur)) return { outcome: 'none', others: 0, field };
    return _applyDamageLink(unit.id, { [field]: 'Good' }) ? { outcome: 'restored', others: 0, field } : { outcome: 'refused', others: 0, field };
}

function damageFieldLabel(field) {
    return field === 'status' ? 'status' : (COMPONENT_LABELS[field] || field);
}

// Put the unit (or the damaged component) into Breakdown. Kept for callers
// that only need the label: '' when nothing changed.
function _applyDamageBreakdown(unitId, damageType, component, description) {
    const unit = globalData.find(u => u.id === unitId);
    const p = planDamageHold({ id: '', damageType, component, description }, unit);
    if (!p.fields) return '';
    if (p.field === 'status') delete p.fields.breakdownDamageId;
    if (!_applyDamageLink(unitId, p.fields)) return '';
    return p.field === 'status' ? 'Unit status' : `Unit component ${component}`;
}

// Mark a damage record repaired: flag it resolved and restore the unit /
// component this damage put into Breakdown (downtime duration is recorded
// automatically by trackStatusChange inside updateUnit).
// opts.confirmed: the caller already asked (the "Mark as repaired" dialog).
// opts.extra: fields written with the same record write (hasAfterPhoto).
// Returns true when the record was marked repaired.
function resolveDamage(id, opts) {
    opts = opts || {};
    if (!requireEdit('damage')) return false;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec || rec.resolved) return false;
    if (!opts.confirmed && !confirm(`Mark the damage on unit "${rec.unitName}" (${rec.date}) as repaired?`)) return false;

    rec.resolved = true;
    rec.resolvedAt = toISODate();
    if (opts.extra) Object.assign(rec, opts.extra);
    rec.updatedAt = Date.now();
    saveDamages();
    cloudPushDamage(rec);
    logEvent({
        action: 'update',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        field: 'Repair',
        before: 'Open',
        after: `Done (${rec.resolvedAt})`
    });

    const res = _releaseOnClose(rec, liveUnitFor(rec));
    const restored = res.outcome === 'restored';
    const blocked = res.outcome === 'kept';

    renderDamageTable();
    if (opts.quiet) return true;
    const withPhoto = opts.extra && opts.extra.hasAfterPhoto ? ' with the After photo' : '';
    const what = res.field && res.field !== 'status' ? damageFieldLabel(res.field) : 'unit status';
    if (blocked) {
        showToast(`Damage marked as done${withPhoto} — ${what} not restored because other damage is still open`, 'warning');
    } else if (restored) {
        showToast(`Damage marked as done${withPhoto} — ${what} restored`, 'success');
    } else {
        showToast(`Damage marked as done${withPhoto}`, 'success');
    }
    return true;
}

// A record leaves the open list (marked done, or deleted): give back what it
// held. Records since v120 say what that is; for older ones, ask before
// touching the unit rather than assume.
function _releaseOnClose(rec, unit, excludeIds) {
    const nothing = { outcome: 'none', others: 0 };
    if (!unit) return nothing;
    if (Object.prototype.hasOwnProperty.call(rec, 'drove')) {
        return rec.drove ? releaseDamageOnUnit(rec, unit, rec.drove, excludeIds) : nothing;
    }
    // A pre-2.33.0 device record that put the whole unit down gives the status back.
    if (_precisionHoldsStatus(rec, unit, true)) return releaseDamageOnUnit(rec, unit, 'status', excludeIds);
    const t = damageTargetField(rec.damageType, rec.component, unit);
    if (t === DAMAGE_DRIVES_NOTHING || isGood(t ? unit[t] : unit.status)) return nothing;
    const skip = new Set(excludeIds || []);
    skip.add(rec.id);
    // Others still hold it: it stays Breakdown whatever the answer.
    if (openDamageHolders(unit, t || 'status', skip).length) return releaseDamageOnUnit(rec, unit, t || 'status', excludeIds);
    if (!confirm(`Also restore the unit ${t ? 'component ' + (rec.component || t) : 'status'} of "${unit.name || unit.sn}" to Good?\n\n`
        + 'This older record does not say whether it put the unit into Breakdown. Cancel = leave the unit as is.')) return nothing;
    return releaseDamageOnUnit(rec, unit, t || 'status', excludeIds);
}

// What closing this open record would do to its unit, in words — for the
// repair dialog and the delete question. '' when it changes nothing.
function damageCloseEffect(rec, excludeIds) {
    const unit = liveUnitFor(rec);
    if (!unit || rec.resolved) return '';
    const field = damageHeldField(rec, unit);
    if (!field || !Object.prototype.hasOwnProperty.call(rec, 'drove')) return '';
    const name = unit.name || unit.sn || '';
    const skip = new Set(excludeIds || []);
    skip.add(rec.id);
    const others = openDamageHolders(unit, field, skip).length;
    if (others) return `"${name}" stays Breakdown — ${others} other open damage record(s)`;
    if (isGood(field === 'status' ? unit.status : unit[field])) return '';
    return field === 'status' ? `"${name}" goes back to Good` : `"${name}" ${damageFieldLabel(field)} goes back to Good`;
}

// A record marked done by mistake, or a repair that did not hold. Open again,
// it takes hold of its place on the unit as a new record would.
function reopenDamage(id) {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec || !rec.resolved) return;
    const unit = liveUnitFor(rec);
    // Held something before (or is an older record that does not say): put
    // that back. One left unticked on purpose stays unlinked.
    const intends = !rec.noHold;
    const plan = unit && intends ? planDamageHold({ ...rec, resolved: false }, unit) : null;
    const name = unit ? (unit.name || unit.sn) : (rec.unitName || rec.sn || '');
    if (!confirm(`Reopen the damage on "${name}" (${rec.date})?`
        + (plan && plan.outcome === 'flipped' ? `\n\nThe unit ${plan.field === 'status' ? 'status' : damageFieldLabel(plan.field)} goes to Breakdown.` : ''))) return;
    const was = rec.resolvedAt || '';
    rec.resolved = false;
    rec.resolvedAt = '';
    rec.drove = plan ? plan.field : '';
    rec.updatedAt = Date.now();
    saveDamages();
    cloudPushDamage(rec);
    logEvent({ action: 'update', unitId: rec.unitId, unitName: `[Damage] ${rec.unitName}`,
               field: 'Repair', before: `Done${was ? ' (' + was + ')' : ''}`, after: 'Open (reopened)' });
    const linked = !(plan && plan.fields) || _applyDamageLink(unit.id, plan.fields, _unlinkOnRefused(rec.id, plan.field, name));
    if (!linked) {
        rec.drove = '';
        saveDamages();
        cloudPushDamage(rec);
    }
    renderDamageTable();
    showToast('Damage reopened', 'success');
    if (plan && linked) showDamageHoldToast(plan, unit, rec.component);
}

// ---- "Mark as repaired" dialog — and the After photo ----
// "Mark done" used to be a bare confirm(); now it is the moment the photo of
// the repaired unit is taken. Two modes:
//   'resolve' — an open record: mark it repaired, optionally with the photo;
//   'photo'   — add (or replace) the After photo only, e.g. on a record that
//               was marked done before this dialog existed.
let _repairId = '';
let _repairMode = 'resolve';
let _repairPhoto = '';
let _repairGen = 0;
let _repairBusy = 0;       // photos being shrunk for the open dialog

// Returns true when the dialog is open for this record.
function openDamageRepair(id, opts) {
    if (!requireEdit('damage')) return false;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec) return false;
    opts = opts || {};
    // Already open with a photo not saved yet (the "not sent" notice stays
    // clickable above dialogs): ask before it is replaced.
    const modal = document.getElementById('damageRepairModal');
    if (modal.classList.contains('open') && _repairPhoto && (_repairId !== id || (opts.photo && opts.photo !== _repairPhoto))) {
        closeDamageRepair();
        if (modal.classList.contains('open')) return false;
    }
    _repairGen++;
    _repairBusy = 0;
    _repairId = id;
    _repairMode = (opts.mode === 'photo' || rec.resolved) ? 'photo' : 'resolve';
    _repairPhoto = opts.photo || '';
    const lu = liveUnitFor(rec);
    const uName = lu ? (lu.name || lu.sn || '') : (rec.unitName || rec.sn || '');
    const title = document.getElementById('damageRepairTitle');
    if (title) title.innerHTML = _repairMode === 'resolve'
        ? '<i class="fas fa-wrench"></i> Mark as repaired'
        : `<i class="fas fa-camera"></i> ${damageHasAfterPhoto(rec) ? 'Replace the After photo' : 'Add the After photo'}`;
    const sum = document.getElementById('damageRepairSummary');
    if (sum) {
        const desc = rec.description || '';
        sum.innerHTML = `
            <div class="dmg-repair__unit"><strong>${escapeHtml(uName)}</strong>
                <span class="dmg-repair__meta">${escapeHtml(rec.date || '')} · ${escapeHtml(damageTypeLabel(rec.damageType))}${rec.component ? ' / ' + escapeHtml(rec.component) : ''}</span></div>
            ${desc ? `<div class="dmg-repair__desc">${escapeHtml(desc.length > 160 ? desc.slice(0, 160) + '…' : desc)}</div>` : ''}
            ${damageHasPhoto(rec) ? `<div class="dmg-repair__before">${damagePhotoButtons({ id: rec.id, photo: rec.photo, hasPhoto: rec.hasPhoto })}</div>` : ''}`;
    }
    const opt = document.getElementById('dmgRepairOptional');
    if (opt) opt.style.display = _repairMode === 'resolve' ? '' : 'none';
    const effect = document.getElementById('dmgRepairEffect');
    if (effect) {
        const e = _repairMode === 'resolve' ? damageCloseEffect(rec) : '';
        effect.textContent = e ? `After this: ${e}.` : '';
        effect.hidden = !e;
    }
    const hint = document.getElementById('dmgRepairHint');
    if (hint) hint.textContent = _repairMode === 'resolve'
        ? 'A photo of the repaired part, taken now, is shown next to the damage photo as Before / After.'
        : 'Shown next to the damage photo as Before / After.';
    const btn = document.getElementById('damageRepairSave');
    if (btn) btn.innerHTML = _repairMode === 'resolve'
        ? '<i class="fas fa-check"></i> Mark as repaired'
        : '<i class="fas fa-check"></i> Save photo';
    const input = document.getElementById('dmgRepairInput');
    if (input) input.value = '';
    setRepairPhotoPreview();
    modal.classList.add('open');
    return true;
}

async function handleRepairPhotoChange(event) {
    const file = event.target.files && event.target.files[0];
    event.target.value = '';
    if (!file) return;
    if (!file.type.startsWith('image/')) {
        showToast('The file must be an image (photo)', 'warning');
        return;
    }
    const gen = _repairGen;
    _repairBusy++;
    setRepairPhotoPreview();
    try {
        const data = await compressImageToDataURL(file);
        // Closed, or reopened for another record, while the photo was shrinking.
        if (gen !== _repairGen || !document.getElementById('damageRepairModal').classList.contains('open')) return;
        _repairPhoto = data;
    } catch (err) {
        showToast(err.message || 'Failed to process the photo', 'error');
    } finally {
        if (gen === _repairGen) { _repairBusy = Math.max(0, _repairBusy - 1); setRepairPhotoPreview(); }
    }
}

function setRepairPhotoPreview() {
    const wrap = document.getElementById('dmgRepairPreviewWrap');
    const img = document.getElementById('dmgRepairPreview');
    if (!wrap || !img) return;
    // A camera photo takes a second or two to shrink on a phone; saving in
    // that gap used to mark the repair done without its photo.
    const busy = document.getElementById('dmgRepairLoading');
    if (busy) busy.style.display = _repairBusy > 0 ? '' : 'none';
    const save = document.getElementById('damageRepairSave');
    if (save) save.disabled = _repairBusy > 0;
    if (_repairPhoto) { img.src = _repairPhoto; wrap.style.display = ''; }
    else { img.removeAttribute('src'); wrap.style.display = 'none'; }
}

function removeRepairPhoto() {
    _repairPhoto = '';
    setRepairPhotoPreview();
}

function closeDamageRepair(force) {
    const modal = document.getElementById('damageRepairModal');
    if (!modal) return;
    // Taken on this phone and nowhere else until it is saved.
    if (!force && _repairPhoto && modal.classList.contains('open') &&
        !confirm('The After photo is not saved yet and will be lost. Close anyway?')) {
        return;
    }
    modal.classList.remove('open');
    _repairGen++;
    _repairBusy = 0;
    _repairId = '';
    _repairPhoto = '';
    setRepairPhotoPreview();
}

function saveDamageRepair() {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === _repairId);
    if (!rec) {
        closeDamageRepair(true);
        showToast('This damage record no longer exists', 'warning');
        return;
    }
    if (_repairBusy > 0) { showToast('The photo is still being processed — a moment', 'warning'); return; }
    const photo = _repairPhoto;
    // Refused before anything is written: the record must never say it has an
    // After photo that was never sent.
    const block = photo ? damageAfterPhotoBlocker() : '';
    if (block) { showToast(block, 'warning'); return; }
    if (_repairMode === 'resolve' && !rec.resolved) {
        // The photo goes first, so no device ever sees the record say it has
        // an After photo the server does not have yet.
        if (photo) sendDamageAfterPhoto(rec, photo);
        resolveDamage(rec.id, { confirmed: true, extra: photo ? { hasAfterPhoto: true } : null });
        closeDamageRepair(true);
        return;
    }
    if (!photo) {
        // Marked repaired on another device while this dialog was open.
        if (_repairMode === 'resolve') {
            closeDamageRepair(true);
            renderDamageTable();
            showToast('Already marked as repaired (on another device)', 'info');
            return;
        }
        showToast('Choose a photo first', 'warning');
        return;
    }
    const had = damageHasAfterPhoto(rec);
    sendDamageAfterPhoto(rec, photo);
    rec.hasAfterPhoto = true;
    rec.updatedAt = Date.now();
    saveDamages();
    cloudPushDamage(rec);
    logEvent({
        action: 'update',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        field: 'After photo',
        before: had ? 'previous photo' : '',
        after: had ? 'replaced' : 'added'
    });
    closeDamageRepair(true);
    renderDamageTable();
    showToast(had ? 'After photo replaced' : 'After photo saved', 'success');
}

// Why an After photo cannot be sent from here right now, or '' when it can.
// Asked BEFORE the record is touched — setting hasAfterPhoto for a photo that
// only ever existed in this tab's memory would show every other device an
// After button that answers "not found", for good.
function damageAfterPhotoBlocker() {
    if (!window.cloud?.isReady) return 'Not connected yet — the After photo cannot be sent. Try again in a moment';
    // Offline, the service worker can still be serving a firebase-init.js
    // from before the After photo existed.
    if (typeof window.cloud.saveDamageAfterPhoto !== 'function' || typeof window.cloud.deleteDamageAfterPhoto !== 'function') {
        return 'Reload the page — an old version is still active and cannot send the After photo';
    }
    return '';
}

// Writes (or, with an empty photo, removes) a record's After photo. Callers
// check damageAfterPhotoBlocker() first. A refused write keeps the photo: the
// "not sent" notice reopens the dialog with it.
function sendDamageAfterPhoto(rec, photo) {
    if (!rec || !rec.id) return;
    const recId = rec.id;
    if (suppressCloudWrites || damageAfterPhotoBlocker()) return;
    if (photo) _dmgAfterCache.set(recId, photo); else _dmgAfterCache.delete(recId);
    const write = photo
        ? window.cloud.saveDamageAfterPhoto(recId, photo)
        : window.cloud.deleteDamageAfterPhoto(recId);
    Promise.resolve(write).catch(err => {
        console.error('[damage] after photo save failed:', err);
        if (err && err.code === 'permission-denied') showDamageRulesBanner();
        if (!photo) { showToast('Record saved, but removing the After photo failed', 'error'); return; }
        const label = `After photo — ${rec.unitName || rec.sn || 'unit'}, ${rec.date || ''}`;
        const keep = () => rememberUnsent(label, err, () => {
            if (!globalDamages.some(d => d.id === recId)) {
                showToast('This damage record no longer exists — its After photo could not be kept', 'warning');
                return;
            }
            // Declined (another unsaved photo is open): keep this one listed.
            if (!openDamageRepair(recId, { mode: 'photo', photo })) keep();
        });
        keep();
    });
}

function closeDamageModal(force) {
    // A photo taken for a damage record exists only on this phone until the
    // record is saved; X, Cancel and the Back button used to drop it silently.
    const added = (_dmgPhotoDirty && _dmgPhotoData) || (_dmgAfterDirty && _dmgAfterData);
    const open = document.getElementById('damageModal').classList.contains('open');
    if (!force && open && (_dmgPhotoDirty || _dmgAfterDirty)) {
        if (!confirm(added ? 'The photo is not saved yet and will be lost. Close anyway?'
                           : 'The photo change is not saved yet. Close anyway?')) return;
    } else if (!force && open && !okToDiscardTyping('damageForm')) {
        return;
    }
    document.getElementById('damageModal').classList.remove('open');
}

// ---- Delete ----
// A record's photos (Before and After) live in documents of their own.
// Leaving them behind would orphan them: nothing else ever reads or removes a
// photo whose record is gone.
function dropDamagePhotos(rec) {
    if (!rec || !rec.id) return;
    _dmgPhotoCache.delete(rec.id);
    _dmgAfterCache.delete(rec.id);
    if (damageHasPhoto(rec)) _dropPhotoDoc('deleteDamagePhoto', rec.id);
    if (damageHasAfterPhoto(rec)) _dropPhotoDoc('deleteDamageAfterPhoto', rec.id);
}

function deleteDamage(id) {
    if (!requireEdit('damage')) return;
    const rec = globalDamages.find(d => d.id === id);
    if (!rec) return;
    // An open record still holding its unit gives it back, as "Mark done" does.
    const effect = damageCloseEffect(rec);
    if (!confirm(`Delete the damage record for unit "${rec.unitName}" (${rec.date})?${effect ? `\n\n${effect}.` : ''}`)) return;

    const unit = !rec.resolved ? liveUnitFor(rec) : null;
    globalDamages = globalDamages.filter(d => d.id !== id);
    saveDamages();
    cloudDeleteDamage(id);
    dropDamagePhotos(rec);
    logEvent({
        action: 'delete',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        before: rec.damageType + (rec.component ? ` / ${rec.component}` : '')
    });
    if (unit) _releaseOnClose(rec, unit);
    renderDamageTable();
    showToast('Damage record deleted', 'success');
}

function deleteSelectedDamages() {
    if (!requireEdit('damage')) return;
    const count = selectedDamageIds.size;
    if (count === 0) return;
    const idSet = new Set(selectedDamageIds);
    // Open records that say what they hold give it back — once per unit and
    // place, after ALL the selected records are counted out, so two records on
    // one unit set it Good once instead of each finding the other still open.
    const releases = new Map();
    globalDamages.filter(d => idSet.has(d.id) && !d.resolved && Object.prototype.hasOwnProperty.call(d, 'drove') && d.drove)
        .forEach(d => {
            const u = liveUnitFor(d);
            if (u && !releases.has(u.id + '|' + d.drove)) releases.set(u.id + '|' + d.drove, { rec: d, unit: u, field: d.drove });
        });
    const back = [...releases.values()].filter(r =>
        !openDamageHolders(r.unit, r.field, idSet).length && !isGood(r.field === 'status' ? r.unit.status : r.unit[r.field]));
    const placeLabel = r => (r.unit.name || r.unit.sn) + (r.field === 'status' ? '' : ' ' + damageFieldLabel(r.field));
    // Older records do not say what they hold: asked about once, as deleting
    // one of them alone asks.
    const legacy = new Map();
    globalDamages.filter(d => idSet.has(d.id) && !d.resolved && !Object.prototype.hasOwnProperty.call(d, 'drove'))
        .forEach(d => {
            const u = liveUnitFor(d);
            const f = u ? damageHeldField(d, u) : '';
            const key = u && f ? u.id + '|' + f : '';
            if (!key || releases.has(key) || legacy.has(key)) return;
            if (!isBrokenValue(f === 'status' ? u.status : u[f]) || openDamageHolders(u, f, idSet).length) return;
            legacy.set(key, { rec: d, unit: u, field: f });
        });
    if (!confirm(`Delete ${count} selected damage record(s)?`
        + (back.length ? `\n\nBack to Good: ${back.slice(0, 5).map(placeLabel).join(', ')}${back.length > 5 ? ', …' : ''}.` : ''))) return;
    const restoreLegacy = legacy.size > 0 && confirm(`${legacy.size} older record(s) do not say whether they put their unit into Breakdown: `
        + `${[...legacy.values()].slice(0, 5).map(placeLabel).join(', ')}${legacy.size > 5 ? ', …' : ''}.\n\n`
        + 'Also restore those to Good? Cancel = leave them as they are.');

    const removed = globalDamages.filter(d => idSet.has(d.id));
    globalDamages = globalDamages.filter(d => !idSet.has(d.id));
    saveDamages();
    removed.forEach(rec => cloudDeleteDamage(rec.id));
    removed.forEach(dropDamagePhotos);
    removed.forEach(rec => logEvent({
        action: 'delete',
        unitId: rec.unitId,
        unitName: `[Damage] ${rec.unitName}`,
        before: rec.damageType + (rec.component ? ` / ${rec.component}` : '')
    }));
    releases.forEach(r => releaseDamageOnUnit(r.rec, r.unit, r.field, idSet));
    if (restoreLegacy) legacy.forEach(r => releaseDamageOnUnit(r.rec, r.unit, r.field, idSet));
    renderDamageTable();
    showToast(`${count} damage record(s) deleted`, 'success');
}

// ---- Export report (Excel .xlsx) ----
async function exportDamageCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredDamages();
    if (rows.length === 0) { showToast('No damage data to export', 'warning'); return; }
    const headers = ['No', 'Date', 'Unit', 'Serial Number', 'Site', 'Damage Type', 'Component', 'Description', 'Photo Before', 'Photo After', 'Repair'];
    const dataRows = rows.map((d, i) => {
        const lu = liveUnitFor(d);
        return [
            i + 1, d.date || '',
            lu ? (lu.name || '') : (d.unitName || ''),
            lu ? (lu.sn || '') : (d.sn || ''),
            lu ? (lu.site || '') : (d.site || ''),
            d.damageType || '', d.component || '', d.description || '',
            damageHasPhoto(d) ? 'Yes' : '', damageHasAfterPhoto(d) ? 'Yes' : '',
            d.resolved ? `Done ${d.resolvedAt || ''}`.trim() : 'Open'
        ];
    });
    const filtered = !!damageUnitFilter || filtersActive(['damageSearch', 'damageTypeFilter', 'damageRepairFilter']);
    if (!await exportXlsx(otFileName('Damage', { filtered }), headers, dataRows, 'Damage', { area: 'Damage', filtered })) return;
    showToast(`Exported ${rows.length} damage record(s) to Excel`, 'success');
}

// ---- Export photos (ZIP, one folder per unit nickname) ----
// A ZIP built here, stored (not compressed: JPEG photos are compressed
// already), so no library has to be downloaded for it.
const _CRC32_TABLE = (() => {
    const t = new Uint32Array(256);
    for (let n = 0; n < 256; n++) {
        let c = n;
        for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1;
        t[n] = c >>> 0;
    }
    return t;
})();
function _crc32(bytes) {
    let c = 0xFFFFFFFF;
    for (let i = 0; i < bytes.length; i++) c = _CRC32_TABLE[(c ^ bytes[i]) & 0xFF] ^ (c >>> 8);
    return (c ^ 0xFFFFFFFF) >>> 0;
}
// files: [{ name: 'folder/file.jpg', data: Uint8Array }] → Blob (application/zip)
function makeZip(files) {
    const enc = new TextEncoder();
    const now = new Date();
    const dosTime = (now.getHours() << 11) | (now.getMinutes() << 5) | (now.getSeconds() >> 1);
    const dosDate = ((now.getFullYear() - 1980) << 9) | ((now.getMonth() + 1) << 5) | now.getDate();
    const parts = [], central = [];
    let offset = 0;
    files.forEach(f => {
        const name = enc.encode(f.name);
        const crc = _crc32(f.data);
        const local = new DataView(new ArrayBuffer(30));
        local.setUint32(0, 0x04034b50, true); local.setUint16(4, 20, true); local.setUint16(6, 0x0800, true);
        local.setUint16(8, 0, true); local.setUint16(10, dosTime, true); local.setUint16(12, dosDate, true);
        local.setUint32(14, crc, true); local.setUint32(18, f.data.length, true); local.setUint32(22, f.data.length, true);
        local.setUint16(26, name.length, true); local.setUint16(28, 0, true);
        parts.push(local, name, f.data);
        const cen = new DataView(new ArrayBuffer(46));
        cen.setUint32(0, 0x02014b50, true); cen.setUint16(4, 20, true); cen.setUint16(6, 20, true); cen.setUint16(8, 0x0800, true);
        cen.setUint16(10, 0, true); cen.setUint16(12, dosTime, true); cen.setUint16(14, dosDate, true);
        cen.setUint32(16, crc, true); cen.setUint32(20, f.data.length, true); cen.setUint32(24, f.data.length, true);
        cen.setUint16(28, name.length, true); cen.setUint32(42, offset, true);
        central.push(cen, name);
        offset += 30 + name.length + f.data.length;
    });
    const cenSize = central.reduce((n, p) => n + p.byteLength, 0);
    const end = new DataView(new ArrayBuffer(22));
    end.setUint32(0, 0x06054b50, true); end.setUint16(8, files.length, true); end.setUint16(10, files.length, true);
    end.setUint32(12, cenSize, true); end.setUint32(16, offset, true);
    return new Blob([...parts, ...central, end], { type: 'application/zip' });
}
function _dataUrlBytes(url) {
    const m = /^data:([^;,]+)?(;base64)?,(.*)$/s.exec(String(url || ''));
    if (!m || !m[2]) return null;
    const bin = atob(m[3]);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return { bytes: out, ext: /png/.test(m[1] || '') ? 'png' : /webp/.test(m[1] || '') ? 'webp' : 'jpg' };
}
// 2.45.0: the photo's bytes for the ZIP. Since 2.17.0 photos live in Cloud
// Storage and come back (and sit in the session caches) as https links, which
// _dataUrlBytes cannot read — every one of them was "could not be loaded".
// Asked for inline they come as data, and an export moves nothing (noMigrate).
async function _damagePhotoBytes(d, side) {
    const held = side === 'before' ? (d.photo || _dmgPhotoCache.get(d.id)) : _dmgAfterCache.get(d.id);
    const got = _dataUrlBytes(held);
    if (got) return got;
    const get = window.cloud && window.cloud[side === 'before' ? 'getDamagePhoto' : 'getDamageAfterPhoto'];
    if (typeof get !== 'function') return null;
    return _dataUrlBytes(await get.call(window.cloud, d.id, { inline: true, noMigrate: true }));
}
// Safe as a folder or file name on Windows, macOS and phones.
function _zipName(s, max) {
    return String(s || '').replace(/[\\/:*?"<>|\u0000-\u001f]+/g, '-').replace(/\s+/g, ' ').trim().slice(0, max || 60) || 'unnamed';
}
async function exportDamagePhotosZip() {
    if (!canCsv('export')) return;
    const rows = getFilteredDamages().filter(d => damageHasPhoto(d) || damageHasAfterPhoto(d));
    if (!rows.length) { showToast('No photos in the damage records listed', 'warning'); return; }
    const sides = rows.reduce((n, d) => n + (damageHasPhoto(d) ? 1 : 0) + (damageHasAfterPhoto(d) ? 1 : 0), 0);
    if (!confirm(`Download ${sides} photo(s) of ${rows.length} damage record(s) as one ZIP, one folder per unit?`)) return;
    // One folder per unit nickname; two units with the same nickname get the SN added.
    const folderOf = new Map(), usedFolder = new Map();
    const folderFor = d => {
        const u = liveUnitFor(d);
        const key = u ? 'u:' + u.id : 'r:' + (d.unitId || d.sn || d.unitName || '');
        if (folderOf.has(key)) return folderOf.get(key);
        let name = _zipName(u ? (u.name || u.sn) : (d.unitName || d.sn || 'Unknown unit'));
        if (usedFolder.has(name.toLowerCase())) name = _zipName(`${name} (${(u && u.sn) || d.sn || key})`);
        usedFolder.set(name.toLowerCase(), key);
        folderOf.set(key, name);
        return name;
    };
    const files = [], usedFile = new Set(), list = [['Folder', 'File', 'Unit', 'Serial Number', 'Date', 'Damage Type', 'Component', 'Side', 'Repair', 'Description']];
    let missing = 0, done = 0;
    showLoading(true);
    try {
        for (const d of rows) {
            for (const side of ['before', 'after']) {
                if (side === 'before' ? !damageHasPhoto(d) : !damageHasAfterPhoto(d)) continue;
                let got = null;
                try { got = await _damagePhotoBytes(d, side); } catch (_) { got = null; }
                done++;
                if (!got) { missing++; continue; }
                const folder = folderFor(d);
                const base = _zipName([d.date || 'no-date', damageTypeLabel(d.damageType), d.component, side].filter(Boolean).join('_'), 90);
                let file = `${base}.${got.ext}`, n = 2;
                while (usedFile.has((folder + '/' + file).toLowerCase())) file = `${base}_${n++}.${got.ext}`;
                usedFile.add((folder + '/' + file).toLowerCase());
                files.push({ name: `${folder}/${file}`, data: got.bytes });
                const lu = liveUnitFor(d);
                list.push([folder, file, lu ? lu.name || '' : d.unitName || '', lu ? lu.sn || '' : d.sn || '', d.date || '',
                    damageTypeLabel(d.damageType), d.component || '', side === 'before' ? 'Before' : 'After',
                    d.resolved ? `Done ${d.resolvedAt || ''}`.trim() : 'Open', d.description || '']);
            }
        }
    } finally {
        showLoading(false);
    }
    if (!files.length) { showToast('The photos could not be loaded — check the connection and try again', 'error'); return; }
    // The list is an Excel sheet; if the Excel library cannot load (weak signal), a CSV rather than no list.
    const zipFiltered = !!damageUnitFilter || filtersActive(['damageSearch', 'damageTypeFilter', 'damageRepairFilter']);
    const zipName = otFileName('Damage-Photos', { filtered: zipFiltered, ext: 'zip' });
    const zipRec = newExportRecord({ area: 'Damage - Photos', file: zipName, rows: list.length - 1, filtered: zipFiltered });
    try { files.push({ name: 'Photo-List.xlsx', data: await xlsxBytes([{ name: 'Photos', rows: list }], zipRec) }); }
    catch (_) { files.push({ name: 'photo_list.csv', data: new TextEncoder().encode('\uFEFF' + list.map(r => r.map(csvCell).join(',')).join('\n')) }); }
    const url = URL.createObjectURL(makeZip(files));
    const a = document.createElement('a');
    a.href = url;
    a.download = zipName;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 10000);
    logExport(zipRec);
    showToast(`${files.length - 1} photo(s) in ${folderOf.size} unit folder(s)` + (missing ? ` — ${missing} could not be loaded` : ''), missing ? 'warning' : 'success');
}

// ---- Cloud ----
function cloudPushDamage(rec, onFail) {
    if (suppressCloudWrites || !window.cloud?.isReady || !rec) return;
    window.cloud.saveDamage(rec).catch(err => {
        cloudWriteFailed(err, {
            what: 'damage',
            label: `[Damage] ${rec.unitName || '-'}`,
            unitId: rec.unitId || '',
            resync: resyncDamages
        });
        if (onFail) onFail(err);
    });
}

function cloudDeleteDamage(id) {
    if (suppressCloudWrites || !window.cloud?.isReady || !id) return;
    window.cloud.deleteDamage(id).catch(err => cloudWriteFailed(err, {
        what: 'delete damage',
        label: '[Damage] -',
        resync: resyncDamages
    }));
}

function applyCloudDamagesSnapshot(items) {
    _markLoaded('damages');
    clearRulesBanner('damageRecords');
    console.log(`[cloud] damage snapshot received — ${items.length} docs`);

    if (_firstDamageSnapshot && items.length === 0 && globalDamages.length > 0 && !isUnitScoped()) {
        console.warn(`[cloud] first damage snapshot is empty but local has ${globalDamages.length} — keeping local, re-uploading`);
        _firstDamageSnapshot = false;
        window.cloud.saveDamages(globalDamages).catch(err => {
            console.error('[cloud] re-upload damages after empty snapshot failed:', err);
        });
        return;
    }
    _firstDamageSnapshot = false;

    // A record changed on another device — a Before or After photo may have
    // been replaced with it. Forget this device's copy, so the next open
    // fetches what is there now rather than the old picture.
    const seenAt = new Map(globalDamages.map(d => [d.id, d.updatedAt]));
    items.forEach(d => {
        if (seenAt.has(d.id) && seenAt.get(d.id) !== d.updatedAt) {
            _dmgPhotoCache.delete(d.id);
            _dmgAfterCache.delete(d.id);
        }
    });

    suppressCloudWrites = true;
    try {
        applyUnitScopeToData({ damages: items });
        if (!isUnitScoped()) { try { localStorage.setItem(DAMAGE_STORAGE_KEY, JSON.stringify(items)); } catch (e) {} }
        if (currentView === 'damage') {
            renderDamageTable();
        } else {
            updateDamageCount();
            // The dashboard shows damage stats too — on a fresh device the
            // units arrive first, and this section stayed hidden until
            // something else happened to redraw the page.
            if (currentView === 'dashboard' && globalData.length) renderDamageStats();
            // Heavy rows carry an "open damage" count: refreshed in place, so
            // ticked rows and an open Bulk Edit keep their selection.
            if (currentView === 'editUnits' && effectiveEditGroup() === 'heavy') refreshOpenDamageChips();
            // Heavy and "All" dashboard rows carry it too.
            if (currentView === 'dashboard' && globalData.length && effectiveDashGroup() !== 'tractor') renderTable(filteredData);
        }
    } finally {
        suppressCloudWrites = false;
    }
    scheduleDecisionRefresh();

    // Outside the suppress window on purpose: the migration's writes must
    // actually reach Firestore.
    migrateDamagePhotosIfNeeded();
}

// ============================================================
// LICENSE STOCK (STOK LISENSI)
// ============================================================

function generateLicenseId() {
    return 'lic_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5);
}

// ---- Storage ----
function loadLicenseStock() {
    if (!unitScopeAllows('tractor')) { globalLicenseStock = []; updateLicenseCount(); return false; }
    try {
        const raw = localStorage.getItem(LICENSE_STORAGE_KEY);
        globalLicenseStock = raw ? JSON.parse(raw) : [];
    } catch (e) {
        globalLicenseStock = [];
    }
    updateLicenseCount();
    return globalLicenseStock.length > 0;
}

function saveLicenseStockLocal() {
    try {
        localStorage.setItem(LICENSE_STORAGE_KEY, JSON.stringify(globalLicenseStock));
    } catch (e) {
        showToast('Storage full. License stock not saved.', 'error');
    }
}

function updateLicenseCount() {
    const el = document.getElementById('licenseCount');
    if (el) el.textContent = `${globalLicenseStock.length} transactions`;
}

// All distinct license types: defaults plus any already used in the data.
// "Jenis Lisensi" is a free-text field with a datalist, so nothing stops
// someone typing "sf-rtk" instead of picking "SF-RTK". Without folding, that
// becomes a SEPARATE stock bucket: the real type keeps counting the units it
// already handed out (looks over-stocked) while the phantom one goes negative
// and fires a false "stok habis" alert. Fold on this key everywhere.
function licenseTypeKey(raw) {
    return (raw || '').trim().replace(/\s+/g, ' ').toLowerCase();
}

// Preferred spelling for a type: a known default wins, otherwise the spelling
// already stored for that type, otherwise the text as typed (tidied).
function canonicalLicenseType(raw) {
    const key = licenseTypeKey(raw);
    if (!key) return '';
    const known = LICENSE_TYPE_DEFAULTS.find(t => licenseTypeKey(t) === key);
    if (known) return known;
    const seen = globalLicenseStock.find(r => licenseTypeKey(r.licenseType) === key);
    const src = seen ? seen.licenseType : raw;
    return (src || '').trim().replace(/\s+/g, ' ');
}

function allLicenseTypes() {
    const byKey = new Map();
    LICENSE_TYPE_DEFAULTS.forEach(t => byKey.set(licenseTypeKey(t), t));
    globalLicenseStock.forEach(r => {
        const key = licenseTypeKey(r.licenseType);
        if (key && !byKey.has(key)) byKey.set(key, (r.licenseType || '').trim().replace(/\s+/g, ' '));
    });
    return [...byKey.values()].sort((a, b) => a.localeCompare(b));
}

// Per-type stock summary: { type: { in, out, sisa } }.
// Keyed case-insensitively so records already saved with a different casing
// merge into one bucket without needing the stored data to be rewritten.
function computeLicenseSummary() {
    const known = new Map(LICENSE_TYPE_DEFAULTS.map(t => [licenseTypeKey(t), t]));
    const acc = {};   // key -> { label, in, out }
    globalLicenseStock.forEach(r => {
        const key = licenseTypeKey(r.licenseType) || '(tanpa jenis)';
        if (!acc[key]) {
            acc[key] = {
                label: known.get(key) || (r.licenseType || '').trim().replace(/\s+/g, ' ') || '(no type)',
                in: 0, out: 0
            };
        }
        const q = Number(r.qty) || 0;
        if (r.txnType === 'OUT') acc[key].out += q;
        else acc[key].in += q;
    });
    const map = {};
    Object.values(acc).forEach(v => {
        map[v.label] = { in: v.in, out: v.out, sisa: v.in - v.out };
    });
    return map;
}

// Stock against the minimum the dashboard warns at (LICENSE_LOW_STOCK_THRESHOLD).
function licenseStockLevel(left) {
    const min = LICENSE_LOW_STOCK_THRESHOLD;
    if (left < min) return { tone: 'bad', label: 'Low' };
    if (left === min) return { tone: 'warn', label: 'At minimum' };
    return { tone: 'good', label: 'OK' };
}

// GPS or display, from the requirement options (SF-* / G5 *); '' if neither.
function licenseKindOf(type) {
    const k = licenseTypeKey(type);
    if (LIC_REQ_OPTIONS.gps.some(t => t && licenseTypeKey(t) === k)) return 'gps';
    if (LIC_REQ_OPTIONS.display.some(t => t && licenseTypeKey(t) === k)) return 'display';
    return '';
}

const FP_ICON_GPS = '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="7"></circle><circle cx="12" cy="12" r="2.5"></circle><path d="M12 2v3"></path><path d="M12 19v3"></path><path d="M2 12h3"></path><path d="M19 12h3"></path></svg>';
const FP_ICON_DISPLAY = '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="3" y="4" width="18" height="12" rx="2"></rect><path d="M8 20h8"></path><path d="M12 16v4"></path></svg>';

function renderLicenseSummary() {
    const el = document.getElementById('licenseSummary');
    if (!el) return;
    renderLicenseExpiring();
    const map = computeLicenseSummary();
    const KIND_ORDER = { gps: 0, display: 1, '': 2 };
    const types = Object.keys(map).sort((a, b) =>
        KIND_ORDER[licenseKindOf(a)] - KIND_ORDER[licenseKindOf(b)] || a.localeCompare(b));
    if (types.length === 0) {
        el.innerHTML = '<div class="license-summary__empty">No license stock data yet.</div>';
        refreshLicensePlan();
        return;
    }
    const min = LICENSE_LOW_STOCK_THRESHOLD;
    el.innerHTML = types.map(t => {
        const s = map[t];
        const lv = licenseStockLevel(s.sisa);
        const kind = licenseKindOf(t);
        const pct = Math.round(Math.min(1, Math.max(0, s.sisa) / min) * 100);
        return `
        <div class="fp-stock">
            <div class="fp-stock__head">
                <span class="fp-stock__type">${kind === 'gps' ? FP_ICON_GPS : kind === 'display' ? FP_ICON_DISPLAY : '<i class="fas fa-key" aria-hidden="true"></i>'}
                    <span>${kind === 'gps' ? 'GPS · ' : kind === 'display' ? 'Display · ' : ''}<span class="fp-nowrap">${escapeHtml(t)}</span></span></span>
                <span class="fp-chip fp-chip--${lv.tone}">${lv.label}</span>
            </div>
            <div class="fp-stock__big">${s.sisa} <span>in stock · keep ${min}</span></div>
            <div class="fp-bar fp-bar--${lv.tone}" aria-hidden="true"><span style="width:${pct}%"></span></div>
            <div class="fp-stock__sub">${s.in} in · ${s.out} distributed</div>
        </div>`;
    }).join('');
    refreshLicensePlan();
}

// ---- Expiring soon: unit licenses expired or ending within 30 days ----
// The same list the dashboard alerts and the email report use: tractors only,
// and a premium license already on its fallback tier is not an alert.
let _licExpiringAll = false;
const LIC_EXPIRING_LIMIT = 6;

function licenseExpiringRows() {
    const rows = [];
    globalData.filter(u => !isHeavy(u)).forEach(unit => {
        ['gps', 'display'].forEach(kind => {
            const end = licenseExpiryEnd(unit, kind);
            if (!end || effectiveLicense(unit, kind).downgraded) return;
            const s = getExpiryStatus(end);
            if (s.kind === 'expired' || s.kind === 'soon') rows.push({ unit, kind, end, s });
        });
    });
    return rows.sort((a, b) => a.s.daysLeft - b.s.daysLeft || String(a.unit.name || '').localeCompare(String(b.unit.name || '')));
}

function toggleLicenseExpiringAll() {
    _licExpiringAll = !_licExpiringAll;
    renderLicenseExpiring();
}

function renderLicenseExpiring() {
    const list = document.getElementById('licExpiringList');
    if (!list) return;
    const rows = licenseExpiringRows();
    const more = document.getElementById('licExpiringMore');
    if (more) {
        more.hidden = rows.length <= LIC_EXPIRING_LIMIT;
        more.textContent = _licExpiringAll ? 'Show fewer' : `Show all ${rows.length}`;
        more.setAttribute('aria-expanded', String(_licExpiringAll));
    }
    if (!rows.length) {
        list.innerHTML = '<li class="fp-list__empty">No unit license expires in the next 30 days.</li>';
        return;
    }
    const iconExpired = '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="3" y="4" width="18" height="18" rx="2"></rect><path d="M16 2v4"></path><path d="M8 2v4"></path><path d="M3 10h18"></path><path d="m14.5 13.5-5 5"></path><path d="m9.5 13.5 5 5"></path></svg>';
    const iconSoon = '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 10.5V6a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h5.5"></path><path d="M16 2v4"></path><path d="M8 2v4"></path><path d="M3 10h8"></path><circle cx="17.5" cy="17.5" r="4.5"></circle><path d="M17.5 15.5v2l1.5 1"></path></svg>';
    list.innerHTML = (_licExpiringAll ? rows : rows.slice(0, LIC_EXPIRING_LIMIT)).map(({ unit, kind, end, s }) => {
        const expired = s.kind === 'expired';
        const name = unit.name || unit.sn || '-';
        const type = kind === 'display' ? unit.licenseDisplay : unit.gpsLicense;
        const kindLabel = kind === 'display' ? 'Display' : 'GPS';
        const what = `${kindLabel}${type ? ' ' + type : ''}`;
        // The unit and GPS / Display on top, the license type and the date below.
        const when = [type || '', expired ? `Expired ${fpShortDate(end)}`
            : `${fpShortDate(end)} · ${s.daysLeft === 0 ? 'today' : `in ${s.daysLeft} day${s.daysLeft === 1 ? '' : 's'}`}`].filter(Boolean).join(' · ');
        return `<li class="fp-list__item">
            <span class="fp-list__icon fp-list__icon--${expired ? 'bad' : 'info'}" aria-hidden="true">${expired ? iconExpired : iconSoon}</span>
            <span class="fp-list__text">
                <span class="fp-list__name">${escapeHtml(name)} · ${kindLabel}</span>
                <span class="fp-list__meta${expired ? ' fp-list__meta--bad' : ''}" title="${escapeHtml(end)}">${escapeHtml(when)}</span>
            </span>
            <button type="button" class="btn btn-sm ${expired ? 'btn-primary' : 'btn-secondary'} editonly editonly--license"
                aria-label="Renew the ${escapeHtml(what)} license of ${escapeHtml(name)}" onclick="renewLicenseFor(${jsArg(unit.id)}, ${jsArg(kind)})">Renew</button>
        </li>`;
    }).join('');
}

// Renew = distribute a license to that unit: the distribution form, filled in
// with the unit and the license type it has now.
function renewLicenseFor(unitId, kind) {
    const u = globalData.find(x => x.id === unitId);
    if (!u) return;
    showAddLicenseForm('OUT');
    if (!document.getElementById('licenseModal').classList.contains('open')) return;   // view-only
    document.getElementById('licenseModalTitle').textContent = 'Renew License';
    const type = canonicalLicenseType(kind === 'display' ? u.licenseDisplay : u.gpsLicense);
    if (type) document.getElementById('licType').value = type;
    populateLicenseUnitList(damageUnitLabel(u));
    document.getElementById('licNote').value = 'Renewal';
}

// "Email report" on this page: the dashboard's sender (it marks only the
// dashboard's button as sending), with this button held until it is done.
function sendLicenseReportFromPage(btn) {
    const dash = document.getElementById('btnEmailAlert');
    sendLicenseAlertEmail();
    if (!btn || !dash || !dash.disabled) return;   // not sent: no settings or nothing to report
    btn.disabled = true;
    const done = new MutationObserver(() => {
        if (dash.disabled) return;
        btn.disabled = false;
        done.disconnect();
    });
    done.observe(dash, { attributes: true, attributeFilter: ['disabled'] });
}

// Unit snapshots change which unit licenses are expiring.
document.addEventListener('ot:data', () => { if (currentView === 'licenseStock') renderLicenseExpiring(); });

// ---- Filtering / sort (newest date first) ----
function getFilteredLicenseStock() {
    const query = (document.getElementById('licenseSearch')?.value || '').toLowerCase().trim();
    const txnVal = (document.getElementById('licenseTxnFilter')?.value || '');
    const typeVal = (document.getElementById('licenseTypeFilter')?.value || '');

    let rows = [...globalLicenseStock];
    if (txnVal) rows = rows.filter(r => r.txnType === txnVal);
    // Folded so filtering by "SF-RTK" also catches rows stored as "sf-rtk".
    if (typeVal) rows = rows.filter(r => licenseTypeKey(r.licenseType) === licenseTypeKey(typeVal));
    if (query) rows = rows.filter(r =>
        `${r.licenseType} ${r.unitName} ${r.sn} ${r.note}`.toLowerCase().includes(query));

    rows.sort((a, b) => {
        const da = a.date || '', db = b.date || '';
        if (da !== db) return da < db ? 1 : -1;
        return (b.createdAt || 0) - (a.createdAt || 0);
    });
    return rows;
}

// ---- Render table ----
// The Status Unit cell: does the unit's licence match this distribution?
// Only the latest distribution per unit licence can be "Tersinkron" or
// "Belum"; earlier ones are history ("Digantikan").
const LIC_STATUS = {
    sync:       { cls: 'ok',    icon: 'circle-check',        label: 'Synced',
                  tip: () => 'The unit license already matches this distribution' },
    update:     { cls: 'todo',  icon: 'clock',               label: 'Not synced',
                  tip: () => 'The unit license does not match yet — press Sync to Units' },
    newer:      { cls: 'info',  icon: 'arrow-up',            label: 'Unit is newer',
                  tip: i => `Unit is valid until ${i.row.now.end}, later than this distribution — not overwritten` },
    superseded: { cls: 'muted', icon: 'clock-rotate-left',   label: 'Superseded',
                  tip: i => `A newer distribution (${i.by.date}) already sets this unit's license` },
    noUnit:     { cls: 'warn',  icon: 'triangle-exclamation', label: 'Unit missing',
                  tip: () => 'Unit not found (by id or serial number)' },
    notTractor: { cls: 'muted', icon: 'ban',                 label: 'Not Agricultural',
                  tip: () => `SF/G5 licenses are only for ${UNIT_GROUPS.tractor.label}` },
    noDate:     { cls: 'warn',  icon: 'triangle-exclamation', label: 'Invalid date',
                  tip: () => 'The distribution date is empty or unreadable (must be YYYY-MM-DD) — fix it so it can be applied to the unit' }
};
function licenseSyncCell(info) {
    const d = info && LIC_STATUS[info.code];
    if (!d) return '<span style="color:var(--text-light);font-size:11px">—</span>';
    return `<span class="lic-status lic-status--${d.cls}" title="${escapeHtml(d.tip(info))}"><i class="fas fa-${d.icon}"></i> ${escapeHtml(d.label)}</span>`;
}

function renderLicenseStockTable() {
    updateLicenseCount();
    const syncPlan = licenseSyncPlan();
    updateLicenseSyncBadge(syncPlan);
    // A re-render (search, filter, a cloud snapshot) draws fresh, unticked
    // rows — so the selection is dropped with them. Re-reading the OLD boxes
    // here kept "Delete selected" armed for rows no longer on screen.
    document.querySelectorAll('.license-check').forEach(cb => { cb.checked = false; });
    selectedLicenseIds.clear();
    updateSelectedLicenseCount();

    const selectAllBox = document.getElementById('selectAllLicense');
    if (selectAllBox) selectAllBox.checked = false;

    const rows = getFilteredLicenseStock();
    const tbody = document.getElementById('licenseBody');
    if (!tbody) return;

    const hasFilter = (document.getElementById('licenseSearch')?.value || '') ||
                      (document.getElementById('licenseTxnFilter')?.value || '') ||
                      (document.getElementById('licenseTypeFilter')?.value || '');

    if (rows.length === 0) {
        tbody.innerHTML = `<tr><td colspan="11" style="text-align:center;padding:24px;color:var(--text-secondary)">${
            hasFilter ? 'No transactions match the filter'
                      : 'No license stock transactions yet. Click <strong>Add stock</strong> or <strong>Distribute</strong>.'
        }</td></tr>`;
        return;
    }

    tbody.innerHTML = rows.map((r, i) => {
        const isOut = r.txnType === 'OUT';
        const badge = isOut
            ? '<span class="fp-chip fp-chip--neutral" title="Distributed to a unit">Out</span>'
            : '<span class="fp-chip fp-chip--good" title="Stock in">In</span>';
        const note = r.note || '';
        const noteShort = note.length > 40 ? note.slice(0, 40) + '…' : note;
        const lu = isOut ? liveUnitFor(r) : null;
        const uName = isOut ? (lu ? (lu.name || '') : (r.unitName || '')) : '';
        const uSn   = isOut ? (lu ? (lu.sn || '')   : (r.sn || '')) : '';
        return `
        <tr>
            <td class="col-check"><input type="checkbox" class="license-check" data-id="${escapeHtml(r.id)}" onchange="updateSelectedLicenseCount()"></td>
            <td>${i + 1}</td>
            <td data-label="Date" style="white-space:nowrap">${escapeHtml(r.date || '')}</td>
            <td data-label="Transaction">${badge}</td>
            <td data-label="Type"><strong>${escapeHtml(r.licenseType || '')}</strong></td>
            <td data-label="Quantity" class="fp-qty">${isOut ? '−' : '+'}${Number(r.qty) || 0}</td>
            <td data-label="Unit"${isOut ? '' : ' class="fp-empty"'}>${isOut ? escapeHtml(uName) : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="SN" style="font-family:monospace;font-size:12px"${isOut ? '' : ' class="fp-empty"'}>${isOut ? escapeHtml(uSn) : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="Unit Status"${isOut ? '' : ' class="fp-empty"'}>${isOut ? licenseSyncCell(syncPlan.recStatus.get(r.id)) : '<span style="color:var(--text-light);font-size:11px">—</span>'}</td>
            <td data-label="Notes" style="max-width:200px;font-size:12px;color:var(--text-secondary)" title="${escapeHtml(note)}"${note ? '' : ' class="fp-empty"'}>${escapeHtml(noteShort) || '<span style="color:var(--text-light)">—</span>'}</td>
            <td class="col-actions">
                <div class="row-actions">
                    <button class="btn btn-secondary" title="Edit" aria-label="Edit this transaction" onclick="editLicenseStock(${jsArg(r.id)})"><i class="fas fa-pen" aria-hidden="true"></i></button>
                    <button class="btn btn-secondary" title="Delete" aria-label="Delete this transaction" onclick="deleteLicenseStock(${jsArg(r.id)})"><i class="fas fa-trash" style="color:var(--danger)" aria-hidden="true"></i></button>
                </div>
            </td>
        </tr>`;
    }).join('');
}

// ---- Selection ----
function toggleSelectAllLicense() {
    const checked = document.getElementById('selectAllLicense').checked;
    // 2.42.0: only the rows on screen — never those still behind "Show more" (tables.js).
    document.querySelectorAll('.license-check').forEach(cb => { cb.checked = checked && !cb.closest('tr.tw-hide'); });
    updateSelectedLicenseCount();
}

function updateSelectedLicenseCount() {
    selectedLicenseIds.clear();
    document.querySelectorAll('.license-check:checked').forEach(cb => selectedLicenseIds.add(cb.dataset.id));
    const count = selectedLicenseIds.size;
    const countEl = document.getElementById('selectedLicenseCount');
    const btn = document.getElementById('btnDeleteSelectedLicense');
    if (countEl) countEl.textContent = count;
    if (btn) btn.style.display = count > 0 ? '' : 'none';
}

// ---- Pickers ----
function populateLicenseTypeList() {
    const types = allLicenseTypes();
    const list = document.getElementById('licTypeList');
    if (list) list.innerHTML = types.map(t => `<option value="${escapeHtml(t)}"></option>`).join('');
    // Also keep the toolbar type filter in sync.
    const filter = document.getElementById('licenseTypeFilter');
    if (filter) {
        const cur = filter.value;
        filter.innerHTML = '<option value="">All Types</option>' +
            types.map(t => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`).join('');
        filter.value = cur;
    }
}

function populateLicenseUnitList(selectedLabel) {
    const input = document.getElementById('licUnit');
    const list = document.getElementById('licUnitList');
    if (!input || !list) return;
    // SF/G5 licences are John Deere only: heavy equipment is never offered.
    const units = globalData.filter(u => !isHeavy(u)).sort((a, b) => (a.name || '').localeCompare(b.name || ''));
    list.innerHTML = units.map(u => `<option value="${escapeHtml(damageUnitLabel(u))}"></option>`).join('');
    input.value = selectedLabel || '';
}

function onLicenseTxnChange() {
    const type = document.getElementById('licTxnType').value;
    const group = document.getElementById('licUnitGroup');
    if (group) group.style.display = (type === 'OUT') ? '' : 'none';
}

// ---- Modal: Add / Edit ----
function showAddLicenseForm(txnType) {
    if (!requireEdit('licenseStock')) return;
    document.getElementById('licenseModalTitle').textContent =
        txnType === 'OUT' ? 'Distribute License' : 'Add License Stock';
    document.getElementById('editLicenseId').value = '';
    document.getElementById('licenseForm').reset();
    document.getElementById('licTxnType').value = txnType || 'IN';
    document.getElementById('licDate').value = toISODate();
    document.getElementById('licQty').value = '1';
    populateLicenseTypeList();
    populateLicenseUnitList('');
    onLicenseTxnChange();
    document.getElementById('licenseModal').classList.add('open');
}

function editLicenseStock(id) {
    if (!requireEdit('licenseStock')) return;
    const rec = globalLicenseStock.find(r => r.id === id);
    if (!rec) return;

    document.getElementById('licenseModalTitle').textContent = 'Edit License Transaction';
    document.getElementById('editLicenseId').value = id;
    populateLicenseTypeList();
    document.getElementById('licTxnType').value = rec.txnType || 'IN';
    document.getElementById('licDate').value = rec.date || '';
    document.getElementById('licType').value = rec.licenseType || '';
    document.getElementById('licQty').value = rec.qty || 1;
    // Prefer the current unit (by id or serial) so renames show; fall back to
    // the stored snapshot if the unit was deleted.
    const liveLic = rec.txnType === 'OUT' ? liveUnitFor(rec) : null;
    const label = liveLic
        ? damageUnitLabel(liveLic)
        : (rec.txnType === 'OUT' ? `${rec.unitName || ''}${rec.sn ? ' — ' + rec.sn : ''}` : '');
    populateLicenseUnitList(label);
    document.getElementById('licNote').value = rec.note || '';
    onLicenseTxnChange();
    document.getElementById('licenseModal').classList.add('open');
}

// Which unit license field-group a stock license type belongs to.
// Folded, so a record saved as "sf-rtk" still links to the unit's GPS licence
// instead of being written off as a non-standard type.
function _licenseKindForType(type) {
    const k = licenseTypeKey(type);
    if (k === 'sf-rtk' || k === 'sf-1') return 'gps';
    if (k === 'g5 advance' || k === 'g5 basic') return 'display';
    return null; // custom type — not a standard unit license
}

// ---- Distribution → unit licence ----
// A distribution (OUT) sets its unit's licence: type, start = distribution
// date, expiry = start + 1 year. That flows into expiry status, License
// Alerts and the auto-downgrade.
//
// Everything here is DIFF-based. For each unit + licence kind the plan works
// out what the unit should hold according to its latest distribution, compares
// that with what it holds now, and only a difference is ever written. The old
// "Sync ke Unit" rewrote every unit that had ever received a distribution —
// 55 writes to fix 3 — and in doing so re-stamped units whose licence had been
// renewed by hand, and bounced correctly downgraded units back to SF-RTK so the
// auto-downgrade had to write them down again.

const _LIC_FIELDS = {
    gps:     { type: 'gpsLicense',     start: 'gpsLicenseStartDate',     end: 'gpsLicenseEndDate',
               expiredAt: 'gpsLicenseExpiredAt',     premium: 'SF-RTK',     fallback: 'SF-1',     label: 'GPS' },
    display: { type: 'licenseDisplay', start: 'displayLicenseStartDate', end: 'displayLicenseEndDate',
               expiredAt: 'displayLicenseExpiredAt', premium: 'G5 Advance', fallback: 'G5 Basic', label: 'Display' }
};

// What the unit's licence of `kind` should be, given the distribution that
// last set it. An expired premium tier is described in the state the
// auto-downgrade leaves it in (fallback tier, no expiry, the old expiry
// archived) — so a unit that was correctly downgraded reads as in sync, and a
// back-dated handover is written straight into that state instead of as a
// premium licence that is already dead.
// A distribution date the plan can trust: exactly YYYY-MM-DD, and a real day.
// '9/15/2024' would otherwise sort as a string ('9' > '1') and be read
// month-first by new Date() — wrong for a team that writes 15/09/2024.
function isoDistributionDate(v) {
    const s = String(v == null ? '' : v).trim();
    if (!/^\d{4}-\d{2}-\d{2}$/.test(s)) return '';
    return toISODate(parseLocalDate(s)) === s ? s : '';   // rejects 2026-02-30
}
// A unit's stored licence date, read the way the rest of the app reads it,
// so comparisons happen on YYYY-MM-DD. null = set but unreadable.
function isoUnitDate(v) {
    if (v == null || String(v).trim() === '') return '';
    const d = parseLocalDate(v);
    return d ? toISODate(d) : null;
}

// 2.49.0: a renewal adds one year to the licence it renews (John Deere's rule): renewed on or
// before the old expiry, the new one runs a year from that expiry; renewed after it ran out, a
// year from the renewal. Worked out from the unit's earlier distributions of the same kind, in
// date order, plus `extendsFrom` — the unit's expiry when the record was made, for a licence
// that never came from a distribution (typed in the unit, or imported).
function _licOrder(a, b) {
    const da = isoDistributionDate(a.date), db = isoDistributionDate(b.date);
    if (da !== db) return da < db ? -1 : 1;
    if ((a.createdAt || 0) !== (b.createdAt || 0)) return (a.createdAt || 0) - (b.createdAt || 0);
    return String(a.id || '') < String(b.id || '') ? -1 : String(a.id || '') > String(b.id || '') ? 1 : 0;
}
function distributionEndISO(rec, kind) {
    const F = _LIC_FIELDS[kind];
    const start = isoDistributionDate(rec.date);
    if (!start) return '';
    const sameUnit = r => (rec.unitId && r.unitId === rec.unitId) || (rec.sn && r.sn && r.sn === rec.sn);
    const chain = (typeof globalLicenseStock !== 'undefined' ? globalLicenseStock : [])
        .filter(r => r !== rec && (!rec.id || r.id !== rec.id) && r.txnType === 'OUT' && sameUnit(r)
            && _licenseKindForType(r.licenseType) === kind && isoDistributionDate(r.date))
        .concat([rec]).sort(_licOrder);
    let prevEnd = '';
    for (const r of chain) {
        const d = isoDistributionDate(r.date);
        if (licenseTypeKey(r.licenseType) !== licenseTypeKey(F.premium)) { prevEnd = ''; if (r === rec) return addOneYearISO(d); continue; }
        let base = prevEnd;
        const ext = isoDistributionDate(r.extendsFrom);
        if (ext && ext > base) base = ext;
        const end = base && base >= d ? addOneYearISO(base) : addOneYearISO(d);
        if (r === rec) return end;
        prevEnd = end;
    }
    return addOneYearISO(start);
}
function distributionTarget(rec, kind) {
    const F = _LIC_FIELDS[kind];
    const start = isoDistributionDate(rec.date);
    const end = distributionEndISO(rec, kind);
    // The canonical spelling: 'sf-rtk' from a CSV must land as 'SF-RTK', or
    // the unit form's select shows nothing and the auto-downgrade (exact
    // match) never fires.
    const premium = licenseTypeKey(rec.licenseType) === licenseTypeKey(F.premium);
    if (premium && getExpiryStatus(end).kind === 'expired') {
        return { type: F.fallback, start, end: '', expiredAt: end, downgraded: true };
    }
    return { type: premium ? F.premium : F.fallback, start, end, expiredAt: '', downgraded: false };
}

// The unit fields that put `target` in place. Only fields that differ are
// returned, so an in-sync licence produces {} and nothing is written.
function distributionFields(unit, kind, target) {
    const F = _LIC_FIELDS[kind];
    const out = {};
    // Type compared EXACTLY, so a unit holding 'sf-rtk' is corrected.
    if ((unit[F.type] || '') !== target.type) out[F.type] = target.type;
    // Dates compared as what the app shows: GPS falls back to the legacy
    // licenseStartDate / licenseEndDate, so a legacy-only unit that already
    // matches is in sync, not a no-op "update".
    const curStart = kind === 'gps' ? (unit.gpsLicenseStartDate || unit.licenseStartDate || '') : (unit[F.start] || '');
    if (isoUnitDate(curStart) !== target.start) out[F.start] = target.start;
    if (isoUnitDate(getLicenseEndDate(unit, kind)) !== target.end) {
        out[F.end] = target.end;
        // An emptied gpsLicenseEndDate would resurrect the legacy field.
        if (kind === 'gps' && !target.end && unit.licenseEndDate) out.licenseEndDate = '';
    }
    if (target.downgraded && isoUnitDate(unit[F.expiredAt]) !== target.expiredAt) out[F.expiredAt] = target.expiredAt;
    return out;
}

// One row of the plan: where this unit's licence stands against its latest
// distribution.
//   sync  — already what the distribution says; nothing to write
//   update — differs, and the distribution is at least as recent: write it
//   newer — the unit holds a LATER expiry than its latest distribution (renewed
//           by hand, or the distribution was deleted/edited): left alone
//           unless someone ticks it
function _licenseSyncRow(rec, unit, kind) {
    const target = distributionTarget(rec, kind);
    const fields = distributionFields(unit, kind, target);
    const eff = effectiveLicense(unit, kind);
    const unitExpiry = eff.end || '';
    const unitIso = isoUnitDate(unitExpiry);
    const targetExpiry = target.downgraded ? target.expiredAt : target.end;
    let status = 'update';
    if (!Object.keys(fields).length) status = 'sync';
    // An expiry nobody can read is not overwritten on a guess.
    else if (unitIso === null) status = 'newer';
    else if (unitIso && targetExpiry && unitIso > targetExpiry) status = 'newer';
    return { key: unit.id + '|' + kind, rec, unit, kind, target, fields, status,
             now: { type: eff.type || '', end: unitExpiry, downgraded: !!eff.downgraded, premium: eff.premium } };
}

// The whole plan: latest distribution per LIVE unit + kind. Units are resolved
// by id and then serial number (liveUnitFor), so a distribution to a unit that
// was deleted and imported again still reaches it.
function licenseSyncPlan() {
    const latest = new Map();   // `${unit.id}|${kind}` -> { rec, unit, kind }
    const skipped = { noUnit: 0, notTractor: 0, noDate: 0 };
    // Where each distribution stands, for the Status Unit column: a skip
    // reason, or the key of the unit licence it competes for.
    const recStatus = new Map();   // rec.id -> { code, by? }
    globalLicenseStock.forEach(r => {
        if (r.txnType !== 'OUT') return;
        const kind = _licenseKindForType(r.licenseType);
        if (!kind) return;
        const unit = liveUnitFor(r);
        if (!unit) { skipped.noUnit++; recStatus.set(r.id, { code: 'noUnit' }); return; }
        // The write boundary: no licence lands on heavy equipment, nor on a
        // unit whose group nobody can read.
        if (isHeavy(unit) || hasUnreadableGroup(unit)) { skipped.notTractor++; recStatus.set(r.id, { code: 'notTractor' }); return; }
        // Without a date the target would be "today + 1 year" — different
        // every day, so the unit could never read as in sync.
        const iso = isoDistributionDate(r.date);
        if (!iso) { skipped.noDate++; recStatus.set(r.id, { code: 'noDate' }); return; }
        const key = unit.id + '|' + kind;
        recStatus.set(r.id, { key });
        const cur = latest.get(key);
        // date → createdAt → id. The id tie-break keeps the result stable:
        // without it two same-day records with the same createdAt resolve by
        // whatever order Firestore happened to return.
        const newer = !cur
            || iso > cur.iso
            || (iso === cur.iso && (
                   (r.createdAt || 0) > (cur.rec.createdAt || 0)
                || ((r.createdAt || 0) === (cur.rec.createdAt || 0) && String(r.id) > String(cur.rec.id))
               ));
        if (newer) latest.set(key, { rec: r, iso, unit, kind });
    });
    const rows = [...latest.values()].map(x => _licenseSyncRow(x.rec, x.unit, x.kind))
        .sort((a, b) => (a.unit.name || '').localeCompare(b.unit.name || '') || a.kind.localeCompare(b.kind));
    // Only the LATEST distribution per unit licence decides it; every earlier
    // one is 'superseded' — correct history, nothing to sync.
    const rowByKey = new Map(rows.map(r => [r.key, r]));
    recStatus.forEach((info, id) => {
        if (!info.key) return;
        const row = rowByKey.get(info.key);
        if (row.rec.id === id) { info.code = row.status; info.row = row; }
        else { info.code = 'superseded'; info.by = row.rec; }
    });
    return { rows, skipped, recStatus };
}

// Writes the chosen rows, one updateUnit per unit (GPS and Display together).
// Re-plans first: the table may have changed since the preview was drawn, and
// a row that has meanwhile come into sync must not be written again.
//
// `shown` (optional): key -> { status, sig } as the preview displayed it. A
// row is written only if it still reads exactly the same — a unit renewed on
// another device while the preview was open turns 'update' into 'newer', and
// writing it anyway would move that renewal backwards.
function _applyLicenseSync(keys, shown) {
    const want = new Set(keys);
    const byUnit = new Map();
    let stale = 0;
    licenseSyncPlan().rows.forEach(row => {
        if (!want.has(row.key) || row.status === 'sync') return;
        const was = shown && shown.get(row.key);
        if (shown && (!was || was.status !== row.status || was.sig !== JSON.stringify(row.fields))) { stale++; return; }
        const f = byUnit.get(row.unit.id) || {};
        byUnit.set(row.unit.id, Object.assign(f, row.fields));
    });
    let n = 0;
    byUnit.forEach((fields, unitId) => { if (updateUnit(unitId, fields)) n++; });
    return shown ? { written: n, stale } : n;
}

// Apply ONE distribution to its unit — the Distribusi form's and the CSV
// import's path. Refuses to move a licence BACKWARDS, so back-filling an old
// handover can't expire a unit that has since been renewed — unless
// opts.force, which the form passes only when the unit's licence came from the
// very record being edited (correcting its date must be able to go back).
// Returns 'applied' | 'unchanged' | 'skipped-older' | false.
function applyDistributedLicenseToUnit(rec, opts) {
    if (!rec || rec.txnType !== 'OUT' || !rec.unitId) return false;
    const kind = _licenseKindForType(rec.licenseType);
    if (!kind) return false;
    const unit = globalData.find(u => u.id === rec.unitId);
    // The write boundary: whatever path reached here, no licence lands on a
    // heavy unit (or one whose group is unreadable).
    if (!unit || isHeavy(unit) || hasUnreadableGroup(unit)) return false;
    if (!isoDistributionDate(rec.date)) return false;
    const row = _licenseSyncRow(rec, unit, kind);
    if (row.status === 'sync') return 'unchanged';
    if (row.status === 'newer' && !(opts && opts.force)) return 'skipped-older';
    return updateUnit(unit.id, row.fields) ? 'applied' : false;
}

// Number of unit licences that differ from their latest distribution — shown
// on the Sync button so nobody has to press it to find out.
function updateLicenseSyncBadge(plan) {
    const el = document.getElementById('licSyncCount');
    if (!el) return;
    let n = 0;
    try { n = (plan || licenseSyncPlan()).rows.filter(r => r.status === 'update').length; } catch (_) { n = 0; }
    el.textContent = n;
    el.hidden = n === 0;
    // Entry already syncs itself (form, CSV import, edits, deletes), so the
    // button is a repair tool: shown only while something needs repairing.
    const btn = document.getElementById('licSyncBtn');
    if (btn) btn.style.display = n === 0 ? 'none' : '';
}

let _licSyncKeys = [];
let _licSyncShown = new Map();

// "Sync ke Unit": shows what WOULD change and writes only what is ticked.
// Rows already in sync are counted but never written; rows where the unit
// holds a later expiry are listed unticked.
function syncDistributionsToUnits() {
    if (!requireEdit('licenseStock')) return;
    if (!hasAccess('editUnits', 'edit')) {
        showToast('Sync to Units changes unit data — requires edit access on Edit Units', 'warning');
        return;
    }
    const { rows, skipped } = licenseSyncPlan();
    const todo = rows.filter(r => r.status !== 'sync');
    const inSync = rows.length - todo.length;
    const skipNote = [
        skipped.noUnit ? `${skipped.noUnit} with unit not found` : '',
        skipped.noDate ? `${skipped.noDate} with invalid date` : '',
        skipped.notTractor ? `${skipped.notTractor} to non-${UNIT_GROUPS.tractor.shortLabel} units` : ''
    ].filter(Boolean).join(', ');
    if (!rows.length) {
        showToast('No standard distributions (SF-RTK/SF-1/G5) to sync to units'
            + (skipNote ? ` (${skipNote})` : ''), 'info');
        return;
    }
    if (!todo.length) {
        showToast(`All ${inSync} unit licenses already match their latest distribution — nothing written`
            + (skipNote ? ` · skipped: ${skipNote}` : ''), 'success');
        return;
    }

    _licSyncKeys = todo.map(r => r.key);
    _licSyncShown = new Map(todo.map(r => [r.key, { status: r.status, sig: JSON.stringify(r.fields) }]));
    const fmt = (type, end) => `${escapeHtml(type || '—')}${end ? ` <span class="lic-sync__date">until ${escapeHtml(end)}</span>` : ''}`;
    document.getElementById('licSyncBody').innerHTML = todo.map((r, i) => {
        const t = r.target;
        // A downgraded target has no expiry of its own: say which premium
        // licence ran out and when, instead of pinning that date on SF-1.
        const toCell = t.downgraded
            ? `${escapeHtml(t.type)} <span class="lic-sync__date">(${escapeHtml(r.rec.licenseType)} expired ${escapeHtml(t.expiredAt)})</span>`
            : fmt(t.type, t.end);
        // Same for what the unit holds now: a written-down premium is shown as
        // the premium that ran out, not as a fallback "valid until" a dead date.
        const nowCell = r.now.downgraded
            ? `${escapeHtml(r.now.type)} <span class="lic-sync__date">(${escapeHtml(r.now.premium)} expired ${escapeHtml(r.now.end)})</span>`
            : fmt(r.now.type, r.now.end);
        const nowExpired = getExpiryStatus(r.now.end).kind === 'expired';
        const why = r.status === 'newer'
            ? (isoUnitDate(r.now.end) === null
                ? `Expiry date on the unit is unreadable ("${escapeHtml(r.now.end)}") — not overwritten without a check`
                : nowExpired
                ? `License on the unit is newer (${r.now.downgraded ? escapeHtml(r.now.premium) + ' ' : ''}expires ${escapeHtml(r.now.end)}) — leave it unless it is wrong`
                : `Unit is already valid for longer (until ${escapeHtml(r.now.end)}) — leave it unless it is wrong`)
            : (t.downgraded ? `Distribution ${escapeHtml(r.rec.date)} has expired — recorded as ${escapeHtml(t.type)} (auto-downgraded)`
                            : `Distribution ${escapeHtml(r.rec.date)}`);
        return `<tr class="${r.status === 'newer' ? 'lic-sync__row--newer' : ''}">
            <td class="col-check" data-label="Apply"><input type="checkbox" class="lic-sync-check" data-i="${i}"${r.status === 'update' ? ' checked' : ''}
                aria-label="Apply to ${escapeHtml(r.unit.name || r.unit.sn || '')}" onchange="updateLicSyncApplyLabel()"></td>
            <td data-label="Unit"><span class="lic-sync__unit"><strong>${escapeHtml(r.unit.name || '')}</strong><span class="lic-sync__sn">${escapeHtml(r.unit.sn || '')}</span></span></td>
            <td data-label="License">${_LIC_FIELDS[r.kind].label}</td>
            <td data-label="Current">${nowCell}</td>
            <td data-label="Change To">${toCell}</td>
            <td data-label="Details" class="lic-sync__why">${why}</td>
        </tr>`;
    }).join('');
    const nUpdate = todo.filter(r => r.status === 'update').length;
    const nNewer = todo.length - nUpdate;
    document.getElementById('licSyncSummary').textContent =
        `${nUpdate} need updating` + (nNewer ? ` · ${nNewer} unit(s) valid for longer (unticked)` : '')
        + ` · ${inSync} already match and are left untouched` + (skipNote ? ` · skipped: ${skipNote}` : '');
    updateLicSyncApplyLabel();
    rememberFocus();
    document.getElementById('licSyncModal').classList.add('open');
}

function updateLicSyncApplyLabel() {
    const n = document.querySelectorAll('#licSyncBody .lic-sync-check:checked').length;
    const btn = document.getElementById('licSyncApplyBtn');
    if (!btn) return;
    btn.disabled = n === 0;
    btn.innerHTML = `<i class="fas fa-link"></i> Apply ${n} change(s)`;
}

function closeLicSyncModal() {
    _licSyncKeys = [];
    _licSyncShown = new Map();
    document.getElementById('licSyncModal').classList.remove('open');
}

function applyLicSyncSelection() {
    if (!requireEdit('licenseStock')) return;
    const keys = [...document.querySelectorAll('#licSyncBody .lic-sync-check:checked')]
        .map(cb => _licSyncKeys[Number(cb.dataset.i)]).filter(Boolean);
    const shown = _licSyncShown;
    closeLicSyncModal();
    if (!keys.length) return;
    const { written: n, stale } = _applyLicenseSync(keys, shown);
    showToast((n ? `Licenses of ${n} unit(s) updated from their latest distribution` : 'Nothing written')
        + (stale ? ` · ${stale} row(s) skipped because the data changed since the preview — open Sync to Units again` : ''),
        stale ? 'warning' : (n ? 'success' : 'info'));
    renderLicenseStockTable();
    if (currentView === 'dashboard') updateDashboard(filteredData);
    else if (currentView === 'editUnits') renderEditTable();
}

// Is `rec` the distribution a unit's licence currently comes from — does the
// unit hold exactly what it would write? Read BEFORE the ledger changes.
function _drivenBy(rec) {
    if (!rec || rec.txnType !== 'OUT') return null;
    const kind = _licenseKindForType(rec.licenseType);
    if (!kind || !isoDistributionDate(rec.date)) return null;
    const unit = liveUnitFor(rec);
    if (!unit || isHeavy(unit) || hasUnreadableGroup(unit)) return null;
    return _licenseSyncRow(rec, unit, kind).status === 'sync' ? { rec, unit, kind } : null;
}

// A distribution that set a unit's licence was deleted, moved to another
// unit, changed to another licence kind, or turned into stock-in. One licence
// cannot sit on two units, and nothing else will ever point at this one: the
// plan only sees units that still HAVE a distribution. So ask, once for the
// whole batch — put each unit back on its previous distribution, or clear the
// licence when there is none. Cancel leaves everything as it is, and says so.
function _releaseDistributions(list) {
    const seen = new Set();
    const items = (list || []).filter(Boolean).filter(d => {
        const k = d.unit.id + '|' + d.kind;
        if (seen.has(k)) return false;
        seen.add(k); return true;
    }).map(d => {
        const unit = globalData.find(u => u.id === d.unit.id);
        if (!unit) return null;
        const row = licenseSyncPlan().rows.find(r => r.key === unit.id + '|' + d.kind);
        const F = _LIC_FIELDS[d.kind];
        let fields;
        if (row) fields = row.fields;
        else {
            fields = { [F.type]: '', [F.start]: '', [F.end]: '' };
            if (unit[F.expiredAt]) fields[F.expiredAt] = '';
            if (d.kind === 'gps' && unit.licenseStartDate) fields.licenseStartDate = '';
            if (d.kind === 'gps' && unit.licenseEndDate) fields.licenseEndDate = '';
        }
        if (!Object.keys(fields).length) return null;
        return { unit, kind: d.kind, row, fields,
                 line: `· ${unit.name || unit.sn} (${F.label}): ` + (row
                     ? `back to ${row.target.type} from the ${row.rec.date} distribution`
                     : 'cleared — no other distribution') };
    }).filter(Boolean);
    if (!items.length) return;
    if (!hasAccess('editUnits', 'edit')) {
        showToast(`${items.length} unit(s) still hold a license from this distribution — Unit edit access is needed to fix it`, 'warning');
        return;
    }
    const lines = items.slice(0, 6).map(i => i.line).join('\n') + (items.length > 6 ? `\n… and ${items.length - 6} more` : '');
    if (!confirm(`${items.length} unit(s) still hold a license from the distribution just changed/deleted:\n\n${lines}\n\n`
        + 'OK = fix the unit licenses · Cancel = leave them as they are')) {
        showToast(`Licenses of ${items.length} unit(s) left as is — they still hold a license from that distribution`, 'warning');
        return;
    }
    let n = 0;
    items.forEach(i => { if (updateUnit(i.unit.id, i.fields)) n++; });
    showToast(`Licenses of ${n} unit(s) fixed`, 'success');
}

function saveLicenseStock(event) {
    event.preventDefault();
    if (!requireEdit('licenseStock')) return;

    const id = document.getElementById('editLicenseId').value;
    // Snapshot BEFORE any mutation — used to decide whether this save should
    // touch the unit's own licence at all (editing only the note must not).
    const prevRec = id ? { ...(globalLicenseStock.find(r => r.id === id) || {}) } : null;
    // Did the unit's licence come from THIS record? Then correcting its date
    // (a typo'd year) must be able to move the licence back as well, instead
    // of being refused as "older". Decided before anything is mutated.
    const prevDriven = _drivenBy(prevRec);
    const prevDrove = !!prevDriven;
    const prevUnit = prevDriven && prevDriven.unit;
    const prevKind = prevDriven && prevDriven.kind;
    const txnType = document.getElementById('licTxnType').value;
    const typedType = document.getElementById('licType').value.trim();
    // Snap to the existing spelling so a stray "sf-rtk" doesn't open a second
    // stock bucket for a type that already exists.
    const licenseType = canonicalLicenseType(typedType);
    const qty = Math.max(1, parseInt(document.getElementById('licQty').value, 10) || 1);
    if (!licenseType) { showToast('Enter the license type', 'warning'); return; }
    if (typedType && licenseType !== typedType) {
        showToast(`License type normalised to "${plainText(licenseType)}"`, 'info');
    }

    const data = {
        date: document.getElementById('licDate').value,
        txnType,
        licenseType,
        qty,
        unitId: '', unitName: '', sn: '',
        note: document.getElementById('licNote').value.trim()
    };

    if (txnType === 'OUT') {
        const unit = resolveDamageUnit(document.getElementById('licUnit').value);
        if (!unit) { showToast('Pick the target unit from the list (type a name or SN)', 'warning'); return; }
        // A legacy row that already points at this heavy unit stays editable;
        // applyDistributedLicenseToUnit still refuses to write to the unit.
        const legacy = prevRec && prevRec.unitId === unit.id;
        if (isHeavy(unit) && !legacy) {
            showToast(`Unit "${plainText(unit.name)}" is Heavy Equipment — SF/G5 licenses are only for ${UNIT_GROUPS.tractor.label}`, 'warning');
            return;
        }
        data.unitId = unit.id;
        data.unitName = unit.name || '';
        data.sn = unit.sn || '';
        // 2.49.0: a renewal of a licence still running (or on its last day) continues from its
        // expiry. Taken when the record is made (or moved to another unit), never on a plain edit:
        // by then the unit's expiry is this record's own.
        const kindNow = _licenseKindForType(licenseType);
        if (!prevRec || prevRec.unitId !== unit.id || _licenseKindForType(prevRec.licenseType) !== kindNow) {
            data.extendsFrom = '';
            if (kindNow && licenseTypeKey(licenseType) === licenseTypeKey(_LIC_FIELDS[kindNow].premium)) {
                const eff = effectiveLicense(unit, kindNow);
                const curEnd = isoUnitDate(getLicenseEndDate(unit, kindNow));
                if (!eff.downgraded && eff.rawType === _LIC_FIELDS[kindNow].premium && curEnd && data.date && curEnd >= data.date) data.extendsFrom = curEnd;
            }
        }

        // Warn (but allow) if distributing more than current remaining stock.
        const sum = computeLicenseSummary()[licenseType];
        let sisa = sum ? sum.sisa : 0;
        if (id) { // editing an existing OUT — add its old qty back to available
            const old = globalLicenseStock.find(r => r.id === id);
            // Folded: the stored row may carry a different casing than the
            // canonical type, and missing that would understate the stock the
            // edit frees up and warn about a shortage that isn't real.
            if (old && old.txnType === 'OUT' &&
                licenseTypeKey(old.licenseType) === licenseTypeKey(licenseType)) {
                sisa += (Number(old.qty) || 0);
            }
        }
        if (qty > sisa) {
            if (!confirm(`Not enough "${licenseType}" stock (${sisa} remaining). Save anyway?`)) return;
        }
    }

    let savedRec = null;
    if (id) {
        const idx = globalLicenseStock.findIndex(r => r.id === id);
        if (idx !== -1) {
            globalLicenseStock[idx] = { ...globalLicenseStock[idx], ...data, updatedAt: Date.now() };
            savedRec = globalLicenseStock[idx];
            saveLicenseStockLocal();
            cloudPushLicense(globalLicenseStock[idx]);
            logEvent({
                action: 'update',
                unitId: data.unitId || '',
                unitName: `[License] ${data.licenseType}`,
                field: txnType === 'OUT' ? `Distribution → ${data.unitName}` : 'Stock in',
                after: `${qty} (${data.date})`
            });
            showToast('License transaction updated', 'success');
        }
    } else {
        const newRec = { id: generateLicenseId(), ...data, createdAt: Date.now(), updatedAt: Date.now() };
        globalLicenseStock.push(newRec);
        savedRec = newRec;
        saveLicenseStockLocal();
        cloudPushLicense(newRec);
        logEvent({
            action: 'add',
            unitId: data.unitId || '',
            unitName: `[License] ${data.licenseType}`,
            field: txnType === 'OUT' ? `Distribution → ${data.unitName}` : 'Stock in',
            after: `${qty} (${data.date})`
        });
        showToast(txnType === 'OUT' ? 'License distribution recorded' : 'License stock added', 'success');
    }

    // Connect distribution → the unit's own license (type + dates).
    // Only on create, or when the edit actually changed unit / type / date —
    // fixing a typo in the note must not re-stamp the unit's licence.
    const licenseRelevantChange = !prevRec
        || prevRec.txnType !== txnType
        || (prevRec.unitId || '') !== (data.unitId || '')
        || (prevRec.licenseType || '') !== licenseType
        || (prevRec.date || '') !== (data.date || '');
    if (txnType === 'OUT' && licenseRelevantChange) {
        const kindKey = _licenseKindForType(licenseType);
        const sameTarget = prevDrove && prevUnit.id === data.unitId && prevKind === kindKey;
        // 2.49.0: the stored record itself, so the renewal chain counts it once (with its extendsFrom).
        const applied = applyDistributedLicenseToUnit(savedRec || { txnType, unitId: data.unitId, licenseType, date: data.date },
                                                      { force: sameTarget });
        const kind = kindKey === 'display' ? 'Display' : 'GPS';
        const tgt = kindKey && data.date ? distributionTarget(savedRec || data, kindKey) : null;
        if (applied === 'applied' && tgt && tgt.downgraded) {
            showToast(`${kind} license of unit "${plainText(data.unitName)}": ${plainText(licenseType)} from ${plainText(data.date)} already expired ${plainText(tgt.expiredAt)} — recorded as ${plainText(tgt.type)}`, 'info');
        } else if (applied === 'applied') {
            showToast(`${kind} license of unit "${plainText(data.unitName)}" set to ${plainText(licenseType)} — valid until ${plainText(tgt && tgt.end || '')}`, 'info');
        } else if (applied === 'unchanged') {
            showToast(`${kind} license of unit "${plainText(data.unitName)}" already matches — not changed`, 'info');
        } else if (applied === 'skipped-older') {
            showToast(`${kind} license of unit "${plainText(data.unitName)}" not changed — the unit is already valid for longer`, 'warning');
        } else if (!kindKey) {
            showToast(`"${plainText(licenseType)}" is not a standard unit license — recorded in stock only`, 'warning');
        } else if (!hasAccess('editUnits', 'edit')) {
            showToast(`Distribution recorded, but the ${kind} license of unit "${plainText(data.unitName)}" was not changed — requires edit access on Edit Units`, 'warning');
        } else {
            showToast(`Distribution recorded, but the ${kind} license of unit "${plainText(data.unitName)}" was not changed — check the unit in Check Data`, 'warning');
        }
    }
    // Moved to another unit or licence kind, or turned into stock-in: the old
    // unit still holds what this record gave it.
    if (prevDrove && licenseRelevantChange && !(txnType === 'OUT' && prevUnit.id === data.unitId
            && prevKind === _licenseKindForType(licenseType))) {
        _releaseDistributions([prevDriven]);
    }

    closeLicenseModal();
    populateLicenseTypeList();
    renderLicenseSummary();
    renderLicenseStockTable();
}

function closeLicenseModal() {
    document.getElementById('licenseModal').classList.remove('open');
}

// ---- Delete ----
function deleteLicenseStock(id) {
    if (!requireEdit('licenseStock')) return;
    const rec = globalLicenseStock.find(r => r.id === id);
    if (!rec) return;
    if (!confirm(`Delete license transaction "${rec.licenseType}" (${rec.date})?`)) return;

    const driven = _drivenBy(rec);
    globalLicenseStock = globalLicenseStock.filter(r => r.id !== id);
    saveLicenseStockLocal();
    cloudDeleteLicense(id);
    logEvent({
        action: 'delete',
        unitId: rec.unitId || '',
        unitName: `[License] ${rec.licenseType}`,
        before: rec.txnType === 'OUT' ? `Distribution → ${rec.unitName}` : 'Stock in'
    });
    showToast('License transaction deleted', 'success');
    _releaseDistributions([driven]);
    renderLicenseSummary();
    renderLicenseStockTable();
}

function deleteSelectedLicenseStock() {
    if (!requireEdit('licenseStock')) return;
    const count = selectedLicenseIds.size;
    if (count === 0) return;
    if (!confirm(`Delete ${count} selected license transaction(s)?`)) return;

    const idSet = new Set(selectedLicenseIds);
    const removed = globalLicenseStock.filter(r => idSet.has(r.id));
    const driven = removed.map(_drivenBy);
    globalLicenseStock = globalLicenseStock.filter(r => !idSet.has(r.id));
    saveLicenseStockLocal();
    removed.forEach(rec => cloudDeleteLicense(rec.id));
    removed.forEach(rec => logEvent({
        action: 'delete',
        unitId: rec.unitId || '',
        unitName: `[License] ${rec.licenseType}`,
        before: rec.txnType === 'OUT' ? `Distribution → ${rec.unitName}` : 'Stock in'
    }));
    showToast(`${count} license transaction(s) deleted`, 'success');
    _releaseDistributions(driven);
    renderLicenseSummary();
    renderLicenseStockTable();
}

// ---- Export report (Excel .xlsx) ----
async function exportLicenseStockCSV() {
    if (!canCsv('export')) return;
    const rows = getFilteredLicenseStock();
    if (rows.length === 0) { showToast('No license data to export', 'warning'); return; }
    const headers = ['No', 'Date', 'Transaction', 'License Type', 'Quantity', 'Unit', 'Serial Number', 'Notes'];
    const dataRows = rows.map((r, i) => {
        const lu = r.txnType === 'OUT' ? liveUnitFor(r) : null;
        return [
            i + 1, r.date || '', r.txnType === 'OUT' ? 'Distribution' : 'In',
            r.licenseType || '', Number(r.qty) || 0,
            r.txnType === 'OUT' ? (lu ? (lu.name || '') : (r.unitName || '')) : '',
            r.txnType === 'OUT' ? (lu ? (lu.sn || '') : (r.sn || '')) : '',
            r.note || ''
        ];
    });
    const filtered = filtersActive(['licenseSearch', 'licenseTxnFilter', 'licenseTypeFilter']);
    if (!await exportXlsx(otFileName('Licenses-Stock', { filtered }), headers, dataRows, 'License Stock', { area: 'Licenses - Stock', filtered })) return;
    showToast(`Exported ${rows.length} license transaction(s) to Excel`, 'success');
}

// ---- Import (CSV, append-only ledger) ----
function parseLicenseTxnType(s) {
    const v = (s || '').toString().trim().toLowerCase();
    if (['out', 'distribusi', 'keluar', 'distribution'].includes(v)) return 'OUT';
    return 'IN'; // masuk / in / empty default
}

function downloadLicenseTemplate() {
    if (!canCsv('export')) return;
    const headers = ['Date', 'Transaction', 'License Type', 'Quantity', 'Unit', 'Serial Number', 'Notes'];
    const sample = [
        ['2026-04-06', 'In', 'SF-RTK', 50, '', '', 'PO.GPA.2026.04.01343'],
        ['2026-05-11', 'Distribution', 'G5 Advance', 1, 'GGCH001G', '', 'Installed on unit']
    ];
    return exportXlsx('OT_Template_Licenses-Stock-Import.xlsx', headers, sample, 'License Stock', { area: 'Licenses - Stock (import template)', rows: 0 });
}

// A ledger date from a CSV, as YYYY-MM-DD. ISO passes through; D/M/YYYY
// (also with '-' or '.') is read DAY-first — how this team, and Excel in an
// Indonesian locale, writes dates. new Date('01/10/2025') would read it as
// January 10. Anything else is kept as typed, and the Status Unit column
// flags it "Tanggal tidak valid" instead of guessing.
function csvLicenseDate(raw) {
    const s = String(raw == null ? '' : raw).trim();
    if (!s) return '';
    if (isoDistributionDate(s)) return s;
    const m = /^(\d{1,2})[\/.\-](\d{1,2})[\/.\-](\d{4})$/.exec(s);
    if (m) {
        const iso = `${m[3]}-${m[2].padStart(2, '0')}-${m[1].padStart(2, '0')}`;
        if (isoDistributionDate(iso)) return iso;
    }
    return s;
}

// What makes two ledger rows the same transaction: day, direction, licence
// type, quantity, the unit (by serial number, else name) and the note.
function licenseTxnKey(r) {
    const who = String((r && (r.sn || r.unitName)) || '').trim().toLowerCase();
    return [r && r.date, r && r.txnType, licenseTypeKey(r && r.licenseType), Number(r && r.qty) || 0, who,
            String((r && r.note) || '').trim().toLowerCase()].join('|');
}

function handleLicenseCSVImport(file) {
    if (!canCsv('full')) return;
    if (!requireEdit('licenseStock')) return;
    showLoading(true);
    parseTableFile(file, {
        header: true,
        skipEmptyLines: true,
        complete: result => {
            const today = toISODate();
            const added = [];
            let rejected = 0;
            let heavyRejected = 0;
            let duplicates = 0;
            const importSync = { applied: 0, newer: 0, noAccess: 0 };
            // Re-importing the exported file (or importing it again because the
            // first try seemed to hang on a weak signal) doubled every IN and
            // OUT, and the Purchase Plan then subtracted the doubled stock and
            // told the team to buy too few. A row identical to one already in
            // the ledger is left out — counted, not just matched: two genuine
            // identical deliveries on one day are two rows, and re-importing
            // that file skips both, while importing it the first time adds both.
            const inLedger = new Map();
            globalLicenseStock.forEach(r => { const k = licenseTxnKey(r); inLedger.set(k, (inLedger.get(k) || 0) + 1); });

            result.data.forEach(row => {
                // Same spelling rule as the Distribusi form: 'sf-rtk' is SF-RTK.
                const licenseType = canonicalLicenseType((getValAny(row, ['Jenis Lisensi', 'License', 'License Type']) || '').toString());
                if (!licenseType) { rejected++; return; }

                const txnType = parseLicenseTxnType(getValAny(row, ['Jenis', 'Type', 'Transaksi', 'Transaction']));
                const qty = Math.max(1, parseInt(getValAny(row, ['Jumlah', 'Qty', 'Quantity']), 10) || 1);
                const date = csvLicenseDate(getValAny(row, ['Tanggal', 'Date'])) || today;
                const note = (getValAny(row, ['Catatan', 'Note', 'Notes', 'Remarks']) || '').toString().trim();

                const rec = {
                    id: generateLicenseId(),
                    date, txnType, licenseType, qty,
                    unitId: '', unitName: '', sn: '',
                    note,
                    createdAt: Date.now(), updatedAt: Date.now()
                };

                if (txnType === 'OUT') {
                    const snCsv = (getValAny(row, ['Serial Number', 'SN']) || '').toString().trim();
                    const nameCsv = (getValAny(row, ['Unit', 'Nickname']) || '').toString().trim();
                    // Matched against the agricultural units; a row whose SN or
                    // name belongs to a heavy unit is rejected outright rather
                    // than stored unlinked — an unlinked row still carries the
                    // SN, and liveUnitFor would resolve it back to that unit.
                    const bySn = u => (u.sn || '').toLowerCase() === snCsv.toLowerCase();
                    const byName = u => (u.name || '').toLowerCase() === nameCsv.toLowerCase();
                    let unit = null;
                    if (snCsv) {
                        unit = globalData.find(u => !isHeavy(u) && bySn(u));
                        if (!unit && globalData.some(u => isHeavy(u) && bySn(u))) { heavyRejected++; return; }
                    }
                    if (!unit && nameCsv) {
                        unit = globalData.find(u => !isHeavy(u) && byName(u));
                        if (!unit && globalData.some(u => isHeavy(u) && byName(u))) { heavyRejected++; return; }
                    }
                    if (unit) {
                        rec.unitId = unit.id; rec.unitName = unit.name || ''; rec.sn = unit.sn || '';
                    } else {
                        rec.unitName = nameCsv; rec.sn = snCsv;
                    }
                }
                const key = licenseTxnKey(rec);
                if (inLedger.get(key) > 0) { inLedger.set(key, inLedger.get(key) - 1); duplicates++; return; }
                added.push(rec);
            });

            if (added.length > 0) {
                globalLicenseStock.push(...added);
                saveLicenseStockLocal();
                // The unit licences this import writes, as they were before.
                // Filled in below; a refused batch puts them back too, or the
                // units would keep licences whose distributions never landed.
                const unitUndo = new Map();   // unitId -> { field: oldValue }
                if (!suppressCloudWrites && window.cloud?.isReady) {
                    // Same rollback as the implements import above: a refused
                    // batch must not keep rendering as if it had landed.
                    const addedIds = new Set(added.map(o => o.id));
                    window.cloud.saveLicenses(added).catch(err => {
                        globalLicenseStock = globalLicenseStock.filter(o => !addedIds.has(o.id));
                        saveLicenseStockLocal();
                        unitUndo.forEach((fields, unitId) => updateUnit(unitId, fields));
                        if (unitUndo.size) { renderEditTable(); updateDashboard(filteredData = applyFilterLogic()); }
                        renderLicenseSummary();
                        renderLicenseStockTable();
                        cloudWriteFailed(err, {
                            what: `import ${added.length} license transaction(s)`,
                            label: '[License] Import CSV',
                            resync: resyncLicenses
                        });
                    });
                }
                logEvent({ action: 'add', unitName: '[License] Import CSV', after: `${added.length} transaction(s)` });
                // Imported distributions go straight to their units, like the
                // Distribusi form — but only where an imported row is now the
                // LATEST for that unit licence and nothing newer is on the
                // unit. Rows that were already out of sync before the import
                // are left for the Sync preview: nobody has looked at them.
                const addedIds = new Set(added.map(o => o.id));
                const importRows = licenseSyncPlan().rows.filter(r => addedIds.has(r.rec.id));
                const todo = importRows.filter(r => r.status === 'update');
                importSync.newer = importRows.filter(r => r.status === 'newer').length;
                if (todo.length && hasAccess('editUnits', 'edit')) {
                    todo.forEach(r => {
                        const u = globalData.find(x => x.id === r.unit.id);
                        if (!u) return;
                        const prev = unitUndo.get(u.id) || {};
                        Object.keys(r.fields).forEach(f => { if (!(f in prev)) prev[f] = u[f] != null ? u[f] : ''; });
                        unitUndo.set(u.id, prev);
                    });
                    importSync.applied = _applyLicenseSync(todo.map(r => r.key));
                } else if (todo.length) {
                    importSync.noAccess = todo.length;
                }
                populateLicenseTypeList();
                renderLicenseSummary();
                renderLicenseStockTable();
            }

            showLoading(false);
            const msg = `License import: ${added.length} added` + (rejected ? `, ${rejected} skipped (empty license type)` : '')
                + (duplicates ? `, ${duplicates} skipped (already in the ledger)` : '')
                + (heavyRejected ? `, ${heavyRejected} skipped (Heavy Equipment unit — SF/G5 licenses are only for ${UNIT_GROUPS.tractor.shortLabel})` : '')
                + (importSync.applied ? ` · licenses of ${importSync.applied} unit(s) updated too` : '')
                + (importSync.newer ? ` · ${importSync.newer} unit(s) not changed (valid for longer)` : '')
                + (importSync.noAccess ? ` · ${importSync.noAccess} unit license(s) not applied yet (Unit edit access required)` : '');
            showToast(msg, added.length ? 'success' : 'warning');
        },
        error: err => {
            showToast('Failed to read CSV: ' + err.message, 'error');
            showLoading(false);
        }
    });
}

// ---- Cloud ----
function cloudPushLicense(rec) {
    if (suppressCloudWrites || !window.cloud?.isReady || !rec) return;
    window.cloud.saveLicense(rec).catch(err => cloudWriteFailed(err, {
        what: 'license stock',
        label: `[License] ${rec.licenseType || '-'}`,
        unitId: rec.unitId || '',
        resync: resyncLicenses
    }));
}

function cloudDeleteLicense(id) {
    if (suppressCloudWrites || !window.cloud?.isReady || !id) return;
    window.cloud.deleteLicense(id).catch(err => cloudWriteFailed(err, {
        what: 'delete license stock',
        label: '[License] -',
        resync: resyncLicenses
    }));
}

function applyCloudLicenseSnapshot(items) {
    _markLoaded('licenseStock');
    clearRulesBanner('licenseStock');
    console.log(`[cloud] license snapshot received — ${items.length} docs`);

    if (_firstLicenseSnapshot && items.length === 0 && globalLicenseStock.length > 0) {
        console.warn(`[cloud] first license snapshot is empty but local has ${globalLicenseStock.length} — keeping local, re-uploading`);
        _firstLicenseSnapshot = false;
        window.cloud.saveLicenses(globalLicenseStock).catch(err => {
            console.error('[cloud] re-upload licenses after empty snapshot failed:', err);
        });
        return;
    }
    _firstLicenseSnapshot = false;

    suppressCloudWrites = true;
    try {
        globalLicenseStock = items;
        try { localStorage.setItem(LICENSE_STORAGE_KEY, JSON.stringify(items)); } catch (e) {}
        if (currentView === 'licenseStock') {
            populateLicenseTypeList();
            renderLicenseSummary();
            renderLicenseStockTable();
        } else {
            updateLicenseCount();
            if (currentView === 'dashboard' && globalData.length) renderStockAlerts();
        }
    } finally {
        suppressCloudWrites = false;
    }
    scheduleDecisionRefresh();
}

// Firestore rules banner for the licenseStock collection (mirrors damage/history).
// One shape for every "the server refused" banner, replacing five that were
// each wrong in the same three ways.
//
// They printed a rules block keyed on `role in ['owner','team']` and told the
// reader to paste it. That is the model from before per-area access existed,
// so following the instruction would have cut off every staff/pbt/khl account
// holding an area grant — destructive advice, shown most often to the people
// most likely to act on it.
//
// They also fired from READ failures, but every one of these collections is
// `allow read: if isActive()`, so a read refusal means the account is not
// active — not that rules are missing. An ordinary member whose account was
// just disabled was being told to open the Firebase Console.
//
// And they never cleared, so the warning outlived the problem.
function renderRulesBanner(host, key, label, collections, opts) {
    if (!host || host.querySelector('.category-rules-banner')) return;
    const banner = document.createElement('div');
    banner.className = 'category-rules-banner';
    banner.dataset.rulesFor = key;
    const cols = collections.map(c => `<code>${escapeHtml(c)}</code>`).join(', ');
    banner.innerHTML = (isOwner && isOwner())
        ? `<strong><i class="fas fa-triangle-exclamation"></i> Firestore rules are blocking ${escapeHtml(label)}.</strong>
           <p>Your project's rules do not allow access to the ${cols} collection yet. Re-publish the
           <code>firestore.rules</code> file from this repo in
           <em>Firebase Console → Firestore → Rules</em>, then reload the page.</p>`
        : `<strong><i class="fas fa-triangle-exclamation"></i> Cannot open ${escapeHtml(label)}.</strong>
           <p>This usually means your account has not been activated yet, or has not been given access to
           this section. Ask the owner to check, then reload the page.</p>`;
    if (opts && opts.prepend) host.insertBefore(banner, host.firstChild);
    else host.appendChild(banner);
}

// Called from the snapshot handlers: once data flows again the warning is
// stale, and a banner that outlives its cause teaches people to ignore banners.
function clearRulesBanner(key) {
    document.querySelectorAll(`.category-rules-banner[data-rules-for="${key}"]`)
        .forEach(b => b.remove());
}

function showLicenseRulesBanner() {
    renderRulesBanner(document.querySelector('#viewLicenseStock .license-rules-slot'),
        'licenseStock', 'license stock', ['licenseStock']);
}

// ============================================================
// CLOUD SYNC (Firestore via window.cloud from firebase-init.js)
// ============================================================

function cloudPushUnits(units) {
    if (suppressCloudWrites || !window.cloud?.isReady || !units?.length) return;
    if (!canWriteUnits('cloudPushUnits')) return;
    window.cloud.saveUnits(units).catch(err => cloudWriteFailed(err, {
        what: 'unit',
        label: units.length === 1 ? (units[0].name || '-') : `${units.length} unit`,
        unitId: units.length === 1 ? units[0].id : '',
        resync: resyncUnits
    }));
}

// The changed fields of several units, as [{ id, field: value }]. Falls back to
// the merging saver (same fields, still partial) on an older firebase-init.js.
function cloudPushUnitFields(partials) {
    if (suppressCloudWrites || !window.cloud?.isReady || !partials?.length) return;
    if (!canWriteUnits('cloudPushUnitFields')) return;
    const send = typeof window.cloud.updateUnitsFields === 'function'
        ? list => window.cloud.updateUnitsFields(list) : list => window.cloud.saveUnits(list);
    send(partials).catch(err => cloudWriteFailed(err, {
        what: 'unit',
        label: partials.length === 1 ? (((globalData.find(u => u.id === partials[0].id) || {}).name) || '-') : `${partials.length} unit`,
        unitId: partials.length === 1 ? partials[0].id : '',
        resync: resyncUnits
    }));
}

function cloudDeleteUnits(ids) {
    if (suppressCloudWrites || !window.cloud?.isReady || !ids?.length) return;
    if (!canWriteUnits('cloudDeleteUnits')) return;
    window.cloud.deleteUnits(ids).catch(err => cloudWriteFailed(err, {
        what: 'delete unit',
        label: `${ids.length} unit`,
        unitId: ids.length === 1 ? ids[0] : '',
        resync: resyncUnits
    }));
}

function cloudPushImplement(imp) {
    if (suppressCloudWrites || !window.cloud?.isReady || !imp) return;
    window.cloud.saveImplement(imp).catch(err => cloudWriteFailed(err, {
        what: 'implement',
        label: `[Implement] ${imp.profileName || imp.equipmentType || '-'}`,
        unitId: imp.id || '',
        resync: resyncImplements
    }));
}

function cloudDeleteImplement(id) {
    if (suppressCloudWrites || !window.cloud?.isReady || !id) return;
    window.cloud.deleteImplement(id).catch(err => cloudWriteFailed(err, {
        what: 'delete implement',
        label: '[Implement] -',
        unitId: id,
        resync: resyncImplements
    }));
}

async function migrateLocalToCloudIfNeeded() {
    // Owner-only, checked here rather than only at the call site (script.js
    // ~5862): this uploads the whole local cache into four collections, so a
    // caller that forgets the check would refill them from stale data.
    if (!isOwner || !isOwner()) return;
    // Each of these used to answer "is the cloud copy empty?" by downloading
    // the entire collection and reading .length — 288 documents on every owner
    // sign-in, for four yes/no answers. isCollectionEmpty asks with limit(1).
    // Older cached firebase-init.js may not have it, so fall back rather than
    // skipping the bootstrap silently.
    const isEmpty = async (which, getAll) => {
        if (window.cloud.isCollectionEmpty) return window.cloud.isCollectionEmpty(which);
        const all = getAll ? await getAll() : [];
        return all.length === 0;
    };

    try {
        // Units
        if (await isEmpty('units', window.cloud.getAllUnits) && globalData.length > 0) {
            console.log(`[cloud] migrating ${globalData.length} local units to Firestore...`);
            globalData.forEach(u => { u.unitGroup = storedUnitGroup(u); });
            await window.cloud.saveUnits(globalData);
            showToast(`${globalData.length} unit(s) uploaded to the cloud`, 'success');
        }
        // Implements
        if (await isEmpty('implements', window.cloud.getAllImplements) && globalImplements.length > 0) {
            console.log(`[cloud] migrating ${globalImplements.length} local implements to Firestore...`);
            await window.cloud.saveImplements(globalImplements);
            showToast(`${globalImplements.length} implement(s) uploaded to the cloud`, 'success');
        }
        // Damage records
        if (window.cloud.getAllDamages) {
            if (await isEmpty('damages', window.cloud.getAllDamages) && globalDamages.length > 0) {
                console.log(`[cloud] migrating ${globalDamages.length} local damage records to Firestore...`);
                globalDamages.forEach(d => { d.unitGroup = damageGroupStamp(d); });
                await window.cloud.saveDamages(globalDamages);
                showToast(`${globalDamages.length} damage record(s) uploaded to the cloud`, 'success');
            }
        }
        // License stock
        if (window.cloud.getAllLicenses) {
            if (await isEmpty('licenses', window.cloud.getAllLicenses) && globalLicenseStock.length > 0) {
                console.log(`[cloud] migrating ${globalLicenseStock.length} local license records to Firestore...`);
                await window.cloud.saveLicenses(globalLicenseStock);
                showToast(`${globalLicenseStock.length} license record(s) uploaded to the cloud`, 'success');
            }
        }
    } catch (e) {
        console.error('[cloud] migration failed:', e);
        showToast('Cloud migration failed — check the console', 'error');
    }
}

function applyCloudUnitsSnapshot(units) {
    _markLoaded('units');
    _unitsFromDeviceOnly = false;
    console.log(`[cloud] units snapshot received — ${units.length} docs`);

    // First-snapshot guard: if cloud is empty but we have local data, do NOT
    // wipe — migration may still be in-flight, or this client beat the rest of
    // the team to upload. Re-push our local data and bail out for this round.
    if (_firstUnitsSnapshot && units.length === 0 && globalData.length > 0 && !isUnitScoped()) {
        console.warn(`[cloud] first units snapshot is empty but local has ${globalData.length} — keeping local, re-uploading`);
        _firstUnitsSnapshot = false;
        window.cloud.saveUnits(globalData).catch(err => {
            console.error('[cloud] re-upload after empty snapshot failed:', err);
        });
        return;
    }
    _firstUnitsSnapshot = false;

    suppressCloudWrites = true;
    try {
        applyUnitScopeToData({ units });
        // Persist to local cache so offline / next visit sees latest snapshot
        // (not for a limited session — see saveToStorage).
        if (!isUnitScoped()) { try { localStorage.setItem(STORAGE_KEY, JSON.stringify(units)); } catch (e) {} }

        // Update connection indicator
        const dot = document.getElementById('connectionDot');
        const lbl = document.getElementById('connectionLabel');
        if (dot) { dot.classList.add('connected'); dot.classList.remove('status-dot--error'); }
        if (lbl) { lbl.textContent = `Cloud · ${globalData.length} units`; lbl.removeAttribute('title'); }

        // Re-render whichever view is visible
        if (currentView === 'dashboard') {
            const empty = document.getElementById('emptyState');
            const content = document.getElementById('dashboardContent');
            if (globalData.length > 0) {
                if (empty) empty.style.display = 'none';
                if (content) content.style.display = 'block';
                filteredData = scopeDashUnits();
                onDataLoaded();
            } else {
                if (empty) empty.style.display = '';
                if (content) content.style.display = 'none';
            }
        } else if (currentView === 'editUnits') {
            renderEditTable();
        } else if (currentView === 'licenseStock') {
            // The Sync button counts licences that differ from the ledger —
            // a unit edited elsewhere changes that count.
            updateLicenseSyncBadge();
        } else if (currentView === 'damage') {
            // Each open heavy record shows whether its unit agrees.
            renderDamageTable();
        }
    } finally {
        suppressCloudWrites = false;
    }

    // One-shot license defaults fill — runs only for owner on first load
    // that has units, gated by a localStorage flag so it never repeats.
    applyLicenseDatesIfNeeded();
}

function applyCloudImplementsSnapshot(items) {
    _markLoaded('implements');
    console.log(`[cloud] implements snapshot received — ${items.length} docs`);

    // First-snapshot guard: same idea as units — don't wipe local data on the
    // very first empty snapshot; re-upload instead.
    if (_firstImplSnapshot && items.length === 0 && globalImplements.length > 0) {
        console.warn(`[cloud] first implements snapshot is empty but local has ${globalImplements.length} — keeping local, re-uploading`);
        _firstImplSnapshot = false;
        window.cloud.saveImplements(globalImplements).catch(err => {
            console.error('[cloud] re-upload implements after empty snapshot failed:', err);
        });
        return;
    }
    _firstImplSnapshot = false;

    suppressCloudWrites = true;
    try {
        globalImplements = items;
        try { localStorage.setItem(IMPLEMENTS_STORAGE_KEY, JSON.stringify(items)); } catch (e) {}
        if (currentView === 'implements') {
            renderImplementsTable();
        } else {
            updateImplementCount();
        }
    } finally {
        suppressCloudWrites = false;
    }
}

// applyDefaultLicensesIfNeeded() used to live here: it filled every unit with a
// blank licence with SF-RTK / G5 Basic, guarded only by a per-browser flag.
// All 190 units went through it long ago, and the flag meant any new owner
// browser would run it again — re-filling licences someone had cleared on
// purpose, and, once heavy equipment exists, stamping John Deere licences onto
// excavators. Removed for the same reason as the Excel migrations before it.

// One-shot migration: import license start dates from LICENSE_DATES_MAP
// (serial number → YYYY-MM-DD). Expiration is auto-set to +1 year. Only
// patches units with no existing licenseStartDate; manual values are kept.
// Owner-only, guarded by a localStorage flag so it never repeats.
function applyLicenseDatesIfNeeded() {
    if (!isOwner || !isOwner()) return;
    if (localStorage.getItem(LICENSE_DATES_KEY) === '1') return;
    if (!Array.isArray(globalData) || globalData.length === 0) return;

    const addOneYear = addOneYearISO;

    // Normalize serial numbers so OCR-style confusables match:
    // uppercase, strip whitespace, and collapse I↔1 and O↔0.
    const normSn = (s) => (s || '')
        .toString()
        .trim()
        .toUpperCase()
        .replace(/\s+/g, '')
        .replace(/I/g, '1')
        .replace(/O/g, '0');

    // Build a normalized lookup table once, keeping a reverse index so we
    // can report which map keys went unmatched.
    const normalizedMap = {};
    Object.keys(LICENSE_DATES_MAP).forEach(rawKey => {
        normalizedMap[normSn(rawKey)] = { start: LICENSE_DATES_MAP[rawKey], rawKey };
    });

    const updates = [];
    const unmatched = [];
    const matchedKeys = new Set();

    globalData.forEach(unit => {
        // For heavy equipment a missing licence means "not applicable", not
        // "not yet filled in". Fill-if-empty migrations must never reach it,
        // nor a unit whose group is unreadable (not known to be a tractor).
        if (isHeavy(unit) || hasUnreadableGroup(unit)) return;
        const key = normSn(unit.sn);
        if (!key) return;
        const hit = normalizedMap[key];
        if (!hit) return;
        matchedKeys.add(hit.rawKey);
        // Preserve any existing license dates the owner entered manually
        // (either in the new GPS pair or the legacy single pair).
        if (unit.gpsLicenseStartDate || unit.gpsLicenseEndDate
            || unit.licenseStartDate || unit.licenseEndDate) return;
        const start = hit.start;
        const end = addOneYear(start);
        unit.gpsLicenseStartDate = start;
        unit.gpsLicenseEndDate = end;
        updates.push(unit);
    });

    Object.keys(LICENSE_DATES_MAP).forEach(rawKey => {
        if (!matchedKeys.has(rawKey)) unmatched.push(rawKey);
    });
    if (unmatched.length) {
        console.warn(`[license-dates] ${unmatched.length} serial numbers in the map were not found in cloud data:`, unmatched);
    }

    if (updates.length === 0) {
        localStorage.setItem(LICENSE_DATES_KEY, '1');
        return;
    }

    console.log(`[license-dates] applying start/end dates to ${updates.length} units...`);
    try { saveToStorage(globalData); } catch (e) {}
    window.cloud.saveUnits(updates).then(() => {
        localStorage.setItem(LICENSE_DATES_KEY, '1');
        try {
            logEvent({
                action: 'migrate',
                unitName: '-',
                field: 'license dates',
                after: `Imported start+expiry dates on ${updates.length} units`
            });
        } catch (e) {}
        showToast(`License dates imported for ${updates.length} unit(s)`, 'success');
        if (currentView === 'dashboard') updateDashboard(filteredData);
        if (currentView === 'editUnits') renderEditTable();
    }).catch(err => {
        console.error('[license-dates] bulk save failed:', err);
        showToast('License date import failed — check the console', 'error');
    });
}

// ============================================================
// USER CATEGORIES (dynamic dropdown source)
// ============================================================

function applyCloudUserCategoriesSnapshot(cats) {
    _markLoaded('userCategories');
    clearRulesBanner('userCategories');
    // Sort alphabetically for a stable UI
    userCategories = (cats || []).slice().sort((a, b) =>
        (a.name || '').localeCompare(b.name || '')
    );
    // First-snapshot seed: if an owner lands on an empty collection, populate
    // the three defaults so the dropdown is never blank.
    if (_firstUserCategoriesSnapshot) {
        _firstUserCategoriesSnapshot = false;
        if (userCategories.length === 0) {
            seedDefaultUserCategoriesIfOwner();
        }
    }
    renderUserCategoryOptions();
    // Re-render the management modal if it's open
    const mgr = document.getElementById('categoriesModal');
    if (mgr && mgr.classList.contains('open')) renderCategoriesList();
}

function seedDefaultUserCategoriesIfOwner() {
    if (!isOwner || !isOwner()) return;
    if (localStorage.getItem(USER_CATEGORIES_SEED_KEY) === '1') return;
    const now = Date.now();
    const defaults = DEFAULT_USER_CATEGORIES.map((name, idx) => ({
        id: `cat_${now}_${idx}`,
        name,
        createdAt: now
    }));
    // Automatic background seed: guard without a toast, unlike the
    // user-triggered paths. Nobody asked for this write, so nobody should be
    // told it was skipped.
    if (!window.cloud || !window.cloud.saveUserCategories) return;
    console.log('[user-categories] seeding 3 default categories...');
    window.cloud.saveUserCategories(defaults).then(() => {
        localStorage.setItem(USER_CATEGORIES_SEED_KEY, '1');
        showToast('Default user categories added', 'success');
    }).catch(err => {
        console.error('[user-categories] seed failed:', err);
        if (err && err.code === 'permission-denied') {
            showCategoryRulesBanner();
        }
    });
}

// Surfaces a clear, actionable banner inside the Manage Categories modal
function showCategoryRulesBanner() {
    const modal = document.getElementById('categoriesModal');
    renderRulesBanner(modal && modal.querySelector('.modal-body'),
        'userCategories', 'user categories', ['userCategories'], { prepend: true });
}

function showHistoryRulesBanner() {
    const modal = document.getElementById('historyModal');
    renderRulesBanner(modal && modal.querySelector('.history-rules-slot'),
        'history', 'change history', ['history']);
}

function showDamageRulesBanner() {
    renderRulesBanner(document.querySelector('#viewDamage .damage-rules-slot'),
        'damageRecords', 'damage records', ['damageRecords']);
}

function renderUserCategoryOptions() {
    const select = document.getElementById('formUserCategory');
    if (!select) return;
    const current = select.value;
    const opts = ['<option value="">Select category…</option>'];
    userCategories.forEach(c => {
        opts.push(`<option value="${escapeHtml(c.name)}">${escapeHtml(c.name)}</option>`);
    });
    select.innerHTML = opts.join('');
    // Preserve whatever the user had selected across live updates
    if (current) select.value = current;
}

function openCategoriesModal() {
    if (!requireEdit('editUnits')) return;
    renderCategoriesList();
    document.getElementById('categoriesModal').classList.add('open');
    setTimeout(() => {
        const input = document.getElementById('newCategoryName');
        if (input) input.focus();
    }, 50);
}

function closeCategoriesModal() {
    document.getElementById('categoriesModal').classList.remove('open');
}

function renderCategoriesList() {
    const list = document.getElementById('categoriesList');
    if (!list) return;
    if (userCategories.length === 0) {
        list.innerHTML = '<li class="category-empty">No categories yet — add one below.</li>';
        return;
    }
    list.innerHTML = userCategories.map(c => `
        <li class="category-item">
            <span class="category-item__name">${escapeHtml(c.name)}</span>
            <button class="btn-icon category-item__del" title="Delete category" onclick="deleteCategory(${jsArg(c.id)})">
                <i class="fas fa-trash" style="color:var(--danger)"></i>
            </button>
        </li>
    `).join('');
}

function addCategory(event) {
    if (event) event.preventDefault();
    if (!requireEdit('editUnits')) return;
    const input = document.getElementById('newCategoryName');
    const name = (input.value || '').trim();
    if (!name) {
        showToast('Enter a category name', 'warning');
        return;
    }
    // Prevent duplicates (case-insensitive)
    const exists = userCategories.some(c => (c.name || '').toLowerCase() === name.toLowerCase());
    if (exists) {
        showToast(`Category "${name}" already exists`, 'warning');
        return;
    }
    const cat = {
        id: `cat_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
        name,
        createdAt: Date.now()
    };
    // Input dikosongkan langsung: tulisannya sudah terantre, jadi menunggu
    // konfirmasi server hanya akan membuat form terasa macet saat sinyal buruk.
    input.value = '';
    cloudWrite(
        { action: 'add', unitName: '-', field: 'user category', after: name },
        cloudCall('saveUserCategory', cat),
        `Category "${name}" added`,
        err => {
        console.error('[user-categories] save failed:', err);
        const code = (err && err.code) || 'unknown';
        if (code === 'permission-denied') {
            showToast('Firestore rules are blocking userCategories — see the banner', 'error');
            showCategoryRulesBanner();
        } else {
            showToast(`Failed to save category (${code})`, 'error');
        }
        }
    );
}

function deleteCategory(id) {
    if (!requireEdit('editUnits')) return;
    const cat = userCategories.find(c => c.id === id);
    if (!cat) return;
    // Warn if this category is in use by any unit
    const inUse = globalData.filter(u => u.userCategory === cat.name).length;
    const prompt = inUse > 0
        ? `Delete category "${cat.name}"?\n\n${inUse} unit(s) still use it. The value on those units is NOT deleted — `
          + `only the option disappears from the list. Change those units' category via Bulk Edit if needed.`
        : `Delete category "${cat.name}"?`;
    if (!confirm(prompt)) return;
    cloudWrite(
        { action: 'delete', unitName: '-', field: 'user category', before: cat.name },
        cloudCall('deleteUserCategory', id),
        `Category "${cat.name}" deleted`,
        err => {
        console.error('[user-categories] delete failed:', err);
        const code = (err && err.code) || 'unknown';
        if (code === 'permission-denied') {
            showToast('Firestore rules are blocking userCategories — see the banner', 'error');
            showCategoryRulesBanner();
        } else {
            showToast(`Failed to delete category (${code})`, 'error');
        }
        }
    );
}

// ============================================================
// DAMAGE COMPONENTS (dynamic dropdown source)
// ============================================================

function applyCloudDamageComponentsSnapshot(comps) {
    _markLoaded('damageComponents');
    clearRulesBanner('damageComponents');
    damageComponents = (comps || []).slice().sort((a, b) =>
        (a.name || '').localeCompare(b.name || '')
    );
    // First-snapshot seed: populate the four built-ins so the dropdown is
    // never blank on a fresh project.
    if (_firstDamageComponentsSnapshot) {
        _firstDamageComponentsSnapshot = false;
        if (damageComponents.length === 0) {
            seedDefaultDamageComponentsIfOwner();
        }
    }
    renderDamageComponentOptions();
    const mgr = document.getElementById('damageComponentsModal');
    if (mgr && mgr.classList.contains('open')) renderDamageComponentsList();
}

function seedDefaultDamageComponentsIfOwner() {
    if (!isOwner || !isOwner()) return;
    if (localStorage.getItem(DAMAGE_COMPONENTS_SEED_KEY) === '1') return;
    const now = Date.now();
    const defaults = DEFAULT_DAMAGE_COMPONENTS.map((c, idx) => ({
        id: `dcmp_${now}_${idx}`,
        name: c.name,
        unitField: c.unitField,
        createdAt: now
    }));
    console.log('[damage-components] seeding 4 default components...');
    if (!window.cloud || !window.cloud.saveDamageComponents) return;
    window.cloud.saveDamageComponents(defaults).then(() => {
        localStorage.setItem(DAMAGE_COMPONENTS_SEED_KEY, '1');
    }).catch(err => {
        console.error('[damage-components] seed failed:', err);
        if (err && err.code === 'permission-denied') showDamageComponentRulesBanner();
    });
}

function showDamageComponentRulesBanner() {
    const modal = document.getElementById('damageComponentsModal');
    renderRulesBanner(modal && modal.querySelector('.modal-body'),
        'damageComponents', 'damage components', ['damageComponents'], { prepend: true });
}

// Fill the damage modal's component <select> from the managed list.
function renderDamageComponentOptions() {
    const select = document.getElementById('dmgComponent');
    if (!select) return;
    const current = select.value;
    const unitEl = document.getElementById('dmgUnit');
    const unit = unitEl && unitEl.value ? resolveDamageUnit(unitEl.value) : null;
    const tractorList = damageComponents.length
        ? damageComponents
        : DEFAULT_DAMAGE_COMPONENTS; // pre-sync fallback
    // A heavy unit is offered its own components, plus the owner's custom
    // parts that drive the unit's status (Hidrolik, Mesin…). Everything else —
    // no unit yet, or a tractor — gets today's list exactly.
    const list = (unit && isHeavy(unit))
        ? UNIT_GROUPS.heavy.components.map(c => ({ name: c.label }))
            .concat(tractorList.filter(c => !c.unitField && !heavyComponentField(c.name)))
        : tractorList;
    const opts = ['<option value="">Select component… (optional)</option>'];
    list.forEach(c => {
        opts.push(`<option value="${escapeHtml(c.name)}">${escapeHtml(c.name)}</option>`);
    });
    select.innerHTML = opts.join('');
    // A live snapshot can land while the damage modal is open. If the selected
    // component is missing from the new list (someone deleted it, or it's a
    // legacy value), keep it as an option — otherwise the field silently goes
    // blank mid-edit and the next save writes an empty component.
    // ...except a value that belongs to the other group than the chosen unit,
    // which is dropped — unless it is the saved value of the very record being
    // edited, on the same unit (a legacy record must stay editable).
    let dropped = '';
    if (current && unit && componentGroupConflict(current, unit)) {
        const editId = (document.getElementById('editDamageId') || {}).value;
        const rec = editId ? globalDamages.find(d => d.id === editId) : null;
        const legacyKeep = rec && rec.component === current && (liveUnitFor(rec) || {}).id === unit.id;
        if (!legacyKeep) dropped = current;
    }
    if (current && !dropped && !list.some(c => c.name === current)) {
        select.insertAdjacentHTML('beforeend',
            `<option value="${escapeHtml(current)}">${escapeHtml(current)}</option>`);
    }
    if (current && !dropped) select.value = current;
    renderDamageHint(unit);
    return dropped;
}

// The hint under "Set status Breakdown" names the components of the chosen
// unit's group. Tractor (or no unit): today's wording.
const DAMAGE_HINT_TRACTOR = 'Device Precision / Software → only the related component (GPS/Display/Steering/JDLink) goes Breakdown; the unit keeps running. Other types (Mechanical…) → unit status Breakdown.';
function renderDamageHint(unit) {
    const el = document.getElementById('dmgBreakdownHint');
    if (!el) return;
    el.textContent = (unit && isHeavy(unit))
        ? 'Device Precision / Software → only the related component (Camera AI/Telematic Box/Switch Limiter/Rotary Lamp) goes Breakdown; the unit keeps running. Other types (Mechanical…) → unit status Breakdown.'
        : DAMAGE_HINT_TRACTOR;
}

function onDamageUnitChanged() {
    const dropped = renderDamageComponentOptions();
    if (dropped) {
        const unit = resolveDamageUnit(document.getElementById('dmgUnit').value);
        showToast(`Component "${dropped}" does not apply to ${groupDef(unitGroupOf(unit)).shortLabel} — pick again`, 'warning');
    }
}

function openDamageComponentsModal() {
    if (!requireEdit('damage')) return;
    renderDamageComponentsList();
    document.getElementById('damageComponentsModal').classList.add('open');
    setTimeout(() => {
        const input = document.getElementById('newComponentName');
        if (input) input.focus();
    }, 50);
}

function closeDamageComponentsModal() {
    document.getElementById('damageComponentsModal').classList.remove('open');
}

function renderDamageComponentsList() {
    const list = document.getElementById('damageComponentsList');
    if (!list) return;
    if (damageComponents.length === 0) {
        list.innerHTML = '<li class="category-empty">No components yet — add one below.</li>';
        return;
    }
    list.innerHTML = damageComponents.map(c => `
        <li class="category-item">
            <span class="category-item__name">${escapeHtml(c.name)}${c.unitField
                ? ` <span style="font-size:11px;color:var(--text-light)">· unit status: ${escapeHtml(c.unitField)}</span>`
                : ''}</span>
            <button class="btn-icon category-item__del" title="Delete component" onclick="deleteDamageComponent(${jsArg(c.id)})">
                <i class="fas fa-trash" style="color:var(--danger)"></i>
            </button>
        </li>
    `).join('');
}

function addDamageComponent(event) {
    if (event) event.preventDefault();
    if (!requireEdit('damage')) return;
    const input = document.getElementById('newComponentName');
    const name = (input.value || '').trim();
    if (!name) { showToast('Enter a component name', 'warning'); return; }
    const exists = damageComponents.some(c => (c.name || '').toLowerCase() === name.toLowerCase());
    if (exists) { showToast(`Component "${name}" already exists`, 'warning'); return; }
    // Heavy components are built in and keyed to heavy fields; a custom one of
    // the same name would put 'Camera AI' in front of every tractor.
    if (heavyComponentField(name)) {
        showToast(`"${name}" is already built in for Heavy Equipment — no need to add it`, 'warning');
        return;
    }

    const comp = {
        id: `dcmp_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
        name,
        // Custom components aren't tied to a unit status column; a damage on
        // them flips the unit's overall status instead.
        unitField: DAMAGE_COMPONENT_FIELD[name] || '',
        createdAt: Date.now()
    };
    input.value = '';
    cloudWrite(
        { action: 'add', unitName: '-', field: 'damage component', after: name },
        cloudCall('saveDamageComponent', comp),
        `Component "${name}" added`,
        err => {
        console.error('[damage-components] save failed:', err);
        const code = (err && err.code) || 'unknown';
        if (code === 'permission-denied') {
            showToast('Firestore rules are blocking damageComponents — see the guide', 'error');
            showDamageComponentRulesBanner();
        } else {
            showToast(`Failed to save component (${code})`, 'error');
        }
        }
    );
}

function deleteDamageComponent(id) {
    if (!requireEdit('damage')) return;
    const comp = damageComponents.find(c => c.id === id);
    if (!comp) return;
    const inUse = globalDamages.filter(d => d.component === comp.name).length;
    const prompt = inUse > 0
        ? `Delete component "${comp.name}"?\n${inUse} damage record(s) use it (existing data stays saved).`
        : `Delete component "${comp.name}"?`;
    if (!confirm(prompt)) return;
    cloudWrite(
        { action: 'delete', unitName: '-', field: 'damage component', before: comp.name },
        cloudCall('deleteDamageComponent', id),
        `Component "${comp.name}" deleted`,
        err => {
        console.error('[damage-components] delete failed:', err);
        const code = (err && err.code) || 'unknown';
        if (code === 'permission-denied') {
            showToast('Firestore rules are blocking damageComponents — see the guide', 'error');
            showDamageComponentRulesBanner();
        } else {
            showToast(`Failed to delete component (${code})`, 'error');
        }
        }
    );
}

// ---- The units listener (2.51.2) ----
// A Firestore listener that fails stops for good: before, the pill said "Cloud offline" next to a
// green dot and the page stayed on old data until reloaded. Now the dot turns grey/red, the reason
// is shown and written to the Error log, and a passing failure (network, server busy) listens
// again after 10 s, 30 s, 60 s… A refusal (rules or access) waits for a reload.
let _unitsRetry = 0, _unitsRetryTimer = 0;
function subscribeUnitsLive() {
    if (!window.cloud || !window.cloud.subscribeUnits) return;
    if (cloudUnitsUnsub) { try { cloudUnitsUnsub(); } catch (_) {} cloudUnitsUnsub = null; }
    cloudUnitsUnsub = window.cloud.subscribeUnits(list => { _unitsRetry = 0; applyCloudUnitsSnapshot(list); }, unitsListenFailed, scopeQueryGroup());
}
function unitsListenFailed(err) {
    const code = String((err && err.code) || 'unknown').replace(/^firestore\//, '');
    const refused = code === 'permission-denied' || code === 'unauthenticated';
    const dot = document.getElementById('connectionDot'), lbl = document.getElementById('connectionLabel');
    if (dot) { dot.classList.remove('connected'); dot.classList.toggle('status-dot--error', refused); }
    if (lbl) {
        lbl.textContent = refused ? 'Cloud refused — reload' : 'Cloud offline — reconnecting';
        lbl.title = refused ? `The server refused the unit list (${code}): the Firestore rules or this account's access. Reload the page; if it stays, check Admin → Error log.`
            : `The unit list stopped (${code}). Trying again by itself; the data shown may be out of date.`;
    }
    if (typeof reportClientError === 'function') reportClientError('units-listen', `Units listener stopped: ${code}`, String((err && err.message) || '').slice(0, 300), '');
    if (refused || !cloudInitialized) return;
    clearTimeout(_unitsRetryTimer);
    const wait = [10, 30, 60, 120][Math.min(_unitsRetry, 3)] * 1000;
    _unitsRetry++;
    _unitsRetryTimer = setTimeout(() => { if (cloudInitialized) subscribeUnitsLive(); }, wait);
}

function initCloudSync() {
    if (cloudInitialized) return;
    if (!window.cloud?.isReady) return;
    cloudInitialized = true;

    console.log('[cloud] initializing sync...');

    // Only the owner should bulk-migrate local→cloud. Viewers and pending
    // users must never push their (possibly stale) local data up.
    const canMigrate = currentUserDoc && currentUserDoc.role === 'owner';

    const startSubscriptions = () => {
        subscribeUnitsLive();
        // Implements and licences are agricultural; a heavy-equipment-only
        // account does not read them (the rules refuse it anyway).
        if (unitScopeAllows('tractor')) cloudImplUnsub = window.cloud.subscribeImplements(applyCloudImplementsSnapshot, err => {
            console.warn('[cloud] implements offline');
        });
        if (window.cloud.subscribeDamages) {
            cloudDamageUnsub = window.cloud.subscribeDamages((list, queued) => { setQueued('damages', queued); applyCloudDamagesSnapshot(list); }, err => {
                console.warn('[cloud] damage records offline:', err && err.code);
                if (err && err.code === 'permission-denied') {
                    showDamageRulesBanner();
                    showToast('Damage is blocked by Firestore rules — see the Damage panel', 'warning');
                }
            }, scopeQueryGroup());
        }
        if (window.cloud.subscribeLicenses && unitScopeAllows('tractor')) {
            cloudLicenseUnsub = window.cloud.subscribeLicenses(applyCloudLicenseSnapshot, err => {
                console.warn('[cloud] license stock offline:', err && err.code);
                if (err && err.code === 'permission-denied') {
                    showLicenseRulesBanner();
                    showToast('License Stock is blocked by Firestore rules — see the License Stock panel', 'warning');
                }
            });
        }
        // History is deliberately NOT subscribed here. See
        // startHistorySubscription() for why.
        if (window.cloud.subscribeDamageComponents) {
            cloudDamageComponentsUnsub = window.cloud.subscribeDamageComponents(
                applyCloudDamageComponentsSnapshot,
                err => {
                    console.warn('[cloud] damageComponents offline:', err && err.code);
                    if (err && err.code === 'permission-denied') {
                        showDamageComponentRulesBanner();
                    }
                }
            );
        }
        if (window.cloud.subscribeLearningItems) {
            cloudLearningUnsub = window.cloud.subscribeLearningItems(applyLearningSnapshot,
                err => console.warn('[cloud] learningItems offline:', err && err.code));
        }
        // 2.44.0: 3D models (models3d.js) — every active account reads them.
        if (window.cloud.subscribeModels3d && typeof applyModels3dSnapshot === 'function') {
            cloudModels3dUnsub = window.cloud.subscribeModels3d(applyModels3dSnapshot);
        }
        // 2.46.0: BAST letters (bast.js) — the owner and Warehouse editors.
        if (window.cloud.subscribeBast && typeof applyBastSnapshot === 'function' && hasAccess('warehouse', 'edit')) {
            cloudBastUnsub = window.cloud.subscribeBast(applyBastSnapshot, err => console.warn('[cloud] bast offline:', err && err.code));
        }
        if (window.cloud.subscribePurchaseRequests && canViewView('purchase')) {
            // 'own' may read only its own requests, so it must ask for those.
            const ownPr = purchaseOwnOnly();
            cloudPurchaseUnsub = window.cloud.subscribePurchaseRequests(
                (list, queued) => { setQueued('purchaseRequests', queued); applyCloudPurchaseSnapshot(list); },
                err => console.warn('[cloud] purchaseRequests offline:', err && err.code),
                ownPr ? myUid() : ''
            );
        }
        if (window.cloud.subscribeTickets && typeof applyTicketsSnapshot === 'function') {
            // Every active account: all tickets with 'view', its own otherwise.
            const allT = hasAccess('tickets', 'view');
            cloudTicketsUnsub = window.cloud.subscribeTickets(
                (list, queued) => { setQueued('tickets', queued); applyTicketsSnapshot(list); },
                err => console.warn('[cloud] tickets offline:', err && err.code), allT ? '' : myUid());
            if (allT && window.cloud.subscribeTicketStaff) cloudTicketStaffUnsub = window.cloud.subscribeTicketStaff(applyTicketStaffSnapshot, () => {});
            if (hasAccess('tickets', 'edit') && window.cloud.saveTicketStaff) registerTicketStaff();
        }
        if (window.cloud.subscribeProjects && canViewView('projects') && typeof applyProjectsSnapshot === 'function') {
            cloudProjectsUnsub = window.cloud.subscribeProjects(
                (list, queued) => { setQueued('projects', queued); applyProjectsSnapshot(list); },
                err => console.warn('[cloud] projects offline:', err && err.code));
            cloudOtJobsUnsub = window.cloud.subscribeOtJobs(
                (list, queued) => { setQueued('otJobs', queued); applyOtJobsSnapshot(list); },
                err => console.warn('[cloud] otJobs offline:', err && err.code));
        }
        if (window.cloud.subscribeDevices) {
            cloudDevicesUnsub = window.cloud.subscribeDevices(
                applyCloudDevicesSnapshot,
                err => {
                    console.warn('[cloud] devices offline:', err && err.code);
                    if (err && err.code === 'permission-denied') showWarehouseRulesBanner('reading devices');
                }
            );
        }
        if (window.cloud.subscribeStockItems) {
            cloudStockUnsub = window.cloud.subscribeStockItems(
                applyCloudStockSnapshot,
                err => {
                    console.warn('[cloud] stockItems offline:', err && err.code);
                    if (err && err.code === 'permission-denied') showWarehouseRulesBanner('reading stockItems');
                }
            );
        }
        if (window.cloud.subscribeVehicles) {
            cloudVehiclesUnsub = window.cloud.subscribeVehicles(
                applyCloudVehiclesSnapshot,
                err => {
                    console.warn('[cloud] vehicles offline:', err && err.code);
                    if (err && err.code === 'permission-denied') showWarehouseRulesBanner('reading vehicles');
                }
            );
        }
        if (window.cloud.subscribeFuelLogs) {
            cloudFuelUnsub = window.cloud.subscribeFuelLogs(
                applyCloudFuelSnapshot,
                err => {
                    console.warn('[cloud] fuelLogs offline:', err && err.code);
                    if (err && err.code === 'permission-denied') showWarehouseRulesBanner('reading fuelLogs');
                }
            );
        }
        if (window.cloud.subscribeTeamMembers) {
            cloudTeamMembersUnsub = window.cloud.subscribeTeamMembers(
                applyCloudTeamMembersSnapshot,
                err => {
                    console.warn('[cloud] teamMembers offline:', err && err.code);
                    if (err && err.code === 'permission-denied') showTeamRulesBanner();
                }
            );
        }
        if (window.cloud.subscribeShifts) startShiftsSubscription();
        // Reports and leave are read only by the areas firestore.rules lets
        // read them — subscribing without the right would just fail and put
        // up a "rules not published" banner that is not true.
        const canReadLogs = ['teamLog', 'teamLogApprove', 'leader'].some(a => hasAccess(a, 'view'));
        // Daily Report 'own' reads only its own reports: firestore.rules lets
        // it read nothing else, so it must ask for exactly those.
        const ownLogs = ownTeamOnly() && !['teamLogApprove', 'leader'].some(a => hasAccess(a, 'view'));
        if (window.cloud.subscribeWorkLogs && canReadLogs) {
            cloudWorkLogsUnsub = window.cloud.subscribeWorkLogs(
                (list, queued) => { setQueued('workLogs', queued); applyCloudWorkLogsSnapshot(list); },
                err => {
                    console.warn('[cloud] workLogs offline:', err && err.code);
                    if (err && err.code === 'permission-denied') showTeamRulesBanner();
                },
                ownLogs ? myUid() : ''
            );
        }
        // Checks are read by whoever checks, approves, or reads the inbox —
        // the same set firestore.rules lets read them.
        const canReadChecks = ['inspection', 'inspectionApprove', 'leader'].some(a => hasAccess(a, 'view')) && unitScopeAllows('heavy');
        if (window.cloud.subscribeInspections && canReadChecks) {
            cloudInspectionsUnsub = window.cloud.subscribeInspections(
                applyCloudInspectionsSnapshot,
                err => console.warn('[cloud] inspections offline:', err && err.code)
            );
            cloudInspectionPlansUnsub = window.cloud.subscribeInspectionPlans(
                applyCloudInspectionPlansSnapshot,
                err => console.warn('[cloud] inspectionPlans offline:', err && err.code)
            );
        }
        if (window.cloud.subscribeLeaveRequests && (canReadLogs || hasAccess('teamShift', 'view'))) {
            cloudLeaveUnsub = window.cloud.subscribeLeaveRequests(
                (list, queued) => { setQueued('leaveRequests', queued); applyCloudLeaveSnapshot(list); },
                err => {
                    console.warn('[cloud] leaveRequests offline:', err && err.code);
                    if (err && err.code === 'permission-denied') showTeamRulesBanner();
                },
                // The shift grid shows everyone's approved leave, so whoever
                // sees the schedule reads all of it.
                ownLogs && !hasAccess('teamShift', 'view') ? myUid() : ''
            );
        }
        if (window.cloud.subscribeLicenseRequirements && unitScopeAllows('tractor')) {
            cloudLicenseReqUnsub = window.cloud.subscribeLicenseRequirements(
                applyLicenseRequirementsSnapshot,
                err => console.warn('[cloud] licenseRequirements offline:', err && err.code)
            );
        }
        if (window.cloud.subscribePaddocks) {
            cloudPaddocksUnsub = window.cloud.subscribePaddocks(
                applyPaddocksSnapshot,
                err => console.warn('[cloud] paddocks offline:', err && err.code)
            );
        }
        if (window.cloud.subscribeMasterLists) {
            cloudMasterListsUnsub = window.cloud.subscribeMasterLists(
                applyMasterListsSnapshot,
                err => console.warn('[cloud] masterLists offline:', err && err.code)
            );
        }
        if (window.cloud.subscribeUserCategories) {
            cloudUserCategoriesUnsub = window.cloud.subscribeUserCategories(
                applyCloudUserCategoriesSnapshot,
                err => {
                    console.warn('[cloud] userCategories offline:', err && err.code);
                    // Permission-denied here means the Firestore rules are
                    // missing — the Manage Categories modal (if open) should
                    // show the banner so the owner knows what to paste.
                    if (err && err.code === 'permission-denied') {
                        showCategoryRulesBanner();
                    }
                }
            );
        }
    };

    if (canMigrate) {
        migrateLocalToCloudIfNeeded().finally(startSubscriptions);
    } else {
        // Non-owners: never write, only read. Disable the local-first guard
        // so the cloud snapshot is the source of truth.
        _firstUnitsSnapshot = false;
        _firstImplSnapshot = false;
        _firstDamageSnapshot = false;
        _firstLicenseSnapshot = false;
        startSubscriptions();
    }
}

// ============================================================
// AUTHENTICATION & ROLE GATING
// ============================================================

function setupAuth() {
    if (authInitialized) return;
    authInitialized = true;
    if (!window.cloud?.onAuthChange) return;

    window.cloud.onAuthChange(async user => {
        if (!user) {
            // Signed out — show login, tear down sync, clear in-memory data
            currentUser = null;
            currentUserDoc = null;
            applyScopeChange();
            clearSessionClock();
            stopWatchingOwnUserDoc();
            tearDownCloudSync();
            showAuthGate('signin');
            return;
        }

        // Enforce the daily session window on the persisted login.
        if (!checkDailySession()) return;

        currentUser = user;
        signinMark('auth-state');
        // Before anything in this session logs or renders: a shared browser may
        // still hold unsynced audit rows belonging to whoever signed in last.
        pruneForeignLocalAudit(user.uid);
        flushClientErrors();

        // Look up (or create) the Firestore profile document for this user.
        let profile;
        try {
            profile = window.cloud.getUserDocQuick
                ? await window.cloud.getUserDocQuick(user.uid, 8000)
                : await window.cloud.getUserDoc(user.uid);
            if (!profile) {
                profile = await window.cloud.createUserDoc(user);
            } else if ((window.cloud.isOwnerAccount ? window.cloud.isOwnerAccount(user) : window.cloud.isOwnerEmail(user.email)) &&
                       (profile.role !== 'owner' || profile.status !== 'active')) {
                // Owner allowlist takes precedence — repair the doc.
                profile = await window.cloud.ensureOwnerDoc(user);
            }
        } catch (e) {
            console.error('[auth] could not load/create user doc:', e);
            signinTraceEnd(`profile-error ${(e && e.code) || ''}`);
            showAuthError('signInError', 'Could not load your account profile. Please try again.');
            try { await window.cloud.signOutUser(); } catch (_) {}
            return;
        }

        currentUserDoc = profile;
        signinMark('profile');

        // Pending users: park them on the waiting screen. Waiting for approval
        // is not a session, so stop the 24h clock — otherwise approval at hour
        // 23 would hand the user a single hour instead of a full day.
        if (profile.status !== 'active') {
            signinTraceEnd('pending');
            clearSessionClock();
            showPendingGate(user.email);
            return;
        }

        // A login RESTORED on this device (reload, reopened phone) does not get
        // to take the account's session slot back: only a sign-in the person
        // just typed does. Otherwise yesterday's phone, reopened, silently
        // kicked today's laptop — and a phone the owner signed out
        // ("Keluarkan") walked straight back in.
        const held = profile.activeSession;
        const mine = mySessionId();
        const explicit = _explicitSignIn;
        _explicitSignIn = false;
        if (!explicit && held && held.id && held.id !== mine) {
            handleSessionTakenOver(held);
            return;
        }

        // Active user — show app, gate UI by role, start cloud sync.
        if (!localStorage.getItem(SESSION_START_KEY)) startSessionClock();
        hideAuthGates();
        applyRoleGating();
        renderUserPill();
        signinTraceEnd('app');
        // Claim the slot WITHOUT waiting: Firestore settles the write only
        // once the server acknowledges it, so awaiting here meant a device
        // opened offline (or on a weak signal) never started cloud sync at
        // all. The local write lands in the cache at once, so the watcher
        // below already sees this device's id.
        if (!held || held.id !== mine) claimActiveSession(user.uid, held);
        if (await protectDeviceForScope(user.uid)) return;
        watchOwnUserDoc(user.uid);
        maybeInitCloudSync();
        syncInstallUi();
        runLaunchAction();
        renewPushToken();
    });
}

// 2.45.1: a device with notifications on renews its token's date (once a day) whenever the app
// opens: the server keeps an account's 5 newest tokens, and only opening the account menu
// used to renew it — the phone used every day could be the one dropped.
function renewPushToken() {
    try {
        if (typeof Notification === 'undefined' || Notification.permission !== 'granted' || !localStorage.getItem('ot_push_token')) return;
    } catch (_) { return; }
    if (window.cloud && typeof window.cloud.pushTokenHere === 'function') window.cloud.pushTokenHere().catch(() => {});
}

// 2.45.0: { sameUser: true } — an admin changed this account's role or access
// and its lists are subscribed again. The session goes on, so what it typed
// and the server refused (kept with its photos for "Open it again") and its
// own audit rows waiting to go out stay; sign-out still clears them.
function tearDownCloudSync(opts) {
    const sameUser = !!(opts && opts.sameUser);
    _loadedParts.clear();
    // Photo caches belong to the session: the next account on this browser,
    // or this one later, must fetch what is on the server now.
    try { _wlPhotoCache.clear(); _leaveDocCache.clear(); _dmgPhotoCache.clear(); _dmgAfterCache.clear(); _fuelPhotoCache.clear(); } catch (_) {}
    clearTimeout(_unitsRetryTimer); _unitsRetry = 0;
    if (cloudUnitsUnsub) { try { cloudUnitsUnsub(); } catch (_) {} cloudUnitsUnsub = null; }
    if (cloudImplUnsub) { try { cloudImplUnsub(); } catch (_) {} cloudImplUnsub = null; }
    if (cloudDamageUnsub) { try { cloudDamageUnsub(); } catch (_) {} cloudDamageUnsub = null; }
    if (cloudLicenseUnsub) { try { cloudLicenseUnsub(); } catch (_) {} cloudLicenseUnsub = null; }
    if (cloudUsersUnsub) { try { cloudUsersUnsub(); } catch (_) {} cloudUsersUnsub = null; }
    if (cloudRolesUnsub) { try { cloudRolesUnsub(); } catch (_) {} cloudRolesUnsub = null; }
    customRoles = []; _rolesLoaded = false;
    if (cloudHistoryUnsub) { try { cloudHistoryUnsub(); } catch (_) {} cloudHistoryUnsub = null; }
    // Claims belong to the session that made them; a new sign-in must not
    // inherit them and warn about its own writes.
    _shiftPendingWrites.clear();
    if (cloudUserCategoriesUnsub) { try { cloudUserCategoriesUnsub(); } catch (_) {} cloudUserCategoriesUnsub = null; }
    if (cloudMasterListsUnsub) { try { cloudMasterListsUnsub(); } catch (_) {} cloudMasterListsUnsub = null; }
    if (cloudPaddocksUnsub) { try { cloudPaddocksUnsub(); } catch (_) {} cloudPaddocksUnsub = null; }
    paddockLists = [];
    if (cloudLicenseReqUnsub) { try { cloudLicenseReqUnsub(); } catch (_) {} cloudLicenseReqUnsub = null; }
    // What was typed belongs to the account that typed it.
    if (!sameUser && typeof clearUnsent === 'function') clearUnsent();
    licenseRequirements = [];
    masterLists = { site: [], brand: [], heavyBrand: [], company: [], damageType: [], jobType: [], implGroup: [], learnCategory: [], deviceType: [], uom: [], jobCategory: [], department: [], ticketCategory: [] };
    if (cloudDamageComponentsUnsub) { try { cloudDamageComponentsUnsub(); } catch (_) {} cloudDamageComponentsUnsub = null; }
    if (cloudDevicesUnsub) { try { cloudDevicesUnsub(); } catch (_) {} cloudDevicesUnsub = null; }
    if (cloudPurchaseUnsub) { try { cloudPurchaseUnsub(); } catch (_) {} cloudPurchaseUnsub = null; }
    if (cloudProjectsUnsub) { try { cloudProjectsUnsub(); } catch (_) {} cloudProjectsUnsub = null; }
    if (cloudTicketsUnsub) { try { cloudTicketsUnsub(); } catch (_) {} cloudTicketsUnsub = null; }
    if (cloudTicketStaffUnsub) { try { cloudTicketStaffUnsub(); } catch (_) {} cloudTicketStaffUnsub = null; }
    tickets = []; ticketStaff = [];
    if (cloudOtJobsUnsub) { try { cloudOtJobsUnsub(); } catch (_) {} cloudOtJobsUnsub = null; }
    projects = [];
    otJobs = [];
    if (cloudLearningUnsub) { try { cloudLearningUnsub(); } catch (_) {} cloudLearningUnsub = null; }
    learningItems = [];
    if (cloudModels3dUnsub) { try { cloudModels3dUnsub(); } catch (_) {} cloudModels3dUnsub = null; }
    if (cloudBastUnsub) { try { cloudBastUnsub(); } catch (_) {} cloudBastUnsub = null; }
    if (typeof applyBastSnapshot === 'function') applyBastSnapshot([]);
    if (typeof applyModels3dSnapshot === 'function') applyModels3dSnapshot([]);
    purchaseRequests = [];
    if (cloudStockUnsub) { try { cloudStockUnsub(); } catch (_) {} cloudStockUnsub = null; }
    warehouseDevices = [];
    stockLedger = [];
    if (cloudVehiclesUnsub) { try { cloudVehiclesUnsub(); } catch (_) {} cloudVehiclesUnsub = null; }
    if (cloudFuelUnsub) { try { cloudFuelUnsub(); } catch (_) {} cloudFuelUnsub = null; }
    vehicles = [];
    fuelLogs = [];
    if (cloudTeamMembersUnsub) { try { cloudTeamMembersUnsub(); } catch (_) {} cloudTeamMembersUnsub = null; }
    if (cloudShiftsUnsub) { try { cloudShiftsUnsub(); } catch (_) {} cloudShiftsUnsub = null; }
    _shiftWindowStart = '';
    if (cloudWorkLogsUnsub) { try { cloudWorkLogsUnsub(); } catch (_) {} cloudWorkLogsUnsub = null; }
    if (cloudLeaveUnsub) { try { cloudLeaveUnsub(); } catch (_) {} cloudLeaveUnsub = null; }
    if (cloudInspectionsUnsub) { try { cloudInspectionsUnsub(); } catch (_) {} cloudInspectionsUnsub = null; }
    if (cloudInspectionPlansUnsub) { try { cloudInspectionPlansUnsub(); } catch (_) {} cloudInspectionPlansUnsub = null; }
    inspections = [];
    insQueuedIds = new Set();
    Object.keys(_queued).forEach(k => { _queued[k] = new Set(); });
    // 2.45.0: emptied here, not sent — no "Everything … has now been sent".
    _queuedLast = 0; _queuedLastOthers = 0;
    renderQueuedPill();
    inspectionPlans = [];
    _insPhotoCache.clear();
    teamMembers = [];
    teamShifts = [];
    workLogs = [];
    leaveRequests = [];
    _leaveDocCache.clear();
    cloudHistory = [];
    userCategories = [];
    _firstUserCategoriesSnapshot = true;
    damageComponents = [];
    _firstDamageComponentsSnapshot = true;
    // Entries queued but not yet pushed still carry the outgoing user's
    // actorUid. Firestore requires actorUid == request.auth.uid, so sending
    // them after the next person signs in gets the whole batch refused — and
    // the outgoing user's real actions vanish along with it. Drop them here;
    // logEvent has already written them to the local cache. On an access
    // refresh they are this account's own and still go out.
    if (!sameUser) {
        if (_historyFlushTimer) { clearTimeout(_historyFlushTimer); _historyFlushTimer = null; }
        _historyPushQueue.length = 0;
        _historyRetryDelay = 0;
    }
    cloudInitialized = false;
}

// The local audit cache lives in the browser, and getAuditLog() merges it into
// whatever the signed-in user sees. On a shared device that meant the next
// person read the previous person's unsynced rows, rendered under the previous
// person's name and indistinguishable from real ones. Anything belonging to
// somebody else is dropped as soon as we know who is signing in; the user's
// own rows survive a sign-out and come back.
function pruneForeignLocalAudit(uid) {
    try {
        const log = JSON.parse(localStorage.getItem(AUDIT_LOG_KEY) || '[]');
        const mine = log.filter(e => e && e.actorUid === uid);
        if (mine.length !== log.length) {
            localStorage.setItem(AUDIT_LOG_KEY, JSON.stringify(mine));
            console.log(`[audit] dropped ${log.length - mine.length} cached entries from another account`);
        }
    } catch (e) { /* ignore */ }
}

// ---- Sign-in panel: water ripples that follow the pointer (v176) ----
// A small height-field wave on a low-resolution canvas behind the logo: each
// pointer move drops a ripple, the waves spread, reflect and fade. It only
// runs while waves are moving, never while the panel is hidden, and not at
// all for people who asked their system for reduced motion.
// A few sugarcane stalks along the bottom of the panel: jointed stems and
// long arching leaves, drawn in light teal so they stay in the background.
const _caneStalk = (x, h, lean) => {
    const top = 420 - h;
    let nodes = '';
    for (let y = 410; y > top + 20; y -= 42) nodes += `<path d="M${x - 7} ${y}h14" />`;
    return `<g transform="rotate(${lean} ${x} 420)">
        <rect x="${x - 6}" y="${top}" width="12" height="${h}" rx="6" class="cane-stem"/>
        <g class="cane-node">${nodes}</g>
        <path class="cane-leaf" d="M${x} ${top + 30} C ${x - 40} ${top - 10}, ${x - 90} ${top + 10}, ${x - 120} ${top + 70}"/>
        <path class="cane-leaf" d="M${x} ${top + 20} C ${x + 40} ${top - 30}, ${x + 95} ${top - 5}, ${x + 125} ${top + 55}"/>
        <path class="cane-leaf" d="M${x} ${top + 90} C ${x - 30} ${top + 50}, ${x - 70} ${top + 70}, ${x - 95} ${top + 125}"/>
        <path class="cane-leaf" d="M${x} ${top + 140} C ${x + 35} ${top + 100}, ${x + 80} ${top + 120}, ${x + 100} ${top + 175}"/>
        <path class="cane-leaf" d="M${x} ${top + 4} C ${x - 6} ${top - 40}, ${x + 4} ${top - 70}, ${x + 14} ${top - 95}"/>
    </g>`;
};
const AUTH_CANE_SVG = `<svg class="auth-cane" viewBox="0 0 520 420" preserveAspectRatio="xMidYMax meet" aria-hidden="true" focusable="false">
    ${_caneStalk(70, 250, -6)}${_caneStalk(150, 330, -2)}${_caneStalk(235, 280, 3)}
    ${_caneStalk(330, 360, -3)}${_caneStalk(420, 300, 4)}${_caneStalk(490, 230, 7)}
</svg>`;

const _rippleState = new WeakMap();
function initAuthRipples() {
    // The cane grows in the light area around the sign-in card.
    document.querySelectorAll('.auth-main').forEach(area => {
        if (!area.querySelector('.auth-cane')) area.insertAdjacentHTML('afterbegin', AUTH_CANE_SVG);
    });
    if (window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    document.querySelectorAll('.auth-brand').forEach(panel => {
        if (_rippleState.has(panel)) return;
        const canvas = document.createElement('canvas');
        canvas.className = 'auth-ripples';
        canvas.setAttribute('aria-hidden', 'true');
        panel.prepend(canvas);
        const ctx = canvas.getContext('2d');
        if (!ctx) return;
        const SCALE = 4;              // one simulation cell per 4×4 CSS pixels
        const st = { w: 0, h: 0, a: null, b: null, img: null, running: false, quiet: 0 };
        _rippleState.set(panel, st);
        const resize = () => {
            const r = panel.getBoundingClientRect();
            const w = Math.max(2, Math.round(r.width / SCALE)), h = Math.max(2, Math.round(r.height / SCALE));
            if (w === st.w && h === st.h) return;
            st.w = w; st.h = h;
            canvas.width = w; canvas.height = h;
            st.a = new Float32Array(w * h); st.b = new Float32Array(w * h);
            st.img = ctx.createImageData(w, h);
        };
        const drop = (cx, cy, strength) => {
            const r = panel.getBoundingClientRect();
            const x = Math.round((cx - r.left) / SCALE), y = Math.round((cy - r.top) / SCALE);
            for (let dy = -2; dy <= 2; dy++) for (let dx = -2; dx <= 2; dx++) {
                const xx = x + dx, yy = y + dy;
                if (xx < 1 || yy < 1 || xx >= st.w - 1 || yy >= st.h - 1) continue;
                if (dx * dx + dy * dy <= 4) st.a[yy * st.w + xx] += strength;
            }
            st.quiet = 0;
            if (!st.running) { st.running = true; requestAnimationFrame(step); }
        };
        const step = () => {
            if (!panel.offsetParent && getComputedStyle(panel).position !== 'fixed') { st.running = false; return; }
            const { w, h } = st;
            let a = st.a, b = st.b, energy = 0;
            for (let y = 1; y < h - 1; y++) {
                for (let x = 1; x < w - 1; x++) {
                    const i = y * w + x;
                    const v = ((a[i - 1] + a[i + 1] + a[i - w] + a[i + w]) / 2 - b[i]) * 0.96;
                    b[i] = v;
                    energy += v < 0 ? -v : v;
                }
            }
            st.a = b; st.b = a; a = st.a;
            // Light from the upper left: slopes facing it brighten, the rest shade.
            const d = st.img.data;
            for (let y = 0; y < h; y++) {
                for (let x = 0; x < w; x++) {
                    const i = y * w + x;
                    const sx = x > 0 && x < w - 1 ? a[i - 1] - a[i + 1] : 0;
                    const sy = y > 0 && y < h - 1 ? a[i - w] - a[i + w] : 0;
                    const s = (sx + sy) * 2;
                    const o = i * 4;
                    if (s >= 0) { d[o] = 255; d[o + 1] = 255; d[o + 2] = 255; d[o + 3] = Math.min(28, s); }
                    else { d[o] = 8; d[o + 1] = 60; d[o + 2] = 56; d[o + 3] = Math.min(18, -s); }
                }
            }
            ctx.putImageData(st.img, 0, 0);
            floatContent();
            // Calm once the average movement per cell is too small to see.
            st.quiet = energy < w * h * 0.01 ? st.quiet + 1 : 0;
            if (st.quiet > 30) {
                st.running = false; ctx.clearRect(0, 0, w, h); st.a.fill(0); st.b.fill(0);
                bend(false);
                return;
            }
            requestAnimationFrame(step);
        };
        // The logo and the name sit under the water: while it moves they are
        // drawn into a canvas and bent by the slope of the surface (the real
        // elements fade out meanwhile, and come back sharp once it is calm).
        const floaters = [...panel.children].filter(el => el !== canvas && !el.classList.contains('auth-cane'));
        const refr = document.createElement('canvas');
        refr.className = 'auth-refract';
        refr.setAttribute('aria-hidden', 'true');
        panel.appendChild(refr);
        const rctx = refr.getContext('2d');
        const rs = { box: null, src: null, out: null };
        // Paint the logo tile and the text as they stand into a texture.
        const snapshot = () => {
            const pr = panel.getBoundingClientRect();
            let l = Infinity, t = Infinity, r = -Infinity, btm = -Infinity;
            floaters.forEach(el => { const b = el.getBoundingClientRect(); l = Math.min(l, b.left); t = Math.min(t, b.top); r = Math.max(r, b.right); btm = Math.max(btm, b.bottom); });
            if (!isFinite(l)) return false;
            const PAD = 24;
            const box = { x: Math.floor(l - pr.left - PAD), y: Math.floor(t - pr.top - PAD), w: Math.ceil(r - l + PAD * 2), h: Math.ceil(btm - t + PAD * 2) };
            const tex = document.createElement('canvas');
            tex.width = box.w; tex.height = box.h;
            const tc = tex.getContext('2d');
            const ox = pr.left + box.x, oy = pr.top + box.y;
            panel.querySelectorAll('.auth-brand__logo').forEach(tile => {
                const b = tile.getBoundingClientRect(), cs = getComputedStyle(tile);
                tc.fillStyle = cs.backgroundColor || '#fff';
                const rad = parseFloat(cs.borderTopLeftRadius) || 0;
                tc.beginPath();
                if (tc.roundRect) tc.roundRect(b.left - ox, b.top - oy, b.width, b.height, rad); else tc.rect(b.left - ox, b.top - oy, b.width, b.height);
                tc.fill();
                tile.querySelectorAll('img').forEach(img => {
                    const ib = img.getBoundingClientRect();
                    if (img.complete && img.naturalWidth) tc.drawImage(img, ib.left - ox, ib.top - oy, ib.width, ib.height);
                });
            });
            // Every text run where the browser laid it out, in its own font.
            floaters.forEach(el => {
                const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
                let n;
                while ((n = walker.nextNode())) {
                    const txt = n.textContent.trim();
                    if (!txt) continue;
                    const range = document.createRange(); range.selectNodeContents(n);
                    const rect = range.getBoundingClientRect();
                    const cs = getComputedStyle(n.parentElement);
                    tc.font = `${cs.fontWeight} ${cs.fontSize} ${cs.fontFamily}`;
                    tc.fillStyle = cs.color;
                    tc.textBaseline = 'middle';
                    tc.fillText(txt, rect.left - ox + (rect.width - tc.measureText(txt).width) / 2, rect.top - oy + rect.height / 2);
                }
            });
            refr.width = box.w; refr.height = box.h;
            refr.style.left = box.x + 'px'; refr.style.top = box.y + 'px';
            refr.style.width = box.w + 'px'; refr.style.height = box.h + 'px';
            rs.box = box;
            try { rs.src = tc.getImageData(0, 0, box.w, box.h); } catch (_) { rs.src = null; return false; }
            rs.out = rctx.createImageData(box.w, box.h);
            return true;
        };
        let bent = false;
        const bend = (on) => {
            if (on === bent) return;
            if (on && !snapshot()) return;
            bent = on;
            floaters.forEach(el => { el.style.opacity = on ? '0' : ''; });
            refr.style.display = on ? 'block' : 'none';
        };
        const floatContent = () => {
            bend(true);
            if (!bent || !rs.src) return;
            const { box, src, out } = rs;
            const { w, a } = st;
            const S = src.data, D = out.data, bw = box.w, bh = box.h;
            const K = 1.6, MAX = 16, H = st.h;
            // Slope per cell once, then smoothly between cells per pixel.
            if (!rs.gx || rs.gx.length !== w * H) { rs.gx = new Float32Array(w * H); rs.gy = new Float32Array(w * H); }
            const GX = rs.gx, GY = rs.gy;
            for (let y = 1; y < H - 1; y++) for (let x = 1; x < w - 1; x++) {
                const i = y * w + x;
                GX[i] = a[i - 1] - a[i + 1]; GY[i] = a[i - w] - a[i + w];
            }
            for (let y = 0; y < bh; y++) {
                const fy = (box.y + y) / SCALE;
                const y0 = fy < 1 ? 1 : fy > H - 3 ? H - 3 : fy | 0, ty = Math.min(1, Math.max(0, fy - y0));
                for (let x = 0; x < bw; x++) {
                    const fx = (box.x + x) / SCALE;
                    const x0 = fx < 1 ? 1 : fx > w - 3 ? w - 3 : fx | 0, tx = Math.min(1, Math.max(0, fx - x0));
                    const i = y0 * w + x0;
                    const gxa = GX[i] + (GX[i + 1] - GX[i]) * tx, gxb = GX[i + w] + (GX[i + w + 1] - GX[i + w]) * tx;
                    const gya = GY[i] + (GY[i + 1] - GY[i]) * tx, gyb = GY[i + w] + (GY[i + w + 1] - GY[i + w]) * tx;
                    let dx = (gxa + (gxb - gxa) * ty) * K, dy = (gya + (gyb - gya) * ty) * K;
                    dx = dx > MAX ? MAX : dx < -MAX ? -MAX : dx;
                    dy = dy > MAX ? MAX : dy < -MAX ? -MAX : dy;
                    const sx = Math.round(x + dx), sy = Math.round(y + dy);
                    const o = (y * bw + x) * 4;
                    if (sx < 0 || sy < 0 || sx >= bw || sy >= bh) { D[o + 3] = 0; continue; }
                    const q = (sy * bw + sx) * 4;
                    D[o] = S[q]; D[o + 1] = S[q + 1]; D[o + 2] = S[q + 2]; D[o + 3] = S[q + 3];
                }
            }
            rctx.putImageData(out, 0, 0);
        };
        resize();
        if (window.ResizeObserver) new ResizeObserver(resize).observe(panel);
        let last = 0;
        panel.addEventListener('pointermove', e => {
            const now = performance.now();
            if (now - last < 16) return;
            last = now;
            drop(e.clientX, e.clientY, 22);
        }, { passive: true });
        panel.addEventListener('pointerdown', e => drop(e.clientX, e.clientY, 70), { passive: true });
    });
}

function showAuthGate(tab) {
    initAuthRipples();
    releaseAuthBusy();
    document.getElementById('authGate').style.display = 'flex';
    document.getElementById('pendingGate').style.display = 'none';
    document.body.classList.add('auth-blocked');
    if (tab) switchAuthTab(tab);
}

function showPendingGate(email) {
    initAuthRipples();
    releaseAuthBusy();
    document.getElementById('authGate').style.display = 'none';
    const el = document.getElementById('pendingGate');
    el.style.display = 'flex';
    document.body.classList.add('auth-blocked');
    const emailEl = document.getElementById('pendingEmail');
    if (emailEl) emailEl.textContent = email || '';
}

function hideAuthGates() {
    releaseAuthBusy();
    // A "taking longer than usual" note from a sign-in that did get through.
    showAuthError('signInError', '');
    showAuthError('signUpError', '');
    document.getElementById('authGate').style.display = 'none';
    document.getElementById('pendingGate').style.display = 'none';
    document.body.classList.remove('auth-blocked');
}

function switchAuthTab(tab) {
    const isSignIn = tab === 'signin';
    const card = document.querySelector('#authGate .auth-card');
    const wasSignIn = document.getElementById('signInForm').style.display !== 'none';
    const animate = card && wasSignIn !== isSignIn && card.offsetParent
        && !(window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches);
    const fromH = animate ? card.getBoundingClientRect().height : 0;
    const tabs = document.querySelector('#authGate .auth-tabs');
    if (tabs) tabs.dataset.on = isSignIn ? 'signin' : 'signup';
    [['authTabSignIn', isSignIn], ['authTabSignUp', !isSignIn]].forEach(([id, on]) => {
        const b = document.getElementById(id);
        b.classList.toggle('active', on);
        b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    const title = document.getElementById('authTitle');
    if (title) title.textContent = isSignIn ? 'Sign in' : 'Create account';
    const sub = document.getElementById('authSub');
    if (sub) sub.textContent = isSignIn ? 'Use the email your account was created with.' : 'Use your work email. The owner approves new accounts.';
    document.getElementById('signInForm').style.display = isSignIn ? '' : 'none';
    document.getElementById('signUpForm').style.display = isSignIn ? 'none' : '';
    showAuthError('signInError', '');
    showAuthError('signUpError', '');
    // Smooth switch: the card eases to its new height while the new form and
    // heading fade in from the side the tab moved to.
    if (animate && card.animate) {
        const toH = card.getBoundingClientRect().height;
        if (Math.abs(toH - fromH) > 1) card.animate([{ height: fromH + 'px' }, { height: toH + 'px' }],
            { duration: 240, easing: 'cubic-bezier(.2,.7,.2,1)' });
        const dx = isSignIn ? -10 : 10;
        const form = document.getElementById(isSignIn ? 'signInForm' : 'signUpForm');
        // Starts partly visible, so no frame of the card is ever empty.
        if (form) form.animate(
            [{ opacity: 0.35, transform: `translateX(${dx}px)` }, { opacity: 1, transform: 'none' }],
            { duration: 220, easing: 'cubic-bezier(.2,.7,.2,1)' });
    }
}

function showAuthError(id, msg) {
    const el = document.getElementById(id);
    if (!el) return;
    el.textContent = msg || '';
    el.style.display = msg ? 'block' : 'none';
}

function friendlyAuthError(err) {
    const code = (err && err.code) || '';
    const map = {
        'auth/invalid-email': 'That email address is not valid.',
        'auth/user-not-found': 'No account found for that email.',
        'auth/wrong-password': 'Incorrect password.',
        'auth/invalid-credential': 'Email or password is incorrect.',
        'auth/email-already-in-use': 'An account with that email already exists.',
        'auth/weak-password': 'Password is too weak (min 6 characters).',
        'auth/network-request-failed': 'Network error — could not reach the sign-in server. If this only happens on one Wi-Fi, its firewall may be blocking *.googleapis.com — try another network.',
        // 2.51.10: App Check enforced, and this network blocks reCAPTCHA (www.google.com/recaptcha).
        'auth/firebase-app-check-token-is-invalid': 'This network blocks the security check (reCAPTCHA at www.google.com) that sign-in needs. Try another network, or ask the owner.',
        'auth/too-many-requests': 'Too many failed attempts — this account is locked for a while. Wait 15–30 minutes, or use "Forgot password?" to reset it.',
        'auth/user-disabled': 'This account has been disabled. Ask the owner to enable it.',
        'auth/missing-password': 'Enter your password.',
        'auth/invalid-login-credentials': 'Email or password is incorrect.'
    };
    return map[code] || (err && err.message) || 'Authentication failed.';
}

// "The password is right but it won't let me in" is nearly always the text
// in the box not being what the person thinks: a capital letter the phone
// added, a space a keyboard or password manager appended, Caps Lock. Say
// which, instead of only "incorrect".
function signInHint(email, password) {
    const tips = [];
    if (/^\s|\s$/.test(password)) tips.push('your password starts or ends with a space');
    if (/^[A-Z][^A-Z]*$/.test(password)) tips.push('only the first letter is a capital — the phone may have added it');
    if (password && password === password.toUpperCase() && /[A-Z]/.test(password) && !/[a-z]/.test(password)) tips.push('it is all capitals — is Caps Lock on?');
    if (email !== email.toLowerCase()) tips.push('the email has capital letters (that is fine, but check the spelling)');
    return tips.length ? ` Check: ${tips.join('; ')}. Tap "Show" to see what you typed.` : ' Tap "Show" to see what you typed, or use "Forgot password?".';
}

function togglePasswordVisibility(inputId, btn) {
    const el = document.getElementById(inputId);
    if (!el) return;
    const show = el.type === 'password';
    el.type = show ? 'text' : 'password';
    if (btn) {
        btn.setAttribute('aria-pressed', show ? 'true' : 'false');
        btn.setAttribute('aria-label', show ? 'Hide password' : 'Show password');
        btn.textContent = show ? 'Hide' : 'Show';
    }
}

async function handleForgotPassword() {
    showAuthError('signInError', '');
    const email = (document.getElementById('signInEmail').value || '').trim();
    if (!email) { showAuthError('signInError', 'Type your email above first, then tap "Forgot password?".'); document.getElementById('signInEmail').focus(); return; }
    if (!window.cloud?.sendPasswordReset) { showAuthError('signInError', STALE_CLIENT_MSG); return; }
    try {
        showLoading(true);
        await window.cloud.sendPasswordReset(email);
        showAuthNotice(`If an account exists for ${email}, a password-reset link has been sent. Check the inbox and the spam folder.`);
    } catch (err) {
        // Not revealing whether an address has an account: only real
        // problems (bad address, network, rate limit) are reported.
        if (err && (err.code === 'auth/user-not-found' || err.code === 'auth/invalid-credential')) {
            showAuthNotice(`If an account exists for ${email}, a password-reset link has been sent. Check the inbox and the spam folder.`);
        } else {
            showAuthError('signInError', friendlyAuthError(err));
        }
    } finally {
        showLoading(false);
    }
}

function showAuthNotice(msg) {
    const el = document.getElementById('signInNotice');
    if (!el) return;
    el.textContent = msg || '';
    el.style.display = msg ? '' : 'none';
}

// ---- Daily session expiry (re-login required after 24h) ----
const SESSION_MAX_MS = 24 * 60 * 60 * 1000; // 24 hours
const SESSION_START_KEY = 'tractorSessionStart';
let _sessionTimer = null;

function startSessionClock() {
    localStorage.setItem(SESSION_START_KEY, String(Date.now()));
}

// ============================================================
// ONE ACTIVE SESSION PER ACCOUNT
// ------------------------------------------------------------
// The newest sign-in wins: it writes its own id into the account document,
// and every other device — which is watching that document — sees an id that
// is not its own and signs itself out. Newest-wins rather than first-wins on
// purpose: a tab closed without signing out, or a lost phone, would otherwise
// hold the account hostage until the session aged out.
//
// The id lives in localStorage, which is shared between tabs of the same
// browser, so several tabs on one device count as one session and do not
// fight each other.
//
// This is enforced by the app, not by the database: it stops an account being
// shared across two phones, but it is not a defence against someone editing
// the client. Hard enforcement would need a server.
// ============================================================

const SESSION_ID_KEY = 'tractorSessionId';
let _mySessionId = '';
let _userDocUnsub = null;
let _sessionTakenOver = false;
let _explicitSignIn = false;   // set by the sign-in / sign-up forms
// The session id the server still holds after this device's claim was
// refused. Not a takeover: it was there before this sign-in.
let _claimRefusedId = null;

function mySessionId() {
    if (_mySessionId) return _mySessionId;
    let id = '';
    try { id = localStorage.getItem(SESSION_ID_KEY) || ''; } catch (e) { /* private mode */ }
    if (!id) {
        id = 's_' + Date.now() + '_' + Math.random().toString(36).slice(2, 10);
        try { localStorage.setItem(SESSION_ID_KEY, id); } catch (e) { /* ignore */ }
    }
    _mySessionId = id;
    return id;
}

// Coarse, human-readable label so the audit trail says something useful.
// Deliberately not a fingerprint.
function deviceLabel() {
    const ua = navigator.userAgent || '';
    const os = /Android/i.test(ua) ? 'Android'
        : /iPhone|iPad|iPod/i.test(ua) ? 'iOS'
        : /Windows/i.test(ua) ? 'Windows'
        : /Mac OS X/i.test(ua) ? 'macOS'
        : /Linux/i.test(ua) ? 'Linux' : 'Perangkat lain';
    const browser = /Edg\//.test(ua) ? 'Edge'
        : /OPR\//.test(ua) ? 'Opera'
        : /Chrome\//.test(ua) ? 'Chrome'
        : /Safari\//.test(ua) ? 'Safari'
        : /Firefox\//.test(ua) ? 'Firefox' : 'Browser';
    return `${browser} · ${os}`;
}

// `held` is the session the account document held when this sign-in began.
async function claimActiveSession(uid, held) {
    if (!window.cloud?.claimSession) return;
    _claimRefusedId = null;
    try {
        await window.cloud.claimSession(uid, {
            id: mySessionId(),
            startedAt: Date.now(),
            device: deviceLabel()
        });
    } catch (e) {
        // Sign-in still works; the single-session rule just is not enforced
        // for this device.
        console.warn('[session] could not claim session:', e && e.code);
        if (e && e.code === 'permission-denied') {
            // The refused write is rolled back in the cache, so the watcher
            // is about to see the old id again. Without this it read that as
            // a takeover and signed out a sign-in that had just succeeded.
            // Set before the watcher hears of it: Firestore settles the write
            // promise ahead of the listener events for the same rollback.
            if (currentUser && currentUser.uid === uid) _claimRefusedId = (held && held.id) || null;
            showToast(claimRefusedMessage(held), 'warning');
        }
    }
}

// Blame the published rules only when nothing shows they ever accepted a
// claim. A live (not revoked) session id on the account was written by one of
// its own sign-ins, so the rules took that claim — re-publishing them would
// change nothing, and telling someone to would send them looking in the wrong
// place.
function claimRefusedMessage(held) {
    const claimedBefore = !!(held && held.id && !String(held.id).startsWith('revoked_'));
    if (claimedBefore) return 'This device could not take over the session for this account — another device may still be signed in';
    return isOwner()
        ? 'Single-session rule is not active yet — re-publish firestore.rules'
        : 'Single-session rule is not active yet — ask the Super Admin to re-publish firestore.rules';
}

// Watch this user's own document: session takeovers, plus role and access
// changes, now reach them without a reload.
function watchOwnUserDoc(uid) {
    if (_userDocUnsub || !window.cloud?.subscribeUserDoc) return;
    _userDocUnsub = window.cloud.subscribeUserDoc(uid, doc => {
        if (_sessionTakenOver) return;
        // The account was removed or rejected while this device had it open:
        // stop showing the data it already loaded.
        if (!doc) { handleSessionTakenOver({ id: 'revoked_deleted' }); return; }

        const active = doc.activeSession;
        if (active && active.id && active.id !== mySessionId() && active.id !== _claimRefusedId) {
            handleSessionTakenOver(active);
            return;
        }

        // Role/status/access changed under us — apply it live.
        const before = currentUserDoc || {};
        currentUserDoc = doc;
        if (doc.status !== 'active') {
            showPendingGate(doc.email || '');
            return;
        }
        if (JSON.stringify(before.access) !== JSON.stringify(doc.access) || before.role !== doc.role) {
            applyRoleGating();
            renderUserPill();
            if (isUnitScoped()) protectDeviceForScope(uid);
            // Which collections this account may read changed: subscribe again.
            if (cloudInitialized) { tearDownCloudSync({ sameUser: true }); cloudInitialized = false; maybeInitCloudSync(); }
            // The teardown dropped the history stream an open History needs.
            const hm = document.getElementById('historyModal');
            if (hm && hm.classList.contains('open') && hasAccess('history', 'view')) startHistorySubscription();
            showToast('Your access rights were updated by an admin', 'info');
        }
    }, err => console.warn('[session] user doc watch failed:', err && err.code));
}

function stopWatchingOwnUserDoc() {
    if (_userDocUnsub) { try { _userDocUnsub(); } catch (_) {} _userDocUnsub = null; }
    _claimRefusedId = null;
}

async function handleSessionTakenOver(active) {
    if (_sessionTakenOver) return;
    _sessionTakenOver = true;
    stopWatchingOwnUserDoc();
    tearDownCloudSync();
    clearSessionClock();

    const revoked = String(active.id || '').startsWith('revoked_');
    const where = active.device ? ` (${active.device})` : '';
    const msg = revoked
        ? 'Your session was ended by an admin. Please sign in again.'
        : `You were signed out because this account was opened on another device${where}.`;

    try { await window.cloud.signOutUser(); } catch (e) { /* gate still shows below */ }
    currentUser = null;
    currentUserDoc = null;
    applyScopeChange();
    showAuthGate('signin');
    showAuthError('signInError', msg);
    // Cleared so the next sign-in on this device is not treated as a takeover.
    _sessionTakenOver = false;
}

function clearSessionClock() {
    localStorage.removeItem(SESSION_START_KEY);
    if (_sessionTimer) { clearTimeout(_sessionTimer); _sessionTimer = null; }
    if (_sessionWarnTimer) { clearTimeout(_sessionWarnTimer); _sessionWarnTimer = null; }
    if (_expiryWatch) { clearInterval(_expiryWatch); _expiryWatch = null; }
    _expiryDue = false;
    _sessionWarnSnoozed = false;
    hideSessionBanner();
}

// ---- Warning before, and no sign-out in the middle of something ----
// The day's session used to end without a word, at whatever hour yesterday's
// sign-in had been — often first thing in the field. On return from the
// camera app the sign-in screen covered a half-filled inspection, and with
// no signal there was no signing in again: the offline queue built for that
// place could not be used. Now there is a warning half an hour ahead, and an
// ended session waits for the open form to be closed and for a signal.
const SESSION_WARN_MS = 30 * 60 * 1000;
let _sessionWarnTimer = null;
let _expiryWatch = null;
let _expiryDue = false;

function _sessionEndsAt() {
    const start = parseInt(localStorage.getItem(SESSION_START_KEY), 10);
    return start && !isNaN(start) ? start + SESSION_MAX_MS : 0;
}

let _sessionWarnSnoozed = false;   // "Later" on the early warning

function showSessionBanner(kind) {
    if (kind === 'soon' && _sessionWarnSnoozed) return;
    let bar = document.getElementById('sessionBanner');
    if (!bar) {
        bar = document.createElement('div');
        bar.id = 'sessionBanner';
        bar.className = 'session-banner';
        bar.setAttribute('role', 'status');
        document.body.appendChild(bar);
    }
    const end = _sessionEndsAt();
    const hhmm = end ? new Date(end).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' }) : '';
    const text = kind === 'ended'
        ? (navigator.onLine
            ? 'Your daily session has ended. Save or close what you are working on — you will then be asked to sign in again.'
            : 'Your daily session has ended. Keep working — you will be asked to sign in again once you have signal and have closed the open form.')
        : `Your daily session ends at ${hhmm}. Sign in again now while you have signal, so it does not end in the field.`;
    bar.dataset.kind = kind;
    bar.innerHTML = `<i class="fas fa-clock"></i><span>${escapeHtml(text)}</span>`
        + '<button type="button" class="btn btn-primary btn-sm" onclick="renewSessionNow()">Sign in again</button>'
        + (kind === 'soon' ? '<button type="button" class="btn btn-secondary btn-sm" onclick="snoozeSessionBanner()">Later</button>' : '');
}
function snoozeSessionBanner() { _sessionWarnSnoozed = true; hideSessionBanner(); }
function hideSessionBanner() {
    const bar = document.getElementById('sessionBanner');
    if (bar) bar.remove();
}

// "Sign in again" from the banner: a fresh sign-in starts a fresh 24h day.
async function renewSessionNow() {
    if (!navigator.onLine) { showToast('No signal — signing in needs a connection. Try again when you have signal.', 'warning'); return; }
    if (userIsBusy() && !confirm('A form is still open. Sign out now to sign in again? Anything not saved yet will be lost.')) return;
    const email = (currentUser && currentUser.email) || '';
    try { await window.cloud.signOutUser(); } catch (_) {}
    const el = document.getElementById('signInEmail');
    if (el && email) el.value = email;
}

// The 24 hours are up: sign out now, or as soon as nothing is open and there
// is a signal to sign back in with. Returns true when it had to wait.
function requestExpiry() {
    if (!userIsBusy() && navigator.onLine) { expireSession(); return false; }
    _expiryDue = true;
    showSessionBanner('ended');
    if (!_expiryWatch) {
        _expiryWatch = setInterval(() => {
            if (_expiryDue && !userIsBusy() && navigator.onLine) {
                clearInterval(_expiryWatch); _expiryWatch = null;
                expireSession();
            }
        }, 5000);
    }
    return true;
}

let _expiring = false;

async function expireSession() {
    if (_expiring) return;
    _expiring = true;
    _expiryDue = false;
    hideSessionBanner();
    if (_sessionTimer) { clearTimeout(_sessionTimer); _sessionTimer = null; }
    showToast('Daily session ended — please sign in again', 'warning');
    try {
        await window.cloud.signOutUser();
        // onAuthChange(null) clears the clock; do it here too in case it
        // doesn't fire (e.g. no listener yet).
        clearSessionClock();
    } catch (_) {
        // Offline: the sign-out call failed. Do NOT clear the start timestamp
        // — that would grandfather a brand-new 24h window on the next check
        // and let an expired session run indefinitely. Lock the UI now and
        // leave the expired stamp in place so the next check expires again.
        currentUser = null;
        currentUserDoc = null;
        applyScopeChange();
        tearDownCloudSync();
        showAuthGate('signin');
    }
    _expiring = false;
}

// Returns true while the session is valid; logs out and returns false if the
// 24-hour window has passed. Also arms a timer to auto-logout when it does.
function checkDailySession() {
    let start = parseInt(localStorage.getItem(SESSION_START_KEY), 10);
    if (!start || isNaN(start)) {
        // Grandfather an already-persisted login: start counting from now.
        start = Date.now();
        localStorage.setItem(SESSION_START_KEY, String(start));
    }
    const elapsed = Date.now() - start;
    // Ended: out now, or — mid-form or with no signal — once that is over.
    if (elapsed >= SESSION_MAX_MS) return requestExpiry();
    if (_sessionTimer) clearTimeout(_sessionTimer);
    _sessionTimer = setTimeout(requestExpiry, SESSION_MAX_MS - elapsed);
    if (_sessionWarnTimer) clearTimeout(_sessionWarnTimer);
    const left = SESSION_MAX_MS - elapsed;
    if (left <= SESSION_WARN_MS) showSessionBanner('soon');
    else { hideSessionBanner(); _sessionWarnTimer = setTimeout(() => showSessionBanner('soon'), left - SESSION_WARN_MS); }
    return true;
}

// A sleeping device or a discarded background tab delays setTimeout by however
// long it was out, so the timer alone can leave an expired session running.
// Re-check the wall clock whenever the tab comes back to the foreground.
function watchSessionOnResume() {
    const recheck = () => { if (currentUser) checkDailySession(); };
    document.addEventListener('visibilitychange', () => { if (!document.hidden) recheck(); });
    window.addEventListener('focus', recheck);
}
watchSessionOnResume();

async function handleSignIn(event) {
    event.preventDefault();
    showAuthError('signInError', '');
    showAuthNotice('');
    const email = document.getElementById('signInEmail').value.trim();
    const password = document.getElementById('signInPassword').value;
    try {
        setAuthBusy('signInForm', 'Signing in…', 'Signing you in', 'Taking longer than usual — please keep this page open.');
        signinTraceStart();
        _explicitSignIn = true;
        // A fresh 24h window BEFORE signing in: Firebase calls the auth
        // listener before signIn() resolves, and the listener checks the
        // window. A stamp left over from an expired session (an offline
        // expiry keeps it on purpose) signed the person straight back out
        // with "Daily session ended", whatever password they typed.
        startSessionClock();
        await window.cloud.signIn(email, password);
        signinMark('auth');
        startSessionClock(); // fresh 24h window
        // onAuthChange will take over from here.
    } catch (err) {
        _explicitSignIn = false;
        clearSessionClock();
        const code = err && err.code;
        signinTraceEnd(`auth-error ${code || 'unknown'}`);
        const wrong = code === 'auth/invalid-credential' || code === 'auth/wrong-password' || code === 'auth/invalid-login-credentials';
        releaseAuthBusy();
        showAuthError('signInError', friendlyAuthError(err) + (wrong ? signInHint(email, password) : ''));
    }
}

async function handleSignUp(event) {
    event.preventDefault();
    showAuthError('signUpError', '');
    const name = document.getElementById('signUpName').value.trim();
    const email = document.getElementById('signUpEmail').value.trim();
    const password = document.getElementById('signUpPassword').value;
    try {
        setAuthBusy('signUpForm', 'Creating account…', 'Creating your account', 'Taking longer than usual — please keep this page open.');
        _explicitSignIn = true;
        const user = await window.cloud.signUp(email, password, name);
        startSessionClock(); // fresh 24h window
        // Eagerly create the user doc so the owner sees them in the pending list.
        await window.cloud.createUserDoc(user, name);
        // onAuthChange will pick up the new user and route to pending/app.
    } catch (err) {
        releaseAuthBusy();
        showAuthError('signUpError', friendlyAuthError(err));
    }
}

async function handleSignOut() {
    // Firestore holds a signed-out account's queued writes until that same
    // account signs in here again — they are not lost, but they do not move.
    const ins = inspections.filter(r => insQueuedIds.has(r.id)).length;
    const parts = queuedSummary(ins);
    if (parts.length && !confirm(`Not sent yet: ${parts.join(', ')}.\n\nIf you sign out now they stay on this device and are only sent after YOU sign in again here — not when someone else signs in. Sign out anyway?`)) return;
    try {
        await window.cloud.signOutUser();
    } catch (e) { /* ignore */ }
}

// For a shared computer. The app keeps units, damage records, implements,
// licences and the change log in this browser for offline use — readable by
// the next person with the browser's developer tools whatever their access.
// This removes them (and the offline database) after signing out.
const DEVICE_DATA_KEYS = [STORAGE_KEY, DAMAGE_STORAGE_KEY, IMPLEMENTS_STORAGE_KEY, LICENSE_STORAGE_KEY,
    BACKUP_RING_KEY, AUDIT_LOG_KEY, PENDING_CHANGES_KEY];
async function handleSignOutErase() {
    const ins = inspections.filter(r => insQueuedIds.has(r.id)).length;
    const parts = queuedSummary(ins);
    // 2.45.0: what no list marks goes with the offline database just the same.
    if (_unsent.size) parts.push(`${_unsent.size} save${_unsent.size === 1 ? '' : 's'} in the 'Not sent' list`);
    if (!parts.length) { if (await cloudHasPendingWrites()) parts.push('other changes made offline'); }
    else parts.push('any other change made offline');
    if (!confirm('Sign out and erase this app\'s data on this device?\n\n'
        + 'Use this on a shared computer: the records kept here for offline use are removed, so the next person '
        + 'cannot read them. Files attached to units are kept.'
        + (parts.length ? `\n\nNot sent yet — these will be LOST: ${parts.join(', ')}.` : ''))) return;
    try { await window.cloud.signOutUser(); } catch (e) { /* ignore */ }
    // Other open tabs of the app drop what they hold in memory.
    try { localStorage.setItem(ERASE_BROADCAST_KEY, String(Date.now())); } catch (_) {}
    if (!await eraseDeviceData()) {
        try { sessionStorage.setItem(ERASE_INCOMPLETE_KEY, '1'); } catch (_) {}
    }
    appReload();
}

// 2.45.0: Firestore's own queue, every collection (firebase-init.js).
async function cloudHasPendingWrites() {
    if (!window.cloud || typeof window.cloud.hasPendingWrites !== 'function') return false;
    try { return !!await window.cloud.hasPendingWrites(); } catch (_) { return true; }
}

const ERASE_BROADCAST_KEY = 'tractorEraseBroadcast';
const ERASE_INCOMPLETE_KEY = 'tractorEraseIncomplete';
// The app's offline copies, then Firestore's offline database. true when both
// are gone. The database cannot be cleared while the app is open in another
// tab; Firestore is stopped either way, so the caller reloads the page.
async function eraseDeviceData() {
    DEVICE_DATA_KEYS.forEach(k => { try { localStorage.removeItem(k); } catch (_) {} });
    try { sessionStorage.removeItem(PENDING_CHANGES_KEY); } catch (_) {}
    if (!window.cloud || typeof window.cloud.eraseLocalCache !== 'function') return false;
    try { return !!await window.cloud.eraseLocalCache(); }
    catch (e) { console.warn('[cloud] offline database not erased:', e); return false; }
}

// A limited account must not find the other group's records on its device:
// the offline copies and Firestore's offline database may hold what an
// unlimited session (this account before the limit, or another person) read
// here. The first time a limited account uses this device under its limit,
// both are cleared and the page reloads — unless something is still waiting
// to be sent; then it is left for a later sign-in. Tried once per account and
// limit, so another open tab cannot make it reload over and over.
const DEVICE_SCOPE_KEY = 'tractorDeviceScope';
const DEVICE_SCOPE_TRIED_KEY = 'tractorDeviceScopeTried';
async function protectDeviceForScope(uid) {
    const sc = effectiveUnitScope();
    const want = sc === 'all' ? 'all' : `${uid}:${sc}`;
    let have = null, tried = null;
    try { have = localStorage.getItem(DEVICE_SCOPE_KEY); tried = localStorage.getItem(DEVICE_SCOPE_TRIED_KEY); } catch (_) {}
    if (sc === 'all') {
        try { if (have !== 'all') localStorage.setItem(DEVICE_SCOPE_KEY, 'all'); } catch (_) {}
        return false;
    }
    if (have === want) return false;
    if (tried === want) {
        showToast('Data from another account may still be saved on this device — close the other tabs of this app and use "Sign out & erase this device"', 'warning');
        return false;
    }
    const ins = inspections.filter(r => insQueuedIds.has(r.id)).length;
    if (queuedSummary(ins).length) return false;
    // 2.45.0: the 'Not sent' list lives in memory only — the reload would drop it. Later, once
    // it is resent or discarded (the next access change or app open tries again).
    if (_unsent.size) { showToast('Resend or discard what is in the \'Not sent\' list — this device then clears the data of the old access', 'warning'); return false; }
    // 2.45.0: checked after the lists (a caller may tear them down meanwhile).
    // At sign-in no list has reported yet, and some collections never do.
    if (await cloudHasPendingWrites()) return false;
    try { localStorage.setItem(DEVICE_SCOPE_TRIED_KEY, want); } catch (_) {}
    const done = await eraseDeviceData();
    if (done) { try { localStorage.setItem(DEVICE_SCOPE_KEY, want); } catch (_) {} }
    appReload();
    return true;
}

function renderUserPill() {
    if (!currentUserDoc) return;
    const pill = document.getElementById('userPill');
    if (!pill) return;
    pill.style.display = '';
    const name = currentUserDoc.displayName || currentUserDoc.email || 'User';
    document.getElementById('userPillName').textContent = name;
    const avatar = document.getElementById('userPillAvatar');
    if (avatar) avatar.textContent = (Array.from(name.trim())[0] || '?').toUpperCase();
    const label = currentUserDoc.role !== 'owner' && currentUserDoc.roleName ? currentUserDoc.roleName : roleLabel(currentUserDoc.role);
    document.getElementById('userPillRole').textContent = label;
    pill.dataset.role = currentUserDoc.role;
    document.getElementById('userMenuEmail').textContent = currentUserDoc.email || '';
    document.getElementById('userMenuRoleLabel').textContent = isUnitScoped()
        ? `${label} account · ${unitScopeLabel(effectiveUnitScope())} · ${APP_VERSION}`
        : `${label} account · ${APP_VERSION}`;
}

// The account menu at the foot of the sidebar: account details and both
// sign-out actions. It closes on the next click outside it, or on Escape.
let _userMenuClose = null;
function toggleUserMenu() {
    const menu = document.getElementById('userMenu');
    if (!menu) return;
    const open = !menu.classList.contains('open');
    menu.classList.toggle('open', open);
    if (open) syncPushMenu();
    const btn = document.getElementById('userPillBtn');
    if (btn) btn.setAttribute('aria-expanded', open ? 'true' : 'false');
    if (_userMenuClose) {
        document.removeEventListener('click', _userMenuClose);
        document.removeEventListener('keydown', _userMenuClose);
        _userMenuClose = null;
    }
    if (!open) return;
    const close = e => {
        if (e.type === 'keydown' ? e.key !== 'Escape' : document.getElementById('userPill').contains(e.target)) return;
        toggleUserMenu();
        if (e.type === 'keydown' && btn) btn.focus();
    };
    _userMenuClose = close;
    // Added after this click has finished, or it would close the menu at once.
    setTimeout(() => {
        if (_userMenuClose !== close) return;
        document.addEventListener('click', close);
        document.addEventListener('keydown', close);
    }, 0);
}

function isOwner() {
    return currentUserDoc && currentUserDoc.role === 'owner';
}

// ============================================================
// PER-USER ACCESS (privilege per area)
// ============================================================
// Configurable areas the owner can restrict per user. Users management stays
// owner-only; the Dashboard is always available to any active user.
const ACCESS_AREAS = [
    { key: 'editUnits',    label: 'Unit Database',     levels: ['none', 'view', 'edit'] },
    { key: 'implements',   label: 'Implements',     levels: ['none', 'view', 'edit'] },
    { key: 'damage',       label: 'Damage',      levels: ['none', 'view', 'edit'] },
    { key: 'licenseStock', label: 'License Stock',  levels: ['none', 'view', 'edit'] },
    // The Tim page is three separate permissions, not one. A KHL may need to
    // read the roster and file their own daily report while having no say over
    // the shift schedule, which a single team-wide level cannot express.
    { key: 'teamShift',    label: 'Shift Schedule',   levels: ['none', 'view', 'edit'] },
    // 'own' (v175): files their own reports, sees and changes only those —
    // and only while open; once approved they can only read them.
    { key: 'teamLog',      label: 'Daily Report', levels: ['none', 'own', 'view', 'edit'] },
    { key: 'teamMembers',  label: 'Member List', levels: ['none', 'view', 'edit'] },
    // Separate from teamLog on purpose: a checker should be able to approve a
    // report without being able to rewrite the thing they are checking.
    { key: 'teamLogApprove', label: 'Report Approval', levels: ['none', 'edit'] },
    { key: 'warehouse',    label: 'Warehouse',         levels: ['none', 'view', 'edit'] },
    // 2.9.0: 'own' files purchase requests and follows only their own;
    // 'edit' approves, records the PO and receives the goods.
    { key: 'purchase',     label: 'Purchase Request',  levels: ['none', 'own', 'view', 'edit'] },
    // 2.29.0: projects (with other departments) and jobs outside the Daily
    // Report. 'own' adds its own and changes only those; 'edit' keeps all.
    { key: 'projects',     label: 'Projects & Jobs',   levels: ['none', 'own', 'view', 'edit'] },
    // 2.30.0: every active account files tickets and follows its own; 'view'
    // reads all of them, 'edit' (the OT team) assigns, works and resolves them.
    { key: 'tickets',      label: 'Tickets (handle all)', levels: ['none', 'view', 'edit'] },
    // 2.12.0: everyone active reads the Learning Center; 'edit' adds material.
    { key: 'learning',     label: 'Learning Center (add material)', levels: ['none', 'edit'] },
    // Heavy-equipment checks: the technician who checks and files, and —
    // separately, for the same reason as teamLogApprove — the supervisor who
    // approves or sends a report back.
    { key: 'inspection',        label: 'Heavy Equipment Inspection',  levels: ['none', 'view', 'edit'] },
    // 2.44.0: everyone active opens the 3D models; 'edit' adds and changes them.
    { key: 'models3d',          label: '3D Models (add & edit models)', levels: ['none', 'edit'] },
    { key: 'inspectionApprove', label: 'Inspection Approval', levels: ['none', 'edit'] },
    // Read-only by nature: it shows what other areas already allow, nothing more.
    { key: 'leader',       label: 'Decision Inbox', levels: ['none', 'view'] },
    // 2.31.0: the weekly report (team and manager versions). It shows only
    // what the account can already read in the other areas.
    { key: 'weeklyReport', label: 'Reports', levels: ['none', 'view'] },
    { key: 'history',      label: 'History',        levels: ['none', 'view'] }
];

// Which access areas back each navigable view. A view opens when the user can
// view at least one of them — the Tim page is reachable through any of its
// three areas. Several places used to hardcode this list; keeping the mapping
// in one place stops them drifting apart when an area is added.
const VIEW_AREAS = {
    editUnits:    ['editUnits'],
    implements:   ['implements'],
    damage:       ['damage'],
    licenseStock: ['licenseStock'],
    team:         ['teamShift', 'teamLog', 'teamMembers', 'teamLogApprove'],
    warehouse:    ['warehouse'],
    bast:         ['warehouse'],   // 2.46.0: edit only — see canViewView
    purchase:     ['purchase'],
    projects:     ['projects'],
    inspection:   ['inspection', 'inspectionApprove'],
    leader:       ['leader'],
    weeklyReport: ['weeklyReport']
};
const GATED_VIEWS = Object.keys(VIEW_AREAS);
// Every area that holds data (i.e. everything except the read-only audit log).
// 'leader' is view-only and 'history' is the audit log: neither is a place
// where data is edited, so neither counts towards "can this person edit".
const DATA_AREAS = ACCESS_AREAS
    .filter(a => a.key !== 'history' && a.key !== 'leader' && a.key !== 'weeklyReport')
    .map(a => a.key);
// area key → <body> dataset flag used by the editonly--* CSS rules.
const RO_FLAGS = {
    editUnits: 'roEditunits', implements: 'roImplements', damage: 'roDamage',
    licenseStock: 'roLicense', teamShift: 'roTeamshift', teamLog: 'roTeamlog',
    teamMembers: 'roTeammembers', teamLogApprove: 'roTeamapprove',
    warehouse: 'roWarehouse', inspection: 'roInspection', purchase: 'roPurchase', projects: 'roProjects', tickets: 'roTickets',
    learning: 'roLearning', models3d: 'roModels3d'
};
// 'own' acts as edit for the area's buttons; which records it may touch is
// decided per record (ownTeamOnly / canEditTeamRecord).
const _LVL_RANK = { none: 0, view: 1, own: 2, edit: 2 };

// ---- Roles ----
// 'owner' keeps its internal key: the owner e-mail allowlist and the Firestore
// rules are written against it, so only its label changed to Super Admin.
// Staff / PBT / KHL grant nothing on their own — they are labels, and the owner
// sets every area explicitly in the Akses dialog.
const ROLES = [
    { key: 'owner', label: 'Super Admin' },
    { key: 'staff', label: 'Staff' },
    { key: 'pbt',   label: 'PBT' },
    { key: 'khl',   label: 'KHL' }
];
// Roles from before the four-level model. Still honoured exactly as they were,
// so no existing account silently gains or loses access; the Users table flags
// them so an owner can move each person over deliberately.
const LEGACY_ROLES = [
    { key: 'team',   label: 'Team' },
    { key: 'viewer', label: 'Viewer' }
];
function roleLabel(key) {
    const r = ROLES.concat(LEGACY_ROLES).find(x => x.key === key);
    return r ? r.label : (key || '—');
}
function isLegacyRole(key) {
    return LEGACY_ROLES.some(r => r.key === key);
}

// Level a role grants for an area when the user has no explicit override.
function roleDefaultAccess(role, area) {
    if (role === 'owner') return 'edit';
    // Legacy role: keep the old behaviour untouched.
    if (role === 'team')  return area === 'history' ? 'view' : 'edit';
    // staff / pbt / khl / viewer / pending — nothing until the owner grants it.
    return 'none';
}

// True when the user can open a given view — any one of its areas is enough.
function canViewView(view) {
    if (view === 'bast') return hasAccess('warehouse', 'edit');   // 2.46.0: the owner and Warehouse editors
    return (VIEW_AREAS[view] || []).some(a => hasAccess(a, 'view'));
}

// The level stored for an area (explicit access override → role default),
// before the unit-group limit below. The Access dialog shows this one.
function grantedAccess(area, user = currentUserDoc) {
    if (!user) return 'none';
    if (user.role === 'owner') return 'edit';
    const explicit = user.access && user.access[area];
    return explicit || roleDefaultAccess(user.role, area);
}

// ---- Unit-group limit (v165) ----
// An account can be limited to one unit group. It then sees only that group's
// units and damage records, may not edit units or damage (view only), and the
// areas that belong to the other group close. Stored as access.unitScope;
// absent (or null) = all groups. Anything else — '' or an unknown word —
// fails closed: no units at all, the same reading firestore.rules gives it.
const UNIT_SCOPES = ['all', 'tractor', 'heavy'];
const AREA_GROUP = { implements: 'tractor', licenseStock: 'tractor', inspection: 'heavy', inspectionApprove: 'heavy' };
function effectiveUnitScope(user = currentUserDoc) {
    if (!user || user.role === 'owner') return 'all';
    const a = user.access || {};
    if (!Object.prototype.hasOwnProperty.call(a, 'unitScope') || a.unitScope == null) return 'all';
    return UNIT_SCOPES.includes(a.unitScope) ? a.unitScope : 'none';
}
function isUnitScoped(user = currentUserDoc) { return effectiveUnitScope(user) !== 'all'; }
function unitScopeAllows(g, user = currentUserDoc) {
    const sc = effectiveUnitScope(user);
    return sc === 'all' || sc === g;
}
function unitScopeLabel(sc) {
    return sc === 'tractor' ? `${UNIT_GROUPS.tractor.label} only`
         : sc === 'heavy' ? `${UNIT_GROUPS.heavy.label} only`
         : sc === 'none' ? 'No unit group' : 'All groups';
}

// Effective level of a user for an area: what is granted, narrowed by the
// unit-group limit.
function effectiveAccess(area, user = currentUserDoc) {
    const lv = grantedAccess(area, user);
    if (lv === 'none' || !user || user.role === 'owner') return lv;
    const sc = effectiveUnitScope(user);
    if (sc === 'all') return lv;
    if (AREA_GROUP[area] && AREA_GROUP[area] !== sc) return 'none';
    if ((area === 'editUnits' || area === 'damage') && lv === 'edit') return 'view';
    return lv;
}

// Does the user meet at least `min` access ('view' or 'edit') for an area?
function hasAccess(area, min, user = currentUserDoc) {
    if (user && user.role === 'owner') return true;
    return _LVL_RANK[effectiveAccess(area, user)] >= _LVL_RANK[min];
}

// ---- CSV export/import capability (separate none/export/full privilege) ----
const CSV_LEVELS = ['none', 'export', 'full'];
const _CSV_RANK = { none: 0, export: 1, full: 2 };
// Same shape as roleDefaultAccess: only the legacy 'team' role carries a
// default, the new roles start at none and are granted explicitly.
function roleDefaultCsv(role) { return (role === 'owner' || role === 'team') ? 'full' : 'none'; }
function effectiveCsv(user = currentUserDoc) {
    if (!user) return 'none';
    if (user.role === 'owner') return 'full';
    return (user.access && user.access.csv) || roleDefaultCsv(user.role);
}
// min = 'export' (can export) or 'full' (can import). Shows a toast when denied.
function canCsv(min, notify = true) {
    if (currentUserDoc && currentUserDoc.role === 'owner') return true;
    const ok = _CSV_RANK[effectiveCsv()] >= _CSV_RANK[min];
    if (!ok && notify) {
        showToast(min === 'full'
            ? 'You do not have permission to import CSV'
            : 'You do not have permission to export CSV', 'warning');
    }
    return ok;
}

// True when the user can edit at least one data area — by role OR by an
// explicit per-area grant. A viewer the owner gave 'edit' on one area is an
// editor, so gating must not go by role alone.
function canEditAnyArea() {
    return DATA_AREAS.some(a => hasAccess(a, 'edit'));
}

function applyRoleGating() {
    const owner = isOwner();
    const scopeChanged = applyScopeChange();
    if (scopeChanged) {
        // Whatever is open was drawn for the old limit.
        const prof = document.getElementById('unitProfileModal');
        if (prof && prof.classList.contains('open') && !globalData.some(u => u.id === prof.dataset.unitId)) closeUnitProfile();
        closeGlobalSearch();
        const gs = document.getElementById('globalSearch'); if (gs) gs.value = '';
        const hm = document.getElementById('historyModal');
        if (hm && hm.classList.contains('open')) {
            if (hasAccess('history', 'view')) showHistory(hm.dataset.unitId || undefined); else closeHistory();
        }
        if (document.getElementById('masterListsModal')?.classList.contains('open')) {
            if (masterTabs().length) openMasterLists(); else closeMasterLists();
        }
        editSortState = { key: null, asc: true }; editToolFilter = ''; editMissingFilter = '';
        ['editSearch', 'editStatusFilter', 'editSiteFilter'].forEach(id => { const el = document.getElementById(id); if (el) el.value = ''; });
        populateEditFilters();
    }

    // Owner-only navigation links
    document.querySelectorAll('[data-owner-only]').forEach(el => {
        el.style.display = owner ? '' : 'none';
    });

    applyAccessVisibility();

    // If the user lost access to the current view, send them to the dashboard.
    if ((!owner && (currentView === 'users' || currentView === 'calendar')) ||
        (GATED_VIEWS.includes(currentView) && !canViewView(currentView))) {
        navigateTo('dashboard');
    }

    // Re-render any visible table to refresh its action buttons / editability
    if (currentView === 'editUnits') renderEditTable();
    if (currentView === 'implements') renderImplementsTable();
    if (scopeChanged) {
        updateDamageCount();
        if (currentView === 'dashboard') {
            const empty = document.getElementById('emptyState');
            const content = document.getElementById('dashboardContent');
            if (empty) empty.style.display = globalData.length ? 'none' : '';
            if (content) content.style.display = globalData.length ? 'block' : 'none';
            // A redraw only: the licence downgrade and the daily e-mail run
            // from fresh cloud data (applyCloudUnitsSnapshot), not from here.
            if (globalData.length) { populateFilters(); filteredData = applyFilterLogic(); updateDashboard(filteredData); updateNavGroups(); }
        } else if (currentView === 'damage') {
            renderDamageTable();
        }
        renderUserPill();
        scheduleDecisionRefresh();
    }
    document.dispatchEvent(new CustomEvent('ot:gating'));
}

// Hide sidebar links the user can't view, and flag view-only areas on <body>
// so edit-only controls (Add buttons, inline editing) can be CSS-hidden.
function applyAccessVisibility() {
    document.querySelectorAll('.nav__link[data-view]').forEach(el => {
        const v = el.getAttribute('data-view');
        if (GATED_VIEWS.includes(v)) {
            el.style.display = canViewView(v) ? '' : 'none';
        }
    });
    updateDecisionBadge();
    if (typeof updateTicketBadge === 'function') updateTicketBadge();
    const navHistory = document.getElementById('navHistory');
    if (navHistory) navHistory.style.display = hasAccess('history', 'view') ? '' : 'none';
    const navMaster = document.getElementById('navMasterLists');
    if (navMaster) navMaster.style.display = masterTabs().length ? '' : 'none';
    // 2.14.1: Notifications (server email settings) — the owner, and whoever
    // can see License Stock (read only).
    const navNotif = document.getElementById('navNotifications');
    if (navNotif) navNotif.style.display = canSeeNotifications() ? '' : 'none';
    // The owner can change someone's access while they are signed in. Hiding
    // the menu is not enough — the stream has to stop too.
    if (!hasAccess('history', 'view')) stopHistorySubscription();

    // data-ro-<area>="1" whenever the user may NOT edit that area — including
    // no access at all, so the edit controls stay hidden even if the section
    // is somehow reachable.
    Object.entries(RO_FLAGS).forEach(([area, flag]) => {
        if (!hasAccess(area, 'edit')) document.body.dataset[flag] = '1';
        else delete document.body.dataset[flag];
    });

    // CSV capability flags → hide export/import buttons.
    if (canCsv('export', false)) delete document.body.dataset.nocsvexport; else document.body.dataset.nocsvexport = '1';
    if (canCsv('full', false))   delete document.body.dataset.nocsvimport; else document.body.dataset.nocsvimport = '1';
    updateNavGroups();
}

// Gate an edit action. With an `area` it checks per-area edit access; without,
// it falls back to canEditAnyArea() — an explicit per-area grant counts, so
// this must not go by role alone.
function requireEdit(area) {
    const ok = area ? hasAccess(area, 'edit') : canEditAnyArea();
    if (!ok) {
        showToast('View-only access — ask the owner for edit rights', 'warning');
        return false;
    }
    return true;
}

// ============================================================
// USER MANAGEMENT (Khusus owner)
// ============================================================

function ensureUsersSubscription() {
    if (!isOwner()) return;
    if (cloudUsersUnsub) return;
    if (!window.cloud || !window.cloud.subscribeUsers) {
        console.warn('[users] subscribeUsers tidak ada — firebase-init.js lama masih disajikan');
        showToast(STALE_CLIENT_MSG, 'warning');
        return;
    }
    cloudUsersUnsub = window.cloud.subscribeUsers(users => {
        allUsers = users;
        if (currentView === 'users') renderUsersView();
        if (document.getElementById('teamMembersModal')?.classList.contains('open')) renderTeamMembersList();
    }, err => {
        console.warn('[cloud] users subscription error:', err);
    });
    if (window.cloud.subscribeRoles && !cloudRolesUnsub) {
        cloudRolesUnsub = window.cloud.subscribeRoles(list => {
            customRoles = (list || []).slice().sort((a, b) => String(a.name || '').localeCompare(String(b.name || '')));
            _rolesLoaded = true;
            if (currentView === 'users') renderUsersView();
        }, err => {
            console.warn('[cloud] roles subscription error:', err && err.code);
            if (err && err.code === 'permission-denied') showToast('Roles need the new firestore.rules — publish them first', 'warning');
        });
    }
}

// Compact, Indonesian, no seconds — the default toLocaleString() renders
// "8/19/2026, 2:16:34 PM", which is US-formatted and wide enough to crowd the
// action column out of the row.
function formatUserTime(ms) {
    if (!ms) return '—';
    const d = new Date(ms);
    if (isNaN(d.getTime())) return '—';
    return d.toLocaleString('en-GB', {
        day: '2-digit', month: 'short', year: 'numeric',
        hour: '2-digit', minute: '2-digit'
    });
}

// "Diubah oleh" repeats the same address on every row, and the domain is the
// noisy half. Show the local part; the full address stays in the tooltip.
function shortActor(value) {
    const v = (value || '').trim();
    if (!v) return '—';
    const at = v.indexOf('@');
    return at > 0 ? v.slice(0, at) : v;
}

// "12 Oct" this year, "12 Oct 2025" before it — the full time stays in the
// tooltip. The Users table is read for who changed what lately, not when to
// the minute.
function formatUserDay(ms) {
    if (!ms) return '';
    const d = new Date(ms);
    if (isNaN(d.getTime())) return '';
    const opts = { day: 'numeric', month: 'short' };
    if (d.getFullYear() !== new Date().getFullYear()) opts.year = 'numeric';
    return d.toLocaleDateString('en-GB', opts);
}

// Role chips: the owner in the accent, the three job labels in their own
// tint, the older roles grey.
function userRoleTone(key) {
    return key === 'owner' ? 'owner' : key === 'staff' ? 'staff' : key === 'pbt' ? 'pbt' : key === 'khl' ? 'khl' : 'legacy';
}

// What a person can change, in words, from the access that actually applies
// (unit-group limit included): the pages they may edit, or "view only".
function userCanChangeText(u) {
    if (u.role === 'owner') return { text: 'Everything', tone: '' };
    const edit = ACCESS_AREAS.filter(a => ['edit', 'own'].includes(effectiveAccess(a.key, u)))
        .map(a => effectiveAccess(a.key, u) === 'own' ? `${a.label} (own)` : a.label);
    if (edit.length > 4) return { text: `${edit.slice(0, 3).join(', ')} + ${edit.length - 3} more`, full: edit.join(', '), tone: '' };
    if (edit.length) return { text: edit.join(', '), tone: '' };
    const sees = ACCESS_AREAS.some(a => effectiveAccess(a.key, u) !== 'none');
    return sees ? { text: 'Nothing · view only', tone: 'muted' } : { text: 'No access granted yet', tone: 'warn' };
}

function renderUsersView() {
    renderGroupStampNotice();
    if (!isOwner()) return;
    const pending = allUsers.filter(u => u.status !== 'active');
    const active  = allUsers.filter(u => u.status === 'active');

    document.getElementById('usersCount').textContent = String(active.length);
    const pendCount = document.getElementById('usrPendingCount');
    if (pendCount) { pendCount.textContent = String(pending.length); pendCount.hidden = !pending.length; }

    renderRolesPanel(active);

    // Waiting for approval
    const pendingBody = document.getElementById('pendingUsersBody');
    // Any sign-in rewrites a user document and re-renders this list. The
    // owner's pick in a pending row must survive that, or "Setujui" a moment
    // later approves the person as KHL.
    const pickedRole = {};
    pendingBody.querySelectorAll('select[id^="approveRole_"]').forEach(sel => {
        pickedRole[sel.id.slice('approveRole_'.length)] = sel.value;
    });
    if (pending.length === 0) {
        pendingBody.innerHTML = `<div class="usr-pend usr-pend--empty" role="listitem">No one is waiting for approval.</div>`;
    } else {
        pendingBody.innerHTML = pending.map(u => {
            const name = u.displayName || u.email || '—';
            const day = formatUserDay(u.createdAt);
            return `
            <div class="usr-pend" role="listitem">
                <span class="usr-avatar" aria-hidden="true">${escapeHtml(name.trim().charAt(0).toUpperCase() || '?')}</span>
                <span class="usr-pend__who">
                    <span class="usr-pend__name">${escapeHtml(u.displayName || '—')}</span>
                    <span class="usr-pend__meta"><span class="user-cell-email" title="${escapeHtml(u.email || '')}">${escapeHtml(u.email || '')}</span>${day ? ` · <span class="user-cell-time" title="${escapeHtml(formatUserTime(u.createdAt))}">signed up ${escapeHtml(day)}</span>` : ''}</span>
                </span>
                <span class="usr-pend__actions">
                    <label class="adm-select usr-pend__role"><span class="adm-select__label">As</span>
                        <select class="user-role-select" id="approveRole_${escapeHtml(u.uid)}"
                                aria-label="Role for ${escapeHtml(u.email || '')}">
                            <option value="">Role later</option>
                            ${customRoles.map(r =>
                                `<option value="${escapeHtml(r.id)}"${r.id === pickedRole[u.uid] ? ' selected' : ''}>${escapeHtml(r.name)}</option>`).join('')}
                        </select>
                    </label>
                    <button type="button" class="btn btn-secondary" title="Reject and delete registration" onclick="rejectUser(${jsArg(u.uid)})">Reject</button>
                    <button type="button" class="btn btn-primary" title="Approve with the selected role" onclick="approveUser(${jsArg(u.uid)})">Approve</button>
                </span>
            </div>`;
        }).join('');
    }

    // Active users
    const activeBody = document.getElementById('activeUsersBody');
    if (active.length === 0) {
        activeBody.innerHTML = `<tr><td colspan="5" class="adm-empty">No active users yet</td></tr>`;
    } else {
        activeBody.innerHTML = active.map(u => {
            const isMe = currentUser && u.uid === currentUser.uid;
            const isOwnerRow = u.role === 'owner';
            const legacy = isLegacyRole(u.role);

            // v175: what a person may do comes from the role they hold. The
            // Super Admin is the only built-in one.
            let roleSelect, roleNote = '';
            if (isOwnerRow) {
                roleSelect = `<span class="usr-role usr-role--owner">${escapeHtml(roleLabel('owner'))}</span>`;
            } else {
                const r = userCustomRole(u);
                roleSelect = r ? `<span class="usr-role usr-role--custom">${escapeHtml(r.name)}</span>`
                    : `<span class="usr-role usr-role--none">No role yet</span>`;
                if (r && !userRoleInSync(u, r)) roleNote = `<div class="user-role-note user-role-note--legacy">Not in sync with the role
                    <button type="button" class="adm-link" onclick="syncRoleHolders(${jsArg(r.id)})">Sync</button></div>`;
                else if (!r && u.roleId) roleNote = '<div class="user-role-note user-role-note--legacy">Their role was deleted — pick another</div>';
                else if (!r && legacy) roleNote = '<div class="user-role-note user-role-note--legacy">Legacy role — give them a role</div>';
            }
            const can = userCanChangeText(u);
            const scope = !isOwnerRow && isUnitScoped(u)
                ? `<span class="user-role-note usr-scope">${escapeHtml(unitScopeLabel(effectiveUnitScope(u)))}</span>` : '';

            const day = formatUserDay(u.updatedAt);

            return `
            <tr>
                <td data-label="Person"><span class="adm-stack usr-person">
                    <span class="usr-name"><strong>${escapeHtml(u.displayName || '—')}${isMe ? ' <span class="usr-you">(You)</span>' : ''}</strong>
                        <button type="button" class="usr-rename" title="Change name" aria-label="Change the name of ${escapeHtml(u.displayName || u.email || '')}"
                            onclick="openUserNameModal(${jsArg(u.uid)})"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 20h9"></path><path d="M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4Z"></path></svg></button></span>
                    <span class="adm-sub user-cell-email" title="${escapeHtml(u.email || '')}">${escapeHtml(u.email || '')}</span>
                </span></td>
                <td data-label="Role"><span class="adm-stack">${roleSelect}${roleNote}</span></td>
                <td data-label="Can change"><span class="adm-stack usr-can">
                    <span class="usr-can__text${can.tone ? ' usr-can__text--' + can.tone : ''}"${can.full ? ` title="${escapeHtml(can.full)}"` : ''}>${escapeHtml(can.text)}</span>${scope}
                </span></td>
                <td data-label="Last changed">${day
                    ? `<span class="usr-last"><span class="user-cell-time" title="${escapeHtml(formatUserTime(u.updatedAt))}">${escapeHtml(day)}</span>${u.updatedBy ? ` · <span class="user-cell-actor" title="${escapeHtml(u.updatedBy)}">${escapeHtml(shortActor(u.updatedBy))}</span>` : ''}</span>`
                    : '<span class="adm-muted">—</span>'}</td>
                <td class="col-actions">
                    ${isOwnerRow && isMe
                        ? '<span class="user-cell-protected">Protected</span>'
                        // Signing out and removing sit in the same dialog, under Account.
                        : `<div class="row-actions row-actions--labeled">
                            <button type="button" class="btn btn-secondary btn-sm" title="Access, sign-in and removal for this person"
                                    aria-label="Edit access for ${escapeHtml(u.displayName || u.email || '')}" onclick="openAccessModal(${jsArg(u.uid)})">Edit access</button>
                           </div>`}
                </td>
            </tr>`;
        }).join('');
    }
}

// ---- Unit groups stored on every record (v167) ----
// Accounts limited to one group can only read units and damage records the
// server can see the group of. Older units have none (it meant Agricultural)
// and older tractor damage records neither: the owner stores them once here.
function unstampedGroupRecords() {
    const units = globalData.filter(u => {
        const k = normalizeGroupKey(u.unitGroup);
        return k !== null && u.unitGroup !== (k || 'tractor');
    });
    const damages = globalDamages.filter(d => (d.unitGroup || '') !== damageGroupStamp(d));
    const unreadable = globalData.filter(hasUnreadableGroup).length;
    return { units, damages, unreadable };
}
function renderGroupStampNotice() {
    const box = document.getElementById('groupStampNotice');
    if (!box) return;
    const { units, damages, unreadable } = isOwner() ? unstampedGroupRecords() : { units: [], damages: [], unreadable: 0 };
    const limited = (allUsers || []).some(u => u.role !== 'owner' && isUnitScoped(u));
    const historyLeft = isOwner() && !_historyStampedHere();
    box.hidden = !units.length && !damages.length && !unreadable && !historyLeft;
    if (box.hidden) { box.innerHTML = ''; return; }
    const missing = units.length + damages.length;
    box.innerHTML = `<i class="fas fa-layer-group" aria-hidden="true"></i>
        <div class="group-stamp-notice__text">
            ${missing ? `<strong>${units.length} unit(s) and ${damages.length} damage record(s) do not store their unit group yet.</strong>
            Accounts limited to one group cannot see them until it is stored${limited ? ' — and such accounts exist now' : ''}.`
            : historyLeft ? '<strong>Older history rows do not store their unit group yet.</strong> Accounts limited to one group see only newer history until it is stored.' : ''}
            ${unreadable ? `${missing ? '<br>' : ''}<strong>${unreadable} unit(s) have a group that is not recognised</strong> — no limited account can see them; set it in Data Check.` : ''}
        </div>
        ${missing || historyLeft ? '<button type="button" class="btn btn-primary btn-sm" onclick="storeUnitGroups()"><i class="fas fa-check"></i> Store unit groups</button>' : ''}`;
}
// The history back-fill reads the whole log, so it is remembered per device
// once it has gone through, rather than counted on every visit.
const HISTORY_STAMPED_KEY = 'tractorHistoryGroupsStored_v1';
function _historyStampedHere() { try { return localStorage.getItem(HISTORY_STAMPED_KEY) === '1'; } catch (_) { return false; } }
// Older history rows: the group each belongs to, added once (rules allow the
// owner exactly that field while it is missing). Rows whose unit is gone stay
// as they are — readable by unlimited accounts only.
async function storeHistoryGroups() {
    if (!isOwner() || !window.cloud?.isReady || typeof window.cloud.getAllHistory !== 'function'
        || typeof window.cloud.updateHistoryFields !== 'function') return 0;
    const all = await window.cloud.getAllHistory();
    const parts = (all || []).filter(e => e && e.id && !('unitGroup' in e))
        .map(e => ({ id: e.id, unitGroup: historyGroupOf(e) }))
        .filter(p => ['tractor', 'heavy', 'shared'].includes(p.unitGroup));
    if (parts.length) await window.cloud.updateHistoryFields(parts);
    try { localStorage.setItem(HISTORY_STAMPED_KEY, '1'); } catch (_) {}
    return parts.length;
}
// Writes only the group, as a partial update, on the records that lack it.
async function storeUnitGroups() {
    if (!isOwner()) return;
    const { units, damages } = unstampedGroupRecords();
    const historyLeft = !_historyStampedHere();
    if (!units.length && !damages.length && !historyLeft) { showToast('Every unit and damage record already stores its group', 'info'); return; }
    if (!confirm(`Store the unit group on ${units.length} unit(s) and ${damages.length} damage record(s)`
        + (historyLeft ? ', and on older history rows' : '') + '?\n\n'
        + 'Accounts limited to one group can only read records that carry it. Nothing else on the records changes.')) return;
    const unitParts = units.map(u => ({ id: u.id, unitGroup: storedUnitGroup(u) }));
    const dmgParts = damages.map(d => ({ id: d.id, unitGroup: damageGroupStamp(d) }));
    unitParts.forEach(p => { const u = globalData.find(x => x.id === p.id); if (u) u.unitGroup = p.unitGroup; });
    dmgParts.forEach(p => { const d = globalDamages.find(x => x.id === p.id); if (d) d.unitGroup = p.unitGroup; });
    saveToStorage(globalData);
    saveDamages();
    if (!suppressCloudWrites && window.cloud?.isReady) {
        if (unitParts.length) {
            const send = typeof window.cloud.updateUnitsFields === 'function' ? window.cloud.updateUnitsFields : window.cloud.saveUnits;
            Promise.resolve(send.call(window.cloud, unitParts)).catch(err => cloudWriteFailed(err, { what: 'unit groups', label: '[Master] Unit groups', resync: resyncUnits }));
        }
        if (dmgParts.length) {
            const send = typeof window.cloud.updateDamagesFields === 'function' ? window.cloud.updateDamagesFields : window.cloud.saveDamages;
            Promise.resolve(send.call(window.cloud, dmgParts)).catch(err => cloudWriteFailed(err, { what: 'damage groups', label: '[Master] Unit groups', resync: resyncDamages }));
        }
    }
    let rows = 0;
    if (historyLeft) {
        try { rows = await storeHistoryGroups(); }
        catch (err) {
            console.error('[cloud] history groups not stored:', err);
            showToast(err && err.code === 'permission-denied'
                ? 'History rows were not updated — publish the new firestore.rules first, then press Store unit groups again'
                : 'History rows were not updated — try again', 'warning');
        }
    }
    logEvent({ action: 'update', unitName: '[Master] Unit groups', field: 'unitGroup',
               after: `stored on ${unitParts.length} unit(s), ${dmgParts.length} damage record(s), ${rows} history row(s)` });
    showToast(`Unit group stored on ${unitParts.length} unit(s), ${dmgParts.length} damage record(s), ${rows} history row(s)`, 'success');
    renderGroupStampNotice();
}

// ---- Per-user access editor (owner) ----
// ---- Roles (v175) ----
// The owner defines roles once (a name and a level per page) and gives each
// person one. Saving a role writes its levels into every holder's access map,
// so firestore.rules keeps reading only the user document. Murni lewat peran:
// there are no per-person exceptions.
const ROLE_LEVEL_LABELS = { none: 'None', own: 'Own only', view: 'View', edit: 'Edit' };
const ROLE_CSV_LABELS = { none: 'None', export: 'Export only', full: 'Export + Import' };
// Examples the owner can add with one click, then change or delete.
const STARTER_ROLES = [
    { name: 'Field Team', csv: 'none', access: { teamShift: 'view', teamLog: 'own' } },
    { name: 'Technician', csv: 'none', access: { teamShift: 'view', teamLog: 'own', editUnits: 'view', damage: 'edit',
        warehouse: 'view', inspection: 'edit' } },
    { name: 'Supervisor', csv: 'export', access: { teamShift: 'edit', teamLog: 'view', teamMembers: 'view', teamLogApprove: 'edit',
        editUnits: 'view', implements: 'view', damage: 'view', licenseStock: 'view', warehouse: 'view',
        inspection: 'view', inspectionApprove: 'edit', leader: 'view' } },
    { name: 'Viewer', csv: 'none', access: { editUnits: 'view', implements: 'view', damage: 'view', licenseStock: 'view',
        warehouse: 'view', inspection: 'view', leader: 'view' } }
];

// Every area with a level, missing ones as none, unknown levels refused.
function normalizeRoleAccess(raw) {
    const out = {};
    ACCESS_AREAS.forEach(a => {
        const v = raw && raw[a.key];
        out[a.key] = a.levels.includes(v) ? v : 'none';
    });
    return out;
}
// The access map a holder of `role` gets: the role's levels, its CSV right,
// and the person's own unit group.
function roleAccessFor(role, unitScope) {
    return { ...normalizeRoleAccess(role.access), csv: CSV_LEVELS.includes(role.csv) ? role.csv : 'none',
             unitScope: UNIT_SCOPES.includes(unitScope) ? unitScope : 'all' };
}
function userCustomRole(u) {
    return u && u.roleId ? customRoles.find(r => r.id === u.roleId) || null : null;
}
function roleHolders(roleId) {
    return allUsers.filter(u => u.role !== 'owner' && u.roleId === roleId);
}
function userRoleInSync(u, role) {
    const want = roleAccessFor(role, 'all');
    const have = u.access || {};
    return ACCESS_AREAS.every(a => (have[a.key] || 'none') === want[a.key]) && (have.csv || 'none') === want.csv;
}
// "Edit: Damage, Inspection · Own: Daily Report · View: 3 pages"
function roleSummary(role) {
    const acc = normalizeRoleAccess(role.access);
    const by = lvl => ACCESS_AREAS.filter(a => acc[a.key] === lvl).map(a => a.label);
    const part = (label, list) => !list.length ? '' : `${label}: ${list.length > 3 ? `${list.slice(0, 2).join(', ')} + ${list.length - 2} more` : list.join(', ')}`;
    const parts = [part('Edit', by('edit')), part('Own', by('own')), part('View', by('view'))].filter(Boolean);
    return parts.length ? parts.join(' · ') : 'Opens nothing yet';
}

function renderRolesPanel(active) {
    const box = document.getElementById('usersSummary');
    if (!box) return;
    const people = n => `${n} ${n === 1 ? 'person' : 'people'}`;
    const owners = active.filter(u => u.role === 'owner').length;
    const noRole = active.filter(u => u.role !== 'owner' && !userCustomRole(u)).length;
    let html = `<div class="usr-roles__item">
            <div class="usr-roles__chips"><span class="usr-role usr-role--owner">${escapeHtml(roleLabel('owner'))}</span><span class="usr-roles__n">${people(owners)}</span></div>
            <p>Sees and changes everything, approves sign-ups, and manages roles.</p>
        </div>`;
    html += customRoles.map(r => {
        const n = roleHolders(r.id).length;
        return `<div class="usr-roles__item role-card">
            <div class="usr-roles__chips"><span class="usr-role usr-role--custom">${escapeHtml(r.name)}</span><span class="usr-roles__n">${people(n)}</span>
                <button type="button" class="btn btn-secondary btn-sm role-card__edit" aria-label="Edit role ${escapeHtml(r.name)}" onclick="openRoleModal(${jsArg(r.id)})">Edit</button></div>
            <p>${escapeHtml(roleSummary(r))}</p>
        </div>`;
    }).join('');
    if (!customRoles.length) {
        html += `<div class="usr-roles__item role-empty">
            <p>No roles yet. Make your own, or start from four examples (Field Team, Technician, Supervisor, Viewer) and change them.</p>
            ${_rolesLoaded ? '<button type="button" class="btn btn-secondary btn-sm" onclick="addStarterRoles()">Add the example roles</button>' : ''}
        </div>`;
    }
    if (noRole) html += `<div class="usr-roles__item"><div class="usr-roles__chips"><span class="usr-role usr-role--none">No role yet</span><span class="usr-roles__n">${people(noRole)}</span></div>
        <p>They keep the access they had until you give them a role with <strong>Edit access</strong>.</p></div>`;
    html += `<button type="button" class="btn btn-primary btn-sm role-new" onclick="openRoleModal()"><i class="fas fa-plus" aria-hidden="true"></i> New role</button>`;
    box.innerHTML = html;
}

async function addStarterRoles() {
    if (!isOwner() || !window.cloud?.saveRole) return;
    const now = Date.now();
    try {
        for (const r of STARTER_ROLES) {
            if (customRoles.some(x => x.name.toLowerCase() === r.name.toLowerCase())) continue;
            const rec = { id: 'role_' + generateId(), name: r.name, access: normalizeRoleAccess(r.access), csv: r.csv,
                          createdAt: now, updatedAt: now, updatedBy: currentUserDoc.email || '' };
            await window.cloud.saveRole(rec);
        }
        logEvent({ action: 'create', unitName: '[Roles] Example roles', field: 'role', after: STARTER_ROLES.map(r => r.name).join(', ') });
        showToast('Example roles added — change them to fit your team', 'success');
    } catch (e) {
        showToast(e && e.code === 'permission-denied' ? 'Publish the new firestore.rules first, then try again' : 'Roles not saved — ' + (e && e.message), 'error');
    }
}

// ---- Role editor ----
function openRoleModal(id) {
    if (!isOwner()) return;
    const role = id ? customRoles.find(r => r.id === id) : null;
    if (id && !role) return;
    document.getElementById('roleId').value = role ? role.id : '';
    document.getElementById('roleModalTitle').textContent = role ? `Edit role — ${role.name}` : 'New role';
    document.getElementById('roleName').value = role ? role.name : '';
    const acc = normalizeRoleAccess(role ? role.access : {});
    document.getElementById('roleGrid').innerHTML = ACCESS_AREAS.map(a => `
        <div class="access-row">
            <label class="access-row__label" for="roleLvl_${a.key}">${escapeHtml(a.label)}${a.key === 'teamLog' ? '<small>Own only = files their own reports, sees only those, and cannot change them once approved</small>' : ''}</label>
            <select class="form-select role-select" id="roleLvl_${a.key}" data-area="${a.key}">${a.levels.map(l =>
                `<option value="${l}"${l === acc[a.key] ? ' selected' : ''}>${ROLE_LEVEL_LABELS[l]}</option>`).join('')}</select>
        </div>`).join('') + `
        <div class="access-row">
            <label class="access-row__label" for="roleCsv">CSV export / import</label>
            <select class="form-select role-select" id="roleCsv" data-area="csv">${CSV_LEVELS.map(l =>
                `<option value="${l}"${l === (role ? role.csv || 'none' : 'none') ? ' selected' : ''}>${ROLE_CSV_LABELS[l]}</option>`).join('')}</select>
        </div>`;
    const holders = role ? roleHolders(role.id) : [];
    document.getElementById('roleHolders').textContent = role
        ? (holders.length ? `Held by ${holders.length} ${holders.length === 1 ? 'person' : 'people'}: ${holders.map(u => u.displayName || u.email).join(', ')}` : 'Nobody holds this role yet')
        : '';
    const del = document.getElementById('roleDeleteBtn');
    if (del) del.hidden = !role;
    document.getElementById('roleModal').classList.add('open');
    setTimeout(() => document.getElementById('roleName').focus(), 0);
}
function closeRoleModal() {
    document.getElementById('roleModal').classList.remove('open');
}

async function saveRole() {
    if (!isOwner() || !window.cloud?.saveRole) return;
    const id = document.getElementById('roleId').value;
    const old = id ? customRoles.find(r => r.id === id) : null;
    const name = (document.getElementById('roleName').value || '').trim().replace(/\s+/g, ' ');
    if (!name) { showToast('Give the role a name', 'warning'); return; }
    if (name.length > 60) { showToast('Keep the role name under 60 characters', 'warning'); return; }
    if (customRoles.some(r => r.id !== id && r.name.toLowerCase() === name.toLowerCase())) { showToast(`A role named "${name}" already exists`, 'warning'); return; }
    if (name.toLowerCase() === roleLabel('owner').toLowerCase()) { showToast('That name belongs to the built-in Super Admin', 'warning'); return; }
    const access = {};
    document.querySelectorAll('#roleGrid .role-select').forEach(sel => { if (sel.dataset.area !== 'csv') access[sel.dataset.area] = sel.value; });
    const rec = { id: id || 'role_' + generateId(), name, access: normalizeRoleAccess(access),
                  csv: document.getElementById('roleCsv').value || 'none',
                  createdAt: old ? (old.createdAt || Date.now()) : Date.now(), updatedAt: Date.now(), updatedBy: currentUserDoc.email || '' };
    // Say what changes, and for how many people, before it happens.
    const holders = old ? roleHolders(old.id) : [];
    if (old && holders.length) {
        const was = { ...normalizeRoleAccess(old.access), csv: old.csv || 'none' };
        const now = { ...rec.access, csv: rec.csv };
        const lab = k => k === 'csv' ? 'CSV' : (ACCESS_AREAS.find(a => a.key === k) || {}).label || k;
        const name2 = (k, v) => k === 'csv' ? ROLE_CSV_LABELS[v] : ROLE_LEVEL_LABELS[v];
        const diff = Object.keys(now).filter(k => was[k] !== now[k]).map(k => `• ${lab(k)}: ${name2(k, was[k])} → ${name2(k, now[k])}`);
        if (diff.length && !confirm(`${rec.name}: ${diff.length} change(s)\n\n${diff.join('\n')}\n\nThis applies to ${holders.length} ${holders.length === 1 ? 'person' : 'people'} right away. Continue?`)) return;
    }
    try {
        await window.cloud.saveRole(rec);
    } catch (e) {
        showToast(e && e.code === 'permission-denied' ? 'Publish the new firestore.rules first, then save again' : 'Role not saved — ' + (e && e.message), 'error');
        return;
    }
    const idx = customRoles.findIndex(r => r.id === rec.id);
    if (idx >= 0) customRoles[idx] = rec; else customRoles.push(rec);
    logEvent({ action: old ? 'update' : 'create', unitName: `[Role] ${rec.name}`, field: 'role',
               before: old ? roleSummary(old) : '', after: `${roleSummary(rec)} · CSV ${ROLE_CSV_LABELS[rec.csv]}` });
    closeRoleModal();
    const r = await syncRoleHolders(rec.id, { quiet: true });
    showToast(old ? `Role "${rec.name}" saved${r.total ? ` — applied to ${r.done} of ${r.total} ${r.total === 1 ? 'person' : 'people'}` : ''}` : `Role "${rec.name}" created`, r.failed ? 'warning' : 'success');
    if (currentView === 'users') renderUsersView();
}

// Writes the role's levels into each holder. A write that fails (offline,
// rules not published) leaves that person "Not in sync" with a Sync button.
async function syncRoleHolders(roleId, opts) {
    const role = customRoles.find(r => r.id === roleId);
    const out = { total: 0, done: 0, failed: 0 };
    if (!isOwner() || !role || !window.cloud?.updateUserAccess) return out;
    const holders = roleHolders(roleId).filter(u => !userRoleInSync(u, role) || u.roleName !== role.name);
    out.total = holders.length;
    for (const u of holders) {
        const access = roleAccessFor(role, (u.access && u.access.unitScope) || 'all');
        try {
            await window.cloud.updateUserAccess(u.uid, access, currentUserDoc.email, { roleId: role.id, roleName: role.name });
            u.access = access; u.roleName = role.name;
            out.done++;
        } catch (e) {
            console.warn('[roles] could not update', u.uid, e && e.code);
            out.failed++;
        }
    }
    if (!(opts && opts.quiet)) showToast(out.failed ? `${out.failed} of ${out.total} not updated — try Sync again` : `${out.done} ${out.done === 1 ? 'person' : 'people'} updated`, out.failed ? 'warning' : 'success');
    if (currentView === 'users') renderUsersView();
    return out;
}

async function deleteRole() {
    if (!isOwner()) return;
    const id = document.getElementById('roleId').value;
    const role = customRoles.find(r => r.id === id);
    if (!role) return;
    const holders = roleHolders(id);
    if (holders.length) { showToast(`${holders.length} ${holders.length === 1 ? 'person holds' : 'people hold'} this role — give them another role first`, 'warning'); return; }
    if (!confirm(`Delete the role "${role.name}"?`)) return;
    try {
        await window.cloud.deleteRole(id);
        customRoles = customRoles.filter(r => r.id !== id);
        logEvent({ action: 'delete', unitName: `[Role] ${role.name}`, field: 'role', before: roleSummary(role), after: '' });
        showToast(`Role "${role.name}" deleted`, 'success');
        closeRoleModal();
        if (currentView === 'users') renderUsersView();
    } catch (e) {
        showToast('Role not deleted — ' + (e && e.message), 'error');
    }
}

// ---- Per-person: pick one role and the unit group ----
// ---- Name shown for a person (2.10.3) ----
// Accounts arrive with whatever name was typed at sign-up (or the e-mail
// prefix); the owner can tidy it. Their sign-in e-mail does not change.
function openUserNameModal(uid) {
    if (!isOwner()) return;
    const u = allUsers.find(x => x.uid === uid);
    if (!u) return;
    document.getElementById('userNameUid').value = uid;
    document.getElementById('userNameInput').value = u.displayName || '';
    document.getElementById('userNameEmail').textContent = `Signs in as ${u.email || uid} — that does not change.`;
    document.getElementById('userNameModal').classList.add('open');
    setTimeout(() => { const el = document.getElementById('userNameInput'); el.focus(); el.select(); }, 30);
}
function closeUserNameModal() { document.getElementById('userNameModal').classList.remove('open'); }
// "fikri.suleman" / "FAREL MOHAMMAD" → spacing tidied; capitals left as typed.
function tidyPersonName(v) { return String(v || '').replace(/\s+/g, ' ').trim(); }
async function saveUserName() {
    if (!isOwner()) return;
    const uid = document.getElementById('userNameUid').value;
    const u = allUsers.find(x => x.uid === uid);
    if (!u) return;
    const name = tidyPersonName(document.getElementById('userNameInput').value);
    if (!name) { showToast('Type a name', 'warning'); return; }
    if (name.length > 80) { showToast('Keep the name under 80 characters', 'warning'); return; }
    if (name === (u.displayName || '')) { closeUserNameModal(); return; }
    const before = u.displayName || '';
    try {
        await window.cloud.updateUserName(uid, name, (currentUser && currentUser.email) || '');
        Object.assign(u, { displayName: name, updatedAt: Date.now(), updatedBy: (currentUser && currentUser.email) || '' });
        if (currentUserDoc && currentUserDoc.uid === uid) currentUserDoc.displayName = name;
        logEvent({ action: 'update', unitName: `[User] ${u.email || uid}`, field: 'Name', before, after: name });
        closeUserNameModal();
        renderUsersView();
        showToast(`Name changed to "${name}"`, 'success');
    } catch (err) {
        console.error('[users] rename failed:', err);
        showToast(err && err.code === 'permission-denied' ? 'Refused by the server — only the owner can change names' : 'Failed to change the name', 'error');
    }
}

function openAccessModal(uid) {
    if (!isOwner()) return;
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    document.getElementById('accessUserUid').value = uid;
    document.getElementById('accessUserName').textContent = user.displayName || user.email || uid;
    const rawScope = user.access ? user.access.unitScope : undefined;
    const knownScope = rawScope == null || UNIT_SCOPES.includes(rawScope);
    const sc = rawScope == null ? 'all' : (knownScope ? rawScope : '');
    const cur = user.role === 'owner' ? '' : (userCustomRole(user) || {}).id || '';
    let rows = `<h4 class="ac-group-title">Role</h4>`;
    rows += customRoles.length ? `<div class="role-picks" role="radiogroup" aria-label="Role">${customRoles.map(r => `
        <label class="role-pick">
            <input type="radio" name="accessRole" value="${escapeHtml(r.id)}"${r.id === cur ? ' checked' : ''}>
            <span class="role-pick__body"><strong>${escapeHtml(r.name)}</strong><span>${escapeHtml(roleSummary(r))}</span></span>
        </label>`).join('')}</div>`
        : `<p class="adm-muted">No roles yet — create one first under <strong>Roles</strong> on the Users page.</p>`;
    if (user.role === 'owner') rows += `<p class="access-scope-note">This person is a Super Admin. Picking a role removes Super Admin.</p>`;
    else if (!cur) rows += `<p class="access-scope-note">No role yet: they keep the access they had until you pick one.</p>`;
    rows += `<div class="ac-scope">
        <div class="access-row access-row--scope">
            <span class="access-row__label">Unit group <small>What this person can see</small></span>
            <select class="form-select access-select" data-area="unitScope" aria-label="Unit group" onchange="refreshAccessScopeNote()">
                ${knownScope ? '' : `<option value="" selected disabled>No unit group (stored: ${escapeHtml(String(rawScope))})</option>`}
                ${UNIT_SCOPES.map(k => `<option value="${k}" ${k === sc ? 'selected' : ''}>${escapeHtml(unitScopeLabel(k))}</option>`).join('')}
            </select>
        </div>
        <p class="access-scope-note" id="accessScopeNote" hidden></p>
        </div>`;
    const sess = user.activeSession;
    const live = sess && sess.id && !String(sess.id).startsWith('revoked_');
    const signedIn = live
        ? `Signed in on ${String(sess.device || 'a device').slice(0, 80)}${sess.startedAt ? ' since ' + formatUserTime(sess.startedAt) : ''}`
        : 'No active device recorded';
    rows += `<h4 class="ac-group-title">Account</h4>
    <div class="ac-list ac-account">
        <div class="access-row">
            <span class="access-row__label">Sign-in<small>${escapeHtml(signedIn)}</small></span>
            <button type="button" class="btn btn-secondary btn-sm" onclick="forceSignOutUser(${jsArg(uid)})"><i class="fas fa-right-from-bracket" aria-hidden="true"></i> Sign out everywhere</button>
        </div>
        ${user.role === 'owner' ? '' : `<div class="access-row">
            <span class="access-row__label">Super Admin<small>Everything, including users and roles</small></span>
            <button type="button" class="btn btn-secondary btn-sm" onclick="makeSuperAdmin(${jsArg(uid)})"><i class="fas fa-user-shield" aria-hidden="true"></i> Make Super Admin</button>
        </div>`}
        <div class="access-row">
            <span class="access-row__label">Remove from the dashboard<small>Their sign-in account stays; they lose all access</small></span>
            <button type="button" class="btn btn-secondary btn-sm usr-remove" onclick="removeUserFromAccess(${jsArg(uid)})"><i class="fas fa-user-minus" aria-hidden="true"></i> Remove user</button>
        </div>
    </div>`;
    document.getElementById('accessGrid').innerHTML = rows;
    refreshAccessScopeNote();
    document.getElementById('accessModal').classList.add('open');
}

function refreshAccessScopeNote() {
    const grid = document.getElementById('accessGrid');
    if (!grid) return;
    const sel = grid.querySelector('[data-area="unitScope"]');
    const sc = sel ? sel.value : 'all';
    const note = document.getElementById('accessScopeNote');
    if (note) {
        note.hidden = sc === 'all';
        note.textContent = sc === 'all' ? ''
            : !UNIT_SCOPES.includes(sc) ? 'The stored unit group is not recognised, so this account sees no units. Pick a group.'
            : `Sees only ${groupDef(sc).label} units and their damage records. `
              + 'Unit Database and Damage are view only; the other group\'s menus close.';
    }
}

async function makeSuperAdmin(uid) {
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    await changeUserRole(uid, 'owner');   // asks for a deliberate yes itself
    closeAccessModal();
}

async function saveAccess() {
    if (!isOwner()) return;
    const uid = document.getElementById('accessUserUid').value;
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    const picked = document.querySelector('#accessGrid input[name="accessRole"]:checked');
    const role = picked ? customRoles.find(r => r.id === picked.value) : null;
    if (!role) { showToast('Pick a role', 'warning'); return; }
    const scSel = document.querySelector('#accessGrid [data-area="unitScope"]');
    const unitScope = scSel ? scSel.value : 'all';
    if (!UNIT_SCOPES.includes(unitScope)) { showToast('Pick a unit group first', 'warning'); return; }
    if (user.role === 'owner') {
        if (currentUser && uid === currentUser.uid) { showToast('You cannot remove your own Super Admin', 'warning'); return; }
        if (!confirm(`Remove Super Admin from ${user.displayName || user.email} and give them the role "${role.name}"?`)) return;
    }
    const access = roleAccessFor(role, unitScope);
    try {
        const fn = cloudFn('updateUserAccess');
        if (!fn) return;
        // The job title no longer grants anything; legacy titles (and a
        // demoted Super Admin) become a plain account first.
        if (user.role !== 'staff') await window.cloud.updateUserRole(uid, 'staff', 'active', currentUserDoc.email);
        await fn(uid, access, currentUserDoc.email, { roleId: role.id, roleName: role.name });
        logEvent({
            action: 'update',
            unitId: uid,
            unitName: `[User] ${user.displayName || user.email}`,
            field: 'role',
            before: user.role === 'owner' ? roleLabel('owner') : ((userCustomRole(user) || {}).name || ''),
            after: `${role.name} · Unit group: ${unitScopeLabel(unitScope)}`
        });
        showToast(`${user.displayName || user.email} is now "${role.name}"`, 'success');
        closeAccessModal();
    } catch (e) {
        showToast('Failed to save access: ' + e.message, 'error');
    }
}

function closeAccessModal() {
    document.getElementById('accessModal').classList.remove('open');
}

// Remove from inside the Access dialog: once the person is gone there is
// nothing left to save, so the dialog closes.
async function removeUserFromAccess(uid) {
    if (await removeUser(uid)) closeAccessModal();
}

async function approveUser(uid, roleId) {
    if (!isOwner()) return;
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    // The role comes from the picker in that user's own pending row; "choose
    // later" approves them with nothing open.
    if (roleId === undefined) {
        const sel = document.getElementById('approveRole_' + uid);
        roleId = sel ? sel.value : '';
    }
    const role = roleId ? customRoles.find(r => r.id === roleId) : null;
    if (roleId && !role) { showToast('Unknown role', 'warning'); return; }
    try {
        await window.cloud.updateUserRole(uid, 'staff', 'active', currentUserDoc.email);
        if (role) await window.cloud.updateUserAccess(uid, roleAccessFor(role, 'all'), currentUserDoc.email, { roleId: role.id, roleName: role.name });
        logEvent({
            action: 'approve',
            unitId: uid,
            unitName: `[User] ${user.displayName || user.email}`,
            field: 'role',
            before: 'pending',
            after: role ? role.name : 'no role yet'
        });
        showToast(role ? `${user.email} approved as "${role.name}"`
            : `${user.email} approved — give them a role with Edit access`, 'success');
    } catch (e) {
        console.error('[users] approve failed:', e);
        showToast('Failed to approve user — ' + e.message, 'error');
    }
}

async function rejectUser(uid) {
    if (!isOwner()) return;
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    if (!confirm(`Reject and delete ${user.email}?\n\nThey get no access, and their sign-in account is deleted too.`)) return;
    try {
        await window.cloud.deleteUserDoc(uid);
        logEvent({
            action: 'reject',
            unitId: uid,
            unitName: `[User] ${user.displayName || user.email}`,
            before: 'pending',
            after: 'rejected'
        });
        showToast(`Rejected ${user.email}`, 'success');
        deleteSignInAccount(user, 'rejected');
    } catch (e) {
        showToast('Failed to reject user — ' + e.message, 'error');
    }
}

async function changeUserRole(uid, newRole) {
    if (!isOwner()) return;
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    if (user.uid === currentUser.uid && user.role === 'owner') {
        showToast("You cannot change your own owner role.", 'warning');
        renderUsersView();
        return;
    }
    const oldRole = user.role;
    if (oldRole === newRole) return;

    const before = roleLabel(oldRole);
    const after  = roleLabel(newRole);

    // Super Admin is unrestricted by design and can manage every other account,
    // so granting it deserves a deliberate yes.
    if (newRole === 'owner' &&
        !confirm(`Make ${user.email} a Super Admin?\n\nA Super Admin has full access to all data and can change or delete other accounts, including revoking your access. Only grant this to someone you fully trust.`)) {
        renderUsersView();
        return;
    }
    if (oldRole === 'owner' &&
        !confirm(`Demote ${user.email} from Super Admin to ${after}?\n\nTheir access will then follow the per-menu settings, and the new role grants no access until you set it.`
            + (isUnitScoped({ ...user, role: newRole }) ? `\n\nTheir stored unit group then applies: ${unitScopeLabel(effectiveUnitScope({ ...user, role: newRole }))}.` : ''))) {
        renderUsersView();
        return;
    }

    try {
        await window.cloud.updateUserRole(uid, newRole, 'active', currentUserDoc.email);
        logEvent({
            action: 'role-change',
            unitId: uid,
            unitName: `[User] ${user.displayName || user.email}`,
            field: 'role',
            before,
            after
        });
        const needsAccess = newRole !== 'owner' &&
            ACCESS_AREAS.every(a => effectiveAccess(a.key, { ...user, role: newRole }) === 'none');
        showToast(needsAccess
            ? `${user.email} is now ${after} — no access yet, set it with the Access button`
            : `${user.email} is now ${after}`, 'success');
    } catch (e) {
        showToast('Failed to change role — ' + e.message, 'error');
    }
}

// Owner-initiated remote sign-out. Writes a session id no device can match,
// so whoever is signed in is dropped on their next snapshot.
async function forceSignOutUser(uid) {
    if (!isOwner()) return;
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    if (currentUser && uid === currentUser.uid) {
        showToast('Use the account menu to sign out of this device', 'warning');
        return;
    }
    const sess = user.activeSession;
    // A revoked slot carries "Signed out by …" in its device field: not a
    // device, so it is neither shown as one nor logged as the one signed out.
    const live = sess && sess.id && !String(sess.id).startsWith('revoked_');
    const where = (live && sess.device) ? `\n\nActive device: ${sess.device}` : '';
    if (!confirm(`Sign ${user.email} out of all devices?${where}\n\nThey will have to sign in again. Their data is not deleted.`)) return;
    try {
        const fn = cloudFn('revokeUserSession');
        if (!fn) return;
        await fn(uid, currentUserDoc.email);
        logEvent({
            action: 'update',
            unitId: uid,
            unitName: `[User] ${user.displayName || user.email}`,
            field: 'Session',
            before: (live && sess.device) || 'active',
            after: 'signed out'
        });
        showToast(`${user.email} signed out of all devices`, 'success');
    } catch (e) {
        showToast('Failed to end session — ' + e.message, 'error');
    }
}

// ---- Deleting the sign-in account (2.11.5) ----
// Removing someone takes away their dashboard access, but their Firebase
// Authentication account can only be deleted by the console or a server
// (Admin SDK), never by this page. So the next step is handed over: the
// e-mail and UID to copy, and the console page to delete them on.
function firebaseUsersConsoleUrl() {
    const pid = (window.cloud && window.cloud.projectId) || 'ot-monitoring-tractor';
    return `https://console.firebase.google.com/project/${encodeURIComponent(pid)}/authentication/users`;
}
function openAuthDeleteModal(user, what) {
    if (!user) return;
    document.getElementById('authDeleteIntro').textContent =
        `${user.displayName || user.email} was ${what || 'removed from'} the dashboard. Their sign-in account still exists in Firebase — delete it there so it cannot be used to sign up again.`;
    document.getElementById('authDeleteEmail').textContent = user.email || '—';
    document.getElementById('authDeleteUid').textContent = user.uid || '—';
    document.getElementById('authDeleteOpen').href = firebaseUsersConsoleUrl();
    document.getElementById('authDeleteModal').classList.add('open');
}
function closeAuthDeleteModal() { document.getElementById('authDeleteModal').classList.remove('open'); }
// 2.15.0: with Cloud Functions the server deletes the sign-in account
// itself; the hand-over dialog above is only the fallback when it cannot
// (function not deployed, offline, refused).
async function deleteSignInAccount(user, what) {
    try {
        if (!window.cloud || !window.cloud.callFunction) throw new Error('offline');
        const r = await window.cloud.callFunction('deleteSignInAccount', { uid: user.uid });
        logEvent({ action: 'delete', unitId: user.uid, unitName: `[User] ${user.displayName || user.email}`, field: 'Sign-in account',
            before: user.email || '', after: r && r.deleted ? 'deleted' : 'already gone' });
        showToast(`${user.email} ${what || 'removed'} — sign-in account deleted too`, 'success');
        return true;
    } catch (err) {
        console.warn('[users] sign-in account not deleted by the server:', err);
        openAuthDeleteModal(user, `${what || 'removed'} from`);
        return false;
    }
}
async function copyAuthDeleteField(id, btn) {
    const text = (document.getElementById(id)?.textContent || '').trim();
    if (!text || text === '—') return;
    let ok = false;
    try { await navigator.clipboard.writeText(text); ok = true; } catch (_) {
        // Older browsers / no permission: select it so Ctrl+C works.
        const r = document.createRange(); r.selectNodeContents(document.getElementById(id));
        const sel = window.getSelection(); sel.removeAllRanges(); sel.addRange(r);
    }
    if (btn) { const t = btn.textContent; btn.textContent = ok ? 'Copied' : 'Selected — press Ctrl+C'; setTimeout(() => { btn.textContent = t; }, 1600); }
}

async function removeUser(uid) {
    if (!isOwner()) return;
    const user = allUsers.find(u => u.uid === uid);
    if (!user) return;
    if (user.role === 'owner') { showToast('The owner cannot be removed', 'warning'); return; }
    if (!confirm(`Remove ${user.email} from the dashboard?\n\nThey lose all access at once, and their sign-in account is deleted too.`)) return;
    try {
        await window.cloud.deleteUserDoc(uid);
        logEvent({
            action: 'remove',
            unitId: uid,
            unitName: `[User] ${user.displayName || user.email}`,
            before: user.role,
            after: 'removed'
        });
        showToast(`${user.email} removed`, 'success');
        // closeAccessModal runs after this returns; the next step comes after it.
        setTimeout(() => deleteSignInAccount(user, 'removed'), 0);
        return true;
    } catch (e) {
        showToast('Failed to remove user — ' + e.message, 'error');
    }
    return false;
}

// ============================================================
// CLOUD-READY HOOK
// ============================================================
// Cloud sync used to start as soon as the SDK was ready. Now it waits for
// the auth state to be known, so Firestore reads happen with a logged-in user.

function maybeInitCloudSync() {
    if (_cloudReadyFired && _localDataLoaded && currentUser && currentUserDoc?.status === 'active') {
        initCloudSync();
        ensureUsersSubscription();
    }
}

