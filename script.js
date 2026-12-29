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
let masterLists = { site: [], brand: [], heavyBrand: [], company: [], damageType: [], jobType: [], implGroup: [], learnCategory: [], deviceType: [], uom: [], jobCategory: [], department: [], ticketCategory: [], projectType: [] };
const MASTER_KINDS = ['site', 'brand', 'heavyBrand', 'company', 'damageType', 'jobType', 'implGroup', 'learnCategory', 'deviceType', 'uom', 'jobCategory', 'department', 'ticketCategory', 'projectType'];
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
    // 2.60.0: extra project types. Like damageType it only adds choices: the
    // three built-in ones (PJ_TYPES in projects.js) always stay.
    projectType: { label: 'Project Type', plural: 'Project Types', edit: ['projects'], view: ['projects'],
               hint: 'Extra types for projects, next to Precision – Agriculture, Precision – Heavy Equipment and Other / Infrastructure.' },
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
// True while the list on screen is what the server confirmed, not a copy kept
// on this device. Automatic licence changes run only when both are.
let _unitsConfirmed = false, _licensesConfirmed = false;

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
}

// Escape used to reach exactly three of the eighteen modals, even though every
// one of them already has a close function. The rest trapped the keyboard: the
// only way out was the mouse. One map, so a new modal is one line here rather
// than an edit to the key handler.
//
// The value is a function NAME, not the function: most of these are defined
// further down this file and would be undefined at this point.
const MODAL_CLOSERS = {
    radioUploadModal: 'closeRadioUpload', radioDispModal: 'closeRadioDispatchers', radioRpModal: 'closeRadioRepeaters',   // 2.56.0, 2.58.0
    coaFormModal: 'closeCoaForm', coaImportModal: 'closeCoaImport', coaHistoryModal: 'closeCoaHistory',   // 2.54.0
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
    restoreModeModal:     'closeRestoreMode',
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
            + 'If it only happens on one Wi-Fi, its firewall may be blocking *.googleapis.com or www.gstatic.com.');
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
    const toolsView = document.getElementById('viewTools');
    if (toolsView) toolsView.style.display = (view === 'tools') ? 'block' : 'none';
    const coaView = document.getElementById('viewCoa');
    if (coaView) coaView.style.display = (view === 'coa') ? 'block' : 'none';
    const radioView = document.getElementById('viewRadio');
    if (radioView) radioView.style.display = (view === 'radio') ? 'block' : 'none';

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
    if (view === 'coa' && typeof renderCoaView === 'function') renderCoaView();   // 2.54.0: js/coa.js
    if (view === 'radio' && typeof renderRadioView === 'function') renderRadioView();   // 2.56.0: js/radio.js
    if (view === 'tools' && typeof renderPdfToolsView === 'function') renderPdfToolsView();   // 2.53.0: js/pdf-tools.js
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
// Fleet / Work / Logistics / Resources / Admin each fold like a dropdown under its heading. The category of the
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
        cloudPushUnitFields([{ id: unit.id, attachments: unit.attachments }]);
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
    cloudPushUnitFields([{ id: unit.id, attachments: unit.attachments }]);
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

// What a change writes to the cloud: the named fields, plus the downtime fields
// trackStatusChange sets with the status. Never the whole unit: a phone working
// from an old copy would put back what other devices changed since.
const STATUS_TRACKED_FIELDS = ['breakdownStartedAt', 'downtimeHistory', 'breakdownReason', 'breakdownDamageId'];
function unitCloudPart(before, unit, fields) {
    const keys = new Set(Object.keys(fields));
    if (fields.status !== undefined && fields.status !== before.status) STATUS_TRACKED_FIELDS.forEach(k => keys.add(k));
    const part = { id: unit.id };
    keys.forEach(k => { if (unit[k] !== undefined) part[k] = unit[k]; });
    return part;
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
    fields = withOldExpiryCleared(before, guarded);
    const unit = { ...before, ...fields };

    // Downtime tracking when status changes
    if (fields.status !== undefined && fields.status !== before.status) {
        trackStatusChange(unit, before.status, fields.status);
    }

    globalData[idx] = unit;
    saveToStorage(globalData);
    if (Object.keys(fields).length) cloudPushUnitFields([unitCloudPart(before, unit, fields)]);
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
    const changedParts = [];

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

        Object.assign(fields, withOldExpiryCleared(before, fields));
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
        changedParts.push(unitCloudPart(before, unit, fields));
        updated++;
    });

    if (changedParts.length > 0) {
        saveToStorage(globalData);
        cloudPushUnitFields(changedParts);
        recordChange({ type: 'updated', detail: `${changedParts.length} unit(s) updated via CSV import` });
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
        if (onError) return onError(err);   // its answer reaches whoever waits (approveInspection)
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
        const change = _masterChange(kind, next);
        masterLists = { ...masterLists, [kind]: next };
        if (window.cloud?.isReady && !suppressCloudWrites) {
            // MERGE sends only what is added; REPLACE is meant to put the file's list there whole.
            (merge ? _sendMasterChange(kind, change, next) : cloudCall('saveMasterList', kind, next, (currentUser && currentUser.email) || '')).catch(err => cloudWriteFailed(err, {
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
// 2.55.2: Merge, Replace or Cancel, each on its own button. It was a browser
// OK / Cancel box in which Cancel meant "delete the current data".
let _restoreModeDone = null;
function askRestoreMode(data) {
    closeRestoreMode();
    document.getElementById('restoreModeCount').textContent = `This file holds ${data.units.length} unit${data.units.length === 1 ? '' : 's'}`
        + `${data.exportedAt ? `, saved ${formatUserTime(data.exportedAt)}` : ''}. The choice applies to every list in the file, not only units.`;
    document.querySelector('input[name="restoreMode"][value="merge"]').checked = true;
    syncRestoreMode();
    document.getElementById('restoreModeModal').classList.add('open');
    return new Promise(resolve => { _restoreModeDone = resolve; });
}
function syncRestoreMode() {
    const replace = document.querySelector('input[name="restoreMode"]:checked')?.value === 'replace';
    const b = document.getElementById('restoreModeGo');
    b.className = `btn ${replace ? 'btn-danger' : 'btn-primary'}`;
    b.textContent = replace ? 'Replace current data' : 'Add missing records';
}
function closeRestoreMode(mode) {   // no mode: cancelled, nothing changes
    document.getElementById('restoreModeModal').classList.remove('open');
    const done = _restoreModeDone; _restoreModeDone = null;
    if (done) done(mode || null);
}
function submitRestoreMode(e) {
    e.preventDefault();
    closeRestoreMode(document.querySelector('input[name="restoreMode"]:checked')?.value);
}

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
            const mode = await askRestoreMode(data);
            if (!mode) return;
            const merge = mode === 'merge';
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

// before = the record this change was made on: only what differs is sent (2.55.4).
function cloudPushImplement(imp, before) {
    if (suppressCloudWrites || !window.cloud?.isReady || !imp) return;
    (before ? saveChangedFields('implements', [[before, imp]], 'saveImplement', ['owned']) : window.cloud.saveImplement(imp)).catch(err => cloudWriteFailed(err, {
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

function applyCloudUnitsSnapshot(units, meta) {
    const fromCache = !!(meta && meta.fromCache);
    _markLoaded('units');
    _unitsFromDeviceOnly = false;
    console.log(`[cloud] units snapshot received — ${units.length} docs`);

    // First-snapshot guard: if cloud is empty but we have local data, do NOT
    // wipe — migration may still be in-flight, or this client beat the rest of
    // the team to upload. Re-push our local data and bail out for this round.
    if (_firstUnitsSnapshot && units.length === 0 && globalData.length > 0 && !isUnitScoped()) {
        // An empty copy on this device says nothing about the cloud: wait for the server.
        if (fromCache) return;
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
    if (!fromCache) applyLicenseDatesIfNeeded();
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
            if (currentView === 'coa' && typeof renderCoaView === 'function') renderCoaView();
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
    const parts = updates.map(u => ({ id: u.id, gpsLicenseStartDate: u.gpsLicenseStartDate, gpsLicenseEndDate: u.gpsLicenseEndDate }));
    const send = typeof window.cloud.updateUnitsFields === 'function' ? window.cloud.updateUnitsFields : window.cloud.saveUnits;
    send.call(window.cloud, parts).then(() => {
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
    cloudUnitsUnsub = window.cloud.subscribeUnits((list, meta) => {
        _unitsRetry = 0;
        _unitsConfirmed = !(meta && meta.fromCache);
        if (list) applyCloudUnitsSnapshot(list, meta);
        scheduleExpiredLicenseDowngrades();
    }, unitsListenFailed, scopeQueryGroup());
}
function unitsListenFailed(err) {
    _unitsConfirmed = false;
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
            cloudLicenseUnsub = window.cloud.subscribeLicenses((list, meta) => {
                _licensesConfirmed = !(meta && meta.fromCache);
                if (list) applyCloudLicenseSnapshot(list, meta);
                scheduleExpiredLicenseDowngrades();
            }, err => {
                _licensesConfirmed = false;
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
        if (window.cloud.subscribeCoa && typeof applyCoaSnapshot === 'function') {
            cloudCoaUnsub = window.cloud.subscribeCoa(
                applyCoaSnapshot,
                err => console.warn('[cloud] COA offline:', err && err.code)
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
            } else if ((window.cloud.isOwnerAccount && window.cloud.isOwnerAccount(user)) &&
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
    _unitsConfirmed = _licensesConfirmed = false;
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
    if (typeof stopCoa === 'function') stopCoa();
    if (typeof stopRadio === 'function') stopRadio();
    if (cloudLicenseReqUnsub) { try { cloudLicenseReqUnsub(); } catch (_) {} cloudLicenseReqUnsub = null; }
    // What was typed belongs to the account that typed it.
    if (!sameUser && typeof clearUnsent === 'function') clearUnsent();
    licenseRequirements = [];
    masterLists = { site: [], brand: [], heavyBrand: [], company: [], damageType: [], jobType: [], implGroup: [], learnCategory: [], deviceType: [], uom: [], jobCategory: [], department: [], ticketCategory: [], projectType: [] };
    if (cloudDamageComponentsUnsub) { try { cloudDamageComponentsUnsub(); } catch (_) {} cloudDamageComponentsUnsub = null; }
    if (cloudDevicesUnsub) { try { cloudDevicesUnsub(); } catch (_) {} cloudDevicesUnsub = null; }
    if (cloudPurchaseUnsub) { try { cloudPurchaseUnsub(); } catch (_) {} cloudPurchaseUnsub = null; }
    if (cloudProjectsUnsub) { try { cloudProjectsUnsub(); } catch (_) {} cloudProjectsUnsub = null; }
    if (cloudTicketsUnsub) { try { cloudTicketsUnsub(); } catch (_) {} cloudTicketsUnsub = null; }
    if (cloudTicketStaffUnsub) { try { cloudTicketStaffUnsub(); } catch (_) {} cloudTicketStaffUnsub = null; }
    tickets = []; ticketStaff = [];
    resetPendingEdits();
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
    BACKUP_RING_KEY, AUDIT_LOG_KEY, PENDING_CHANGES_KEY, 'ot.pendingEdits'];
async function handleSignOutErase() {
    const ins = inspections.filter(r => insQueuedIds.has(r.id)).length;
    const parts = queuedSummary(ins);
    // 2.45.0: what no list marks goes with the offline database just the same.
    if (_unsent.size) parts.push(`${_unsent.size} save${_unsent.size === 1 ? '' : 's'} in the 'Not sent' list`);
    if (!parts.length) { if (_peAll().length || await cloudHasPendingWrites()) parts.push('other changes made offline'); }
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
    if (_peAll().length || await cloudHasPendingWrites()) return false;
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
    coa:          ['implements'],   // 2.54.0: read with Implements; only the owner revises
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

