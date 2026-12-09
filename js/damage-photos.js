// @part damage-photos — Damage photos, stored apart from the record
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

__otPartLoaded('damage-photos');
