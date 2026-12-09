// @part damage-log — Damage log (kerusakan)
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

__otPartLoaded('damage-log');
