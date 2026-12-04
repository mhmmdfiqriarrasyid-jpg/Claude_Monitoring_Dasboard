// The app's version, in one small file so that bumping it never touches
// script.js. Bump it together with CACHE_NAME in service-worker.js.
const APP_VERSION = 'v2.51.10';

// script.js is split into parts (js/*.js, tag data-part="<name>" in
// index.html). Each part calls __otPartLoaded('<name>') on its LAST line, so a
// part that failed to download or threw while loading is noticed instead of
// leaving one feature quietly broken.
const _otPartsLoaded = new Set();
function __otPartLoaded(name) { _otPartsLoaded.add(name); }
function missingAppParts() {
    return [...document.querySelectorAll('script[data-part]')].map(s => s.dataset.part).filter(p => !_otPartsLoaded.has(p));
}
document.addEventListener('DOMContentLoaded', () => {
    const missing = missingAppParts();
    if (!missing.length) return;
    console.error('App parts not loaded:', missing.join(', '));
    if (typeof reportClientError === 'function') reportClientError('error', `App part not loaded: ${missing.join(', ')}`, '', '');
    if (typeof showToast === 'function') showToast('Part of the app did not load. Please reload the page.', 'error');
});
