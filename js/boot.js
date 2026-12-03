// @part boot — Start-up: sign-in starts once Firebase is ready (must load last of the parts)
if (window.cloudReady) {
    _cloudReadyFired = true;
    setupAuth();
} else {
    document.addEventListener('cloud-ready', () => {
        _cloudReadyFired = true;
        setupAuth();
    });
}
__otPartLoaded('boot');
