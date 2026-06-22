// Minimal service worker — no caching beyond what the browser already does.
// On activate, also nuke any previously created caches so a broken first-run
// (e.g. stale us-map.js pointing at unpkg) can't pin itself in place.
self.addEventListener("install", () => {
  self.skipWaiting();
});
self.addEventListener("activate", (event) => {
  event.waitUntil(
    Promise.all([
      self.clients.claim(),
      caches.keys().then((keys) => Promise.all(keys.map((k) => caches.delete(k)))),
    ])
  );
});
