// us-map.js — loads SVG path data for all 50 states from the @svg-maps/usa
// package via unpkg, exposes US_STATES, and provides projectLatLng().
//
// On first load we fetch the JSON, normalize it, and cache it in
// localStorage so subsequent loads are instant.

(function () {
  // v2 cache key invalidates the broken v1 entry from the unpkg attempt.
  const CACHE_KEY = "us_states_v2";
  // Served from our own /static — no CORS, no CDN dependency at runtime.
  const DATA_URL = "/static/us_states_map.json";

  window.US_STATES = {};
  window.US_STATES_READY = false;

  function _normalize(raw) {
    const out = {};
    const locations = (raw && raw.locations) || [];
    for (const loc of locations) {
      const abbr = (loc.id || "").toUpperCase();
      out[abbr] = {
        name: loc.name,
        path: loc.path,
      };
    }
    return out;
  }

  function _loadFromCache() {
    try {
      const raw = localStorage.getItem(CACHE_KEY);
      if (!raw) return null;
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === "object") return parsed;
    } catch (_) {}
    return null;
  }

  function _saveToCache(states) {
    try {
      localStorage.setItem(CACHE_KEY, JSON.stringify(states));
    } catch (_) {}
  }

  window.loadUSStates = async function () {
    let states = _loadFromCache();
    if (states) {
      window.US_STATES = states;
      window.US_STATES_READY = true;
      window.dispatchEvent(new CustomEvent("us-states-ready"));
      return states;
    }
    const resp = await fetch(DATA_URL, { cache: "force-cache" });
    const raw = await resp.json();
    states = _normalize(raw);
    _saveToCache(states);
    window.US_STATES = states;
    window.US_STATES_READY = true;
    window.dispatchEvent(new CustomEvent("us-states-ready"));
    return states;
  };

  // Projection — Albers USA-like tuned for the @svg-maps/usa viewBox.
  // The viewBox is "192 9 1028 746"; this maps lat/lng into that space
  // well enough for showing city dots on the right state.
  window.projectLatLng = function (lat, lng) {
    if (typeof lat !== "number" || typeof lng !== "number") return null;

    // Contiguous US
    if (lat > 24 && lat < 50 && lng > -125 && lng < -66) {
      const x = ((lng + 125) / (-66 - -125)) * 1028 + 192;
      const y = ((50 - lat) / (50 - 24)) * 746 + 9;
      return { x, y };
    }
    // Alaska — squeezed into lower-left
    if (lat > 50) {
      const x = 280;
      const y = 600;
      return { x, y };
    }
    // Hawaii — placed near south-west
    if (lng < -150) {
      const x = 420;
      const y = 690;
      return { x, y };
    }
    return null;
  };

  window.US_REGIONS = {
    western: ["AK", "AZ", "CA", "CO", "HI", "ID", "MT", "NV", "NM", "OR", "UT", "WA", "WY"],
    central: ["AL", "AR", "IL", "IA", "KS", "LA", "MN", "MS", "MO", "NE", "ND", "OK", "SD", "TX", "WI"],
    eastern: [
      "CT", "DE", "FL", "GA", "IN", "KY", "ME", "MD", "MA", "MI",
      "NH", "NJ", "NY", "NC", "OH", "PA", "RI", "SC", "TN", "VT", "VA", "WV",
    ],
  };

  // Optional: a lookup from full state name → abbr (used when joining
  // the scraper's "scraped_cities" array, which uses full state names).
  window.STATE_NAME_TO_ABBR = {};
  window.addEventListener("us-states-ready", function () {
    for (const abbr of Object.keys(window.US_STATES)) {
      const name = window.US_STATES[abbr].name;
      if (name) window.STATE_NAME_TO_ABBR[name] = abbr;
    }
  });
})();
