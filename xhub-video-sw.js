/* XHubBD video streaming service worker.
   Uploaded videos are stored as ~450 KB base64 pieces in Firestore.
   Before this, Play downloaded the WHOLE file (18 MB video = ~25 MB
   transfer, 146 MB video = ~200 MB) before anything played — that is
   why play took so long. This worker answers the <video> element's
   HTTP Range requests by fetching ONLY the pieces covering the
   requested bytes, so playback starts after the first ~1-2 MB and
   seeking fetches only the needed part. The MP4s Shah uploads have
   their moov index at the front (faststart), which is what makes
   this possible. */
var PIECE = 450 * 1024;
var API_KEY = "AIzaSyALpMKCObH1t1tvzGwT1Hrfi4frAqqGjXo";
var PROJECT = "xhubbd-7c76e";
var BASE = "https://firestore.googleapis.com/v1/projects/" + PROJECT +
  "/databases/(default)/documents";
var DOC_PREFIX = "projects/" + PROJECT + "/databases/(default)/documents/posts/";

self.addEventListener("install", function (e) { self.skipWaiting(); });
self.addEventListener("activate", function (e) {
  e.waitUntil(self.clients.claim());
});

var mapCache = {};   /* fid -> Promise<{names:[docNameByIdx]}> */
var pieceCache = new Map(); /* fid:idx -> Uint8Array (small LRU) */

function decodeB64(data) {
  var bin = atob(data), arr = new Uint8Array(bin.length);
  for (var i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
  return arr;
}
function batchGet(names) {
  return fetch(BASE + ":batchGet?key=" + API_KEY, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ documents: names })
  }).then(function (r) {
    if (!r.ok) throw new Error("batchGet " + r.status);
    return r.json();
  });
}
function pieceMap(fid, chunks) {
  if (mapCache[fid]) return mapCache[fid];
  /* New uploads use deterministic ids fid_0, fid_1, ... — probe one
     piece; if it exists we never need the (slow) list query. */
  var probe = batchGet([DOC_PREFIX + fid + "_0"]).then(function (rows) {
    var found = rows && rows[0] && rows[0].found;
    if (found && chunks > 0) {
      var names = [];
      for (var i = 0; i < chunks; i++) names.push(DOC_PREFIX + fid + "_" + i);
      return { names: names };
    }
    /* Older uploads: random doc ids — list idx only (tiny), sort. */
    return fetch(BASE + ":runQuery?key=" + API_KEY, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ structuredQuery: {
        select: { fields: [{ fieldPath: "idx" }, { fieldPath: "kind" }] },
        from: [{ collectionId: "posts" }],
        where: { fieldFilter: { field: { fieldPath: "fileId" },
          op: "EQUAL", value: { stringValue: fid } } }
      } })
    }).then(function (r) {
      if (!r.ok) throw new Error("piece list " + r.status);
      return r.json();
    }).then(function (rows) {
      var entries = [];
      (rows || []).forEach(function (row) {
        var d = row.document;
        if (!d || !d.fields) return;
        if (!d.fields.kind || d.fields.kind.stringValue !== "videochunk") return;
        entries.push({ idx: Number(d.fields.idx.integerValue || 0), name: d.name });
      });
      entries.sort(function (a, b) { return a.idx - b.idx; });
      return { names: entries.map(function (e) { return e.name; }) };
    });
  });
  mapCache[fid] = probe.catch(function (e) { delete mapCache[fid]; throw e; });
  return mapCache[fid];
}
function fetchPieces(fid, names, fromIdx, toIdx) {
  var want = [], i;
  for (i = fromIdx; i <= toIdx; i++)
    if (!pieceCache.has(fid + ":" + i)) want.push(i);
  var got = want.length ? batchGet(want.map(function (idx) {
    return names[idx];
  })).then(function (rows) {
    (rows || []).forEach(function (row) {
      if (!row.found) return;
      var f = row.found.fields;
      var idx = Number(f.idx.integerValue || 0);
      pieceCache.set(fid + ":" + idx, decodeB64(f.data.stringValue));
    });
    /* keep at most ~28 pieces (~13 MB) in memory */
    while (pieceCache.size > 28)
      pieceCache.delete(pieceCache.keys().next().value);
  }) : Promise.resolve();
  return got.then(function () {
    var parts = [];
    for (var j = fromIdx; j <= toIdx; j++) {
      var p = pieceCache.get(fid + ":" + j);
      if (!p) throw new Error("piece " + (j + 1) + " missing");
      parts.push(p);
    }
    return parts;
  });
}

self.addEventListener("fetch", function (event) {
  var url = new URL(event.request.url);
  var m = url.pathname.match(/\/xhub-stream\/([\w-]+)$/);
  if (!m) return;
  var fid = m[1];
  var size = Number(url.searchParams.get("size") || 0);
  var chunks = Number(url.searchParams.get("chunks") || 0);
  var mime = url.searchParams.get("mime") || "video/mp4";
  if (!size) { event.respondWith(new Response("no size", { status: 400 })); return; }

  var range = event.request.headers.get("range") || "";
  var rm = range.match(/bytes=(\d*)-(\d*)/);
  var start = 0, end = size - 1;
  if (rm) {
    if (rm[1]) start = Number(rm[1]);
    if (rm[2]) end = Number(rm[2]);
    if (!rm[1] && rm[2]) { /* suffix range: last N bytes */
      start = Math.max(0, size - Number(rm[2])); end = size - 1;
    }
  }
  if (start >= size)
    return event.respondWith(new Response(null, {
      status: 416, headers: { "Content-Range": "bytes */" + size } }));
  /* Cap each response (~1.4 MB) so the browser starts playing fast
     and asks for the next part as it plays, instead of waiting for
     one giant download. */
  var MAX = 3 * PIECE;
  if (end - start + 1 > MAX) end = start + MAX - 1;
  if (end >= size) end = size - 1;

  var fromIdx = Math.floor(start / PIECE);
  var toIdx = Math.floor(end / PIECE);
  event.respondWith(pieceMap(fid, chunks).then(function (map) {
    return fetchPieces(fid, map.names, fromIdx, toIdx);
  }).then(function (parts) {
    var total = 0;
    parts.forEach(function (p) { total += p.length; });
    var buf = new Uint8Array(total), off = 0;
    parts.forEach(function (p) { buf.set(p, off); off += p.length; });
    var sliceStart = start - fromIdx * PIECE;
    var body = buf.subarray(sliceStart, sliceStart + (end - start + 1));
    return new Response(body, {
      status: 206,
      headers: {
        "Content-Type": mime,
        "Content-Range": "bytes " + start + "-" + end + "/" + size,
        "Content-Length": String(body.length),
        "Accept-Ranges": "bytes",
        "Cache-Control": "no-store"
      }
    });
  }).catch(function (e) {
    return new Response("stream error: " + e.message, { status: 502 });
  }));
});
