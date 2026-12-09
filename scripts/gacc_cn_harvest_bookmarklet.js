/*
 * Meridian: GACC drop-day harvest bookmarklet.
 *
 * Install:  .venv/bin/python gacc_cn.py bookmarklet   (prints the javascript: URL
 *           to paste into a new Chrome bookmark). Background and runbook:
 *           dev_notes/2026-12-09-gacc-cn-drop-day-harvest.md
 *
 * Why a bookmarklet: GACC's Chinese pages sit behind a JS-challenge WAF that
 * only a real, person-driven browser passes, and the 19-digit spreadsheet ids
 * only appear once the WPS viewer in each article has rendered. This script
 * runs inside that real browser, so it needs no WAF workaround of its own: it
 * reads what the page already shows the person.
 *
 * It does NOT decide which tables matter. It collects every table-looking
 * article link (title contains 总值表 or 量值表) with its id, and hands the lot
 * to `gacc_cn.py harvest-ingest`, which applies the same title classifier and
 * DB dedup as the unattended walk. One classifier, in Python.
 *
 * Two modes:
 *   - On the 统计快讯 index: opens each table article in an off-screen frame,
 *     waits for its viewer, reads the id. Sequential, one article at a time.
 *   - On a single article page: reads that page's id and adds it to a list kept
 *     in this browser (localStorage), for when the frame route fails.
 *
 * Output is a JSON payload shown in an overlay with a Copy button. Then:
 *     pbpaste | .venv/bin/python gacc_cn.py harvest-ingest -
 *
 * Block comments only: the bookmarklet is this file URL-encoded verbatim.
 */
(async () => {
  const ARTICLE_RE = /\/(?:customs|tjs)\/\d{4}-\d{2}\/\d{2}\/article_\d+\.html$/;
  const TABLE_RE = /总值表|量值表/;
  const ID_RE = /^\d{19}$/;
  const STORE_KEY = 'meridianGaccHarvest';
  const FRAME_TIMEOUT_MS = 45000;
  const PAGE_TIMEOUT_MS = 20000;

  const old = document.getElementById('meridian-harvest');
  if (old) old.remove();
  const box = document.createElement('div');
  box.id = 'meridian-harvest';
  box.style.cssText = 'position:fixed;top:12px;right:12px;z-index:2147483647;' +
    'width:520px;max-height:85vh;overflow:auto;background:#fff;color:#111;' +
    'border:2px solid #052962;border-radius:6px;padding:12px;' +
    'font:13px/1.4 -apple-system,Helvetica,Arial,sans-serif;' +
    'box-shadow:0 4px 18px rgba(0,0,0,.3)';
  const log = document.createElement('div');
  box.innerHTML = '<b>Meridian GACC harvest</b> ' +
    '<a href="#" id="meridian-harvest-close" style="float:right">close</a><hr>';
  box.appendChild(log);
  document.body.appendChild(box);
  document.getElementById('meridian-harvest-close').onclick = (e) => {
    e.preventDefault(); box.remove();
  };
  const say = (msg) => {
    const p = document.createElement('div');
    p.textContent = msg;
    log.appendChild(p);
  };
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  /* The id is the title of the rendered WPS viewer's own document. The top
     page also carries a 19-digit template asset id, so never regex its HTML. */
  const idIn = (doc) => {
    if (!doc) return null;
    for (const f of doc.querySelectorAll('iframe')) {
      try {
        const t = ((f.contentDocument && f.contentDocument.title) || '').trim();
        if (ID_RE.test(t)) return t;
      } catch (e) { /* cross-origin frame: not the viewer */ }
    }
    return null;
  };
  const waitForId = async (getDoc, timeoutMs) => {
    const until = Date.now() + timeoutMs;
    while (Date.now() < until) {
      let doc = null;
      try { doc = getDoc(); } catch (e) { doc = null; }
      const id = idIn(doc);
      if (id) return id;
      await sleep(500);
    }
    return null;
  };

  const showPayload = (articles) => {
    const payload = {
      kind: 'meridian-gacc-cn-harvest',
      version: 1,
      page_url: location.href,
      harvested_at: new Date().toISOString(),
      user_agent: navigator.userAgent,
      articles: articles,
    };
    const ta = document.createElement('textarea');
    ta.value = JSON.stringify(payload, null, 1);
    ta.style.cssText = 'width:100%;height:160px;font:11px monospace;margin-top:8px';
    const btn = document.createElement('button');
    btn.textContent = 'Copy';
    btn.style.cssText = 'margin-top:6px;padding:4px 14px;font-weight:bold';
    btn.onclick = () => {
      ta.focus(); ta.select();
      /* navigator.clipboard needs a secure context; these pages are HTTP-only. */
      const ok = document.execCommand('copy');
      btn.textContent = ok ? 'Copied' : 'Copy failed: select the text and press Cmd+C';
    };
    const how = document.createElement('div');
    how.style.marginTop = '6px';
    how.textContent = 'Then, in the meridian folder: ' +
      'pbpaste | .venv/bin/python gacc_cn.py harvest-ingest -';
    log.appendChild(ta);
    log.appendChild(btn);
    log.appendChild(how);
  };

  /* Article mode: one page, its id, accumulated across pages in this browser. */
  if (ARTICLE_RE.test(location.pathname)) {
    say('Article page: waiting for the spreadsheet viewer…');
    const id = await waitForId(() => document, PAGE_TIMEOUT_MS);
    let list = [];
    try { list = JSON.parse(localStorage.getItem(STORE_KEY) || '[]'); } catch (e) { list = []; }
    const url = location.origin + location.pathname;
    list = list.filter((a) => a.url !== url);
    list.push({ url: url, title: document.title.trim(), attachment_id: id,
                error: id ? null : 'viewer did not render an id' });
    try { localStorage.setItem(STORE_KEY, JSON.stringify(list)); } catch (e) { /* ignore */ }
    say(id ? ('Found id ' + id + '.') : 'No id found: has the table finished loading?');
    say(list.length + ' article(s) collected so far in this browser. Open the next ' +
        'article and click the bookmark again, or copy the list below.');
    const clear = document.createElement('button');
    clear.textContent = 'Clear collected list';
    clear.style.marginLeft = '8px';
    clear.onclick = () => { localStorage.removeItem(STORE_KEY); clear.textContent = 'Cleared'; };
    showPayload(list);
    log.appendChild(clear);
    return;
  }

  /* Index mode: every table-looking article link on this page. */
  const seen = new Set();
  const links = [];
  for (const a of document.querySelectorAll('a[href]')) {
    let url;
    try { url = new URL(a.getAttribute('href'), location.href); } catch (e) { continue; }
    url.hash = ''; url.search = '';
    const title = ((a.getAttribute('title') || a.textContent) || '').trim();
    if (!ARTICLE_RE.test(url.pathname) || !TABLE_RE.test(title)) continue;
    if (seen.has(url.href)) continue;
    seen.add(url.href);
    links.push({ url: url.href, title: title });
  }
  if (!links.length) {
    say('No table articles found on this page. Is this the 统计快讯 index ' +
        '(http://tjs.customs.gov.cn/tjs/sjgb/tjkx/index.html), fully loaded?');
    return;
  }
  say(links.length + ' table article(s) on this page. Reading ids one at a time ' +
      '(each takes a few seconds)…');
  const results = [];
  for (const link of links) {
    const frame = document.createElement('iframe');
    /* Off-screen but full-size: the viewer may not render in a 0×0 frame. */
    frame.style.cssText = 'position:fixed;left:-12000px;top:0;width:1200px;height:900px';
    frame.src = link.url;
    document.body.appendChild(frame);
    const id = await waitForId(() => frame.contentDocument, FRAME_TIMEOUT_MS);
    frame.remove();
    results.push({ url: link.url, title: link.title, attachment_id: id,
                   error: id ? null : 'no id within ' + (FRAME_TIMEOUT_MS / 1000) + 's' });
    say((id ? '✓ ' + id : '✗ no id') + '  ' + link.title);
  }
  const got = results.filter((r) => r.attachment_id).length;
  say(got + ' of ' + results.length + ' ids read.' + (got < results.length
    ? ' For any ✗, open that article and click the bookmark there.' : ''));
  showPayload(results);
})();
