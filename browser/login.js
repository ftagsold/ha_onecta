// Headless-browser login engine for the Daikin Onecta hosted login (Gigya/CDC).
//
// The Rust service builds the OIDC authorize URL (with PKCE) and invokes this
// script. We drive a real Chromium through the hosted login — which the plain
// HTTP flow cannot do reliably — and capture the `daikinunified://cdc/?code=...`
// redirect via CDP. The authorization code is printed as a single JSON line on
// stdout; everything else goes to stderr.
//
// CAPTCHA: a real browser session rarely triggers Gigya's risk-based CAPTCHA,
// and its threshold resets over time / after a success. If an image/text
// CAPTCHA does appear and CAPTCHA_OCR=1, we solve it ourselves with OCR
// (tesseract.js) — no third-party service. Google reCAPTCHA cannot be solved by
// an own solver (by design); we detect it and report it so the operator can
// bootstrap interactively once.
//
// Env (set by src/browser.rs):
//   AUTH_ENDPOINT, CLIENT_ID, REDIRECT_URI, SCOPE, DAIKIN_EMAIL, DAIKIN_PASSWORD
// Optional:
//   PW_CHROME (Chromium executablePath), HEADLESS (default "1"),
//   CAPTCHA_OCR ("1" enables tesseract.js OCR for image CAPTCHAs).
//
// Output (stdout, one JSON line):
//   {"code": "...", "verifier": "..."}            on success
//   {"error": "<reason>", "detail": "..."}        on failure

const { chromium } = require('playwright-core');
const crypto = require('crypto');

const log = (...a) => console.error('[login]', ...a);
const AUTH_ENDPOINT = process.env.AUTH_ENDPOINT;
const CLIENT_ID = process.env.CLIENT_ID;
const REDIRECT_URI = process.env.REDIRECT_URI;
const SCOPE = process.env.SCOPE;
const EMAIL = process.env.DAIKIN_EMAIL;
const PASS = process.env.DAIKIN_PASSWORD;
const REDIRECT_PREFIX = REDIRECT_URI ? REDIRECT_URI.split('://')[0] + '://' : 'daikinunified://';
const EXE = process.env.PW_CHROME || undefined;
const HEADLESS = process.env.HEADLESS !== '0';
const OCR = process.env.CAPTCHA_OCR === '1';

function emit(obj) { process.stdout.write(JSON.stringify(obj) + '\n'); }
const b64url = b => b.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');

async function handleConsent(page) {
  const boxes = await page.$$('input[type=checkbox]:visible').catch(() => []);
  if (!boxes.length) return false;
  let acted = false;
  for (const b of boxes) {
    const checked = await b.isChecked().catch(() => true);
    if (checked) continue;
    const label = await b.evaluate(el => {
      const id = el.id;
      let t = '';
      if (id) { const l = document.querySelector(`label[for="${CSS.escape(id)}"]`); if (l) t = l.textContent; }
      if (!t && el.closest('label')) t = el.closest('label').textContent;
      if (!t && el.parentElement) t = el.parentElement.textContent;
      return (t || '').trim();
    }).catch(() => '');
    const required = /acknowledge|terms of use|privacy notice|zustimm|akzeptier|datenschutz|nutzungsbeding/i.test(label);
    const marketing = /contacted|marketing|newsletter|e-?mail|phone|telefon|kontakt/i.test(label);
    if (required && !marketing) {
      await b.check().catch(() => b.click().catch(() => {}));
      acted = true;
      log('consent: checked', label.slice(0, 40));
    }
  }
  const cont = await page.$('input.gigya-input-submit:visible, input[type=button]:visible, input[type=submit]:visible, button[type=submit]:visible, button:has-text("Continue")');
  if (cont) { await cont.click().catch(() => {}); acted = true; log('consent: continue clicked'); }
  if (acted) await page.waitForTimeout(4000);
  return acted;
}

async function detectCaptcha(page) {
  return await page.evaluate(() => {
    const vis = el => { const r = el.getBoundingClientRect(); const s = getComputedStyle(el); return r.width > 0 && r.height > 0 && s.visibility !== 'hidden' && s.display !== 'none'; };
    const recaptcha = !!document.querySelector('iframe[src*="recaptcha"], .g-recaptcha, [data-sitekey]') || !!window.grecaptcha;
    const other = !!document.querySelector('iframe[src*="arkose"], iframe[src*="funcaptcha"], iframe[src*="hcaptcha"]');
    // Gigya image/text captcha: an <img> whose src/id references captcha plus a text input.
    let imageCaptcha = null, inputSel = null;
    const img = [...document.querySelectorAll('img')].find(i => /captcha/i.test(i.src + ' ' + i.id + ' ' + i.className) && vis(i));
    if (img) {
      imageCaptcha = img.src;
      const inp = [...document.querySelectorAll('input[type=text]')].find(i => /captcha/i.test(i.name + ' ' + i.id) && vis(i));
      inputSel = inp ? (inp.id ? '#' + inp.id : `input[name="${inp.name}"]`) : null;
    }
    return { recaptcha, other, imageCaptcha, inputSel };
  });
}

async function solveImageCaptcha(page, cap) {
  if (!OCR) return false;
  let Tesseract;
  try { Tesseract = require('tesseract.js'); } catch { log('tesseract.js not installed; cannot OCR'); return false; }
  try {
    const el = await page.$(`img[src="${cap.imageCaptcha}"]`);
    if (!el) return false;
    const buf = await el.screenshot();
    const { data } = await Tesseract.recognize(buf, 'eng', { tessedit_char_whitelist: 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789' });
    const text = (data.text || '').replace(/[^A-Za-z0-9]/g, '').trim();
    log('OCR captcha guess:', text);
    if (!text || !cap.inputSel) return false;
    await page.fill(cap.inputSel, text);
    return true;
  } catch (e) { log('OCR failed:', String(e).slice(0, 150)); return false; }
}

(async () => {
  if (!AUTH_ENDPOINT || !CLIENT_ID || !REDIRECT_URI || !SCOPE || !EMAIL || !PASS) {
    emit({ error: 'missing AUTH_ENDPOINT/CLIENT_ID/REDIRECT_URI/SCOPE/DAIKIN_EMAIL/DAIKIN_PASSWORD' });
    return;
  }
  // Build the authorize URL and PKCE here; return the verifier so Rust can
  // perform the token exchange.
  const verifier = b64url(crypto.randomBytes(48));
  const challenge = b64url(crypto.createHash('sha256').update(verifier).digest());
  const authorizeUrl = new URL(AUTH_ENDPOINT);
  for (const [k, v] of Object.entries({
    response_type: 'code',
    client_id: CLIENT_ID,
    redirect_uri: REDIRECT_URI,
    scope: SCOPE,
    state: b64url(crypto.randomBytes(12)),
    code_challenge: challenge,
    code_challenge_method: 'S256',
  })) authorizeUrl.searchParams.set(k, v);

  // Emit the captured code (if any). Returns true when done.
  const emitCode = () => {
    if (!captured || !/[?&]code=/.test(captured)) return false;
    emit({ code: new URL(captured).searchParams.get('code'), verifier });
    return true;
  };
  const fail = (error, detail) => emit({ error, detail });

  const browser = await chromium.launch({
    executablePath: EXE,
    headless: HEADLESS,
    args: ['--no-sandbox', '--disable-dev-shm-usage'], // required when running as root in a container
  });
  // Use the browser's default (desktop) user agent: the mobile UA makes the
  // Daikin IdP abort the navigation to the custom-scheme redirect.
  const ctx = await browser.newContext();
  const page = await ctx.newPage();
  const cdp = await ctx.newCDPSession(page);
  await cdp.send('Network.enable');
  let captured = null;
  const grab = u => { if (u && u.startsWith(REDIRECT_PREFIX) && !captured) captured = u; };
  cdp.on('Network.requestWillBeSent', e => { grab(e.request && e.request.url); grab(e.documentURL); });
  cdp.on('Network.responseReceived', e => { const h = (e.response && e.response.headers) || {}; grab(h.location || h.Location); });

  try {
    // A redirect chain through the custom scheme can abort the main navigation;
    // ignore that and keep going — the login form still loads.
    await page.goto(authorizeUrl.toString(), { waitUntil: 'domcontentloaded', timeout: 30000 })
      .catch(e => log('goto note:', String(e).slice(0, 80)));
    await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});
    if (emitCode()) return;

    // Wait for the Gigya screen-set to finish rendering (it is slower in a
    // container than a fixed delay allows).
    // The screen-set contains hidden duplicates (register + login forms); the
    // `:visible` pseudo-class picks the visible login inputs.
    const emailSel = 'input[name="username"]:visible, input[name="loginID"]:visible, input[type=email]:visible';
    const email = await page.waitForSelector(emailSel, { timeout: 20000 }).catch(() => null);
    if (email) { await email.fill(EMAIL); log('email filled'); }
    else log('no email field found');

    let pw = await page.waitForSelector('input[type=password]:visible', { timeout: 10000 }).catch(() => null);
    if (!pw) {
      const cont = await page.$('input[type=submit]:visible, button[type=submit]:visible, a.gigya-input-submit');
      if (cont) { await cont.click().catch(() => {}); }
      pw = await page.waitForSelector('input[type=password]:visible', { timeout: 10000 }).catch(() => null);
    }
    if (pw) { await pw.fill(PASS); log('password filled'); }
    else log('no password field found');

    const submit = async () => {
      // Enter in the password field is the most reliable way to submit the
      // Gigya login form (there are several visible submit buttons on the page).
      const p = await page.$('input[type=password]:visible');
      if (p) await p.press('Enter').catch(() => {});
      const s = await page.$('input.gigya-input-submit:visible, a.gigya-input-submit, input[type=submit]:visible, button[type=submit]:visible');
      if (s) await s.click().catch(() => {});
    };
    await submit();
    await page.waitForTimeout(4000);

    // First login may show a one-time consent ("Permissions") screen: tick the
    // required acknowledgement checkboxes (Terms of Use / Privacy Notice) — but
    // never the optional marketing ones — and click Continue.
    await handleConsent(page);

    // Wait for a code, handling a CAPTCHA if one appears.
    for (let i = 0; i < 40 && !captured; i++) {
      await page.waitForTimeout(500);
      if (i === 6 || i === 14) {
        const cap = await detectCaptcha(page).catch(() => ({}));
        if (cap.recaptcha) return fail('captcha_recaptcha', 'Google reCAPTCHA cannot be solved by an own solver; bootstrap once with AUTH_MODE=interactive.');
        if (cap.other) return fail('captcha_unsupported', 'Arkose/hCaptcha detected.');
        if (cap.imageCaptcha) {
          log('image CAPTCHA detected');
          if (!(await solveImageCaptcha(page, cap))) return fail('captcha_image_unsolved', 'Enable CAPTCHA_OCR=1 or bootstrap interactively.');
          await submit();
        }
      }
    }

    if (!emitCode()) fail('no_code', `final URL: ${page.url()}`);
  } catch (e) {
    fail('exception', String(e).slice(0, 300));
  } finally {
    await browser.close().catch(() => {});
  }
})();
