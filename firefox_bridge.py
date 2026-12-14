#!/usr/bin/env python3
"""
firefox_bridge.py — پل فایرفاکس واقعی برای پلتفرم چت (نسخه‌ی ۲)

نسخه‌ی ۲: هر دستور سقف زمان دارد و صف را قفل نمی‌کند، کلیک روی عنصر مخفی و تایپ متن بلند
دیگر تایم‌اوت نمی‌خورَد، eval خطای واضح برمی‌گرداند و فریم زنده هیچ‌وقت متوقف نمی‌شود.
این فایل باید جایگزین firefox_bridge.py قبلی شود (همان روش اجرا).

این اسکریپت روی کامپیوتر شما اجرا می‌شه (نه داخل sandbox) و:
1. یه فایرفاکس واقعی رو باز می‌کنه (با کوکی، لاگین، GPU، همه چیز واقعی)
2. یه WebSocket server روی ws://localhost:8770 راه می‌اندازه
3. یه local CORS proxy روی http://localhost:8771 راه می‌اندازه (برای حالت iframe داخل HTML)
4. یه endpoint برای live proxy finder داره (لیست تازه از GitHub + تست موازی)
5. موس/کیبورد واقعی رو از طریق WebSocket در اختیار AI قرار می‌ده

روش اجرا:
    python3 firefox_bridge.py

بعد فایل chat-platform.html رو تو مرورگر باز کن و حالت «🦊 فایرفاکس واقعی» رو انتخاب کن.

نیازها:
    pip install playwright websockets aiohttp
    python3 -m playwright install firefox
"""

import asyncio
import json
import base64
import os
import sys
import time
import traceback
import subprocess
from urllib.parse import urlparse

try:
    import websockets
    from websockets.server import serve
except ImportError:
    print("ERROR: pip install websockets"); sys.exit(1)

try:
    from playwright.async_api import async_playwright
except ImportError:
    print("ERROR: pip install playwright && python3 -m playwright install firefox"); sys.exit(1)

try:
    import aiohttp
    from aiohttp import web
except ImportError:
    print("ERROR: pip install aiohttp"); sys.exit(1)

# ===== تنظیمات =====
WS_PORT = 8770          # WebSocket برای کنترل فایرفاکس
PROXY_PORT = 8771       # local CORS proxy
USER_DATA_DIR = os.path.expanduser("~/.firefox_bridge_profile")  # پروفایل دائمی (کوکی و لاگین حفظ می‌شه)
VIEWPORT = {"width": 1280, "height": 800}

# ===== نسخه و زمان‌بندی (نسخه‌ی ۲) =====
BRIDGE_VERSION = 2
FRAME_INTERVAL = 1.5      # فاصله‌ی فریم‌های زنده (ثانیه)
MAX_EVAL_RESULT = 6000    # حداکثر کاراکتر از نتیجه‌ی eval که عیناً برمی‌گردد
# سقف زمان هر دستور (میلی‌ثانیه). دستوری که بیشتر طول بکشد لغو می‌شود و جا را برای بقیه باز می‌کند.
TIMEOUTS = {
    "navigate": 45000, "snap": 15000, "screenshot": 8000, "login-check": 8000,
    "click": 8000, "dblclick": 8000, "rightclick": 8000, "type": 20000,
    "press": 5000, "keydown": 5000, "keyup": 5000, "scroll": 5000, "mousemove": 5000,
    "drag": 15000, "eval": 15000, "wait": 61000, "back": 25000, "forward": 25000,
    "reload": 35000, "get_cookies": 5000, "set_cookie": 5000, "fill_form": 30000,
    "probe": 4000,
}
DEFAULT_TIMEOUT = 15000
action_lock = None       # قفل صف اکشن‌ها (داخل event loop ساخته می‌شود)
last_frame = None        # آخرین فریم زنده (data URL)
last_frame_ts = 0.0
current_title = ""
frame_errors = 0


# ===== متغیرهای سراسری =====
browser = None
context = None
page = None
playwright_inst = None
ws_clients = set()  # همه کلاینت‌های متصل (HTML ها)

# ====================================================================
# ۱) لانچ فایرفاکس واقعی با پروفایل دائمی
# ====================================================================
async def launch_firefox(headless=False):
    global browser, context, page, playwright_inst, current_title
    print(f"[bridge] در حال لانچ فایرفاکس (headless={headless})...")
    playwright_inst = await async_playwright().start()
    # پروفایل دائمی — کوکی و لاگین حفظ می‌شه بین اجراها
    os.makedirs(USER_DATA_DIR, exist_ok=True)
    try:
        context = await playwright_inst.firefox.launch_persistent_context(
            USER_DATA_DIR,
            headless=headless,
            viewport=VIEWPORT,
            # anti-bot: این موارد رو فایرفاکس خودش داره، ولی چند تا اضافه کنیم
            args=[],
            firefox_user_prefs={
                "dom.webdriver.enabled": False,           # navigator.webdriver=false
                "use_self_serv1": False,
                "media.peerconnection.enabled": False,    # WebRTC leak
                "privacy.resistFingerprinting": False,
                "general.useragent.override": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:144.0) Gecko/20100101 Firefox/144.0",
            }
        )
    except Exception as e:
        print(f"[bridge] launch_persistent_context failed: {e}")
        print("[bridge] تلاش با headless=True...")
        context = await playwright_inst.firefox.launch_persistent_context(
            USER_DATA_DIR, headless=True, viewport=VIEWPORT,
            firefox_user_prefs={"dom.webdriver.enabled": False}
        )
    if not context.pages:
        page = await context.new_page()
    else:
        page = context.pages[0]
    await page.set_viewport_size(VIEWPORT)
    # هر عملیات Playwright به‌طور پیش‌فرض حداکثر ۱۵ ثانیه صبر می‌کند (قبلاً ۳۰ ثانیه بود)
    page.set_default_timeout(15000)
    page.set_default_navigation_timeout(45000)
    try:
        current_title = await asyncio.wait_for(page.title(), 3)
    except Exception:
        current_title = ""
    # گوش دادن به console messages
    page.on("console", lambda msg: print(f"[ff-console] {msg.type}: {msg.text[:200]}"))
    page.on("pageerror", lambda err: print(f"[ff-error] {err}"))
    # گوش دادن به navigation
    async def on_nav(frame):
        global current_title
        if frame == page.main_frame:
            try:
                await asyncio.wait_for(broadcast({"type": "navigation", "url": page.url, "title": current_title}), 5)
            except Exception:
                pass
            # عنوان صفحه را با سقف زمان بگیر؛ اگر صفحه مشغول است، عنوان قبلی می‌ماند
            try:
                current_title = await asyncio.wait_for(page.title(), 3)
            except Exception:
                pass
    page.on("framenavigated", lambda f: asyncio.create_task(on_nav(f)))
    print(f"[bridge] ✅ فایرفاکس لانچ شد. پروفایل: {USER_DATA_DIR}")
    return page

# ====================================================================
# ۲) اجرای دستورات دریافتی از WebSocket (موس/کیبورد واقعی)
# ====================================================================
# دستورهای «دیدن»: بدون معطلی و مستقل از صف اکشن‌ها اجرا می‌شوند
SENSE_ACTIONS = {"snap", "screenshot", "login-check", "get_cookies", "probe"}


def get_action_lock():
    global action_lock
    if action_lock is None:
        action_lock = asyncio.Lock()
    return action_lock


def timeout_for(cmd):
    """سقف زمان دستور (میلی‌ثانیه) از جدول TIMEOUTS؛ wait به اندازه‌ی خودش به‌علاوه‌ی حاشیه"""
    action = cmd.get("action")
    t = TIMEOUTS.get(action, DEFAULT_TIMEOUT)
    if action == "wait":
        try:
            t = min(int(cmd.get("value", 1000)), 55000) + 5000
        except Exception:
            pass
    if action == "eval":
        # فرستنده می‌تواند برای eval سقف بیشتری بخواهد (حداکثر ۵۵ ثانیه)
        try:
            t = min(max(int(cmd.get("timeout") or 0), TIMEOUTS["eval"]), 55000)
        except Exception:
            pass
    return t


async def page_is_frozen():
    """آیا صفحه به جاوااسکریپت پاسخ نمی‌دهد؟ (حلقه‌ی بی‌نهایت یا اسکریپت خیلی سنگین)"""
    if not page:
        return False
    try:
        await asyncio.wait_for(page.evaluate("() => 1"), 3)
        return False
    except Exception:
        return True


def hidden_reason(info):
    """اگر عنصر روی صفحه دیده نمی‌شود، علتش را برمی‌گرداند"""
    if not info:
        return "نامشخص"
    if info.get("display") == "none":
        return "display:none"
    if info.get("visibility") == "hidden":
        return "visibility:hidden"
    try:
        if float(info.get("opacity", 1)) == 0:
            return "opacity:0"
    except Exception:
        pass
    if info.get("w", 0) < 1 or info.get("h", 0) < 1:
        return "اندازه‌ی صفر"
    return ""


def _short_err(e):
    """اولین خط پیام خطای Playwright (بدونه call log)"""
    s = str(e).strip().split("\n")[0]
    return s[:300]


JS_EL_INFO = r"""el => {
    const r = el.getBoundingClientRect();
    const cs = getComputedStyle(el);
    const top = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
    return {
        x: r.left, y: r.top, w: r.width, h: r.height,
        tag: el.tagName, type: el.type || '',
        display: cs.display, visibility: cs.visibility, opacity: cs.opacity,
        pointerEvents: cs.pointerEvents, disabled: !!el.disabled,
        hit: !!top && (top === el || el.contains(top) || top.contains(el))
    };
}"""
JS_EL_CLICK = "el => { try { if (el.scrollIntoView) el.scrollIntoView({block:'center'}); try { el.focus(); } catch (e) {} el.click(); return true; } catch (e) { return String(e); } }"
JS_EL_FOCUS = "el => { try { el.focus(); return document.activeElement === el || el.contains(document.activeElement); } catch (e) { return false; } }"
# گزینه‌های یک منوی انتخاب (select)
JS_SELECT_OPTIONS = "el => Array.from(el.options).slice(0, 15).map(function(o){ return { value: o.value, label: (o.textContent || '').trim().slice(0, 40), selected: o.selected }; })"
# انتخاب گزینه با جاوااسکریپت (برای منوی مخفی) — رویدادهای input و change هم اجرا می‌شوند تا سایت متوجه تغییر شود
JS_SELECT_SET = """(el, value) => { el.value = value;
    el.dispatchEvent(new Event('input', { bubbles: true }));
    el.dispatchEvent(new Event('change', { bubbles: true }));
    return el.options[el.selectedIndex] ? el.options[el.selectedIndex].textContent.trim() : ''; }"""
JS_CHECK_SET = """(el, want) => { el.checked = want;
    el.dispatchEvent(new Event('input', { bubbles: true }));
    el.dispatchEvent(new Event('change', { bubbles: true }));
    return el.checked; }"""

# تشخیص لاگین — همان منطق نسخه‌ی ۱
JS_DETECT_LOGIN = r"""(qsa, vis, visibleText) => {
    const loginKeywords = /login|log in|sign in|signin|log-in|sign-in|welcome back|ورود|sign up|signup|sign-up|register|ثبت نام|ثبت‌نام|create account|create an account|عضویت/i;
    const urlLower = location.href.toLowerCase();
    const urlHasLogin = /login|signin|sign-in|signup|sign-up|register|auth|account\/login|\/login|\/signin|\/signup/.test(urlLower);
    const forms = qsa('form');
    const loginForms = forms.filter(function(f){
        const inputs = f.querySelectorAll('input');
        const hasPassword = Array.from(inputs).some(function(i){ return i.type === 'password'; });
        const hasEmailOrUser = Array.from(inputs).some(function(i){
            const t = (i.type || '').toLowerCase();
            const n = (i.name || '').toLowerCase();
            const p = (i.placeholder || '').toLowerCase();
            const at = (i.getAttribute('autocomplete') || '').toLowerCase();
            return t === 'email' || n.indexOf('email') >= 0 || n.indexOf('user') >= 0 || n.indexOf('account') >= 0 || n.indexOf('username') >= 0 || p.indexOf('email') >= 0 || p.indexOf('user') >= 0 || at.indexOf('email') >= 0 || at.indexOf('username') >= 0 || t === 'text';
        });
        return hasPassword && hasEmailOrUser;
    });
    const loginButtons = qsa('button, a, input[type=submit], [role=button]').filter(function(b){
        return loginKeywords.test(visibleText(b).toLowerCase());
    });
    const logoutLinks = qsa('a, button').filter(function(b){
        return /logout|log out|sign out|خروج|خروج از حساب|signout/.test(visibleText(b).toLowerCase());
    });
    const accountMenu = qsa('[class*=user], [class*=account], [class*=profile], [class*=avatar], [class*=UserMenu]').filter(function(el){ return vis(el); });
    const isLoggedOut = (loginForms.length > 0 || loginButtons.length > 0 || urlHasLogin) && logoutLinks.length === 0;
    const isLoggedIn = logoutLinks.length > 0 || (accountMenu.length > 0 && loginForms.length === 0);
    let recommendation = '';
    if (isLoggedOut) {
        recommendation = '⚠️ کاربر لاگین نکرده — به کاربر بگو اول لاگین کنه یا ساین‌آپ کنه، بعد ادامه بده. خودت اطلاعات حساس (پسورد/ایمیل) وارد نکن.';
    } else if (isLoggedIn) {
        recommendation = '✅ کاربر لاگین کرده — می‌تونی ادامه بدی.';
    }
    return {
        urlHasLogin: urlHasLogin,
        hasLoginForm: loginForms.length > 0,
        hasLoginButton: loginButtons.length > 0,
        isLoggedOut: isLoggedOut,
        isLoggedIn: isLoggedIn,
        loginFormCount: loginForms.length,
        loginButtonCount: loginButtons.length,
        loginButtonLabels: loginButtons.slice(0, 5).map(function(b){ return visibleText(b).slice(0, 40); }),
        recommendation: recommendation
    };
}"""

# اسنپ‌شات صفحه: متن، دکمه‌ها، لینک‌ها، فیلدها (با مشخصات دیده‌شدن)، ادیتورها، بوم نقاشی و اشیای سراسری نمودار
# توابع کمکی مشترکِ همه‌ی اسکریپت‌های داخل صفحه
JS_HELPERS = r"""    function qs(s){ try { return document.querySelector(s); } catch (e) { return null; } }
    function qsa(s){ try { return Array.from(document.querySelectorAll(s)); } catch (e) { return []; } }
    function vis(el){
        if (!el) return false;
        const r = el.getBoundingClientRect();
        const cs = getComputedStyle(el);
        return r.width > 0 && r.height > 0 && cs.display !== 'none' && cs.visibility !== 'hidden' && cs.opacity !== '0';
    }
    function rect(el){
        if (!el) return null;
        const r = el.getBoundingClientRect();
        return { x: Math.round(r.x), y: Math.round(r.y), w: Math.round(r.width), h: Math.round(r.height) };
    }
    function visibleText(el){
        if (!el) return '';
        if (!vis(el)) return '';
        return (el.innerText || el.textContent || '').trim().slice(0, 500);
    }
    function buildSelector(el){
        if (!el) return '';
        try {
            if (el.id) return '#' + CSS.escape(el.id);
            if (el.getAttribute('data-testid')) return '[data-testid="' + el.getAttribute('data-testid') + '"]';
            if (el.getAttribute('name')) return el.tagName.toLowerCase() + '[name="' + el.getAttribute('name') + '"]';
            if (el.getAttribute('data-test')) return '[data-test="' + el.getAttribute('data-test') + '"]';
            const path = [];
            let cur = el, depth = 0;
            while (cur && cur.nodeType === 1 && depth < 5) {
                let part = cur.tagName.toLowerCase();
                if (cur.id) { path.unshift('#' + CSS.escape(cur.id)); break; }
                if (cur.className && typeof cur.className === 'string') {
                    const cls = cur.className.trim().split(/\s+/).slice(0, 2).map(function(c){ return CSS.escape(c); }).join('.');
                    if (cls) part += '.' + cls;
                }
                const parent = cur.parentNode;
                if (parent) {
                    const siblings = Array.from(parent.children).filter(function(c){ return c.tagName === cur.tagName; });
                    if (siblings.length > 1) part += ':nth-of-type(' + (siblings.indexOf(cur) + 1) + ')';
                }
                path.unshift(part);
                cur = cur.parentNode;
                if (cur && cur.id) { path.unshift('#' + CSS.escape(cur.id)); break; }
                depth++;
            }
            return path.join(' > ');
        } catch (e) { return el.tagName.toLowerCase(); }
}
"""

# اسنپ‌شات صفحه: متن، دکمه‌ها، لینک‌ها، فیلدها (با مشخصات دیده‌شدن)، ادیتورها، بوم نقاشی و اشیای سراسری نمودار
JS_SNAPSHOT = r"""() => {
__HELPERS__
    function detectLogin(){
        return (__DETECT_LOGIN__)(qsa, vis, visibleText);
    }
    const btns = qsa('button, a[href], input[type=submit], input[type=button], [role=button], [onclick]');
    const inputs = qsa('input, textarea, select');
    const links = qsa('a[href]');
    const editors = qsa('.CodeMirror, .ace_editor, .monaco-editor, .cm-editor, [contenteditable="true"]');
    const canvases = qsa('canvas');
    const frames = qsa('iframe');
    const KEY = /chart|candle|ohlc|plot|titan|indicator|series|kline|drawing|highcharts|echarts|amcharts|plotly|charting|widget/i;
    // نمونه‌ی کوچک و امن از یک مقدار (تابع، DOM و متن بلند حذف می‌شوند؛ حلقه خطا نمی‌دهد)
    function sample(v){
        let s;
        try {
            s = JSON.stringify(v, function(k, val){
                if (typeof val === 'function') return undefined;
                if (val && typeof val === 'object' && typeof val.nodeType === 'number') return '(DOM)';
                if (typeof val === 'string' && val.length > 60) return val.slice(0, 60) + '…';
                return val;
            });
        } catch (e) { return '(نمایش داده نشد)'; }
        return s === undefined ? '' : (s.length > 220 ? s.slice(0, 220) + '…' : s);
    }
    // توابع و فیلدهای هر شیء سراسریِ مرتبط با نمودار هم فهرست می‌شود تا AI اسم توابع را حدس نزند
    function describeApi(v){
        if (v instanceof Node) return '(DOM)';
        const names = []; const seen = {}; let o = v, d = 0;
        while (o && o !== Object.prototype && d < 3) {
            Object.getOwnPropertyNames(o).forEach(function(n){ if (n !== 'constructor' && !/^[_$]/.test(n) && !seen[n]) { seen[n] = 1; names.push(n); } });
            o = Object.getPrototypeOf(o); d++;
        }
        const fns = [], fields = [];
        names.slice(0, 40).forEach(function(n){
            let x; try { x = v[n]; } catch (e) { return; }
            if (typeof x === 'function') {
                // نام پارامترها از متن خودِ تابع خوانده می‌شود (مثل drawBox(from, to)) تا معنی ورودی‌ها معلوم باشد
                let params = '';
                try {
                    const src = String(x);
                    if (/^\s*(async\s+)?function\b|^\s*[A-Za-z_$][\w$]*\s*\(|^\s*\(/.test(src)) {
                        const m = src.match(/\(([^)]*)\)/);
                        if (m) params = m[1].replace(/\/\*[\s\S]*?\*\//g, '').split(',').map(function(s){ return s.trim().split(/[=\s]/)[0]; }).filter(Boolean).slice(0, 6).join(', ');
                    }
                } catch (e) {}
                fns.push(n + '(' + params + ')');
            } else {
                // مقدار فیلدهای ساده هم نشان داده می‌شود (مثل settings = {"style":"line"}) تا AI نام و مقدار واقعی را ببیند
                let val = '';
                try {
                    if (x === null) val = ' = null';
                    else if (Array.isArray(x)) val = ' = آرایه[' + x.length + ']' + (x.length ? ' عضو اول: ' + sample(x[0]) : '');
                    else if (typeof x === 'object') { if (Object.keys(x).length <= 15) val = ' = ' + sample(x); }
                    else if (typeof x === 'string' || typeof x === 'number' || typeof x === 'boolean') val = ' = ' + String(JSON.stringify(x)).slice(0, 60);
                } catch (e) {}
                fields.push(n + val);
            }
        });
        return 'توابع: ' + fns.join('، ') + (fields.length ? ' | فیلدها: ' + fields.join('، ') : '');
    }
    const globals = [];
    const others = [];
    try {
        // نام متغیرهای سراسریِ خودِ صفحه (نه ساخته‌های مرورگر): با مقایسه‌ کنار یک iframeِ خالیِ جدا از DOM
        let builtin = {};
        const take = function(w){ try { Object.keys(w).forEach(function(k){ builtin[k] = 1; }); } catch (e) {} };
        try {
            const fr = document.createElement('iframe');
            take(fr.contentWindow);
            // در بعضی مرورگرها iframeِ جداشده پنجره ندارد → یک لحظه (نامرئی و بلافاصله حذف‌شونده) به صفحه می‌آید
            if (Object.keys(builtin).length < 20) {
                fr.style.display = 'none';
                (document.body || document.documentElement).appendChild(fr);
                take(fr.contentWindow);
                if (fr.parentNode) fr.parentNode.removeChild(fr);
            }
        } catch (e) {}
        const haveBaseline = Object.keys(builtin).length >= 20;   // بدونِ فهرستِ مرورگر، این بخش فقط نویز می‌شود
        Object.keys(window).forEach(function(k){
            let v; try { v = window[k]; } catch (e) { return; }
            const isObj = !!v && (typeof v === 'object' || typeof v === 'function');
            if (KEY.test(k)) {
                if (globals.length >= 12 || !isObj) return;
                globals.push(k + ' → ' + describeApi(v));
            } else {
                if (!haveBaseline || others.length >= 40 || !isObj || builtin[k] || /^[_]/.test(k) || /^(webpack|__webpack|regeneratorRuntime|jQuery|\$|chrome|on)/.test(k) || v instanceof Node || v === window) return;
                others.push(k.slice(0, 24) + (Array.isArray(v) ? '[]' : (typeof v === 'function' ? '()' : '')));
            }
        });
    } catch (e) {}
    return {
        url: location.href,
        title: document.title,
        readyState: document.readyState,
        viewport: { w: innerWidth, h: innerHeight, scrollY: Math.round(scrollY), scrollHeight: document.documentElement ? document.documentElement.scrollHeight : 0 },
        text: ((document.body && document.body.innerText) || '').slice(0, 4000),
        login: detectLogin(),
        globals: globals,
        other_globals: others,
        buttons: btns.slice(0, 150).map(function(b, i){
            return {
                i: i, tag: b.tagName, text: visibleText(b).slice(0, 80),
                href: (b.getAttribute('href') || '').slice(0, 120),
                selector: buildSelector(b), disabled: !!b.disabled, visible: vis(b)
            };
        }).filter(function(b){ return b.visible; }).slice(0, 60),
        links: links.slice(0, 60).map(function(a, i){
            return { i: i, text: (a.textContent || '').trim().slice(0, 60), href: (a.getAttribute('href') || '').slice(0, 120), selector: buildSelector(a), visible: vis(a) };
        }).filter(function(l){ return l.visible; }).slice(0, 25),
        inputs: inputs.slice(0, 40).map(function(inp, i){
            const r = rect(inp);
            const isCheck = inp.type === 'checkbox' || inp.type === 'radio';
            return {
                i: i, tag: inp.tagName, type: inp.type || '', name: inp.name || '', placeholder: inp.placeholder || '',
                // مقدار واقعی فیلد (رمز عبور پنهان می‌ماند) تا AI وضعیت فعلی را ببیند
                value: inp.type === 'password' ? (inp.value ? '[has value]' : '') : (isCheck ? '' : String(inp.value || '').slice(0, 80)),
                checked: isCheck ? !!inp.checked : null,
                min: inp.min || '', max: inp.max || '',
                options: inp.tagName === 'SELECT' ? Array.from(inp.options).slice(0, 15).map(function(o){
                    return { value: o.value, label: (o.textContent || '').trim().slice(0, 40), selected: o.selected };
                }) : [],
                selector: buildSelector(inp), visible: vis(inp),
                x: r ? r.x : 0, y: r ? r.y : 0, w: r ? r.w : 0, h: r ? r.h : 0
            };
        }),
        frames: frames.slice(0, 10).map(function(f, i){
            const r = rect(f);
            return { i: i, src: (f.getAttribute('src') || '').slice(0, 150), selector: buildSelector(f), w: r ? r.w : 0, h: r ? r.h : 0 };
        }),
        editors: editors.slice(0, 10).map(function(e, i){
            return { i: i, tag: e.tagName, type: String(e.className || '').slice(0, 60), text: (e.value !== undefined && e.value ? String(e.value) : (e.textContent || '')).slice(0, 200), selector: buildSelector(e), visible: vis(e) };
        }),
        canvases: canvases.slice(0, 10).map(function(c, i){
            return { i: i, id: c.id || '', selector: buildSelector(c), w: c.width, h: c.height, rect: rect(c) };
        })
    };
}"""
JS_LOGIN_CHECK = r"""() => {
__HELPERS__
    return (__DETECT_LOGIN__)(qsa, vis, visibleText);
}"""
for _js in ("JS_SNAPSHOT", "JS_LOGIN_CHECK"):
    globals()[_js] = globals()[_js].replace("__HELPERS__", JS_HELPERS).replace("__DETECT_LOGIN__", JS_DETECT_LOGIN)

JS_KIND_CHECK = """code => {
    try { new Function('return (' + code + ')'); return 'expr'; } catch (e) {}
    try { new Function(code); return 'body'; } catch (e) { return 'invalid: ' + e.message; }
}"""


def _strip_fences(code):
    """حذف پیشوند javascript: و پرچین‌های مارک‌داون (```js ... ```) از کد"""
    c = code.strip()
    if c.lower().startswith("javascript:"):
        c = c[len("javascript:"):].strip()
    if c.startswith("```"):
        c = re.sub(r"^```[a-zA-Z]*[ \t]*\r?\n?", "", c)
        c = re.sub(r"\r?\n?```\s*$", "", c)
    return c.strip()


def pack_result(result):
    """نتیجه‌ی eval: اگر کوچک است عیناً؛ اگر بزرگ است فقط ابتدای آن (تا پیام WebSocket سنگین نشود)"""
    try:
        txt = json.dumps(result, ensure_ascii=False, default=str)
    except Exception:
        txt = str(result)
    if len(txt) <= MAX_EVAL_RESULT:
        return {"ok": True, "result": result}
    return {"ok": True, "result": None, "truncated": True,
            "result_preview": txt[:MAX_EVAL_RESULT] + " …(نتیجه طولانی بود و بریده شد؛ کل " + str(len(txt)) + " کاراکتر)"}


async def _find_el(selector):
    el = await page.query_selector(selector)
    if not el:
        return None, {"ok": False, "error": "عنصر پیدا نشد: " + str(selector), "not_found": True}
    return el, None


async def do_click(cmd, button="left", double=False):
    x, y = cmd.get("x"), cmd.get("y")
    selector = cmd.get("selector")
    name = "dblclick" if double else ("rightclick" if button == "right" else "click")
    if x is not None and y is not None:
        print(f"[bridge] {name} coords ({x},{y})")
        await page.mouse.move(int(x), int(y))
        await asyncio.sleep(0.08)
        if double:
            await page.mouse.dblclick(int(x), int(y))
        else:
            await page.mouse.click(int(x), int(y), button=button)
        await asyncio.sleep(0.3)
        return {"ok": True, "url": page.url, "method": "mouse"}
    if not selector:
        return {"ok": False, "error": "selector یا x/y لازم است"}
    print(f"[bridge] {name} selector {selector}")
    el, err = await _find_el(selector)
    if err:
        return err
    info = await el.evaluate(JS_EL_INFO)
    reason = hidden_reason(info)
    if reason:
        # عنصر مخفی: به‌جای ۳۰ ثانیه انتظارِ Playwright، سریع با جاوااسکریپت کلیک می‌کنیم و صادقانه هشدار می‌دهیم
        r = await el.evaluate(JS_EL_CLICK)
        if r is not True:
            return {"ok": False, "error": "کلیک روی عنصر مخفی ممکن نشد: " + str(r)}
        return {"ok": True, "url": page.url, "method": "js", "hidden": True,
                "warning": "این عنصر روی صفحه دیده نمی‌شود (" + reason + ") — کلیک با جاوااسکریپت انجام شد ولی ممکن است روی صفحه اثر قابل‌مشاهده‌ای نداشته باشد"}
    try:
        await el.scroll_into_view_if_needed(timeout=3000)
    except Exception:
        pass
    info = await el.evaluate(JS_EL_INFO)
    if info["hit"]:
        cx = info["x"] + info["w"] / 2
        cy = info["y"] + info["h"] / 2
        await page.mouse.move(cx, cy)
        await asyncio.sleep(0.08)
        if double:
            await page.mouse.dblclick(cx, cy)
        else:
            await page.mouse.click(cx, cy, button=button)
        await asyncio.sleep(0.3)
        return {"ok": True, "url": page.url, "method": "mouse"}
    # عنصر دیده می‌شود ولی موس روی آن نمی‌رود (زیر عنصر دیگری است یا بیرون از دید است)
    try:
        if double:
            await el.dblclick(timeout=3500)
        else:
            await el.click(button=button, timeout=3500)
        return {"ok": True, "url": page.url, "method": "playwright"}
    except Exception:
        await el.evaluate("el => el.click()")
        return {"ok": True, "url": page.url, "method": "js", "hidden": True,
                "warning": "موس روی این عنصر نمی‌رود (زیر عنصر دیگری است یا بیرون از دید) — کلیک با جاوااسکریپت انجام شد"}


async def _select_option(el, text, info):
    """«تایپ» روی یک منوی انتخاب یعنی انتخاب گزینه با مقدار یا برچسب آن؛ اگر چنین گزینه‌ای نبود فهرست مجاز برگردانده می‌شود"""
    opts = await el.evaluate(JS_SELECT_OPTIONS)
    want = text.strip()
    match = next((o for o in opts if want == o["value"]), None) or \
        next((o for o in opts if want.lower() == o["label"].lower()), None)
    if not match:
        return {"ok": False, "select": True, "options": opts,
                "error": "این فیلد یک منوی انتخاب (select) است و «" + want + "» در آن نیست. مقدار باید یکی از این باشد: "
                         + "، ".join(o["value"] + " («" + o["label"] + "»)" for o in opts)}
    if hidden_reason(info):
        label = await el.evaluate(JS_SELECT_SET, match["value"])
        return {"ok": True, "hidden": True, "result": {"selected": match["value"], "label": label},
                "warning": "این منو با موس دیده نمی‌شود (" + hidden_reason(info) + ") — گزینه با جاوااسکریپت انتخاب شد"}
    try:
        await el.select_option(value=match["value"], timeout=4000)
        return {"ok": True, "result": {"selected": match["value"], "label": match["label"]}}
    except Exception:
        label = await el.evaluate(JS_SELECT_SET, match["value"])
        return {"ok": True, "result": {"selected": match["value"], "label": label},
                "warning": "انتخاب با موس ممکن نشد؛ گزینه با جاوااسکریپت انتخاب شد"}


async def _set_check(el, text, info):
    """«تایپ» روی تیک‌باکس/رادیو یعنی تیک زدن (true/1/check/بله) یا برداشتن تیک"""
    kind = info.get("type")
    want = text.strip().lower() in ("1", "true", "check", "checked", "on", "yes", "بله", "تیک")
    if kind == "radio" and not want:
        return {"ok": True, "result": {"checked": True}}
    try:
        if kind == "checkbox":
            await el.set_checked(want, timeout=4000)
        else:
            await el.check(timeout=4000)
        return {"ok": True, "result": {"checked": want}}
    except Exception:
        state = await el.evaluate(JS_CHECK_SET, want)
        return {"ok": True, "result": {"checked": state},
                "warning": "این فیلد با موس دیده نمی‌شود (" + str(hidden_reason(info)) + ") — با جاوااسکریپت تغییر کرد"}


async def do_type(cmd):
    selector = cmd.get("selector")
    text = str(cmd.get("value", cmd.get("text", "")) or "")
    clear = bool(cmd.get("clear", False))
    delay = cmd.get("delay")
    if selector:
        el, err = await _find_el(selector)
        if err:
            return err
        info = await el.evaluate(JS_EL_INFO)
        # تایپ متن در منوی انتخاب و تیک‌باکس بی‌اثر است؛ برای آن‌ها «تایپ» یعنی انتخاب گزینه / تیک زدن
        if info.get("tag") == "SELECT":
            return await _select_option(el, text, info)
        if info.get("type") in ("checkbox", "radio"):
            return await _set_check(el, text, info)
        if hidden_reason(info):
            focused = await el.evaluate(JS_EL_FOCUS)
        else:
            try:
                await el.scroll_into_view_if_needed(timeout=3000)
            except Exception:
                pass
            info = await el.evaluate(JS_EL_INFO)
            focused = False
            if info["hit"]:
                try:
                    await el.click(timeout=3500)
                    focused = True
                except Exception:
                    focused = False
            if not focused:
                focused = await el.evaluate(JS_EL_FOCUS)
        if not focused:
            return {"ok": False, "hidden": True,
                    "error": "این فیلد فوکوس نمی‌شود (عنصر مخفی یا غیرفعال است) — تایپ انجام نشد"}
    if clear:
        mod = "Meta" if sys.platform == "darwin" else "Control"
        await page.keyboard.press(mod + "+A")
        await page.keyboard.press("Delete")
    n = len(text)
    if delay is not None:
        await page.keyboard.type(text, delay=int(delay))
    elif n <= 80:
        await page.keyboard.type(text, delay=25)
    else:
        # متن بلند را یک‌جا درج کن: تایپ کاراکتر‌به‌کاراکتر با ۳۰ میلی‌ثانیه برای ۷۰۰ کاراکتر ۲۱ ثانیه طول می‌کشد
        await page.keyboard.insert_text(text)
    return {"ok": True, "typed": n}


async def do_eval(cmd):
    code = _strip_fences(str(cmd.get("code", cmd.get("value", "")) or ""))
    if not code:
        return {"ok": False, "error": "کد جاوااسکریپت خالی است"}
    kind = await page.evaluate(JS_KIND_CHECK, code)
    if kind == "expr":
        wrapped = "() => { const __v = (" + code + "); return (typeof __v === 'function') ? __v() : __v; }"
    elif kind == "body":
        wrapped = "async () => {\n" + code + "\n}"
    else:
        return {"ok": False, "error": "خطای نحوی جاوااسکریپت: " + str(kind)[len("invalid: "):] + " — کد را بررسی کن", "syntax": True}
    try:
        result = await page.evaluate(wrapped)
    except Exception as e:
        err = _short_err(e)
        # راهنمای کوتاه برای دو خطای بسیار رایجِ کدِ AI (عمومی است و به سایت خاصی وابسته نیست)
        hint = ""
        m = re.search(r"([A-Za-z_$][\w$]*) is not defined", err)
        if m:
            hint = (" — «" + m.group(1) + "» در این EVAL تعریع نشده است. متغیرهای EVAL قبلی نگه داشته نمی‌شوند: "
                    "هر محاسبه باید در همان EVAL تمام شود، یا مقدار را روی window.xxx بگذار و بعداً همان را بخوان")
        else:
            m = re.search(r"Cannot read propert(?:y|ies) of (undefined|null)(?: \(reading '([^']+)'\))?", err)
            if m:
                hint = (" — چیزی که فیلد «" + (m.group(2) or "?") + "» را از آن خواندی " + m.group(1) + " بود. "
                        "نام فیلدهای واقعی را با دیدن یک نمونه چک کن (مثل return JSON.stringify(داده[0])) و حدس نزن")
        out = {"ok": False, "error": "خطای اجرای جاوااسکریپت: " + err + hint, "js_error": True}
        if m:
            out["hint"] = hint.strip(" —")
        return out
    out = pack_result(result)
    # نتیجه‌ی خالی/صفر برای AI علامت‌گذاری می‌شود تا با نتیجه‌ی درست اشتباه نگیرد (مثل شمارشی که به‌خاطر نام فیلد غلط صفر شده)
    if result is None:
        out["note"] = "کد اجرا شد ولی چیزی return نشد (نتیجه: undefined)"
    elif result is False or result == 0 or result == "" or result == [] or result == {}:
        out["note"] = ("نتیجه صفر/خالی است. اگر انتظار مقدار غیرصفر داشتی، اول یک نمونه‌ی واقعی از داده را ببین "
                       "(مثل return JSON.stringify(آرایه[0])) و نام فیلدها یا شرط را با آن چک کن")
    return out


async def handle_command(cmd):
    """یک دستور از HTML می‌آید و اجرا می‌شود؛ نتیجه یک dict است (سقف زمان را run_command اعمال می‌کند)"""
    global current_title
    action = cmd.get("action")
    if not page and action not in ("wait",):
        return {"ok": False, "error": "صفحه‌ای در فایرفاکس باز نیست"}

    if action == "navigate":
        url = str(cmd.get("url") or "about:blank").strip()
        print(f"[bridge] navigate → {url[:100]}")
        before = page.url
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=45000)
        except Exception as e:
            # اگر آدرس عوض شده یعنی صفحه باز شده ولی هنوز کامل لود نشده → خطا نیست
            if page.url == before:
                return {"ok": False, "error": "صفحه باز نشد: " + _short_err(e), "url": page.url}
        await asyncio.sleep(1.0)
        try:
            current_title = await asyncio.wait_for(page.title(), 3)
        except Exception:
            current_title = ""
        return {"ok": True, "url": page.url, "title": current_title}

    elif action == "snap":
        snapshot = await page.evaluate(JS_SNAPSHOT)
        snapshot["bridge_version"] = BRIDGE_VERSION
        try:
            shot_bytes = await asyncio.wait_for(page.screenshot(type="jpeg", quality=60, timeout=3000), 4000)
            snapshot["screenshot"] = "data:image/jpeg;base64," + base64.b64encode(shot_bytes).decode()
        except Exception as e:
            snapshot["screenshot_error"] = _short_err(e)
        return {"ok": True, "result": snapshot}

    elif action in ("click", "dblclick", "rightclick"):
        return await do_click(cmd, button="right" if action == "rightclick" else "left", double=(action == "dblclick"))

    elif action == "type":
        return await do_type(cmd)

    elif action == "press":
        await page.keyboard.press(str(cmd.get("key", "Enter")))
        return {"ok": True}

    elif action == "keydown":
        await page.keyboard.down(str(cmd.get("key", "Enter")))
        return {"ok": True}

    elif action == "keyup":
        await page.keyboard.up(str(cmd.get("key", "Enter")))
        return {"ok": True}

    elif action == "scroll":
        try:
            # با selector فقط عنصر به دید می‌آید (مقدار ۰ = اسکرول اضافه نکن)؛ بدون selector به اندازه‌ی مقدار اسکرول می‌شود
            amount = int(cmd.get("value") or (0 if cmd.get("selector") else 400))
        except (TypeError, ValueError):
            amount = 0 if cmd.get("selector") else 400
        if cmd.get("selector"):
            el, err = await _find_el(cmd.get("selector"))
            if err:
                return err
            await el.scroll_into_view_if_needed(timeout=3000)
        await page.mouse.wheel(0, amount)
        await asyncio.sleep(0.2)
        return {"ok": True, "scrollY": await page.evaluate("() => window.scrollY")}

    elif action == "mousemove":
        await page.mouse.move(int(cmd.get("x", 0)), int(cmd.get("y", 0)))
        return {"ok": True}

    elif action == "drag":
        from_x, from_y = int(cmd.get("fromX", 0)), int(cmd.get("fromY", 0))
        to_x, to_y = int(cmd.get("toX", 0)), int(cmd.get("toY", 0))
        await page.mouse.move(from_x, from_y)
        await page.mouse.down()
        steps = 10
        for i in range(1, steps + 1):
            await page.mouse.move(int(from_x + (to_x - from_x) * i / steps), int(from_y + (to_y - from_y) * i / steps))
            await asyncio.sleep(0.02)
        await page.mouse.up()
        return {"ok": True}

    elif action == "eval":
        return await do_eval(cmd)

    elif action == "wait":
        ms = min(int(cmd.get("value", 1000)), 55000)
        await asyncio.sleep(ms / 1000)
        return {"ok": True}

    elif action == "back":
        await page.go_back(timeout=25000)
        return {"ok": True, "url": page.url}

    elif action == "forward":
        await page.go_forward(timeout=25000)
        return {"ok": True, "url": page.url}

    elif action == "reload":
        # حتی وقتی جاوااسکریپتِ صفحه هنگ کرده باشد، reload در سطح مرورگر انجام می‌شود
        await page.reload(timeout=35000)
        return {"ok": True, "url": page.url}

    elif action == "screenshot":
        shot_bytes = await page.screenshot(type="jpeg", quality=70, timeout=6000)
        return {"ok": True, "screenshot": "data:image/jpeg;base64," + base64.b64encode(shot_bytes).decode(),
                "url": page.url, "title": current_title}

    elif action == "get_cookies":
        return {"ok": True, "cookies": await context.cookies()}

    elif action == "set_cookie":
        await context.add_cookies([cmd.get("cookie", {})])
        return {"ok": True}

    elif action == "fill_form":
        fields = cmd.get("fields", [])
        filled = 0
        for f in fields:
            el = await page.query_selector(f.get("selector", ""))
            if el:
                await el.fill(str(f.get("value", "")), timeout=5000)
                filled += 1
        return {"ok": True, "filled": filled}

    elif action == "login-check":
        return {"ok": True, "result": await page.evaluate(JS_LOGIN_CHECK)}

    elif action == "probe":
        return {"ok": True, "result": await page.evaluate("() => 1"), "url": page.url}

    else:
        return {"ok": False, "error": f"action ناشناخته: {action}"}


async def send_json(ws, msg):
    try:
        await ws.send(json.dumps(msg, ensure_ascii=False, default=str))
    except Exception:
        pass


async def run_command(ws, cmd):
    """هر دستور در تسک خودش اجرا می‌شود و سقف زمان دارد؛ اکشن‌ها یکی‌یکی و دستورهای «دیدن» بدون صف"""
    action = cmd.get("action")
    req_id = cmd.get("_reqId", 0)
    timeout = timeout_for(cmd)
    t0 = time.time()
    res = {"type": "res", "_reqId": req_id, "action": action}
    try:
        if action in SENSE_ACTIONS:
            result = await asyncio.wait_for(handle_command(cmd), timeout / 1000)
        else:
            # زمان انتظار در صف جزو سقف زمانِ خود دستور نیست
            async with get_action_lock():
                result = await asyncio.wait_for(handle_command(cmd), timeout / 1000)
        res.update(result if isinstance(result, dict) else {"ok": True, "result": result})
    except asyncio.CancelledError:
        res.update({"ok": False, "cancelled": True, "error": "دستور لغو شد"})
        await send_json(ws, res)
        return
    except asyncio.TimeoutError:
        frozen = False
        if action != "wait":
            frozen = await page_is_frozen()
        print(f"[bridge] ⏱ {action} در {timeout} میلی‌ثانیه تمام نشد → لغو شد" + (" (صفحه هنگ کرده است)" if frozen else ""))
        res.update({
            "ok": False, "timed_out": True, "frozen": frozen,
            "error": ("صفحه پاسخ نمی‌دهد (یک اسکریپت بی‌پایان در حال اجراست) — دستور «" + str(action) + "» لغو شد. صفحه را reload کن."
                      if frozen else
                      "دستور «" + str(action) + "» در " + str(timeout // 1000) + " ثانیه تمام نشد و لغو شد"
                      + (" — کد را کوتاه‌تر بنویس و از حلقه‌ی بی‌نهایت یا await بی‌پایان پرهیز کن." if action == "eval" else ".")),
        })
    except Exception as e:
        print(f"[bridge] ERROR in {action}: {e}")
        res.update({"ok": False, "error": _short_err(e)})
    res["ms"] = int((time.time() - t0) * 1000)
    await send_json(ws, res)

# ====================================================================
# ۳) WebSocket server — ارتباط با HTML
# ====================================================================
async def broadcast(msg):
    """یه پیام به همه کلاینت‌های متصل بفرست"""
    if not ws_clients:
        return
    data = json.dumps(msg, ensure_ascii=False, default=str)
    dead = set()
    for ws in ws_clients:
        try:
            await ws.send(data)
        except:
            dead.add(ws)
    ws_clients.difference_update(dead)

async def ws_handler(websocket):
    """handler برای هر کلاینت HTML متصل"""
    ws_clients.add(websocket)
    peer = websocket.remote_address
    print(f"[bridge] کلاینت متصل شد: {peer} (مجموع: {len(ws_clients)})")
    # وضعیت اولیه: نسخه‌ی bridge و سقف زمان‌ها هم فرستاده می‌شود تا HTML با همان زمان‌ها صبر کند
    hello = {"type": "hello", "msg": "متصل شدید به فایرفاکس واقعی ✅",
             "url": page.url if page else "", "title": current_title,
             "bridge_version": BRIDGE_VERSION, "timeouts": TIMEOUTS, "frame_interval": FRAME_INTERVAL}
    if last_frame:
        hello["screenshot"] = last_frame
    await send_json(websocket, hello)
    tasks = set()
    try:
        async for raw in websocket:
            try:
                cmd = json.loads(raw)
            except Exception:
                continue
            if isinstance(cmd, dict) and cmd.get("type") == "cmd":
                # بدون انتظار برای پایان دستور قبلی: دستور بعدی هم‌زمان پردازش می‌شود
                t = asyncio.create_task(run_command(websocket, cmd))
                tasks.add(t)
                t.add_done_callback(tasks.discard)
    except Exception as e:
        print(f"[bridge] ws error: {e}")
    finally:
        ws_clients.discard(websocket)
        print(f"[bridge] کلاینت قطع شد (مجموع: {len(ws_clients)})")

# ====================================================================
# ۴) Live screenshot streamer — هر ۲ ثانیه screenshot بفرست
# ====================================================================
async def screenshot_streamer():
    """هر FRAME_INTERVAL ثانیه یک فریم زنده می‌فرستد. هر تلاش سقف زمان دارد تا این حلقه هرگز متوقف نشود."""
    global last_frame, last_frame_ts, frame_errors
    await asyncio.sleep(1)
    while True:
        try:
            if page and ws_clients:
                try:
                    shot_bytes = await asyncio.wait_for(
                        page.screenshot(type="jpeg", quality=55, full_page=False, timeout=4000), 6)
                    last_frame = "data:image/jpeg;base64," + base64.b64encode(shot_bytes).decode()
                    last_frame_ts = time.time()
                    frame_errors = 0
                    await broadcast({"type": "live_frame", "screenshot": last_frame, "url": page.url,
                                     "title": current_title, "ts": round(last_frame_ts, 3)})
                except Exception as e:
                    frame_errors += 1
                    if frame_errors in (1, 10, 60):
                        print(f"[bridge] فریم زنده گرفته نشد ({frame_errors} بار پشت سر هم): {_short_err(e)}")
        except Exception:
            traceback.print_exc()
        await asyncio.sleep(FRAME_INTERVAL)

# ====================================================================
# ۵) Local CORS Proxy (برای حالت iframe داخل HTML)
# ====================================================================
import re
from urllib.parse import quote, urljoin, urlparse

# کمکی: HTML رو rewrite کن تا همه URLهای نسبی و مطلق از طریق proxy محلی بشن
def rewrite_html(html, base_url):
    """URLهای نسبی رو به localhost proxy تبدیل کن"""
    proxy_base = f"http://localhost:{PROXY_PORT}/proxy?url="
    # base href اضافه کن اگه نیست (برای URLهای نسبی باقی‌مونده)
    if "<base " not in html.lower()[:2000]:
        html = re.sub(r"(<head[^>]*>)", rf'\1<base href="{base_url}">', html, count=1, flags=re.IGNORECASE)
    # URLهای مطلق http(s) رو rewrite کن (تو src, href, srcset, action, poster, data-src, ...)
    def to_proxy(m):
        full = m.group(0)
        url = m.group(1)
        # skip اگه قبلاً پروکسی شده
        if url.startswith(proxy_base) or url.startswith("data:") or url.startswith("javascript:") or url.startswith("about:") or url.startswith("#"):
            return full
        return full.replace(url, proxy_base + quote(url, safe=""))
    # attribute‌های معمول
    for attr in ["src", "href", "poster", "action", "data-src", "data-href", "data-original"]:
        html = re.sub(rf"{attr}\s*=\s*[\"']([^\"']+)[\"']", to_proxy, html, flags=re.IGNORECASE)
    # srcset (ممکنه چندتا URL با comma داشته باشه)
    def rewrite_srcset(m):
        full = m.group(0)
        srcset = m.group(1)
        parts = srcset.split(",")
        new_parts = []
        for p in parts:
            p = p.strip()
            if not p: continue
            # "url 2x" یا "url 300w"
            sp = p.split()
            if sp and sp[0].startswith("http"):
                new_parts.append(proxy_base + quote(sp[0], safe="") + (" " + " ".join(sp[1:]) if len(sp) > 1 else ""))
            else:
                new_parts.append(p)
        return full.replace(srcset, ", ".join(new_parts))
    html = re.sub(r"srcset\s*=\s*[\"']([^\"']+)[\"']", rewrite_srcset, html, flags=re.IGNORECASE)
    # CSS url() در style attribute
    def rewrite_css_url(m):
        full = m.group(0)
        url = m.group(1).strip().strip("'\"")
        if url.startswith("http"):
            return full.replace(m.group(1), proxy_base + quote(url, safe=""))
        return full
    html = re.sub(r"url\(([^)]+)\)", rewrite_css_url, html, flags=re.IGNORECASE)
    return html

def rewrite_css(css, base_url):
    """URLهای داخل CSS رو rewrite کن"""
    proxy_base = f"http://localhost:{PROXY_PORT}/proxy?url="
    def to_proxy(m):
        url = m.group(1).strip().strip("'\"")
        if url.startswith("http"):
            return f"url({proxy_base + quote(url, safe='')})"
        return m.group(0)
    return re.sub(r"url\(([^)]+)\)", to_proxy, css, flags=re.IGNORECASE)

PUBLIC_PROXIES = [
    ("corsfix", "https://proxy.corsfix.com/?"),
    ("allorigins", "https://api.allorigins.win/raw?url="),
    ("codetabs", "https://api.codetabs.com/v1/proxy/?quest="),
    ("corsproxy.io", "https://corsproxy.io/?"),
    ("thingproxy", "https://thingproxy.freeboard.io/fetch/"),
]

async def proxy_handler(request):
    """یه endpoint که URL می‌گیره و محتوای اون رو برمی‌گردونه (CORS headers اضافه می‌کنه)"""
    target = request.query.get("url")
    if not target:
        return web.Response(text="usage: /proxy?url=...", status=400)
    # decode اگه encode شده
    try:
        from urllib.parse import unquote
        target = unquote(target)
        # اگه دوبار encode شده
        if target.startswith("http%3A") or target.startswith("https%3A"):
            target = unquote(target)
    except: pass
    print(f"[proxy] → {target[:100]}")
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:144.0) Gecko/20100101 Firefox/144.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": target,  # مهم: بعضی سایت‌ها referer چک می‌کنن
    }
    # cookies رو هم پاس بده اگه هست
    try:
        cookies = await context.cookies() if context else []
        if cookies:
            cookie_str = "; ".join(f"{c['name']}={c['value']}" for c in cookies if target.startswith(c.get('domain','')))
            if cookie_str:
                headers["Cookie"] = cookie_str
    except: pass
    try:
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.get(target, headers=headers, allow_redirects=True, ssl=False) as resp:
                body = await resp.read()
                content_type = resp.headers.get("Content-Type", "text/html")
                # CORS headers اضافه کن
                resp_headers = {
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
                    "Access-Control-Allow-Headers": "*",
                    "Content-Type": content_type,
                    "Cache-Control": "no-cache",
                }
                # rewrite بر اساس نوع محتوا
                ct_lower = content_type.lower()
                if "html" in ct_lower:
                    try:
                        html = body.decode("utf-8", errors="replace")
                        html = rewrite_html(html, target)
                        body = html.encode("utf-8")
                    except Exception as e:
                        print(f"[proxy] html rewrite err: {e}")
                elif "css" in ct_lower:
                    try:
                        css = body.decode("utf-8", errors="replace")
                        css = rewrite_css(css, target)
                        body = css.encode("utf-8")
                    except: pass
                elif "javascript" in ct_lower or "json" in ct_lower:
                    # JS و JSON رو هم rewrite کن (بعضی JS ها URL دارن)
                    try:
                        text = body.decode("utf-8", errors="replace")
                        proxy_base = f"http://localhost:{PROXY_PORT}/proxy?url="
                        # فقط URLهای http مطلق رو rewrite کن (محتاطانه)
                        def to_proxy(m):
                            url = m.group(0)
                            if url.startswith(proxy_base): return url
                            return proxy_base + quote(url, safe="")
                        # فقط تو string literals
                        text = re.sub(r"https?://[^\s\"'<>\\)]+", lambda m: to_proxy(m) if not m.group(0).startswith(proxy_base) else m.group(0), text)
                        body = text.encode("utf-8")
                    except: pass
                return web.Response(body=body, headers=resp_headers, status=resp.status)
    except asyncio.TimeoutError:
        return web.Response(text="proxy timeout", status=504, headers={"Access-Control-Allow-Origin": "*"})
    except Exception as e:
        print(f"[proxy] ERROR: {e}")
        return web.Response(text=f"proxy error: {e}", status=502, headers={"Access-Control-Allow-Origin": "*"})

# ====================================================================
# ۶) Live proxy finder — لیست تازه از GitHub + تست موازی
# ====================================================================
# endpointهای پروکسی CORS که تست می‌شن
# اول local proxy خودمون (همیشه باید کار کنه اگه bridge اجراست)
PROXY_LIST = [
    ("local-proxy", lambda u: f"http://localhost:{PROXY_PORT}/proxy?url={u}"),
    ("corsfix", lambda u: f"https://proxy.corsfix.com/?{u}"),
    ("allorigins-raw", lambda u: f"https://api.allorigins.win/raw?url={u}"),
    ("allorigins-get", lambda u: f"https://api.allorigins.win/get?url={u}"),
    ("codetabs", lambda u: f"https://api.codetabs.com/v1/proxy/?quest={u}"),
    ("corsproxy.io", lambda u: f"https://corsproxy.io/?url={u}"),
    ("corsproxy.io-alt", lambda u: f"https://corsproxy.io/?{u}"),
    ("thingproxy", lambda u: f"https://thingproxy.freeboard.io/fetch/{u}"),
    ("whateverorigin", lambda u: f"https://api.whateverorigin.org/get?url={u}"),
    ("cors.sh", lambda u: f"https://proxy.cors.sh/{u}"),
    ("yacdn", lambda u: f"https://yacdn.org/proxy/{u}"),
    ("crossorigin", lambda u: f"https://crossorigin.me/{u}"),
    ("corsproxy.org", lambda u: f"https://corsproxy.org/?{u}"),
    ("cf-cors-anywhere", lambda u: f"https://cors-anywhere.herokuapp.com/{u}"),
    ("r.jina.ai", lambda u: f"https://r.jina.ai/{u}"),
    ("12ft.io", lambda u: f"https://12ft.io/{u}"),
]

async def test_one_proxy(session, name, fn, target_url, timeout=10):
    """یه پروکسی رو تست کن"""
    t0 = time.time()
    try:
        proxied_url = fn(target_url)
        async with session.get(proxied_url, timeout=aiohttp.ClientTimeout(total=timeout), ssl=False) as resp:
            elapsed = round((time.time() - t0) * 1000)
            if resp.status == 200:
                body = await resp.read()
                return {"name": name, "ok": True, "ms": elapsed, "size": len(body), "status": resp.status}
            return {"name": name, "ok": False, "ms": elapsed, "error": f"HTTP {resp.status}", "status": resp.status}
    except asyncio.TimeoutError:
        return {"name": name, "ok": False, "ms": int((time.time()-t0)*1000), "error": "timeout"}
    except Exception as e:
        return {"name": name, "ok": False, "ms": int((time.time()-t0)*1000), "error": str(e)[:80]}

async def find_proxies_handler(request):
    """همه پروکسی‌ها رو موازی تست کن و نتایج رو برگردون"""
    target = request.query.get("url", "https://example.com")
    print(f"[proxy-finder] تست همه پروکسی‌ها برای: {target}")
    timeout = aiohttp.ClientTimeout(total=15)
    headers = {"User-Agent": "Mozilla/5.0 Firefox/144.0"}
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as sess:
        tasks = [test_one_proxy(sess, name, fn, target) for name, fn in PROXY_LIST]
        results = await asyncio.gather(*tasks)
    # مرتب‌سازی: اول OK ها (بر اساس سرعت)، بعد failها
    ok = sorted([r for r in results if r["ok"]], key=lambda r: r["ms"])
    fail = [r for r in results if not r["ok"]]
    return web.json_response({
        "target": target,
        "ok": ok,
        "fail": fail,
        "total_ok": len(ok),
        "total_fail": len(fail),
        "best": ok[0]["name"] if ok else None,
    })

# ====================================================================
# ۷) status endpoint
# ====================================================================
async def status_handler(request):
    title = current_title
    try:
        if page:
            title = await asyncio.wait_for(page.title(), 2)
    except Exception:
        pass
    return web.json_response({
        "ok": True,
        "bridge_version": BRIDGE_VERSION,
        "firefox_running": browser is not None or context is not None,
        "current_url": page.url if page else None,
        "title": title,
        "ws_clients": len(ws_clients),
        "ws_port": WS_PORT,
        "proxy_port": PROXY_PORT,
        "profile_dir": USER_DATA_DIR,
        "timeouts": TIMEOUTS,
        "last_frame_age": round(time.time() - last_frame_ts, 1) if last_frame_ts else None,
    })

# ====================================================================
# ۷-ب) ff-fetch: HTML رو از داخل فایرفاکس واقعی بگیر (با کوکی و session)
# ====================================================================
async def ff_fetch_handler(request):
    """یه tab جدید تو فایرفاکس باز کن، URL رو بزن، HTML رو پس بده، tab رو ببند.
    اینطوری HTML با کوکی‌های لاگین‌شده و session واقعی گرفته می‌شه."""
    target = request.query.get("url")
    if not target:
        return web.Response(text="usage: /ff-fetch?url=...", status=400)
    print(f"[ff-fetch] → {target[:100]}")
    try:
        # tab جدید باز کن
        new_page = await context.new_page()
        try:
            await new_page.goto(target, wait_until="domcontentloaded", timeout=30000)
            await asyncio.sleep(2)  # صبر برای render کامل
            # HTML رو بگیر
            html = await new_page.content()
            # title و url نهایی
            final_url = new_page.url
            title = await new_page.title()
            # rewrite کن (URLها رو به local proxy تبدیل کن)
            html = rewrite_html(html, final_url)
            print(f"[ff-fetch] ✅ {len(html)} bytes — {title[:50]}")
            return web.Response(
                text=html,
                content_type="text/html",
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "X-Final-Url": final_url,
                    "X-Title": title[:200],
                    "Cache-Control": "no-cache",
                }
            )
        finally:
            await new_page.close()
    except Exception as e:
        print(f"[ff-fetch] ERROR: {e}")
        return web.Response(
            text=f"ff-fetch error: {e}",
            status=502,
            headers={"Access-Control-Allow-Origin": "*"}
        )

# ====================================================================
# ۷-ج) ff-screenshot: screenshot از یه URL بگیر (بدون تغییر tab اصلی)
# ====================================================================
async def ff_screenshot_handler(request):
    """از یه URL screenshot بگیر (برای تست سریع بدون باز کردن تو UI)"""
    target = request.query.get("url")
    if not target:
        return web.Response(text="usage: /ff-screenshot?url=...", status=400)
    print(f"[ff-screenshot] → {target[:100]}")
    try:
        new_page = await context.new_page()
        try:
            await new_page.goto(target, wait_until="domcontentloaded", timeout=30000)
            await asyncio.sleep(2)
            shot_bytes = await new_page.screenshot(type="jpeg", quality=70)
            return web.Response(
                body=shot_bytes,
                content_type="image/jpeg",
                headers={"Access-Control-Allow-Origin": "*", "Cache-Control": "no-cache"}
            )
        finally:
            await new_page.close()
    except Exception as e:
        return web.Response(text=f"error: {e}", status=502, headers={"Access-Control-Allow-Origin": "*"})

# ====================================================================
# ۸) main
# ====================================================================
async def main():
    headless = "--headless" in sys.argv
    # نویز Playwright بعد از لغوی یک دستور: نتیجه‌ی دستورِ لغوشده بعداً با خطا تمام می‌شود و نباید کنسول را پر کند
    def _quiet_cancelled(loop, context):
        if "never retrieved" in str(context.get("message", "")):
            return
        loop.default_exception_handler(context)
    asyncio.get_running_loop().set_exception_handler(_quiet_cancelled)
    # لانچ فایرفاکس
    await launch_firefox(headless=headless)
    # شروع WebSocket server
    ws_server = await serve(ws_handler, "0.0.0.0", WS_PORT, max_size=20*1024*1024)
    print(f"[bridge] ✅ WebSocket server روی ws://localhost:{WS_PORT}")
    print(f"[bridge] نسخه‌ی bridge: {BRIDGE_VERSION} — هر دستور سقف زمان دارد و صف را قفل نمی‌کند")

    @web.middleware
    async def cors_middleware(request, handler):
        """CORS headers به همه responseها اضافه کن"""
        if request.method == "OPTIONS":
            return web.Response(headers={
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
                "Access-Control-Allow-Headers": "*",
                "Access-Control-Max-Age": "86400",
            })
        response = await handler(request)
        response.headers["Access-Control-Allow-Origin"] = "*"
        response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        response.headers["Access-Control-Allow-Headers"] = "*"
        return response

    # شروع HTTP server (proxy + finder + status)
    app = web.Application(middlewares=[cors_middleware])
    app.router.add_get("/proxy", proxy_handler)
    app.router.add_get("/find-proxies", find_proxies_handler)
    app.router.add_get("/ff-fetch", ff_fetch_handler)
    app.router.add_get("/ff-screenshot", ff_screenshot_handler)
    app.router.add_get("/status", status_handler)
    app.router.add_route("OPTIONS", "/{tail:.*}", lambda r: web.Response())
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PROXY_PORT)
    await site.start()
    print(f"[bridge] ✅ HTTP server روی http://localhost:{PROXY_PORT}")
    print(f"[bridge]    /proxy?url=...         — local CORS proxy")
    print(f"[bridge]    /find-proxies?url=...  — تست همه پروکسی‌ها")
    print(f"[bridge]    /ff-fetch?url=...      — HTML از داخل فایرفاکس واقعی ⭐")
    print(f"[bridge]    /ff-screenshot?url=... — screenshot از URL")
    print(f"[bridge]    /status                — وضعیت فایرفاکس")
    print(f"[bridge] 🚀 آماده. حالا فایل chat-platform.html رو باز کن و حالت «🦊 فایرفاکس واقعی» رو انتخاب کن.")
    print(f"[bridge] برای خروج: Ctrl+C")
    # شروع screenshot streamer
    asyncio.create_task(screenshot_streamer())
    # wait forever
    await asyncio.Future()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[bridge] خروج...")
