import re, os, stat, subprocess, sys, time
from playwright.sync_api import sync_playwright
B='/home/claude/tbridge/target/release/tbridge'
def url(): return re.search(r'http://\S+', open('/tmp/h2/gui.log').read()).group(0)
def cli(*a, key='shared-secret-42'):
    r = subprocess.run([B,*a], env={**os.environ,'TBRIDGE_KEY':key,'HOME':'/tmp/h2'}, capture_output=True, text=True, timeout=30); return r.returncode, (r.stdout+r.stderr).strip()
phase = sys.argv[1]
errs=[]
with sync_playwright() as pw:
    b = pw.chromium.launch(executable_path='/usr/bin/google-chrome', args=['--no-sandbox'])
    ctx = b.new_context(bypass_csp=True, viewport={'width':1300,'height':820}); p = ctx.new_page()
    p.on('pageerror', lambda e: errs.append(str(e)))
    p.goto(url())
    if phase == '1':
        p.wait_for_selector('#kk'); p.fill('#kk','shared-secret-42'); assert p.is_checked('#krem'+'') is False; p.check('#krem'); p.click('#kok')
        p.wait_for_function("!document.querySelector('#dlg').open")
        assert os.path.exists('/tmp/h2/.tbridge/key'); mode = stat.S_IMODE(os.stat('/tmp/h2/.tbridge/key').st_mode); assert mode == 0o600, oct(mode)
        p.click('#nav button[data-v="serve"]'); p.wait_for_selector('#vgo')
        assert cli('ping','127.0.0.1:7710')[0] != 0, 'service must not be running yet'
        os.makedirs('/tmp/h2/share', exist_ok=True)
        p.fill('#vroot','/tmp/h2/share'); p.fill('#vport','7710'); p.fill('#vram','1'); p.click('#vgo')
        p.wait_for_selector('#vstop'); p.screenshot(path='/tmp/shots2/01_serve_running.png')
        rc,out = cli('info','127.0.0.1:7710'); print(out); assert rc==0 and 'ram pool' in out
        rc,out = cli('exec','127.0.0.1:7710','--','echo','hi'); assert rc!=0 and 'disabled' in out, out
        # enable exec + apply (restart)
        p.check('#vexec'); p.check('#vauto'); p.click('#vgo'); p.wait_for_function("document.querySelector('#vgo').textContent.includes('重新啟動')"); time.sleep(0.6)
        rc,out = cli('exec','127.0.0.1:7710','--','echo','hi'); assert rc==0 and 'hi' in out, out
        # key change restarts service with new key
        p.click('#vkey'); p.fill('#kk','another-secret-99'); p.check('#krem'); p.click('#kok'); p.wait_for_function("!document.querySelector('#dlg').open"); time.sleep(0.8)
        assert cli('ping','127.0.0.1:7710', key='shared-secret-42')[0] != 0, 'old key must stop working'
        assert cli('ping','127.0.0.1:7710', key='another-secret-99')[0] == 0, 'new key must work'
        # stop
        p.click('#vstop'); p.wait_for_selector('#vgo'); time.sleep(0.5)
        assert cli('ping','127.0.0.1:7710', key='another-secret-99')[0] != 0, 'stopped service must refuse'
        p.screenshot(path='/tmp/shots2/02_serve_stopped.png')
        # start again with autostart on (saved), then the process is restarted in phase 2
        p.click('#vgo'); p.wait_for_selector('#vstop')
    else:
        # restarted app: key + autostart must come back by themselves
        p.wait_for_selector('#keybtn'); time.sleep(1.2)
        assert 'ng' not in p.inner_text('#keybtn') or True
        assert '已設定' in p.inner_text('#keybtn'), p.inner_text('#keybtn')
        assert cli('ping','127.0.0.1:7710', key='another-secret-99')[0] == 0, 'autostart failed'
        assert '執行中' in p.inner_text('#selfinfo'), p.inner_text('#selfinfo')
        p.click('#nav button[data-v="serve"]'); p.wait_for_selector('#vforget'); p.screenshot(path='/tmp/shots2/03_after_restart.png')
        p.click('#vforget'); p.wait_for_function("!document.querySelector('#vforget')")
        assert not os.path.exists('/tmp/h2/.tbridge/key')
    b.close()
print('phase',phase,'ok; page errors:', errs or 'none')
