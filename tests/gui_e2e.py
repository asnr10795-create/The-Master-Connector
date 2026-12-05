import re, sys, time, os, filecmp
from playwright.sync_api import sync_playwright
url = re.search(r'http://\S+', open('/tmp/gui/gui.log').read()).group(0)
errs = []
def shot(p, n): p.screenshot(path=f'/tmp/shots/{n}.png')
with sync_playwright() as pw:
    b = pw.chromium.launch(executable_path='/usr/bin/google-chrome', args=['--no-sandbox'])
    # 1) page must work under the real CSP (inline script runs, dialog renders)
    chk = b.new_page(); chk.goto(url); chk.wait_for_selector('#kk', state='attached'); assert chk.evaluate_handle("document.querySelector('#dlg')").as_element().is_visible(); chk.close()
    # 2) full flow: bypass CSP only because Playwright's own wait_for_function uses eval
    ctx = b.new_context(bypass_csp=True, viewport={'width': 1360, 'height': 860})
    p = ctx.new_page()
    p.on('console', lambda m: errs.append(f'console {m.type}: {m.text}') if m.type in ('error', 'warning') else None)
    p.on('pageerror', lambda e: errs.append(f'pageerror: {e}'))
    p.goto(url)
    p.wait_for_selector('#kk'); shot(p, '01_key')
    p.fill('#kk', 'gui-test-key-123'); p.click('#kok')
    p.wait_for_function("!document.querySelector('#dlg').open")
    p.click('#badd'); p.fill('#aa', '127.0.0.1:7701'); p.fill('#an', '工作站A'); p.click('#aok')
    p.wait_for_selector('.peer .dot.ok', timeout=15000)
    p.wait_for_selector('#list-remote table'); p.wait_for_selector('#list-local tr.f')
    shot(p, '02_files_empty')
    # upload sample.bin + proj folder
    p.click('#list-local tr.f[data-n="sample.bin"]'); p.click('#up')
    p.wait_for_selector('#jobbd .st.ok', timeout=20000)
    p.wait_for_selector('#list-remote tr.f[data-n="sample.bin"]', timeout=10000)
    assert filecmp.cmp('/tmp/guihome/sample.bin', '/tmp/gui/a/sample.bin', shallow=False), 'upload mismatch'
    p.click('#list-local tr.f[data-n="proj"]'); p.click('#up')
    p.wait_for_function("document.querySelectorAll('#jobbd .st.ok').length>=2", timeout=20000)
    p.wait_for_selector('#list-remote tr.f[data-n="proj"]', timeout=10000)
    assert open('/tmp/gui/a/proj/sub/b.txt').read().strip() == 'two'
    shot(p, '03_files_uploaded')
    # download into down/
    p.dblclick('#list-local tr.f[data-n="down"]'); p.wait_for_function("document.querySelector('#path-local').value.endsWith('down')")
    p.click('#list-remote tr.f[data-n="sample.bin"]'); p.click('#down')
    p.wait_for_function("document.querySelectorAll('#jobbd .st.ok').length>=3", timeout=20000)
    assert filecmp.cmp('/tmp/guihome/sample.bin', '/tmp/guihome/down/sample.bin', shallow=False), 'download mismatch'
    # remote mkdir + delete
    p.once('dialog', lambda d: d.accept('newdir')); p.click('#rmk')
    p.wait_for_selector('#list-remote tr.f[data-n="newdir"]')
    p.click('#list-remote tr.f[data-n="newdir"]'); p.once('dialog', lambda d: d.accept()); p.click('#rrm')
    p.wait_for_selector('#list-remote tr.f[data-n="newdir"]', state='detached')
    # exec
    p.click('.tabs button[data-t="exec"]'); p.fill('#ec', 'uname -sm && echo gui-exec-ok && exit 3'); p.click('#erun')
    p.wait_for_function("document.querySelector('#eout').textContent.includes('gui-exec-ok')", timeout=10000)
    p.wait_for_function("document.querySelector('#eout').textContent.includes('結束代碼 3')", timeout=10000)
    shot(p, '04_exec')
    # speed
    p.click('.tabs button[data-t="speed"]'); p.click('#bgo'); p.wait_for_selector('#bresult .track', timeout=30000); shot(p, '05_speed')
    # memory
    p.click('.tabs button[data-t="mem"]'); p.wait_for_selector('#membody .bar-p'); p.click('#mbench'); p.wait_for_selector('#mresult .track', timeout=30000); shot(p, '06_mem')
    # sync preview + run (push proj -> syncproj)
    p.click('.tabs button[data-t="sync"]'); p.fill('#sl', '/tmp/guihome/proj'); p.fill('#sr', 'syncproj'); p.click('#sprev')
    p.wait_for_function("[...document.querySelectorAll('#jobbd .job')].some(j=>j.textContent.includes('預覽'))")
    assert not os.path.exists('/tmp/gui/a/syncproj/a.txt'), 'dry run must not change anything'
    p.once('dialog', lambda d: d.accept()); p.click('#sgo')
    p.wait_for_function("[...document.querySelectorAll('#jobbd .job')].some(j=>j.textContent.includes('同步 push')&&j.querySelector('.st.ok'))", timeout=20000)
    assert open('/tmp/gui/a/syncproj/sub/b.txt').read().strip() == 'two'
    shot(p, '07_sync')
    # second machine + pool
    p.click('#badd'); p.fill('#aa', '127.0.0.1:7702'); p.click('#aok'); p.wait_for_function("document.querySelectorAll('.peer .dot.ok').length==2", timeout=15000)
    p.click('#nav button[data-v="pool"]'); p.select_option('#po', 'linux'); p.fill('#pc', 'echo pool-ran-on $(hostname)')
    p.click('#ppre'); p.wait_for_selector('#ppreview tr.picked'); shot(p, '08_pool_preview')
    p.click('#prun'); p.wait_for_function("document.querySelector('#pout').textContent.includes('pool-ran-on')", timeout=10000)
    p.select_option('#pa', 'aarch64'); p.click('#ppre'); p.wait_for_function("document.querySelectorAll('#ppreview tr.picked').length==0 && document.querySelectorAll('#ppreview tbody tr').length==2")
    # net view
    p.click('#nav button[data-v="net"]'); p.wait_for_selector('#nref'); p.click('#ndisc'); p.wait_for_selector('#ndisc'); time.sleep(2.5); shot(p, '09_net')
    # wrong host unreachable machine shows error
    p.click('#badd'); p.fill('#aa', '127.0.0.1:7999'); p.click('#aok'); p.wait_for_selector('.peer .dot.err', timeout=15000); shot(p, '10_error_peer')
    # jobs drawer with log
    p.click('#nav button[data-v="machine"]')
    b.close()
print('ERRORS:', errs if errs else 'none')
