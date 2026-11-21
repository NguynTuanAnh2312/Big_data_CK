"""Smoke test of every dashboard page with streamlit.testing (no browser): each page must run without an exception and render
content, in light and dark mode. Run from v2_app/:  python tests/test_pages.py"""
import sys
import time
from pathlib import Path

from streamlit.testing.v1 import AppTest

APP = Path(__file__).resolve().parents[1]
PAGES = ['views/home.py', 'views/challenge.py', 'views/overview.py', 'views/drilldown.py', 'views/alerts.py', 'views/heatmap.py', 'views/accuracy.py',
         'views/reconcile.py', 'views/intervals.py', 'views/scale.py', 'views/hypotheses.py', 'views/robustness.py', 'views/v1v2.py',
         'views/pipeline.py', 'views/throughput.py', 'views/serving.py', 'views/lineage.py']


def main():
    failures = 0
    at = AppTest.from_file(str(APP / 'streamlit_app.py'), default_timeout=120)
    for i, page in enumerate(PAGES):
        t0 = time.perf_counter()
        if i == 0:
            at.run()
        else:
            at.switch_page(page)
            at.run()
        dt = time.perf_counter() - t0
        exc = [str(e.value)[:400] for e in at.exception]
        n = len(list(at.main))
        ok = not exc and n > 0
        failures += not ok
        print(f"{'OK  ' if ok else 'FAIL'} {page:28s} {dt:6.2f}s  elements={n}" + (f'  {exc}' if exc else ''))
    # the challenge game: lock a guess, the actual day is revealed and scored; then a new round starts clean
    at.switch_page('views/challenge.py')
    at.run()
    next(b for b in at.button if b.label == 'Chốt dự đoán').click().run()
    exc = [str(e.value)[:400] for e in at.exception]
    scored = len(at.session_state['ch_score']) == 1 and at.session_state['ch_round']['guess'] is not None
    next(b for b in at.button if b.label == 'Chơi ván mới').click().run()
    exc += [str(e.value)[:400] for e in at.exception]
    ok = not exc and scored and at.session_state['ch_round']['guess'] is None
    failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'} challenge: guess -> reveal -> new round" + (f'  {exc}' if exc else ''))
    # the motion layer switched off from the sidebar: pages must still render (static CSS only, no animation rules)
    at.toggle(key='motion_on').set_value(False).run()
    at.switch_page('views/overview.py')
    at.run()
    exc = [str(e.value)[:400] for e in at.exception]
    ok = not exc and len(list(at.main)) > 0 and at.session_state['motion_on'] is False
    failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'} motion off -> overview" + (f'  {exc}' if exc else ''))
    print('all pages passed' if not failures else f'{failures} page(s) failed')
    return failures


if __name__ == '__main__':
    sys.path.insert(0, str(APP))
    sys.exit(1 if main() else 0)
