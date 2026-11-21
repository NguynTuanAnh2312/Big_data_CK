"""Smoke test of every dashboard page with streamlit.testing (no browser): each page must run without an exception, render
content, and show no internal code (notebook numbers, decision ids, model codes, window names) outside the transparency page.
Run from v2_app/:  python tests/test_pages.py"""
import json
import re
import sys
import time
from pathlib import Path

import pandas as pd
from google.protobuf.json_format import MessageToDict
from streamlit.testing.v1 import AppTest

APP = Path(__file__).resolve().parents[1]
PAGES = ['views/home.py', 'views/challenge.py', 'views/overview.py', 'views/drilldown.py', 'views/alerts.py', 'views/heatmap.py', 'views/accuracy.py',
         'views/reconcile.py', 'views/intervals.py', 'views/scale.py', 'views/hypotheses.py', 'views/robustness.py', 'views/v1v2.py',
         'views/pipeline.py', 'views/throughput.py', 'views/serving.py', 'views/conclusion.py', 'views/lineage.py']

# internal codes a reader of the website should never meet; the transparency page maps them and is exempt
JARGON = re.compile(r'\bNB\d|\bD1\d[a-z]?\b|\bSN(?:48|336)\b|\bEVAL2?\b|\bSEL\b|\bL[0-4]\b|\bRB_|\bJ\d\b|\bRP\d|\bfold\b|v2-(?:ext-)?protocol'
                    r'|MASE48|RMSSE48|two_product|GBM_|\bH[1-3]\b|local\[|\bE[1-3][abc]?\b|bản trích|serve/|\bR4\b|run_id|\bV[12]\b|FINAL'
                    r'|\b[ABW][12]\b|H-F2|\bS\d{1,3}\b|unique_id|n_households|\bSilver\b')
EXEMPT = {'views/lineage.py'}
SKIP_KEYS = {'data', 'id', 'form_id', 'formId', 'icon', 'url', 'page_script_hash', 'pageScriptHash', 'key', 'legendgroup', 'ids', 'customdata',
             'parents', 'uid', 'frames', 'args', 'args2', 'meta', 'src', 'theme', 'selection_mode', 'deltaColor', 'delta_color'}
SKIP_TYPES = {'code', 'json'}


def strings(obj):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for k, v in obj.items():
            if k not in SKIP_KEYS:
                yield from strings(v)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            yield from strings(v)


def walk(node):
    yield node
    for child in getattr(node, 'children', {}).values():
        yield from walk(child)


def visible_text(node):
    """Every string a viewer can read in one element: labels, help, captions, chart legends/axes/hover, table headers and cells."""
    t = getattr(node, 'type', '')
    proto = getattr(node, 'proto', None)
    if proto is None or t in SKIP_TYPES:
        return
    d = MessageToDict(proto, preserving_proto_field_name=True)
    if t == 'plotly_chart':
        spec = json.loads(d.get('spec') or '{}')
        yield from strings({k: v for k, v in spec.items() if k != 'frames'})
        return
    if t in ('arrow_data_frame', 'dataframe'):
        df = node.value
        config = json.loads(d.get('columns') or '{}')
        for c in df.columns:
            yield str((config.get(str(c)) or {}).get('label') or c)
            if df[c].dtype == object or pd.api.types.is_string_dtype(df[c]):
                yield from (str(v) for v in df[c].dropna().unique()[:200])
        yield from (str(v) for v in list(df.index)[:200] if isinstance(v, str))
        return
    if t == 'html':
        body = d.get('body', '')
        if '<script' in body or '<style' in body:
            return
        yield re.sub(r'<[^>]+>', ' ', re.sub(r'src="[^"]*"', '', body))
        return
    yield from strings(d)


def jargon(at):
    hits = set()
    for root in (at.main, at.sidebar):
        for node in walk(root):
            for s in visible_text(node):
                for m in JARGON.finditer(s):
                    hits.add(f'{m.group(0)!r} in "{s[max(0, m.start() - 50):m.end() + 50]}"')
    return sorted(hits)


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
        words = [] if page in EXEMPT else jargon(at)
        ok = not exc and n > 0 and not words
        failures += not ok
        print(f"{'OK  ' if ok else 'FAIL'} {page:28s} {dt:6.2f}s  elements={n}" + (f'  {exc}' if exc else ''))
        for w in words[:40]:
            print('      internal term:', w)
    # the challenge game: lock a guess, the actual day is revealed and scored; then a new round starts clean
    at.switch_page('views/challenge.py')
    at.run()
    next(b for b in at.button if b.label == 'Chốt dự đoán').click().run()
    exc = [str(e.value)[:400] for e in at.exception]
    scored = len(at.session_state['ch_score']) == 1 and at.session_state['ch_round']['guess'] is not None
    words = jargon(at)
    next(b for b in at.button if b.label == 'Chơi ván mới').click().run()
    exc += [str(e.value)[:400] for e in at.exception]
    ok = not exc and scored and at.session_state['ch_round']['guess'] is None and not words
    failures += not ok
    print(f"{'OK  ' if ok else 'FAIL'} challenge: guess -> reveal -> new round" + (f'  {exc}' if exc else ''))
    for w in words[:40]:
        print('      internal term:', w)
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
