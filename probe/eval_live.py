#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""시험용: 고친 수집기를 실제 네이버 검색에 연결해, 새 방식만으로 최근 기사를 얼마나 찾는지 셉니다(숫자만 출력)."""
import os
import sys
import time
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import collect as C  # noqa: E402


def log(m):
    print(m, flush=True)


cfg = C.load_config()
keys = (os.environ["NAVER_CLIENT_ID"].strip(), os.environ["NAVER_CLIENT_SECRET"].strip())
now = C.now_kst()
http = C.Http(cfg["request_delay_sec"])
s = C.Searcher(http, keys, log)
truth = {}
for q in cfg["search_queries"][:C.LATEST_QUERY_COUNT]:
    items, r = C.search_latest(s, q, now - timedelta(hours=8), 10, log)
    for a in (C.parse_item(it, cfg) for it in items):
        if a:
            truth[a["id"]] = a["pub"]
for i in range(3):
    for a in C.load_day((now - timedelta(days=i)).date().isoformat()):
        truth.setdefault(a["id"], C.parse_iso(a["published"]))
c0 = s.calls
state, t0 = {}, time.time()
arts, sw = C.sweep(s, cfg, state, now, log)
log(f"새 방식 첫 회차: 검색어 {sw['queries']}개, 호출 {sw['calls']}회, {time.time() - t0:.0f}초, 실패 {sw['failed']}개, 못 부른 검색어 {sw['waiting']}개")
ids = {a["id"] for a in arts}
age = {k: (now - p).total_seconds() / 3600 for k, p in truth.items()}
for a, b in ((0, 1), (1, 2), (2, 3), (3, 6), (6, 12), (12, 24), (24, 48)):
    t = [k for k in age if a <= age[k] < b]
    log(f"  발행 {a}~{b}시간 전: {len(t)}건 중 {sum(k in ids for k in t)}건 찾음")
extra = [a for a in arts if a["id"] not in truth and (now - a["pub"]).total_seconds() < 86400 * 2]
log(f"  예전 방식에는 없고 새 방식만 찾은 최근 48시간 기사: {len(extra)}건")
book = state["sweep_book"]
for h in range(1, 7):
    due = C.plan_sweep(cfg["search_queries"], book, now + timedelta(hours=h))
    log(f"  {h}시간 뒤 차례가 될 검색어 {len(due)}개")
# 다음 시간에 부를 검색어만으로 최근 기사를 얼마나 찾는지 (평소 회차와 같은 조건)
due = set(C.plan_sweep(cfg["search_queries"], book, now + timedelta(hours=1)))
c1 = s.calls
found = set()
for q in due:
    r, span, ok = C.sweep_query(s, q, cfg, now, log)
    found |= {a["id"] for a in r}
log(f"매시간 부르는 검색어 {len(due)}개, 호출 {s.calls - c1}회")
for a, b in ((0, 1), (1, 2), (2, 3), (3, 6)):
    t = [k for k in age if a <= age[k] < b]
    log(f"  그것만으로 발행 {a}~{b}시간 전: {len(t)}건 중 {sum(k in found for k in t)}건")
log(f"간격 분포(시간): " + ", ".join(f"{q.replace('청년 ', '')} {C.sweep_gap(r):.1f}" for q, r in sorted(book.items(), key=lambda x: C.sweep_gap(x[1]))))
