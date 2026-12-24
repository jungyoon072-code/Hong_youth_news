#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""시험용 측정 도구 — 2027년 1월 25일 이후 조건(정확도순·20건씩·200건까지)으로
지금 사이트가 모으는 기사를 얼마나 찾을 수 있는지 잽니다.
기사 제목·본문은 저장하거나 출력하지 않고 기사 번호와 발행 시각만 남깁니다."""
import hashlib
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import collect as C  # noqa: E402

BASE = ["청년", "청년층", "청년들", "청년세대", "청년 정책", "청년 일자리", "청년 주거", "청년 고용", "청년 취업", "청년 지원"]
TOPIC = ("창업,월세,전세,주택,임대주택,농업인,금융,적금,청년미래적금,청년도약계좌,자산형성,대출,부채,실업,고용률,구직,쉬었음,"
         "고립,은둔,자립준비청년,인턴,채용,일경험,교육,문화,예술인,작가,청년센터,청년의 날,위원회,정치,국회의원,최고위원,공천,"
         "유권자,남성,여성,건강,결혼,출산,인구,유출,지방,지역,정착,귀농,청년농,상인,청년몰,기업,스타트업,봉사,교류,간담회,토론회,"
         "포럼,축제,협의체,네트워크,참여,AI,기본소득,수당,연금,2030,1인가구,근로자,노동,산업단지,공모,모집,신청,선정,협약,개최,"
         "예산,조례,대통령,장관,시장,도지사,구청장,군수,의원,민주당,국민의힘,대학,대학생,졸업,소득,물가,집값,행복주택,공공임대,"
         "통계청,조사,보고서,일본,중국,미국,성탄,새해,내년,2027년,오늘").split(",")
REGION = "서울,경기,인천,부산,대구,광주,대전,울산,세종,강원,충북,충남,전북,전남,경북,경남,제주".split(",")
PRESS = "연합뉴스,뉴시스,뉴스1,이데일리,머니투데이,파이낸셜뉴스,아시아경제,헤럴드경제,매일경제,한국경제,서울경제,세계일보,국민일보".split(",")


def log(m):
    print(m, flush=True)


def main():
    now = C.now_kst()
    day = now.day
    prev = (now - timedelta(days=1)).day
    dates = [f"청년 {day}일", f"청년 {prev}일", f"청년 {now.month}월 {day}일", f"청년 {now.month}월", f"청년 지난 {prev}일", f"청년 {day}일 밝혔다"]
    qs = list(dict.fromkeys(BASE + [t if t.startswith("청년") or t.endswith("청년") else f"청년 {t}" for t in TOPIC]
                            + [f"청년 {r}" for r in REGION] + [f"청년 {p}" for p in PRESS] + dates))
    cfg = C.load_config()
    keys = (os.environ["NAVER_CLIENT_ID"].strip(), os.environ["NAVER_CLIENT_SECRET"].strip())
    http = C.Http(0.07)
    s = C.Searcher(http, keys, log)
    out = {"now": C.iso(now), "truth": {}, "sim": {}, "errors": {}}

    # 0) 오류 응답 형태 확인 (지금 기준으로도 잘못된 값)
    for name, p in {"display 101": {"query": "청년", "display": 101}, "start 1001": {"query": "청년", "start": 1001},
                    "sort abc": {"query": "청년", "sort": "abc"}}.items():
        st, body = s.get(p, retries=0)
        out["errors"][name] = [st, body[:300] if st != 200 else "정상 응답(200)"]
        log(f"오류 형태 · {name}: {out['errors'][name]}")

    # 1) 정답: 사이트에 이미 모인 최근 7일 + 지금 최신순 검색
    def keep(it):
        p = C.parse_naver_link(it.get("link"))
        t = C.clean_text(it.get("title"))
        d = C.parse_pubdate(it.get("pubDate"))
        return p, any(k in t for k in cfg["title_keywords"]), d
    for i in range(7):
        for a in C.load_day((now - timedelta(days=i)).date().isoformat()):
            out["truth"][a["id"]] = [a["published"], "저장"]
    calls = 0
    for q in cfg["search_queries"]:
        items, c, ok = C.search_query(s, q, now - timedelta(hours=8), 10, log)
        calls += c
        for it in items:
            p, tm, d = keep(it)
            if p and tm and d and f"{p[0]}_{p[1]}" not in out["truth"]:
                out["truth"][f"{p[0]}_{p[1]}"] = [C.iso(d), "지금"]
    log(f"정답 {len(out['truth'])}건 (최신순 호출 {calls}회)")

    # 2) 새 조건: 정렬 지정 없이(정확도순) 20건씩 200건까지 — 6개씩 동시에
    n = [0]

    def one(q):
        rows = []
        for start in range(1, 182, 20):
            st, body = s.get({"query": q, "display": 20, "start": start}, retries=1)
            n[0] += 1
            if st != 200:
                log(f"'{q}' {start}: HTTP {st} {body[:120]}")
                break
            items = json.loads(body).get("items") or []
            for it in items:
                p, tm, d = keep(it)
                key = f"{p[0]}_{p[1]}" if p else "x" + hashlib.md5((it.get("link") or "").encode()).hexdigest()[:12]
                rows.append([key, int(tm), int(bool(p)), C.iso(d)])
            if len(items) < 20:
                break
        return q, rows
    t0 = time.time()
    with ThreadPoolExecutor(6) as ex:
        for q, rows in ex.map(one, qs):
            out["sim"][q] = rows
    log(f"정확도순 검색어 {len(qs)}개 · 호출 {n[0]}회 · {time.time() - t0:.0f}초")
    dst = Path("probe/result.json")
    dst.write_text(json.dumps(out, ensure_ascii=False), encoding="utf-8")
    log(f"저장 {dst} {dst.stat().st_size} bytes")


if __name__ == "__main__":
    main()
