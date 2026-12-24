#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""시험용: 언론사 RSS가 GitHub 실행 환경에서 열리는지, 사이트가 모은 기사와 얼마나 겹치는지 셉니다(숫자만 출력)."""
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import collect as C  # noqa: E402

FEEDS = """연합뉴스 https://www.yna.co.kr/rss/news.xml
연합뉴스 https://www.yna.co.kr/rss/politics.xml
연합뉴스 https://www.yna.co.kr/rss/economy.xml
연합뉴스 https://www.yna.co.kr/rss/society.xml
연합뉴스 https://www.yna.co.kr/rss/local.xml
연합뉴스 https://www.yna.co.kr/rss/industry.xml
연합뉴스TV http://www.yonhapnewstv.co.kr/browse/feed/
뉴시스 https://www.newsis.com/RSS/sokbo.xml
뉴시스 https://www.newsis.com/RSS/politics.xml
뉴시스 https://www.newsis.com/RSS/economy.xml
뉴시스 https://www.newsis.com/RSS/society.xml
뉴시스 https://www.newsis.com/RSS/country.xml
뉴시스 https://www.newsis.com/RSS/bank.xml
조선일보 https://www.chosun.com/arc/outboundfeeds/rss/?outputType=xml
동아일보 https://rss.donga.com/total.xml
한겨레 https://www.hani.co.kr/rss/
경향신문 https://www.khan.co.kr/rss/rssdata/total_news.xml
국민일보 https://www.kmib.co.kr/rss/data/kmibRssAll.xml
서울신문 https://www.seoul.co.kr/xml/rss/rss_society.xml
세계일보 https://www.segye.com/Articles/RSSList/segye_recent.xml
매일경제 https://www.mk.co.kr/rss/40300001/
매일경제 https://www.mk.co.kr/rss/30000001/
한국경제 https://www.hankyung.com/feed/all-news
서울경제 https://www.sedaily.com/rss/newsall
파이낸셜뉴스 https://www.fnnews.com/rss/r20/fn_realnews_all.xml
머니투데이 https://rss.mt.co.kr/mt_news.xml
이데일리 http://rss.edaily.co.kr/edaily_news.xml
아시아경제 https://www.asiae.co.kr/rss/all.htm
헤럴드경제 https://biz.heraldcorp.com/rss/google/all
노컷뉴스 https://rss.nocutnews.co.kr/nocutnews.xml
오마이뉴스 http://rss.ohmynews.com/rss/ohmynews.xml
프레시안 https://www.pressian.com/api/v3/site/rss/news
SBS https://news.sbs.co.kr/news/newsflashRssFeed.do?plink=RSSREADER
JTBC https://news-ex.jtbc.co.kr/v1/get/rss/newsflesh
MBC https://imnews.imbc.com/rss/news/news_00.xml
전자신문 http://rss.etnews.com/Section901.xml
매일신문 https://www.imaeil.com/rss
대전일보 http://www.daejonilbo.com/rss/allArticle.xml
디지털타임스 https://www.dt.co.kr/rss/all.xml
데일리안 https://www.dailian.co.kr/rss""".splitlines()
NORM = re.compile(r"[^0-9A-Za-z가-힣]")


def norm(t):
    return NORM.sub("", C.clean_text(re.sub(r"<!\[CDATA\[|\]\]>", "", t)))


def main():
    now = C.now_kst()
    http = C.Http(0)
    truth = {}
    for i in range(3):
        for a in C.load_day((now - timedelta(days=i)).date().isoformat()):
            truth[a["id"]] = (norm(a["title"]), (now - C.parse_iso(a["published"])).total_seconds() / 3600)

    def one(line):
        name, url = line.split(" ", 1)
        st, body = http.get(url, timeout=12, retries=0)
        items = re.findall(r"<(?:item|entry)\b.*?</(?:item|entry)>", body, re.S) if st == 200 else []
        titles = []
        for it in items:
            m = re.search(r"<title[^>]*>(.*?)</title>", it, re.S)
            if m:
                titles.append(norm(m.group(1)))
        return name, url, st, titles
    found = set()
    with ThreadPoolExecutor(10) as ex:
        for name, url, st, titles in ex.map(one, FEEDS):
            y = [t for t in titles if "청년" in t]
            hit = {k for k, (t, h) in truth.items() if t and any(t == u or (len(t) > 12 and (t.startswith(u[:24]) or u.startswith(t[:24]))) for u in y)}
            found |= hit
            print(f"{name:8s} HTTP {st} 항목 {len(titles):4d} 청년 {len(y):3d} 사이트 기사와 일치 {len(hit):3d}  {url}", flush=True)
    for lim in (3, 6, 12, 24):
        T = [k for k, (t, h) in truth.items() if h < lim]
        print(f"최근 {lim}시간 정답 {len(T)}건 중 RSS로 찾은 것 {len(found & set(T))}건")


if __name__ == "__main__":
    main()
