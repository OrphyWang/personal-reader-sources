#!/usr/bin/env python3
"""
Weekly automated Legado pure-novel book source refresher.
Aggregates multiple actively maintained upstream repositories, removes non-novel/VIP/NSFW/Android-only
sources, live-verifies multi-genre search availability, deduplicates by root domain, and writes
bookSources.json + meta.json only when the safety threshold (>= 100 live sources) is met.
"""

import ast
import concurrent.futures
import datetime
import hashlib
import json
import os
import pathlib
import re
import time
import warnings
from collections import Counter
from urllib.parse import quote, urljoin, urlparse

import httpx

warnings.filterwarnings("ignore", category=SyntaxWarning)

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_SOURCES = ROOT / "bookSources.json"
OUT_META = ROOT / "meta.json"
MIN_SAFE_SOURCES = 100

DIRECT_FEEDS = [
    ("aoaostar_full", "https://legado.aoaostar.com/sources/b778fe6b.json"),
    ("aoaostar_xiu2", "https://legado.aoaostar.com/sources/71e56d4f.json"),
    ("xiu2_github", "https://raw.githubusercontent.com/XIU2/Yuedu/master/shuyuan"),
    ("bonorca_github", "https://raw.githubusercontent.com/bonorca/legado-sources/main/all.json"),
    ("luanmuc_github", "https://raw.githubusercontent.com/luanmuc/legado-book-sources/main/books.json"),
    ("liufuyou_yck", "https://raw.githubusercontent.com/liufuyou/read/main/sources/yck-novel.json"),
    ("liufuyou_yiove", "https://raw.githubusercontent.com/liufuyou/read/main/sources/yiove-novel.json"),
    ("openrepos_yuedu", "https://raw.githubusercontent.com/openrepos/booksource/main/yuedu.json"),
]

BLACKLIST_DOMAINS = (
    "baidu.com", "dict.cn", "iciba.com", "youdao.com", "enread.com", "ypppt.com",
    "biligame.com", "zhihu.com", "douban.com", "bilibili.com", "ximalaya.com",
    "missevan.com", "music.163.com", "qingting.fm", "mkzhan.com", "kkmh.com",
    "kuaikanmanhua.com", "kaimanhua.com", "dm5.com", "kanman.com", "ac.qq.com",
    "zymk.cn", "1kkk.com", "lifves.com", "sogou.com", "bing.com", "google.com",
    "weibo.com", "wikipedia.org", "moegirl", "github.com", "gitee.com",
    "jianshu.com", "csdn.net", "cnblogs.com", "sina.com", "sohu.com",
    "ifeng.com", "toutiao.com", "sm.cn", "360.cn", "quark.cn", "pan.baidu",
    "aliyundrive", "lanzou", "qidian.com", "qdmm.com", "book.qq.com",
    "html5.qq.com", "faloo.com", "jjwxc.net", "zongheng.com", "17k.com",
    "xs8.cn", "hongxiu.com", "xxsy.net", "readnovel.com", "ciweimao.com",
    "sfacg.com", "motie.com", "heiyan.com", "duokan.com", "ireader.com",
    "zhangyue.com", "migu.cn", "shuqi.com", "tadu.com", "cread.com",
    "idejian.com", "idejian.net", "lsds.cn", "ihuaben.com", "zhuishushenqi.com",
    "zhulang.com", "fbook.net", "kujiang.com", "duread8.com", "po18",
    "midukanshu.com", "wtzw.com", "suixkan.com", "oneceng.com", "163.com",
    "qq.com", "youku.com", "iqiyi.com", "v.qq.com", "mgtv.com", "pixiv.net",
    "lofter.com", "archiveofourown.org", "wattpad.com", "fanqienovel.com",
    "changdunovel.com", "novelfm.com", "7mao.com", "qimao.com", "weread.qq.com",
    "12bz.net", "111bz.cc", "diyibanzhu", "9191net.com", "bbqsk.info", "noveless.com",
)

BLACKLIST_NAME_KW = (
    "百度", "词典", "海词", "字典", "翻译", "百科", "图片", "美图", "壁纸", "写真",
    "知道", "贴吧", "知乎", "豆瓣", "微博", "漫画", "动漫", "有声", "听书", "电台",
    "音乐", "广播", "播客", "影视", "电影", "视频", "短剧", "直播", "期刊", "杂志",
    "新闻", "资讯", "报纸", "论文", "文档", "ppt", "模板", "英语", "英文", "学习",
    "词条", "网盘", "磁力", "种子", "软件", "工具", "源码", "论坛", "社区", "游戏",
    "攻略", "wiki", "喜马拉雅", "猫耳", "蜻蜓", "网易", "哔哩", "b站", "起点",
    "创世", "云起", "红袖", "潇湘", "晋江", "飞卢", "纵横", "17k", "刺猬猫",
    "菠萝包", "sf轻小说", "磨铁", "黑岩", "多看", "掌阅", "咪咕", "书旗", "塔读",
    "qq阅读", "正版", "付费", "💰", "收费", "vip", "限免", "失效", "广告",
    "聚合搜索", "全文检索", "提示信息", "18+", "🔞", "肉文", "成人", "福利",
    "海棠", "废文", "长佩", "po18", "enread", "上古卷轴", "素材", "第一版主",
    "下载站", "txt下载", "epub", "网盘搜", "pixiv", "ao3", "lofter", "知轩",
    "微信读书", "番茄", "七猫", "得间", "书荒部落", "登录", "需登录", "高辣", "情欲",
)

ANDROID_ONLY_PATTERNS = (
    "org.jsoup.",
    "Packages.",
    "java.lang.",
    "java.io.",
    "java.net.",
    "javax.crypto.",
    "android.",
    "cn.hutool.",
    "com.alibaba.",
    "长按选择浏览器打开下载",
    "webView",
)

BENCHMARK_BOOKS = [
    ("凡人修仙传", "凡人修仙传", ("忘语",)),
    ("诡秘之主", "诡秘之主", ("爱潜水的乌贼", "乌贼")),
    ("斗破苍穹", "斗破苍穹", ("天蚕土豆", "土豆")),
    ("庆余年", "庆余年", ("猫腻",)),
    ("剑来", "剑来", ("烽火戏诸侯",)),
    ("全职高手", "全职高手", ("蝴蝶蓝",)),
    ("天官赐福", "天官赐福", ("墨香铜臭",)),
    ("难哄", "难哄", ("竹已",)),
    ("偷偷藏不住", "偷偷藏不住", ("竹已",)),
    ("某某", "某某", ("木苏里",)),
]


def to_int(val, default=0):
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return int(val)
    try:
        return int(str(val).strip())
    except Exception:
        return default


def to_bool(val, default=True):
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return val != 0
    if isinstance(val, str):
        low = val.strip().lower()
        if low in ("true", "1", "yes"):
            return True
        if low in ("false", "0", "no"):
            return False
    return default


def ensure_str(val):
    if val is None:
        return None
    if isinstance(val, str):
        return val
    return json.dumps(val, ensure_ascii=False)


def root_domain(host):
    return re.sub(r"^(www\.|m\.|wap\.|mobile\.|app\.)", "", host.lower())


def relaxed_json(s):
    s = s.strip()
    try:
        r = json.loads(s)
        return r if isinstance(r, dict) else {}
    except Exception:
        try:
            r = ast.literal_eval(s)
            return r if isinstance(r, dict) else {}
        except Exception:
            return {}


def safe_headers(raw_dict):
    out = {}
    if not isinstance(raw_dict, dict):
        return out
    for k, v in raw_dict.items():
        if k is None or v is None:
            continue
        ks, vs = str(k).strip(), str(v).strip()
        if not ks or any(ord(c) < 32 or ord(c) > 255 for c in ks + vs):
            continue
        out[ks] = vs
    return out


def fetch_upstream_feeds():
    """Fetch existing sources + direct feeds + dynamically discovered recent GitHub repos."""
    batches = []

    # 1. Existing verified sources first so healthy incumbent sources remain eligible
    if OUT_SOURCES.exists():
        try:
            existing = json.loads(OUT_SOURCES.read_text(encoding="utf-8"))
            if isinstance(existing, list):
                batches.append(("existing_verified", existing))
                print(f"[Feed] existing_verified: {len(existing)} entries", flush=True)
        except Exception as e:
            print(f"[Feed] existing_verified err: {e}", flush=True)

    # 2. Direct upstream feeds
    with httpx.Client(timeout=20.0, follow_redirects=True) as client:
        for tag, url in DIRECT_FEEDS:
            try:
                r = client.get(url, headers={"User-Agent": "Mozilla/5.0"})
                if r.status_code == 200 and len(r.content) > 500:
                    arr = json.loads(r.content.decode("utf-8", errors="replace"))
                    if isinstance(arr, list) and arr:
                        batches.append((tag, arr))
                        print(f"[Feed] {tag}: {len(arr)} entries", flush=True)
            except Exception as e:
                print(f"[Feed] {tag} failed: {e}", flush=True)

        # 3. Auto-discover freshly pushed Legado source repos on GitHub (keeps catalog resilient over time)
        token = os.environ.get("GITHUB_TOKEN", "").strip()
        gh_headers = {"Accept": "application/vnd.github+json", "User-Agent": "PersonalReaderSourceRefresher"}
        if token:
            gh_headers["Authorization"] = f"Bearer {token}"
        cutoff = (datetime.date.today() - datetime.timedelta(days=120)).isoformat()
        try:
            sr = client.get(
                "https://api.github.com/search/repositories",
                params={"q": f"legado 书源 pushed:>{cutoff}", "sort": "updated", "per_page": "12"},
                headers=gh_headers,
            )
            if sr.status_code == 200:
                skip = {"OrphyWang/personal-reader-sources", "OrphyWang/personal-legado-ios", "Aminark/legado-ios"}
                for repo in sr.json().get("items", []):
                    fn = repo.get("full_name", "")
                    if not fn or fn in skip or (repo.get("size") or 0) > 120000:
                        continue
                    try:
                        tr = client.get(f"https://api.github.com/repos/{fn}/git/trees/HEAD?recursive=1", headers=gh_headers)
                        if tr.status_code != 200:
                            continue
                        blobs = [
                            e for e in tr.json().get("tree", [])
                            if e.get("type") == "blob"
                            and 40_000 <= (e.get("size") or 0) <= 15_000_000
                            and e["path"].lower().endswith(".json")
                            and not any(b in e["path"].lower() for b in ("package", "rss", "tts", "replace", "dict", "comic", "manga", "audio", "18", "nsfw", "pixiv"))
                        ]
                        blobs.sort(key=lambda e: e.get("size", 0), reverse=True)
                        for b in blobs[:1]:
                            br = client.get(
                                f"https://api.github.com/repos/{fn}/git/blobs/{b['sha']}",
                                headers={**gh_headers, "Accept": "application/vnd.github.raw+json"},
                            )
                            if br.status_code == 200:
                                arr = json.loads(br.content.decode("utf-8", errors="replace"))
                                if isinstance(arr, list) and len(arr) >= 20 and isinstance(arr[0], dict) and "bookSourceUrl" in arr[0]:
                                    batches.append((f"gh:{fn}", arr))
                                    print(f"[Feed] discovered {fn}/{b['path']}: {len(arr)} entries", flush=True)
                    except Exception:
                        continue
        except Exception as e:
            print(f"[Feed] GitHub discovery err: {e}", flush=True)

    return batches


def normalize_source(raw, origin_tag):
    if not isinstance(raw, dict):
        return None, "not_dict"
    url = (raw.get("bookSourceUrl") or "").strip().rstrip("#")
    name = (raw.get("bookSourceName") or "").strip()
    if not url or not name:
        return None, "missing_url_name"
    if not (url.startswith("http://") or url.startswith("https://")):
        return None, "bad_scheme"
    base_url = url.split("#", 1)[0].strip()
    host = (urlparse(base_url).hostname or "").lower()
    if not host or "." not in host or any(ord(c) >= 128 for c in host):
        return None, "bad_host"
    if to_int(raw.get("bookSourceType"), 0) != 0:
        return None, "non_novel_type"

    su = (raw.get("searchUrl") or "").strip()
    if not su:
        return None, "no_search_url"
    url_check = (base_url + " " + su).lower()
    if any(dom in host or dom in url_check for dom in BLACKLIST_DOMAINS):
        return None, "blacklisted_domain"

    meta_text = f"{name} {raw.get('bookSourceGroup') or ''} {raw.get('bookSourceComment') or ''}".lower()
    if any(kw in meta_text for kw in BLACKLIST_NAME_KW):
        return None, "blacklisted_name"

    rs, rt, rc = raw.get("ruleSearch"), raw.get("ruleToc"), raw.get("ruleContent")
    for idx_name, val in (("rs", rs), ("rt", rt), ("rc", rc)):
        pass
    if isinstance(rs, str):
        try:
            rs = json.loads(rs)
        except Exception:
            rs = None
    if isinstance(rt, str):
        try:
            rt = json.loads(rt)
        except Exception:
            rt = None
    if isinstance(rc, str):
        try:
            rc = json.loads(rc)
        except Exception:
            rc = None
    if not isinstance(rs, dict) or not rs.get("bookList") or not rs.get("name"):
        return None, "incomplete_ruleSearch"
    if not isinstance(rt, dict) or not rt.get("chapterList"):
        return None, "incomplete_ruleToc"
    if not isinstance(rc, dict) or not rc.get("content"):
        return None, "incomplete_ruleContent"

    raw_blob = json.dumps(raw, ensure_ascii=False)
    if any(pat in raw_blob for pat in ANDROID_ONLY_PATTERNS):
        return None, "android_only"

    item = dict(raw)
    item["bookSourceUrl"] = base_url if any(ord(c) >= 128 for c in url) else url
    item["bookSourceName"] = name
    item["bookSourceType"] = 0
    item["customOrder"] = to_int(item.get("customOrder"), 0)
    item["weight"] = to_int(item.get("weight"), 0)
    item["lastUpdateTime"] = to_int(item.get("lastUpdateTime"), 0)
    item["respondTime"] = min(max(to_int(item.get("respondTime"), 180000), 0), 9_000_000_000)
    item["enabled"] = True
    item["enabledExplore"] = to_bool(item.get("enabledExplore"), True)
    if "enabledCookieJar" in item and item["enabledCookieJar"] is not None:
        item["enabledCookieJar"] = to_bool(item["enabledCookieJar"], False)
    for k in ("header", "loginUi", "loginUrl", "loginCheckJs", "coverDecodeJs", "exploreUrl", "searchUrl",
              "bookSourceGroup", "bookSourceComment", "variableComment", "jsLib", "concurrentRate",
              "bookUrlPattern", "exploreScreen"):
        if k in item and item[k] is not None and not isinstance(item[k], str):
            item[k] = ensure_str(item[k])
    for rk in ("ruleSearch", "ruleExplore", "ruleBookInfo", "ruleToc", "ruleContent", "ruleReview"):
        rv = item.get(rk)
        if isinstance(rv, str):
            try:
                rv = json.loads(rv)
            except Exception:
                rv = None
        if isinstance(rv, dict):
            item[rk] = {sk: (sv if isinstance(sv, str) else ensure_str(sv)) for sk, sv in rv.items() if sv is not None}
        else:
            item[rk] = None
    item["_origin_tag"] = origin_tag
    item["_host"] = host
    item["_root_domain"] = root_domain(host)
    return item, "ok"


def do_search_request(src, kw):
    base_url = src["bookSourceUrl"].split("#", 1)[0].strip()
    su = (src.get("searchUrl") or "").strip()
    headers = {}
    if isinstance(src.get("header"), str) and src["header"].strip().startswith("{"):
        headers.update(safe_headers(relaxed_json(src["header"])))
    headers.setdefault("User-Agent", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1")
    headers.setdefault("Referer", base_url + "/")

    if "@js:" in su or "<js>" in su or "{{java" in su:
        return "JS", base_url, "GET", None, headers, "utf-8"

    url_part, opts = su, {}
    m = re.match(r"^(.*?),\s*(\{.*\})\s*$", su, re.DOTALL)
    if m:
        url_part, opt_str = m.group(1).strip(), m.group(2).strip()
        opts = relaxed_json(opt_str)

    charset = str(opts.get("charset") or "utf-8").lower()
    enc_cs = "gb18030" if charset in ("gbk", "gb2312", "gb18030") else "utf-8"
    enc_kw = quote(kw.encode(enc_cs, errors="ignore"))
    method = str(opts.get("method") or "GET").upper()
    body = opts.get("body")
    if isinstance(opts.get("headers"), str):
        headers.update(safe_headers(relaxed_json(opts["headers"])))
    elif isinstance(opts.get("headers"), dict):
        headers.update(safe_headers(opts["headers"]))

    full_url = urljoin(base_url, url_part).replace("{{key}}", enc_kw).replace("{{page}}", "1")
    if isinstance(body, str):
        if body.strip().startswith("{"):
            body = body.replace("{{key}}", kw).replace("{{page}}", "1")
            headers.setdefault("Content-Type", "application/json; charset=utf-8")
        else:
            body = body.replace("{{key}}", enc_kw).replace("{{page}}", "1")
            headers.setdefault("Content-Type", f"application/x-www-form-urlencoded; charset={enc_cs}")
    return "DIRECT", full_url, method, body, headers, enc_cs


def fetch_text(client, url, method, body, headers, enc_cs):
    t0 = time.time()
    resp = client.post(url, content=body or "", headers=headers) if method == "POST" else client.get(url, headers=headers)
    elapsed = round(time.time() - t0, 3)
    if resp.status_code >= 400:
        return None, f"HTTP_{resp.status_code}", elapsed
    raw = resp.content
    text = ""
    for cs in (enc_cs, "utf-8", "gb18030"):
        try:
            text = raw.decode(cs)
            break
        except Exception:
            continue
    if not text:
        text = raw.decode("utf-8", errors="replace")
    low = text[:3500].lower()
    if any(w in low for w in ("cloudflare", "just a moment", "cf-turnstile", "captcha", "人机验证", "安全验证", "domain for sale")):
        return None, "WAF", elapsed
    if len(text.strip()) < 300:
        return None, "EMPTY", elapsed
    return text, "OK", elapsed


def probe_one(src):
    try:
        with httpx.Client(follow_redirects=True, timeout=6.5, verify=True, limits=httpx.Limits(max_connections=4, max_keepalive_connections=2)) as client:
            mode, url1, method1, body1, headers1, cs1 = do_search_request(src, "民国武神")
            if mode == "JS":
                text, st, el = fetch_text(client, url1, "GET", None, headers1, "utf-8")
                if st == "OK":
                    signals = sum(1 for k in ("小说", "书架", "玄幻", "都市", "章节", "阅读", "书库", "作者", "仙侠", "言情", "纯爱", "耽美", "快穿") if k in text)
                    if signals >= 3:
                        return src, "ALIVE_IOS_JS", el
                return src, f"DEAD_JS_{st}", 99.0

            text1, st1, el1 = fetch_text(client, url1, method1, body1, headers1, cs1)
            if st1 == "HTTP_403":
                alt = dict(headers1)
                alt["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
                text1, st1, el1 = fetch_text(client, url1, method1, body1, alt, cs1)
                if st1 == "OK":
                    headers1 = alt
            if st1 != "OK":
                return src, f"DEAD_{st1}", 99.0
            if "民国武神" in text1 and "八月飞鹰" in text1:
                return src, "HIT_TARGET_BOOK", el1

            for q, title, authors in BENCHMARK_BOOKS:
                _, urlq, methodq, bodyq, _, csq = do_search_request(src, q)
                textq, stq, elq = fetch_text(client, urlq, methodq, bodyq, headers1, csq)
                if stq == "OK" and title in textq and any(a in textq for a in authors):
                    return src, "HIT_BENCHMARK_BOOK", elq

            _, urlg, methodg, bodyg, _, csg = do_search_request(src, "重生")
            textg, stg, elg = fetch_text(client, urlg, methodg, bodyg, headers1, csg)
            if stg == "OK":
                signals = sum(1 for k in ("小说", "作者", "最新", "章节", "玄幻", "都市", "言情", "仙侠", "历史", "科幻", "完结", "连载", "纯爱", "耽美", "快穿") if k in textg)
                no_res = any(bad in textg for bad in ("没有找到", "未找到相关", "搜索结果为0", "暂无相关", "搜不到", "0条结果"))
                if textg.count("重生") >= 4 and signals >= 3 and not no_res:
                    return src, "HIT_GENERAL_NOVEL", elg
            return src, "NO_BOOK_MATCH", el1
    except httpx.TimeoutException:
        return src, "DEAD_TIMEOUT", 99.0
    except Exception:
        return src, "DEAD_CONN", 99.0


def main():
    t0 = time.time()
    batches = fetch_upstream_feeds()
    by_host_su = {}
    per_root = Counter()
    filter_stats = Counter()

    for tag, arr in batches:
        for raw in arr:
            filter_stats["raw_total"] += 1
            norm, reason = normalize_source(raw, tag)
            if not norm:
                filter_stats[reason] += 1
                continue
            key = (norm["_host"], (norm.get("searchUrl") or "").strip())
            if key in by_host_su:
                continue
            rd = norm["_root_domain"]
            if per_root[rd] >= 3:
                continue
            per_root[rd] += 1
            by_host_su[key] = norm

    candidates = list(by_host_su.values())
    print(f"Probing {len(candidates)} deduplicated pure-novel candidates...", flush=True)

    tier_map = {"HIT_TARGET_BOOK": 0, "HIT_BENCHMARK_BOOK": 1, "HIT_GENERAL_NOVEL": 2, "ALIVE_IOS_JS": 3}
    probe_stats = Counter()
    raw_kept = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=48) as ex:
        for src, status, el in ex.map(probe_one, candidates):
            probe_stats[status] += 1
            if status in tier_map:
                s = dict(src)
                s["_tier"] = tier_map[status]
                s["_status"] = status
                s["respondTime"] = int(el * 1000)
                raw_kept.append(s)

    raw_kept.sort(key=lambda x: (x["_tier"], x["respondTime"]))
    best_by_root = {}
    for s in raw_kept:
        rd = s["_root_domain"]
        if rd not in best_by_root:
            best_by_root[rd] = s

    final_list = sorted(best_by_root.values(), key=lambda x: (x["_tier"], x["respondTime"]))
    now_ms = int(time.time() * 1000)
    dedup_final = []
    seen_urls = set()
    tier_counts = Counter()
    for s in final_list:
        u = s["bookSourceUrl"]
        if u in seen_urls:
            continue
        seen_urls.add(u)
        tier_counts[s["_status"]] += 1
        clean_s = {k: v for k, v in s.items() if not k.startswith("_")}
        clean_s["customOrder"] = len(dedup_final) + 1
        clean_s["lastUpdateTime"] = now_ms
        dedup_final.append(clean_s)

    print(f"Probed in {time.time() - t0:.1f}s | live unique sources={len(dedup_final)} | tiers={dict(tier_counts)}", flush=True)

    if len(dedup_final) < MIN_SAFE_SOURCES:
        print(f"SAFETY BREAKER TRIGGERED: {len(dedup_final)} < {MIN_SAFE_SOURCES}. Keeping previous bookSources.json!", flush=True)
        return

    payload = json.dumps(dedup_final, ensure_ascii=False, indent=2)
    OUT_SOURCES.write_text(payload, encoding="utf-8")
    meta = {
        "updatedAt": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "sourceCount": len(dedup_final),
        "tierBreakdown": dict(tier_counts),
        "candidatesProbed": len(candidates),
        "sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        "cdnUrls": [
            "https://cdn.jsdelivr.net/gh/OrphyWang/personal-reader-sources@main/bookSources.json",
            "https://raw.githubusercontent.com/OrphyWang/personal-reader-sources/main/bookSources.json",
        ],
    }
    OUT_META.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Saved {len(dedup_final)} live pure-novel sources to {OUT_SOURCES}", flush=True)


if __name__ == "__main__":
    main()
