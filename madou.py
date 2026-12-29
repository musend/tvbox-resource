# -*- coding: utf-8 -*-
"""
麻豆传媒 TVBox (OK影视 / CatVod) Python 视频源

数据来源（实测 2026-12-20，非官网）:
- 主线: 91麻豆采集站 91md.me 的苹果CMS接口, 按关键词「麻豆传媒」检索
  (实测约 2363 条, 标题均含麻豆); 另设其分类 type_id=1「麻豆视频」
  (实测约 3543 条, 混有凹凸/映秀等同类国产传媒厂牌, 分类名已注明)。
- 备用: 155资源采集站 155api.com 分类 type_id=2「麻豆传媒」;
  星夜资源 xyezy.com 按关键词「麻豆传媒」检索 (实测约 38 条)。
- 官网情况: 麻豆传媒官网 mod.run 已于 2026-04-02 宣布停运 (维基百科), 实测超时不可达; madou.me 等为非官网聚合/仿站, 未采用。
- 支持: 首页 / 分类 / 翻页 / 搜索 / 详情 / 播放 (m3u8 直链优先,
  若为 master m3u8 则解析真实 RESOLUTION 多清晰度、最高在前;
  实测主线为单清晰度 media playlist, 标注 HD 不虚标)。
- 多线路: 主线不可达/无数据时自动切备用采集站, 不硬抗被封线路。
- 只用标准库 (requests 可用时优先), 不下载视频, 无账号/密钥。
- extend 可传自定义采集站 API 基址, 逗号分隔 (分类 id 按主线约定),
  例如: "https://91md.me/api.php/provide/vod/"
"""
import copy
import html as _html
import json
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed, wait

try:
    import requests as _requests  # type: ignore
except Exception:
    _requests = None

try:
    from base.spider import Spider as _BaseSpider
except Exception:  # 本地测试 / 无 TVBox 运行时
    class _BaseSpider(object):
        pass

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

BRAND = "麻豆传媒"
# 线路: (标识, 显示名, API基址, 模式) 模式 = ("t", 分类id) 或 ("wd", 品牌关键词)
LINES = [
    ("91md", "麻豆传媒·91麻豆", "https://91md.me/api.php/provide/vod/", ("wd", "麻豆传媒")),
    ("91mdt1", "麻豆视频·91麻豆(含同类国产)", "https://91md.me/api.php/provide/vod/", ("t", 1)),
    ("155api", "麻豆传媒·155备用", "https://155api.com/api.php/provide/vod/", ("t", 2)),
    ("xyezy", "麻豆传媒·星夜备用", "https://xyezy.com/api.php/provide/vod/", ("wd", "麻豆传媒")),
]
# TVBox 分类 tid -> 线路下标 (全部线路都暴露为分类, 主线在前)
CATEGORIES = [(str(i), line[1]) for i, line in enumerate(LINES)]

# ---- 速度优化 (2026-12-20) ----
# 超时: API 5s / master 探测 4s。原 15s 死线路要等满才切换; 3s 以下正常
# 慢站 (跨国采集站首包常 1-3s) 易误判, 故取 4-5s 折中, 失败靠竞速补位。
API_TIMEOUT = 5
VARIANT_TIMEOUT = 4
LIST_TTL = 300      # 首页/分类/搜索缓存 5 分钟
DETAIL_TTL = 180    # 详情含播放地址, 只缓存 3 分钟防过期
VARIANT_TTL = 120   # 清晰度探测结果缓存 2 分钟
RACE_GRACE = 0.8    # 优选线路宽限: 宽限内成功就用它, 避免首页内容在
                    # 各线路间跳变导致翻页 total/条目不一致; 超时后
                    # 第一个成功的线路胜出 (各线路从一开始就并发请求)
_PREF_TTL = 600     # 记住上次成功线路 10 分钟, 过期后重新优先主线探测
_CACHE = {}
_CACHE_LOCK = threading.Lock()
_LAST_OK = {"key": None, "ts": 0.0}
_TLS = threading.local()


def _cache_get(key):
    with _CACHE_LOCK:
        hit = _CACHE.get(key)
        if hit and hit[0] > time.time():
            return copy.deepcopy(hit[1])
        if hit:
            _CACHE.pop(key, None)
    return None


def _cache_put(key, value, ttl):
    with _CACHE_LOCK:
        if len(_CACHE) > 300:  # 防无界增长: 先清过期, 还多就清最旧一批
            now = time.time()
            for k in [k for k, v in _CACHE.items() if v[0] <= now]:
                _CACHE.pop(k, None)
            while len(_CACHE) > 300:
                _CACHE.pop(next(iter(_CACHE)), None)
        _CACHE[key] = (time.time() + ttl, copy.deepcopy(value))


def _remember(key):
    _LAST_OK["key"] = key
    _LAST_OK["ts"] = time.time()


def _preferred():
    if _LAST_OK["key"] is not None and \
            time.time() - _LAST_OK["ts"] < _PREF_TTL:
        return _LAST_OK["key"]
    return None


def _shutdown(ex):
    try:
        ex.shutdown(wait=False, cancel_futures=True)
    except TypeError:  # Python < 3.9
        ex.shutdown(wait=False)


def _race_first(jobs):
    """并发竞速: jobs[0] 为优选, 宽限内成功用它; 否则第一个成功胜出。
    job 返回真值=成功, None/空=失败。落选线程不阻塞返回 (后台跑完,
    结果进缓存下次可用)。"""
    if not jobs:
        return None
    if len(jobs) == 1:
        try:
            return jobs[0]()
        except Exception:
            return None
    ex = ThreadPoolExecutor(max_workers=len(jobs))
    futs = [ex.submit(j) for j in jobs]
    try:
        done, _ = wait([futs[0]], timeout=RACE_GRACE)
        if done:
            try:
                result = futs[0].result()
            except Exception:
                result = None
            if result:
                return result
        pending = [f for f in futs if not f.done()]
        for fut in as_completed(pending):
            try:
                result = fut.result()
            except Exception:
                result = None
            if result:
                return result
        return None
    finally:
        _shutdown(ex)



def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.lines = list(LINES)
        self.host = None  # 最近一次成功的 API 基址

    # ---------- TVBox 接口 ----------
    def getName(self):
        return BRAND

    def init(self, extend=""):
        if extend:
            try:
                ext = json.loads(extend) if extend.strip().startswith("{") else None
            except Exception:
                ext = None
            raw = (ext or {}).get("apis") if isinstance(ext, dict) else extend
            if raw:
                apis = [a.strip() for a in str(raw).split(",") if a.strip()]
                if apis:  # 自定义基址替换主线, 备用线保留
                    _, name, _, mode = self.lines[0]
                    self.lines = [("custom%d" % i, name, a, mode)
                                  for i, a in enumerate(apis)] + self.lines[1:]
        return None

    def homeContent(self, filter=False):
        result = {"class": [{"type_id": tid, "type_name": name}
                            for tid, name in CATEGORIES]}
        videos = self._line_page(0, 1)[0]
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        return {"list": self._line_page(0, 1)[0]}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        try:
            idx = int(tid)
        except Exception:
            idx = 0
        if idx < 0 or idx >= len(self.lines):
            idx = 0
        videos, pagecount, total = self._line_page(idx, pg)
        return {"page": pg, "pagecount": pagecount,
                "limit": len(videos) or 30, "total": total, "list": videos}

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        key = str(key).strip()
        brand_all, raw_all, pagecount, total = [], [], pg, 0
        # 多线并发请求 (原逐线串行, 死线等满超时); 合并仍按线路原顺序,
        # 品牌在前 + 按名去重逻辑不变
        with ThreadPoolExecutor(max_workers=len(self.lines)) as ex:
            datas = list(ex.map(
                lambda line: self._api(
                    line[2], {"ac": "videolist", "wd": key, "pg": pg}),
                self.lines))
        for line, data in zip(self.lines, datas):
            if not data:
                continue
            for x in data.get("list", []):
                if self._is_junk(x):
                    continue
                v = self._vod(line, x)
                is_brand = v.pop("_brand", False) or BRAND[:2] in v["vod_name"]
                (brand_all if is_brand else raw_all).append(v)
            pagecount = max(pagecount, int(data.get("pagecount") or pg))
            total += int(data.get("total") or 0)
        merged, seen = [], set()
        for v in brand_all + raw_all:  # 品牌相关在前, 其余结果垫后
            if v["vod_name"] not in seen:
                seen.add(v["vod_name"])
                merged.append(v)
        return {"page": pg, "pagecount": pagecount,
                "limit": len(merged) or 30, "total": total, "list": merged}

    def detailContent(self, ids):
        raw = str(ids[0]).strip() if ids else ""
        # vod_id 形如 "<线路标识>:<数字id>"; 无前缀时逐线尝试
        candidates = []
        if ":" in raw:
            tag, vid = raw.split(":", 1)
            candidates = [(ln, vid) for ln in self.lines if ln[0] == tag]
        if not candidates:
            candidates = [(ln, raw.split(":")[-1]) for ln in self.lines]
        jobs = [(lambda line=line, vid=vid: self._detail_one(line, vid))
                for line, vid in candidates if vid.isdigit()]
        result = _race_first(jobs)  # 带线路前缀时只有一个候选, 直接请求
        if result:
            line, vod = result
            self.host = line[2]
            return {"list": [vod]}
        return {"list": []}

    def _detail_one(self, line, vid):
        data = self._api(line[2], {"ac": "detail", "ids": vid})
        items = (data or {}).get("list") or []
        if items:
            vod = self._detail(line, items[0])
            if vod and vod.get("vod_play_url"):
                return line, vod
        return None

    def playerContent(self, flag, id, vipFlags=None):
        url = str(id).strip()
        headers = {"User-Agent": UA,
                   "Referer": self._origin(self.host or self.lines[0][2]) + "/"}
        if ".m3u8" in url or url.startswith("http"):
            return {"parse": 0, "playUrl": "", "url": url, "header": headers}
        return {"parse": 1, "playUrl": "", "url": url, "header": headers}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        return ".m3u8" in str(url)

    def manualVideoCheck(self):
        return False

    def destroy(self):
        return None

    # ---------- 采集站 API ----------
    def _line_page(self, idx, pg):
        """首页/主分类: 各线路并发竞速, 上次成功线路优先 (宽限内成功用
        它, 否则第一个成功胜出), 主线死掉不再等满超时才切备用。
        显式选的其它分类保持只查该线路 (原语义, 不串线)。"""
        if idx != 0:
            result = self._fetch_line_page(idx, pg)
            if result:
                self.host = self.lines[idx][2]
                return result[:3]
            return [], pg, 0
        pref = _preferred()
        order = ([pref] if isinstance(pref, int)
                 and 0 <= pref < len(self.lines) else [])
        order += [i for i in range(len(self.lines)) if i not in order]
        result = _race_first(
            [(lambda i=i: self._fetch_line_page(i, pg)) for i in order])
        if result:
            _remember(result[3])
            self.host = self.lines[result[3]][2]
            return result[:3]
        return [], pg, 0

    def _fetch_line_page(self, idx, pg):
        line = self.lines[idx]
        mode, value = line[3]
        params = {"ac": "videolist", "pg": pg}
        params["t" if mode == "t" else "wd"] = value
        data = self._api(line[2], params)
        if data and data.get("list"):
            videos = []
            for x in data["list"]:
                if self._is_junk(x):
                    continue
                v = self._vod(line, x)
                v.pop("_brand", None)
                videos.append(v)
            if videos:
                return (videos, int(data.get("pagecount") or pg),
                        int(data.get("total") or len(videos)), idx)
        return None

    def _api(self, base, params):
        # 进程内短时缓存: 列表/搜索 5 分钟, 详情 (含播放址) 3 分钟;
        # 只缓存有数据的成功响应, 失败/空不缓存免得粘住死线路
        key = ("api", base, tuple(sorted(
            (k, str(v)) for k, v in params.items())))
        cached = _cache_get(key)
        if cached is not None:
            return cached
        url = base + ("&" if "?" in base else "?") + urllib.parse.urlencode(params)
        body = self._fetch(url)
        if not body:
            return None
        try:
            data = json.loads(body)
        except Exception:
            return None
        if not isinstance(data, dict):
            return None
        if data.get("list"):
            _cache_put(key, data, DETAIL_TTL
                       if params.get("ac") == "detail" else LIST_TTL)
        return data

    def _fetch(self, url, referer=None, timeout=API_TIMEOUT,
               limit=None):
        headers = {"User-Agent": UA,
                   "Accept": "application/json,text/html,*/*",
                   "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}
        if referer:
            headers["Referer"] = referer
        if _requests is not None:
            try:
                # 线程内 Session 复用连接 (keep-alive), 省重复 TLS 握手;
                # 直接按 utf-8 解码, 不跑 apparent_encoding 的编码探测
                sess = getattr(_TLS, "sess", None)
                if sess is None:
                    sess = _TLS.sess = _requests.Session()
                resp = sess.get(url, headers=headers,
                                timeout=(3, timeout),
                                stream=bool(limit))
                if resp.status_code != 200:
                    resp.close()
                    return ""
                if limit:  # 只读头部 (master 探测), 不整表下载
                    chunks, size = [], 0
                    for chunk in resp.iter_content(8192):
                        chunks.append(chunk)
                        size += len(chunk)
                        if size >= limit:
                            break
                    resp.close()
                    return b"".join(chunks)[:limit].decode(
                        "utf-8", "ignore")
                return resp.content.decode("utf-8", "ignore")
            except Exception:
                return ""
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status != 200:
                    return ""
                body = resp.read(limit) if limit else resp.read()
                return body.decode("utf-8", "ignore")
        except Exception:
            return ""

    def _prefetch_variants(self, urls, referer):
        """多集/多组 m3u8 的 master 探测并发做, 不再逐集串行等。"""
        uniq = list(dict.fromkeys(u for u in urls if ".m3u8" in u))
        if not uniq:
            return {}
        if len(uniq) == 1:
            return {uniq[0]: self._variants(uniq[0], referer)}
        with ThreadPoolExecutor(max_workers=min(8, len(uniq))) as ex:
            results = list(ex.map(
                lambda u: self._variants(u, referer), uniq))
        return dict(zip(uniq, results))

    @staticmethod
    def _origin(url):
        p = urllib.parse.urlparse(url)
        return "%s://%s" % (p.scheme, p.netloc)

    @staticmethod
    def _is_junk(x):
        """采集站里的广告/占位条目 (标题带 HTML 残片或 example.com 播放址)。"""
        name = str(x.get("vod_name") or "")
        url = str(x.get("vod_play_url") or "")
        return ("&quot" in name or '">' in name or "example.com" in url)

    # ---------- 数据转换 ----------
    def _vod(self, line, x):
        mode, value = line[3]
        return {
            "vod_id": "%s:%s" % (line[0], x.get("vod_id")),
            "vod_name": _clean(x.get("vod_name")) or str(x.get("vod_id")),
            "vod_pic": _html.unescape(str(x.get("vod_pic") or "")),
            "vod_remarks": _clean(x.get("vod_remarks") or x.get("vod_duration")),
            "_brand": mode == "t" and str(x.get("type_id")) == str(value),
        }

    def _detail(self, line, x):
        play_from = str(x.get("vod_play_from") or BRAND)
        play_url = str(x.get("vod_play_url") or "")
        froms = play_from.split("$$$")
        urls = play_url.split("$$$")
        out_from, out_url = [], []
        _variant_map = self._prefetch_variants(
            re.findall(r"https?://[^#$\s]+",
                       _html.unescape(play_url)),
            self._origin(line[2]) + "/")
        for i, chunk in enumerate(urls):
            episodes = []
            for ep in chunk.split("#"):
                if not ep.strip():
                    continue
                name, _, url = ep.partition("$")
                if not url:  # 无集名, 整段是地址
                    name, url = "HD", name
                url = _html.unescape(url.strip())
                if "example.com" in url:
                    continue
                if ".m3u8" in url:
                    variants = _variant_map.get(url) or []
                    if variants:
                        episodes.extend("%s$%s" % (lb, u) for lb, u in variants)
                        continue
                    if name in ("第01集", "第1集", "播放", ""):
                        name = "HD"
                episodes.append("%s$%s" % (_clean(name) or "HD", url))
            if episodes:
                label = froms[i] if i < len(froms) and froms[i] else BRAND
                out_from.append(label)
                out_url.append("#".join(episodes))
        if not out_url:
            return None
        return {
            "vod_id": "%s:%s" % (line[0], x.get("vod_id")),
            "vod_name": _clean(x.get("vod_name")),
            "vod_pic": _html.unescape(str(x.get("vod_pic") or "")),
            "vod_actor": _clean(x.get("vod_actor")),
            "vod_director": _clean(x.get("vod_director")),
            "vod_class": _clean(x.get("vod_class") or x.get("type_name")),
            "vod_year": str(x.get("vod_year") or ""),
            "vod_area": _clean(x.get("vod_area")),
            "vod_content": _clean(x.get("vod_content") or x.get("vod_blurb")),
            "vod_play_from": "$$$".join(out_from),
            "vod_play_url": "$$$".join(out_url),
        }

    def _variants(self, master, referer):
        """master m3u8 -> [(720P,url),...] 高到低; media playlist 返回 []。
        一次解析 master 即得全部清晰度; 结果缓存 2 分钟, 探测超时 4s,
        失败不缓存 (下次重试, 本次按单清晰度直链播放)。"""
        key = ("variant", master)
        cached = _cache_get(key)
        if cached is not None:
            return [tuple(v) for v in cached]
        body = self._fetch(master, referer=referer,
                           timeout=VARIANT_TIMEOUT, limit=32768)
        if "#EXTM3U" not in body:
            return []
        if "#EXT-X-STREAM-INF" not in body:
            _cache_put(key, [], VARIANT_TTL)
            return []
        variants = []
        lines = [ln.strip() for ln in body.splitlines() if ln.strip()]
        for i, line in enumerate(lines):
            if line.startswith("#EXT-X-STREAM-INF"):
                m = re.search(r"RESOLUTION=\d+x(\d+)", line)
                height = int(m.group(1)) if m else 0
                if i + 1 < len(lines) and not lines[i + 1].startswith("#"):
                    url = urllib.parse.urljoin(master, lines[i + 1])
                    variants.append((height, "%dP" % height if height else "HD", url))
        variants.sort(key=lambda v: v[0], reverse=True)
        result = [(lb, u) for _, lb, u in variants]
        _cache_put(key, result, VARIANT_TTL)
        return result


if __name__ == "__main__":
    spider = Spider()
    spider.init("")
    home = spider.homeContent()
    print("classes:", [c["type_name"] for c in home.get("class", [])])
    print("home list:", len(home.get("list", [])),
          home["list"][0]["vod_name"][:60] if home.get("list") else "-")
    print("host:", spider.host)
    cat = spider.categoryContent("0", 2)
    print("category0 p2:", len(cat["list"]), "pagecount:", cat["pagecount"],
          "total:", cat["total"])
    search = spider.searchContent("苏畅", False, 1)
    print("search 苏畅:", len(search["list"]),
          search["list"][0]["vod_name"][:60] if search["list"] else "-")
    target = (home.get("list") or cat["list"] or [{}])[0].get("vod_id", "")
    if target:
        detail = spider.detailContent([target])
        if detail["list"]:
            vod = detail["list"][0]
            print("detail:", vod["vod_id"], vod["vod_name"][:60])
            print("play_from:", vod["vod_play_from"])
            print("play_url:", vod["vod_play_url"][:300])
            first = vod["vod_play_url"].split("#")[0].split("$", 1)[-1]
            play = spider.playerContent(vod["vod_play_from"], first)
            print("player:", play["parse"], play["url"][:200],
                  "m3u8:", ".m3u8" in play["url"], "header:", play["header"])
        else:
            print("detail: empty for", target)
    sys.exit(0)
