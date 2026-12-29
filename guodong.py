# -*- coding: utf-8 -*-
"""
果冻传媒 TVBox (OK影视 / CatVod) Python 视频源

数据来源说明 (重要): 果冻传媒 是制作厂牌, 未核实到可确认的官方免费站点
(公开搜索到的 tianmei-media-ios.com / gdcm-online-cn.com 等均为 SEO
仿站/App推广页, 无播放列表, 本源不使用)。本源使用公开的国产采集站
苹果CMS (MacCMS) JSON API 中明确标注的「果冻传媒」分类/搜索结果,
不是官网, 不冒充官网:
- 嘿嘿资源 api.heiapi.cc: 分类 type_id=59「果冻传媒」
- 91麻豆 91md.me / JKUN资源 jkunzyapi.com / XYE资源 xyezy.com:
  无品牌分类, 按「果冻传媒」搜索 (91麻豆标题多为「果冻传媒.GDCM-xxx」)
- 支持: 首页推荐 / 多线路分类 / 翻页 / 搜索(多线合并去重) / 详情 /
  播放 (m3u8 优先, 解析 master 的真实 RESOLUTION, 清晰度高到低标注)。
- 线路切换: 所选线路请求失败/无数据时自动切到其它线路同一品牌数据。
- 只用标准库 (requests 可用时优先), 不下载视频, 无账号/密钥。
- extend 可覆盖接口地址, JSON 形式, 例如:
  {"heihei": "https://api.heiapi.cc/api.php/provide/vod/"}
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

BRAND = "果冻传媒"
# 搜索结果品牌相关性: 标题/分类命中品牌名或本厂番号前缀才保留
BRAND_RE = re.compile(r"果冻|GDCM|91CM", re.I)

# 线路: key -> (显示名, API基址, 模式, 参数)
#   模式 cat: ac=videolist&t=<分类id> (采集站明确标注的品牌分类)
#   模式 search: ac=videolist&wd=<品牌名> (该站无品牌分类, 按品牌搜索)
SOURCES = [('heihei', '果冻·嘿嘿线', 'https://api.heiapi.cc/api.php/provide/vod/', 'cat', 59), ('91md', '果冻·91麻豆线', 'https://91md.me/api.php/provide/vod/', 'search', '果冻传媒'), ('jkun', '果冻·JKUN线', 'https://jkunzyapi.com/api.php/provide/vod/', 'search', '果冻传媒'), ('xye', '果冻·XYE线', 'https://xyezy.com/api.php/provide/vod/', 'search', '果冻传媒')]
SOURCE_ORDER = [s[0] for s in SOURCES]
SOURCE_MAP = {s[0]: s for s in SOURCES}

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
        self.apis = {s[0]: s[2] for s in SOURCES}
        self.host = None  # 最近一次成功的线路 key
        self._play_referer = {}

    # ---------- TVBox 接口 ----------
    def getName(self):
        return BRAND

    def init(self, extend=""):
        if extend:
            try:
                ext = json.loads(extend)
            except Exception:
                ext = None
            if isinstance(ext, dict):
                for key, url in ext.items():
                    if key in self.apis and str(url).startswith("http"):
                        self.apis[key] = str(url)
                        if not self.apis[key].endswith("/"):
                            self.apis[key] += "/"
        return None

    def homeContent(self, filter=False):
        classes = [{"type_id": s[0], "type_name": s[1]} for s in SOURCES]
        result = {"class": classes}
        videos = self._category_page(SOURCE_ORDER[0], 1)[0]
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        return {"list": self._category_page(SOURCE_ORDER[0], 1)[0]}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        key = str(tid) if str(tid) in SOURCE_MAP else SOURCE_ORDER[0]
        videos, pagecount, total = self._category_page(key, pg)
        return {"page": pg, "pagecount": pagecount,
                "limit": len(videos) or 20, "total": total, "list": videos}

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        kw = str(key).strip()
        if not kw:
            return {"page": pg, "pagecount": pg, "limit": 20,
                    "total": 0, "list": []}
        videos, seen = [], set()
        pagecount, total = pg, 0

        def _one(skey):
            if kw in (BRAND, BRAND.replace("传媒", "")):
                return self._source_page(skey, pg)
            items, pc, tt = self._source_page(skey, pg, wd=kw)
            return [v for v in items if self._brand_related(v, kw)], pc, tt

        # 多线并发请求 (原逐线串行); 合并仍按线路原顺序, 去重逻辑不变
        with ThreadPoolExecutor(max_workers=len(SOURCE_ORDER)) as ex:
            results = list(ex.map(_one, SOURCE_ORDER))
        for skey, (items, pc, tt) in zip(SOURCE_ORDER, results):
            pagecount = max(pagecount, pc)
            total += tt
            if items and not videos:
                self.host = skey
            for v in items:
                norm = re.sub(r"[\s\.\-_·:：]+", "", v["vod_name"]).lower()
                if norm in seen:
                    continue
                seen.add(norm)
                videos.append(v)
        return {"page": pg, "pagecount": pagecount,
                "limit": len(videos) or 20, "total": total, "list": videos}

    def detailContent(self, ids):
        raw = str(ids[0]).strip() if ids else ""
        if ":" in raw:
            skey, vid = raw.split(":", 1)
            order = [skey] + [k for k in SOURCE_ORDER if k != skey] \
                if skey in SOURCE_MAP else list(SOURCE_ORDER)
        else:
            vid = raw
            pref = _preferred()
            order = ([pref] if pref in SOURCE_MAP else []) + \
                [k for k in SOURCE_ORDER if k != pref]
        # 带线路标识: 先查标识线 (各站数字 id 会撞, 竞速可能串到别站
        # 的同 id 视频), 失败/无数据才并发竞速其余线路兜底;
        # 无标识: 上次成功线路宽限优先, 其余并发竞速
        if ":" in raw and order and order[0] in SOURCE_MAP \
                and raw.split(":", 1)[0] in SOURCE_MAP:
            result = self._detail_one(order[0], vid) or _race_first(
                [(lambda k=k: self._detail_one(k, vid))
                 for k in order[1:]])
        else:
            result = _race_first(
                [(lambda k=k: self._detail_one(k, vid)) for k in order])
        if result:
            self.host, vod = result
            return {"list": [vod]}
        return {"list": []}

    def _detail_one(self, skey, vid):
        data = self._api(skey, ac="detail", ids=vid)
        items = (data or {}).get("list") or []
        if items:
            vod = self._parse_detail(skey, items[0])
            if vod and vod.get("vod_play_url"):
                return skey, vod
        return None

    def playerContent(self, flag, id, vipFlags=None):
        url = str(id).strip()
        headers = {"User-Agent": UA,
                   "Referer": self._play_referer.get(url, self._default_referer())}
        if ".m3u8" in url:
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

    # ---------- 线路 / 请求 ----------
    def _default_referer(self):
        key = self.host or SOURCE_ORDER[0]
        p = urllib.parse.urlparse(self.apis[key])
        return "%s://%s/" % (p.scheme, p.netloc)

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

    def _api(self, skey, **params):
        # 进程内短时缓存: 列表/搜索 5 分钟, 详情 (含播放址) 3 分钟;
        # 只缓存有数据的成功响应, 失败/空不缓存免得粘住死线路
        base = self.apis[skey]
        key = ("api", base, tuple(sorted(
            (k, str(v)) for k, v in params.items())))
        cached = _cache_get(key)
        if cached is not None:
            return cached
        url = base + "?" + urllib.parse.urlencode(params)
        body = self._fetch(url, referer=self._default_referer())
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

    def _source_page(self, skey, pg, wd=None):
        """单线路一页: 返回 (videos, pagecount, total)。"""
        _, _, _, mode, param = SOURCE_MAP[skey]
        if wd:
            data = self._api(skey, ac="videolist", wd=wd, pg=pg)
        elif mode == "cat":
            data = self._api(skey, ac="videolist", t=param, pg=pg)
        else:
            data = self._api(skey, ac="videolist", wd=param, pg=pg)
        if not data:
            return [], pg, 0
        videos = [self._video(skey, v) for v in (data.get("list") or [])]
        videos = [v for v in videos if v["vod_name"]]
        try:
            pagecount = int(data.get("pagecount") or pg)
            total = int(data.get("total") or len(videos))
        except Exception:
            pagecount, total = pg, len(videos)
        return videos, pagecount, total

    def _category_page(self, key, pg):
        """分类页: 各线路并发竞速。首页/默认线优先上次成功线路, 显式
        选的线路优先它自己; 优选宽限内成功就用它 (免内容跳变), 否则
        第一个成功的线路胜出, 死线不再等满超时才切换。"""
        if key == SOURCE_ORDER[0]:
            pref = _preferred()
            order = ([pref] if pref in SOURCE_MAP else [key]) + \
                [k for k in SOURCE_ORDER
                 if k not in (pref if pref in SOURCE_MAP else key,)]
        else:
            order = [key] + [k for k in SOURCE_ORDER if k != key]

        def _job(skey):
            videos, pagecount, total = self._source_page(skey, pg)
            return (skey, videos, pagecount, total) if videos else None

        result = _race_first(
            [(lambda k=k: _job(k)) for k in order])
        if result:
            skey, videos, pagecount, total = result
            self.host = skey
            if key == SOURCE_ORDER[0] or skey != key:
                _remember(skey)
            return videos, pagecount, total
        return [], pg, 0

    @staticmethod
    def _video(skey, v):
        return {
            "vod_id": "%s:%s" % (skey, v.get("vod_id")),
            "vod_name": _clean(v.get("vod_name")),
            "vod_pic": _clean(v.get("vod_pic")),
            "vod_remarks": _clean(v.get("vod_remarks")),
        }

    @staticmethod
    def _brand_related(video, kw):
        name = video["vod_name"]
        if BRAND_RE.search(name):
            return True
        # 番号精确搜索 (如 TMW-048 / GDCM-066) 命中标题即保留
        return kw.lower().replace("-", "") in \
            name.lower().replace("-", "").replace(" ", "")

    # ---------- 详情 / 播放 ----------
    def _parse_detail(self, skey, v):
        referer = self._default_referer()
        froms = [f for f in str(v.get("vod_play_from") or "").split("$$$")]
        groups = str(v.get("vod_play_url") or "").split("$$$")
        play_from, play_url = [], []
        _variant_map = self._prefetch_variants(
            re.findall(r"https?://[^#$\s]+",
                       str(v.get("vod_play_url") or "")), referer)
        for idx, group in enumerate(groups):
            episodes = []
            for ep in group.split("#"):
                if "$" in ep:
                    label, url = ep.split("$", 1)
                else:
                    label, url = "播放", ep
                label, url = _clean(label), url.strip()
                if ".m3u8" not in url:
                    continue
                variants = _variant_map.get(url) or []
                if variants:
                    for vlabel, vurl in variants:
                        episodes.append("%s$%s" % (vlabel, vurl))
                        self._play_referer[vurl] = referer
                else:
                    # 直链 media playlist: 无真实分辨率信息, 用源站集名标注
                    episodes.append("%s$%s" % (label or "播放", url))
                    self._play_referer[url] = referer
            if episodes:
                line = SOURCE_MAP[skey][1].split("·")[-1]
                if len(groups) > 1 and idx < len(froms) and froms[idx]:
                    line = "%s-%s" % (line, froms[idx])
                play_from.append(line)
                play_url.append("#".join(episodes))
        if not play_url:
            return None
        return {
            "vod_id": "%s:%s" % (skey, v.get("vod_id")),
            "vod_name": _clean(v.get("vod_name")),
            "vod_pic": _clean(v.get("vod_pic")),
            "vod_actor": _clean(v.get("vod_actor")),
            "vod_director": _clean(v.get("vod_director")),
            "vod_area": _clean(v.get("vod_area")),
            "vod_year": _clean(v.get("vod_year")),
            "vod_class": _clean(v.get("type_name")),
            "vod_content": _clean(v.get("vod_content") or v.get("vod_blurb")),
            "vod_play_from": "$$$".join(play_from),
            "vod_play_url": "$$$".join(play_url),
        }

    def _variants(self, master, referer):
        """解析 master m3u8, 返回 [(720P, url), ...] 高到低; 非 master
        返回 []。一次解析即得全部清晰度; 结果缓存 2 分钟, 探测超时
        4s, 失败不缓存 (下次重试, 本次按单清晰度直链播放)。"""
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
                height = 0
                m = re.search(r"RESOLUTION=\d+x(\d+)", line)
                if m:
                    height = int(m.group(1))
                if i + 1 < len(lines) and not lines[i + 1].startswith("#"):
                    url = urllib.parse.urljoin(master, lines[i + 1])
                    label = "%dP" % height if height else "播放"
                    variants.append((height, label, url))
        variants.sort(key=lambda x: x[0], reverse=True)
        result = [(label, url) for _, label, url in variants]
        _cache_put(key, result, VARIANT_TTL)
        return result


if __name__ == "__main__":
    spider = Spider()
    spider.init("")
    home = spider.homeContent()
    print("classes:", [c["type_name"] for c in home.get("class", [])])
    print("home list:", len(home.get("list", [])),
          home["list"][0]["vod_name"][:60] if home.get("list") else "-")
    for s in SOURCES:
        cat = spider.categoryContent(s[0], 1)
        print("category", s[1], "p1:", len(cat["list"]),
              "pagecount:", cat["pagecount"], "total:", cat["total"],
              cat["list"][0]["vod_name"][:50] if cat["list"] else "-")
    search = spider.searchContent("GDCM", False, 1)
    print("search GDCM:", len(search["list"]),
          search["list"][0]["vod_name"][:60] if search["list"] else "-")
    target = (home.get("list") or [{}])[0].get("vod_id", "")
    if target:
        detail = spider.detailContent([target])
        if detail["list"]:
            vod = detail["list"][0]
            print("detail:", vod["vod_id"], vod["vod_name"][:60])
            print("play_from:", vod["vod_play_from"])
            print("play_url:", vod["vod_play_url"][:300])
            first = vod["vod_play_url"].split("$$$")[0].split("#")[0] \
                .split("$", 1)[-1]
            play = spider.playerContent(vod["vod_play_from"], first)
            print("player:", play["parse"], play["url"][:200],
                  "m3u8:", ".m3u8" in play["url"])
            body = spider._fetch(play["url"],
                                 referer=play["header"].get("Referer"))
            print("play url fetch #EXTM3U:", "#EXTM3U" in body,
                  "len:", len(body))
        else:
            print("detail: empty for", target)
    sys.exit(0)
