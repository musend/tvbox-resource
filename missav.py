# -*- coding: utf-8 -*-
"""
MissAV TVBox (OK影视 / CatVod) Python 视频源

- 多镜像自动切换: missav.ws / missav.ai / missav123.com / missav.live,
  全部不可达时回退到同类目录结构的 123av.com (路径 /cn/v/<番号>)。
  某个镜像返回 403/断开/无列表时自动试下一个, 不硬抗被封线路。
- 支持: 首页推荐 / 分类 / 翻页 / 搜索 / 详情 / 多线路 / 多清晰度
  (解析 master m3u8 的真实 RESOLUTION, 按清晰度从高到低标注)。
- 只用标准库 (requests 可用时优先用它), 不下载视频, 无账号/密钥。
- extend 可传自定义镜像, 逗号分隔, 例如:
  "https://missav.ws,https://missav.ai,https://123av.com"
"""
import html as _html
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

try:
    from base.spider import Spider as _BaseSpider
except Exception:  # 本地测试 / 无 TVBox 运行时
    class _BaseSpider(object):
        pass

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

DEFAULT_MIRRORS = [
    "https://missav.ws",
    "https://missav.ai",
    "https://missav123.com",
    "https://missav.live",
    "https://123av.com",  # 回退镜像: 目录结构相同, 详情路径为 /cn/v/<slug>
]

# tid -> (名称, [候选路径...])  不同镜像路径略有差异, 依次尝试
CATEGORIES = [
    ("new", "最近更新", ["/cn/new"]),
    ("hot", "热门", ["/cn/hot", "/cn/today-hot", "/cn/all?sort=today"]),
    ("recent", "新作上市", ["/cn/recent", "/cn/release"]),
    ("censored", "有码", ["/cn/censored"]),
    ("uncensored", "无码", ["/cn/uncensored"]),
    ("uncensored-leaked", "无码流出",
     ["/cn/uncensored-leaked", "/cn/uncensored-leak"]),
    ("chinese-subtitle", "中文字幕",
     ["/cn/chinese-subtitle", "/cn/tags/chinese-subtitle"]),
    ("vr", "VR", ["/cn/vr", "/cn/genres/vr"]),
]
CAT_PATHS = {c[0]: c[2] for c in CATEGORIES}

# 不是视频详情页的 slug, 列表解析时排除
RESERVED = {
    "new", "hot", "recent", "censored", "uncensored", "uncensored-leaked",
    "uncensored-leak", "chinese-subtitle", "vr", "genres", "actresses",
    "makers", "series", "tags", "search", "all", "today-hot", "week-hot",
    "month-hot", "release", "v", "me", "dm540",
}


# ---------- 提速: 进程内缓存 / 镜像状态 / 并发竞速 ----------
# 超时分开设: 连接 3s (被封/不可达快速放弃), 读取 6s (requests 的 read
# timeout 是相邻数据块间隔而非总时长, 正常慢站不会误判); m3u8/API 用 (3,5)。
# 403/429/503 记入冷却 600s、连接失败 60s, 期间直接跳过该镜像;
# 上次成功镜像与冷却状态落临时文件 (失败忽略), 新进程打开也免重试被封镜像。
# 列表/搜索缓存 300s, 详情 (含播放地址) 只缓存 120s 防地址过期。
import copy as _copy
import os as _os
import tempfile as _tempfile
import threading as _threading
import time as _time
from concurrent.futures import ThreadPoolExecutor as _Pool
from concurrent.futures import wait as _fut_wait, FIRST_COMPLETED as _FIRST

try:
    import requests as _requests  # type: ignore
except Exception:
    _requests = None

_LIST_TTL = 300
_DETAIL_TTL = 120
_CACHE = {}
_CACHE_LOCK = _threading.Lock()
_DEAD = {}          # host -> 冷却截止时间戳
_STATE = {"host": None, "loaded": False, "saved": 0.0}
_STATE_LOCK = _threading.Lock()
_STATE_FILE = _os.path.join(_tempfile.gettempdir(), "tvbox_missav_state.json")
_SESSION = None
_SESSION_LOCK = _threading.Lock()


def _load_state():
    with _STATE_LOCK:
        if _STATE["loaded"]:
            return
        _STATE["loaded"] = True
    try:
        with open(_STATE_FILE, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        now = _time.time()
        with _STATE_LOCK:
            if isinstance(data.get("host"), str):
                _STATE["host"] = data["host"]
            for host, until in (data.get("dead") or {}).items():
                if isinstance(until, (int, float)) and until > now:
                    _DEAD[host] = until
    except Exception:
        pass


def _save_state(force=False):
    now = _time.time()
    with _STATE_LOCK:
        if not force and now - _STATE["saved"] < 1.0:
            return
        _STATE["saved"] = now
        data = {"host": _STATE["host"],
                "dead": {h: u for h, u in _DEAD.items() if u > now}}
    try:
        with _STATE_LOCK:
            with open(_STATE_FILE, "w", encoding="utf-8") as fh:
                json.dump(data, fh)
    except Exception:
        pass


def _remember(host):
    if not host:
        return
    _load_state()
    with _STATE_LOCK:
        changed = _STATE["host"] != host
        _STATE["host"] = host
        _DEAD.pop(host, None)
    if changed:
        _save_state(force=True)


def _mark_dead(host, secs):
    if not host:
        return
    _load_state()
    with _STATE_LOCK:
        _DEAD[host] = max(_DEAD.get(host, 0), _time.time() + secs)
        if _STATE["host"] == host:
            _STATE["host"] = None
    _save_state()


def _is_dead(host):
    return _DEAD.get(host, 0) > _time.time()


def _cache_get(key):
    now = _time.time()
    with _CACHE_LOCK:
        hit = _CACHE.get(key)
        if hit and hit[0] > now:
            return _copy.deepcopy(hit[1])
        if hit:
            _CACHE.pop(key, None)
    return None


def _cache_set(key, value, ttl):
    with _CACHE_LOCK:
        if len(_CACHE) > 200:  # 防无限增长: 清过期, 仍多则清最旧一半
            now = _time.time()
            for k in [k for k, v in _CACHE.items() if v[0] <= now]:
                _CACHE.pop(k, None)
            if len(_CACHE) > 200:
                for k in list(_CACHE)[:100]:
                    _CACHE.pop(k, None)
        _CACHE[key] = (_time.time() + ttl, _copy.deepcopy(value))


def _get_session():
    global _SESSION
    if _requests is None:
        return None
    if _SESSION is None:
        with _SESSION_LOCK:
            if _SESSION is None:
                sess = _requests.Session()  # 连接池复用, 免重复 TLS 握手
                try:
                    adapter = _requests.adapters.HTTPAdapter(
                        pool_connections=10, pool_maxsize=10, max_retries=0)
                    sess.mount("http://", adapter)
                    sess.mount("https://", adapter)
                except Exception:
                    pass
                _SESSION = sess
    return _SESSION


def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", text)
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.mirrors = list(DEFAULT_MIRRORS)
        _load_state()
        self.host = _STATE.get("host")  # 最近一次成功镜像 (含上个进程)
        self._play_referer = {}  # 播放地址 -> CDN 校验需要的 Referer

    # ---------- TVBox 接口 ----------
    def getName(self):
        return "MissAV"

    def init(self, extend=""):
        if extend:
            try:
                ext = json.loads(extend) if extend.strip().startswith("{") else None
            except Exception:
                ext = None
            raw = (ext or {}).get("mirrors") if isinstance(ext, dict) else extend
            if raw:
                mirrors = [m.strip().rstrip("/") for m in str(raw).split(",")
                           if m.strip()]
                if mirrors:
                    self.mirrors = mirrors
                    if self.host not in mirrors:
                        self.host = None
        return None

    def homeContent(self, filter=False):
        classes = [{"type_id": tid, "type_name": name}
                   for tid, name, _ in CATEGORIES]
        result = {"class": classes}
        videos = self._list_from_paths(CAT_PATHS["new"], 1)
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        return {"list": self._list_from_paths(CAT_PATHS["new"], 1)}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        paths = CAT_PATHS.get(str(tid), ["/cn/" + str(tid).strip("/")])
        videos, pagecount = self._list_page(paths, pg)
        return {
            "page": pg,
            "pagecount": pagecount,
            "limit": len(videos) or 24,
            "total": pagecount * (len(videos) or 24),
            "list": videos,
        }

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        kw = urllib.parse.quote(str(key).strip())
        paths = ["/cn/search?keyword=" + kw, "/cn/search/" + kw]
        videos, pagecount = self._list_page(paths, pg)
        return {
            "page": pg,
            "pagecount": pagecount,
            "limit": len(videos) or 24,
            "total": pagecount * (len(videos) or 24),
            "list": videos,
        }

    def detailContent(self, ids):
        slug = str(ids[0]).strip().strip("/") if ids else ""
        slug = slug.split("/")[-1]
        key = ("detail", tuple(self.mirrors), slug)
        cached = _cache_get(key)
        if cached is not None:
            return cached
        # 先并发竞速各镜像首选详情路径, 全失败再竞速备选路径;
        # 只对胜出页面做完整解析 (含 embed/master 请求), 不重复解析
        for phase in (0, 1):
            cands = []
            for host in self.mirrors:
                paths = self._detail_paths(host, slug)
                if phase >= len(paths):
                    continue
                path = paths[phase]

                def task(host=host, path=path):
                    page = self._fetch(host + path)
                    if page and ("player(JSON" in page or ".m3u8" in page or "/e/" in page):
                        return (host, page)
                    return None
                cands.append((host, "123av" in host, task))
            got = self._race(cands)
            if got:
                host, page = got
                vod = self._parse_detail(host, slug, page)
                if vod and vod.get("vod_play_url"):
                    result = {"list": [vod]}
                    _cache_set(key, result, _DETAIL_TTL)
                    return result
        return {"list": []}

    def playerContent(self, flag, id, vipFlags=None):
        url = str(id).strip()
        headers = {"User-Agent": UA}
        if ".m3u8" in url:
            headers["Referer"] = self._play_referer.get(
                url, self._referer_for(url))
            return {"parse": 0, "playUrl": "", "url": url, "header": headers}
        # embed 页 -> /stream?id=xxx 接口
        stream = self._resolve_embed(url)
        if stream:
            headers["Referer"] = self._origin(url) + "/"
            return {"parse": 0, "playUrl": "", "url": stream,
                    "header": headers}
        # 兜底: 当作番号再解析一次详情, 取第一集
        detail = self.detailContent([url])
        if detail["list"]:
            first = detail["list"][0]["vod_play_url"].split("#")[0]
            play = first.split("$", 1)[-1]
            headers["Referer"] = self._play_referer.get(
                play, (self.host or self.mirrors[0]) + "/")
            return {"parse": 0, "playUrl": "", "url": play, "header": headers}
        return {"parse": 1, "playUrl": "", "url": url, "header": headers}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        return ".m3u8" in str(url)

    def manualVideoCheck(self):
        return False

    def destroy(self):
        return None

    # ---------- 镜像 / 请求 ----------
    def _ordered_mirrors(self):
        if self.host and self.host in self.mirrors:
            return [self.host] + [m for m in self.mirrors if m != self.host]
        return list(self.mirrors)

    def _race(self, cands, grace=0.9):
        """镜像并发竞速。cands=[(host, is_fallback, fn)], fn 成功返回真值,
        失败返回 None。记住的上次成功镜像优先单独试 (免重复请求);
        否则主镜像并发, 回退镜像在主镜像全失败或 grace 秒未成功后加入,
        第一个成功即返回, 不等慢/被封镜像。冷却中的镜像直接跳过
        (全部冷却时仍全试一遍探活)。"""
        _load_state()
        alive = [c for c in cands if not _is_dead(c[0])] or list(cands)
        remembered = _STATE.get("host") or self.host
        if remembered:
            match = [c for c in alive if c[0] == remembered]
            pref_alive = any(not c[1] for c in alive)
            if match and not (match[0][1] and pref_alive):
                try:
                    result = match[0][2]()
                except Exception:
                    result = None
                if result:
                    self.host = remembered
                    _remember(remembered)
                    return result
                alive = [c for c in alive if c is not match[0]]
                if not alive:
                    return None
        preferred = [c for c in alive if not c[1]]
        fallback = [c for c in alive if c[1]]
        first, later = (preferred, fallback) if preferred else (fallback, [])
        pool = _Pool(max_workers=min(6, len(alive)))
        pending = {}
        try:
            for cand in first:
                pending[pool.submit(cand[2])] = cand
            deadline = _time.time() + grace
            while pending or later:
                timeout = None
                if later:
                    timeout = max(0.0, deadline - _time.time())
                done, _ = _fut_wait(list(pending), timeout=timeout,
                                    return_when=_FIRST)
                for fut in done:
                    cand = pending.pop(fut)
                    try:
                        result = fut.result()
                    except Exception:
                        result = None
                    if result:
                        self.host = cand[0]
                        _remember(cand[0])
                        return result
                if later and (not pending or _time.time() >= deadline):
                    for cand in later:
                        pending[pool.submit(cand[2])] = cand
                    later = []
            return None
        finally:
            try:
                pool.shutdown(wait=False, cancel_futures=True)
            except TypeError:
                pool.shutdown(wait=False)


    def _fetch(self, url, referer=None, timeout=None):
        # timeout=(连接, 读取); 403 立即放弃并冷却该镜像, 不串行硬等
        if timeout is None:
            timeout = (3, 6)
        headers = {
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/json,*/*",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        }
        if referer:
            headers["Referer"] = referer
        origin = self._origin(url)
        sess = _get_session()
        if sess is not None:
            try:
                resp = sess.get(url, headers=headers, timeout=timeout)
                if resp.status_code != 200:
                    if resp.status_code in (403, 429, 503) and (
                            origin in self.mirrors or "javgg" in origin):
                        _mark_dead(origin, 600)
                    return ""
                resp.encoding = "utf-8"  # 免 apparent_encoding 全文探测
                body = resp.text
            except Exception as exc:
                if _requests is not None and isinstance(
                        exc, (_requests.exceptions.ConnectTimeout,
                              _requests.exceptions.ConnectionError)) and (
                        origin in self.mirrors or "javgg" in origin):
                    _mark_dead(origin, 60)
                return ""
        else:
            try:
                scalar = timeout[1] if isinstance(timeout, tuple) else timeout
                req = urllib.request.Request(url, headers=headers)
                with urllib.request.urlopen(req, timeout=scalar) as resp:
                    if resp.status != 200:
                        return ""
                    body = resp.read().decode("utf-8", "ignore")
            except urllib.error.HTTPError as exc:
                if exc.code in (403, 429, 503) and (
                            origin in self.mirrors or "javgg" in origin):
                    _mark_dead(origin, 600)
                return ""
            except Exception:
                return ""
        return body

    @staticmethod
    def _origin(url):
        p = urllib.parse.urlparse(url)
        return "%s://%s" % (p.scheme, p.netloc)

    def _referer_for(self, url):
        # m3u8 CDN 通常校验 Referer, 用当前镜像或 embed 域名
        return (self.host or self.mirrors[0]) + "/"

    @staticmethod
    def _detail_paths(host, slug):
        if "123av" in host:
            return ["/cn/v/" + slug, "/cn/" + slug]
        return ["/cn/" + slug, "/cn/v/" + slug]

    # ---------- 列表 ----------
    def _list_from_paths(self, paths, pg):
        videos, _ = self._list_page(paths, pg)
        return videos

    def _list_page(self, paths, pg):
        key = ("list", tuple(self.mirrors), tuple(paths), pg)
        cached = _cache_get(key)
        if cached is not None:
            return tuple(cached)
        # 首选路径在全部镜像上并发竞速 (123av 回退延迟加入);
        # 全失败才试备选路径, 同样并发
        for path in paths:
            cands = []
            for host in self.mirrors:
                def task(host=host, path=path):
                    url = host + path
                    if pg > 1:
                        url += ("&" if "?" in url else "?") + "page=%d" % pg
                    page = self._fetch(url)
                    if not page:
                        return None
                    videos = self._parse_list(page)
                    if videos:
                        return (videos,
                                self._pagecount(page, pg, len(videos)))
                    return None
                cands.append((host, "123av" in host, task))
            got = self._race(cands)
            if got:
                _cache_set(key, list(got), _LIST_TTL)
                return got
        return [], pg

    @staticmethod
    def _pagecount(page, pg, count):
        pages = [int(x) for x in re.findall(r"[?&]page=(\d+)", page)]
        pages = [p for p in pages if p < 10000]
        if pages:
            return max(pages)
        return pg + 1 if count >= 12 else pg

    def _parse_list(self, page):
        videos = []
        seen = set()
        # 以卡片为单位切分, 兼容 123av 的 card 与 MissAV 的 thumbnail 结构
        chunks = re.split(r'class="card[ "]|class="thumbnail', page)
        if len(chunks) < 3:
            chunks = [page]
        for chunk in chunks:
            slug = None
            for href in re.findall(r'href="((?:https?://[^"/]+)?/cn/(?:v/)?([a-z0-9][a-z0-9\-_]*))"', chunk, re.I):
                cand = href[1].lower()
                if cand not in RESERVED and ("-" in cand or "_" in cand):
                    slug = cand
                    break
            if not slug or slug in seen:
                continue
            title = ""
            m = re.search(r'class="card__title"[^>]*>\s*<a[^>]*>(.*?)</a>',
                          chunk, re.S)
            if not m:
                m = re.search(r'<a[^>]+href="[^"]*/cn/(?:v/)?%s"[^>]*>(.*?)</a>'
                              % re.escape(slug), chunk, re.S)
            if m:
                title = _clean(m.group(1))
            if not title:
                m = re.search(r'(?:alt|title)="([^"]{4,})"', chunk)
                title = _clean(m.group(1)) if m else slug.upper()
            pic = ""
            m = re.search(r'<img[^>]+(?:data-src|src)="(https?://[^"]+)"', chunk)
            if m:
                pic = _html.unescape(m.group(1))
            remarks = ""
            m = re.search(r'class="card__dur"[^>]*>([^<]+)<', chunk)
            if not m:
                m = re.search(r'(\d{1,2}:\d{2}(?::\d{2})?)', chunk)
            if m:
                remarks = _clean(m.group(1))
            seen.add(slug)
            videos.append({
                "vod_id": slug,
                "vod_name": title,
                "vod_pic": pic,
                "vod_remarks": remarks,
            })
        return videos

    # ---------- 详情 / 播放 ----------
    def _parse_detail(self, host, slug, page):
        title = ""
        m = re.search(r"<h1[^>]*>(.*?)</h1>", page, re.S)
        if m:
            title = _clean(m.group(1))
        if not title:
            m = re.search(r'property="og:title" content="([^"]+)"', page)
            title = _clean(m.group(1)) if m else slug.upper()
        title = re.sub(r"\s*[-—]\s*(MissAV|123AV).*$", "", title).strip()

        pic = ""
        m = re.search(r'(https?://[^"\']+/cover\.jpg[^"\']*)', page)
        if m:
            pic = _html.unescape(m.group(1))
        if not pic:
            m = re.search(r'property="og:image" content="([^"]+)"', page)
            if m and "logo" not in m.group(1):
                pic = _html.unescape(m.group(1))

        actors = self._link_texts(page, r"/cn/actresses/[^\"']+")
        genres = self._link_texts(page, r"/cn/genres/[^\"']+")
        m = re.search(r'property="og:description" content="([^"]+)"', page)
        desc = _clean(m.group(1)) if m else ""

        episodes = self._episodes(host, page)
        if not episodes:
            return None
        return {
            "vod_id": slug,
            "vod_name": title or slug.upper(),
            "vod_pic": pic,
            "vod_actor": ",".join(actors),
            "vod_class": ",".join(genres),
            "vod_content": desc,
            "vod_play_from": "MissAV",
            "vod_play_url": "#".join(episodes),
        }

    @staticmethod
    def _link_texts(page, pattern):
        out = []
        for text in re.findall(r'<a[^>]+href="[^"]*%s"[^>]*>(.*?)</a>'
                               % pattern, page, re.S):
            t = _clean(text)
            if t and t not in out:
                out.append(t)
        return out[:12]

    def _episodes(self, host, page):
        """返回 ['720P$url', ...], 清晰度真实标注、最高在前。"""
        masters = []  # (线路名, master m3u8 或 embed 地址)
        # 1) 123av 式 embed: player(JSON.parse('[{...,"url":"https://.../e/ID"}]'))
        embeds = []
        for raw in re.findall(r'player\(JSON\.parse\(\'(\[.*?\])\'\)', page, re.S):
            try:
                items = json.loads(raw.replace("\\/", "/")
                                   .encode().decode("unicode_escape")
                                   if "\\u" in raw else raw)
            except Exception:
                items = []
            for item in items:
                if isinstance(item, dict) and item.get("url"):
                    embeds.append(item["url"].split("?")[0])
        if not embeds:  # 兜底: 直接找 /e/<id> embed 链接
            embeds = re.findall(r'https?://[^"\']+/e/[A-Za-z0-9_]+', page)
        embeds = list(dict.fromkeys(embeds))
        if embeds:  # 多线路 embed 并发解析, 不串行逐个等
            with _Pool(max_workers=min(4, len(embeds))) as pool:
                streams = list(pool.map(self._resolve_embed, embeds))
            for i, (embed, stream) in enumerate(zip(embeds, streams)):
                if stream:
                    masters.append(
                        ("线路%d" % (i + 1) if len(embeds) > 1 else "",
                         stream, self._origin(embed) + "/"))
        # 2) MissAV 式页面内直链 m3u8 (surrit 等)
        if not masters:
            for url in re.findall(r'https?://[^\s\'"<>]+\.m3u8[^\s\'"<>]*',
                                  page):
                url = _html.unescape(url)
                if url not in [m[1] for m in masters]:
                    masters.append(("", url, host + "/"))

        episodes = []
        masters = masters[:3]
        if masters:  # 多线路 master 并发解析清晰度; 单线路一次解析全部档位
            with _Pool(max_workers=len(masters)) as pool:
                all_variants = list(pool.map(
                    lambda m: self._variants(m[1], m[2]), masters))
        else:
            all_variants = []
        for (line, master, referer), variants in zip(masters, all_variants):
            if variants:
                for label, url in variants:
                    name = ("%s-%s" % (line, label)) if line else label
                    episodes.append("%s$%s" % (name, url))
                    self._play_referer[url] = referer
            else:
                name = line or "播放"
                episodes.append("%s$%s" % (name, master))
                self._play_referer[master] = referer
        return episodes

    def _resolve_embed(self, embed_url):
        """embed 页 https://host/e/<id> -> https://host/stream?id=<id>"""
        m = re.search(r"/e/([A-Za-z0-9_]+)", embed_url)
        if not m:
            return ""
        api = "%s/stream?id=%s" % (self._origin(embed_url), m.group(1))
        body = self._fetch(api, referer=embed_url, timeout=(3, 5))
        try:
            return json.loads(body)["media"]["stream"]
        except Exception:
            found = re.findall(r'https?://[^\s\'"<>]+\.m3u8[^\s\'"<>]*', body)
            return found[0] if found else ""

    def _variants(self, master, referer):
        """解析 master m3u8, 返回 [(720P, url), ...] 高到低; 失败返回 []。"""
        body = self._fetch(master, referer=referer, timeout=(3, 5))
        if "#EXTM3U" not in body:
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
        variants.sort(key=lambda v: v[0], reverse=True)
        return [(label, url) for _, label, url in variants]


if __name__ == "__main__":
    spider = Spider()
    spider.init("")
    home = spider.homeContent()
    print("classes:", [c["type_name"] for c in home.get("class", [])])
    print("home list:", len(home.get("list", [])),
          home["list"][0]["vod_name"][:60] if home.get("list") else "-")
    print("host:", spider.host)
    cat = spider.categoryContent("new", 2)
    print("category new p2:", len(cat["list"]), "pagecount:", cat["pagecount"])
    search = spider.searchContent("ssis", False, 1)
    print("search ssis:", len(search["list"]),
          search["list"][0]["vod_name"][:60] if search["list"] else "-")
    target = (home.get("list") or cat["list"] or [{}])[0].get("vod_id", "")
    if target:
        detail = spider.detailContent([target])
        if detail["list"]:
            vod = detail["list"][0]
            print("detail:", vod["vod_id"], vod["vod_name"][:60])
            print("play_url:", vod["vod_play_url"][:300])
            first = vod["vod_play_url"].split("#")[0].split("$", 1)[-1]
            play = spider.playerContent("MissAV", first)
            print("player:", play["parse"], play["url"][:200],
                  "m3u8:", ".m3u8" in play["url"])
        else:
            print("detail: empty for", target)
    sys.exit(0)
