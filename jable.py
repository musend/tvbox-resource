# -*- coding: utf-8 -*-
"""
Jable TVBox (OK影视 / CatVod) Python 视频源

- 主站: jable.tv / en.jable.tv / jp.jable.tv (官方只有 jable.tv 一个域名,
  en/jp 为其语言子域)。详情页 var hlsUrl 为 master m3u8, 解析真实
  RESOLUTION 多清晰度, 最高在前; 列表/分类/搜索为 KVS 结构
  (/latest-updates/ /hot/ /new-release/ /categories/<slug>/
   /search/<关键词>/ /videos/<番号>/, 翻页走 mode=async 块接口)。
- 回退: Jable 对机房/代理 IP 普遍返回 Cloudflare 挑战 (403 Just a
  moment), 本机与经用户代理实测均如此。若主站全部镜像不可达, 自动
  回退到同类可达站 javgg.com (KVS 结构, 详情页 video_url 直链 mp4,
  清晰度按文件名真实标注), 保证源在任何网络下可用; 主站可达时
  始终优先用主站。回退条目 vod_id 带 javgg- 前缀以区分。
- 只用标准库 (requests 可用时优先用它), 不下载视频, 无账号/密钥。
- extend 可传自定义主站镜像, 逗号分隔, 例如:
  "https://jable.tv,https://en.jable.tv"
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
    "https://jable.tv",
    "https://en.jable.tv",
    "https://jp.jable.tv",
]
FALLBACK = "https://javgg.com"

# tid -> (名称, Jable 路径, javgg 回退路径)
CATEGORIES = [
    ("latest-updates", "最近更新", "/latest-updates/", "/latest-updates/"),
    ("hot", "热门", "/hot/", "/most-popular/"),
    ("new-release", "新作上市", "/new-release/", "/latest-updates/"),
    ("censored", "有码", "/categories/censored/", "/channels/jav-hd/"),
    ("uncensored", "无码", "/categories/uncensored/",
     "/categories/uncensored/"),
    ("chinese-subtitle", "中文字幕", "/categories/chinese-subtitle/",
     "/categories/amateur/"),
    ("amateur", "素人", "/categories/amateur/", "/categories/amateur/"),
]
CAT_MAP = {c[0]: c for c in CATEGORIES}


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
_STATE_FILE = _os.path.join(_tempfile.gettempdir(), "tvbox_jable_state.json")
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
        self._play_referer = {}

    # ---------- TVBox 接口 ----------
    def getName(self):
        return "Jable"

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
                    if self.host not in mirrors and self.host != FALLBACK:
                        self.host = None
        return None

    def homeContent(self, filter=False):
        classes = [{"type_id": tid, "type_name": name}
                   for tid, name, _, _ in CATEGORIES]
        result = {"class": classes}
        videos, _ = self._list_page("latest-updates", 1)
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        videos, _ = self._list_page("latest-updates", 1)
        return {"list": videos}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        videos, pagecount = self._list_page(str(tid), pg)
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
        videos, pagecount = self._search_page(kw, pg)
        return {
            "page": pg,
            "pagecount": pagecount,
            "limit": len(videos) or 24,
            "total": pagecount * (len(videos) or 24),
            "list": videos,
        }

    def detailContent(self, ids):
        vod_id = str(ids[0]).strip() if ids else ""
        key = ("detail", tuple(self.mirrors), vod_id)
        cached = _cache_get(key)
        if cached is not None:
            return cached
        result = self._detail_uncached(vod_id)
        if result.get("list"):
            _cache_set(key, result, _DETAIL_TTL)
        return result

    def _detail_uncached(self, vod_id):
        if vod_id.startswith("javgg-"):
            vod = self._javgg_detail(vod_id)
            if vod:
                _remember(FALLBACK)
                self.host = FALLBACK
                return {"list": [vod]}
            # 回退站失效时按番号试主站
            m = re.search(r"javgg-\d+-([a-z]+\d*-\d+)", vod_id)
            vod_id = m.group(1) if m else vod_id
        slug = vod_id.strip("/").split("/")[-1].lower()
        # 主站镜像并发竞速, 只解析胜出页面; 冷却中的镜像直接跳过
        cands = []
        for host in self.mirrors:
            def task(host=host):
                page = self._fetch(host + "/videos/" + slug + "/")
                if page and "hlsUrl" in page:
                    return (host, page)
                return None
            cands.append((host, False, task))
        got = self._race(cands)
        if got:
            host, page = got
            vod = self._jable_detail(host, slug, page)
            if vod and vod.get("vod_play_url"):
                return {"list": [vod]}
        # 主站不可达: 按番号去回退站搜索, 取番号精确匹配的第一条
        videos, _ = self._search_page(urllib.parse.quote(slug), 1,
                                      fallback_only=True)
        for v in videos:
            if slug in v["vod_id"]:
                vod = self._javgg_detail(v["vod_id"])
                if vod:
                    return {"list": [vod]}
        if videos:
            vod = self._javgg_detail(videos[0]["vod_id"])
            if vod:
                return {"list": [vod]}
        return {"list": []}

    def playerContent(self, flag, id, vipFlags=None):
        url = str(id).strip()
        headers = {"User-Agent": UA}
        if ".m3u8" in url or ".mp4" in url:
            headers["Referer"] = self._play_referer.get(
                url, self._referer_for(url))
            return {"parse": 0, "playUrl": "", "url": url, "header": headers}
        detail = self.detailContent([url])
        if detail["list"]:
            first = detail["list"][0]["vod_play_url"].split("#")[0]
            play = first.split("$", 1)[-1]
            headers["Referer"] = self._play_referer.get(
                play, self._referer_for(play))
            return {"parse": 0, "playUrl": "", "url": play, "header": headers}
        return {"parse": 1, "playUrl": "", "url": url, "header": headers}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        return ".m3u8" in str(url) or ".mp4" in str(url)

    def manualVideoCheck(self):
        return False

    def destroy(self):
        return None

    # ---------- 请求 ----------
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
            "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
            "X-Requested-With": "XMLHttpRequest",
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

        # Cloudflare 挑战页视为不可达, 冷却该镜像换回退站
        if "Just a moment" in body[:2000] or "cf-chl" in body[:4000]:
            _mark_dead(origin, 600)
            return ""
        return body

    @staticmethod
    def _origin(url):
        p = urllib.parse.urlparse(url)
        return "%s://%s" % (p.scheme, p.netloc)

    def _referer_for(self, url):
        if "javgg" in url:
            return FALLBACK + "/"
        return (self.host or self.mirrors[0]) + "/"

    # ---------- 列表 ----------
    @staticmethod
    def _page_url(base, path, pg, search_kw=None):
        url = base + path
        if pg > 1:  # KVS 异步块接口翻页 (Jable / javgg 通用)
            if search_kw is not None:
                block = "list_videos_videos_list_search_result"
                extra = "&q=" + search_kw
            else:
                block = "list_videos_common_videos_list"
                extra = "&sort_by=post_date"
            url += ("?mode=async&function=get_block&block_id=" + block
                    + extra + "&from=%02d" % pg)
        return url

    def _list_page(self, tid, pg):
        key = ("list", tuple(self.mirrors), tid, pg)
        cached = _cache_get(key)
        if cached is not None:
            return tuple(cached)
        cat = CAT_MAP.get(tid)
        if cat:
            jable_path, fallback_path = cat[2], cat[3]
        else:  # 任意分类 slug
            jable_path = "/categories/" + tid.strip("/") + "/"
            fallback_path = "/categories/" + tid.strip("/") + "/"
        # 主站镜像并发竞速; javgg 回退在主站全失败/0.9s 未成功后加入,
        # 主站冷却中则直接用回退站, 不再每次串行试 3 个 403 镜像
        cands = []
        for host in self.mirrors:
            def task(host=host):
                page = self._fetch(self._page_url(host, jable_path, pg))
                videos = self._parse_list(page) if page else []
                if videos:
                    return (videos, self._pagecount(page, pg, len(videos)))
                return None
            cands.append((host, False, task))

        def fallback_task():
            page = self._fetch(self._page_url(FALLBACK, fallback_path, pg))
            videos = self._parse_list(page) if page else []
            if videos:
                return (videos, self._pagecount(page, pg, len(videos)))
            return None
        cands.append((FALLBACK, True, fallback_task))
        got = self._race(cands)
        if got:
            _cache_set(key, list(got), _LIST_TTL)
            return got
        return [], pg

    def _search_page(self, kw, pg, fallback_only=False):
        key = ("search", tuple(self.mirrors), kw, pg, fallback_only)
        cached = _cache_get(key)
        if cached is not None:
            return tuple(cached)
        cands = []
        if not fallback_only:
            for host in self.mirrors:
                def task(host=host):
                    page = self._fetch(self._page_url(
                        host, "/search/" + kw + "/", pg, search_kw=kw))
                    videos = self._parse_list(page) if page else []
                    if videos:
                        return (videos,
                                self._pagecount(page, pg, len(videos)))
                    return None
                cands.append((host, False, task))

        def fallback_task():
            page = self._fetch(self._page_url(
                FALLBACK, "/search/" + kw + "/", pg, search_kw=kw))
            videos = self._parse_list(page) if page else []
            if videos:
                return (videos, self._pagecount(page, pg, len(videos)))
            return None
        cands.append((FALLBACK, True, fallback_task))
        got = self._race(cands)
        if got:
            _cache_set(key, list(got), _LIST_TTL)
            return got
        return [], pg

    @staticmethod
    def _pagecount(page, pg, count):
        if not page:
            return pg
        # KVS 分页只显示窗口页码, 取窗口最大值; 满页时至少保证能翻下一页
        pages = [int(x) for x in
                 re.findall(r'data-parameters="[^"]*from:(\d{1,5})"', page)]
        pages += [int(x) for x in re.findall(
            r'pagination__link[^>]*>(\d{1,5})<', page)]
        pages = [p for p in pages if p < 100000]
        best = max(pages) if pages else pg
        if count >= 12:
            best = max(best, pg + 1)
        return best

    def _parse_list(self, page):
        """兼容 Jable video-img-box 与 javgg thumbs__item 两种卡片。"""
        videos = []
        seen = set()
        # javgg: /video/<id>/<slug>/
        for vid, slug, title in re.findall(
                r'href="https?://[^"]*?/video/(\d+)/([^"/]+)/"[^>]*'
                r'(?:title="([^"]*)")?', page):
            vod_id = "javgg-%s-%s" % (vid, slug)
            if vod_id in seen:
                continue
            seen.add(vod_id)
            chunk = page[max(0, page.find("/video/" + vid + "/")):]
            chunk = chunk[:1500]
            if not title:
                m = re.search(r'alt="([^"]{4,})"', chunk)
                title = m.group(1) if m else slug
            pic = ""
            m = re.search(r'data-original="([^"]+)"', chunk)
            if m:
                pic = _html.unescape(m.group(1))
            remarks = ""
            m = re.search(r'(\d{1,2}:\d{2}(?::\d{2})?)', chunk)
            if m:
                remarks = m.group(1)
            videos.append({"vod_id": vod_id, "vod_name": _clean(title),
                           "vod_pic": pic, "vod_remarks": remarks})
        if videos:
            return videos
        # Jable: /videos/<slug>/
        chunks = re.split(r'class="video-img-box', page)
        if len(chunks) < 3:
            chunks = [page]
        for chunk in chunks:
            m = re.search(r'href="(?:https?://[^"/]+)?/videos/'
                          r'([a-z0-9][a-z0-9\-]*)/?"', chunk, re.I)
            if not m:
                continue
            slug = m.group(1).lower()
            if slug in seen:
                continue
            title = ""
            mt = re.search(r"<h6[^>]*>(.*?)</h6>", chunk, re.S)
            if mt:
                title = _clean(mt.group(1))
            if not title:
                mt = re.search(r'(?:alt|title)="([^"]{4,})"', chunk)
                title = _clean(mt.group(1)) if mt else slug.upper()
            pic = ""
            mp = re.search(r'<img[^>]+(?:data-src|src)="(https?://[^"]+)"',
                           chunk)
            if mp and not mp.group(1).endswith(".gif"):
                pic = _html.unescape(mp.group(1))
            remarks = ""
            md = re.search(r'(\d{1,2}:\d{2}(?::\d{2})?)', chunk)
            if md:
                remarks = md.group(1)
            seen.add(slug)
            videos.append({"vod_id": slug, "vod_name": title,
                           "vod_pic": pic, "vod_remarks": remarks})
        return videos

    # ---------- 详情: Jable ----------
    def _jable_detail(self, host, slug, page):
        m = re.search(r"var\s+hlsUrl\s*=\s*'([^']+)'", page)
        if not m:
            m = re.search(r'var\s+hlsUrl\s*=\s*"([^"]+)"', page)
        if not m:
            return None
        master = _html.unescape(m.group(1)).replace("\\/", "/")
        title = ""
        mt = re.search(r'property="og:title" content="([^"]+)"', page)
        if mt:
            title = _clean(mt.group(1))
        if not title:
            mt = re.search(r"<h4[^>]*>(.*?)</h4>", page, re.S)
            title = _clean(mt.group(1)) if mt else slug.upper()
        pic = ""
        mp = re.search(r'property="og:image" content="([^"]+)"', page)
        if mp:
            pic = _html.unescape(mp.group(1))
        year = ""
        my = re.search(r'class="inactive-color"[^>]*>([^<]+)<', page)
        if my:
            year = re.sub(r"\D", "", my.group(1))[:4]
        actors = self._link_texts(page, r"/models/[^\"']+")
        genres = self._link_texts(page, r"/(?:tags|categories)/[^\"']+")
        episodes = []
        variants = self._variants(master, host + "/")
        if variants:
            for label, url in variants:
                episodes.append("%s$%s" % (label, url))
                self._play_referer[url] = host + "/"
        else:
            episodes.append("播放$%s" % master)
            self._play_referer[master] = host + "/"
        return {
            "vod_id": slug,
            "vod_name": title or slug.upper(),
            "vod_pic": pic,
            "vod_year": year,
            "vod_actor": ",".join(actors),
            "vod_class": ",".join(genres[:12]),
            "vod_play_from": "Jable",
            "vod_play_url": "#".join(episodes),
        }

    # ---------- 详情: javgg 回退 ----------
    def _javgg_detail(self, vod_id):
        m = re.match(r"javgg-(\d+)-(.+)", vod_id)
        if not m:
            return None
        vid, slug = m.group(1), m.group(2)
        page = self._fetch("%s/video/%s/%s/" % (FALLBACK, vid, slug))
        if not page:
            return None
        # video_url / video_alt_url / video_alt_url2 ... (排除 *_fhd 标志)
        found = []
        for field, url in re.findall(
                r"(video_(?:alt_)?url\d*)\s*:\s*'([^']+)'", page):
            if url.startswith("http") and (".mp4" in url or ".m3u8" in url):
                found.append(_html.unescape(url))
        if not found:
            return None
        episodes = []
        seen = set()
        for url in found:
            base = url.split("?")[0]
            if base in seen:
                continue
            seen.add(base)
            mq = re.search(r"_(\d{3,4})p\.", base)
            label = mq.group(1) + "P" if mq else "播放"
            episodes.append((int(mq.group(1)) if mq else 0,
                             "%s$%s" % (label, url)))
            self._play_referer[url] = FALLBACK + "/"
        episodes.sort(key=lambda e: e[0], reverse=True)
        title = ""
        mt = re.search(r"video_title\s*:\s*'([^']+)'", page)
        if mt:
            title = _clean(mt.group(1))
        if not title:
            mt = re.search(r"<h1[^>]*>(.*?)</h1>", page, re.S)
            title = _clean(mt.group(1)) if mt else slug
        pic = ""
        mp = re.search(r"preview_url\s*:\s*'([^']+)'", page)
        if mp:
            pic = mp.group(1)
        actors = self._link_texts(page, r"/models/[^\"']+")
        genres = self._link_texts(page, r"/(?:categories|tags)/[^\"']+")
        return {
            "vod_id": vod_id,
            "vod_name": title,
            "vod_pic": pic,
            "vod_actor": ",".join(actors),
            "vod_class": ",".join(genres[:12]),
            "vod_play_from": "Jable",
            "vod_play_url": "#".join(e for _, e in episodes),
        }

    @staticmethod
    def _link_texts(page, pattern):
        out = []
        for text in re.findall(r'<a[^>]+href="[^"]*%s"[^>]*>(.*?)</a>'
                               % pattern, page, re.S):
            t = _clean(text)
            if t and t not in out and len(t) < 40:
                out.append(t)
        return out[:12]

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
    print("jable host:", spider.host)
    cat = spider.categoryContent("hot", 2)
    print("category hot p2:", len(cat["list"]), "pagecount:", cat["pagecount"],
          cat["list"][0]["vod_name"][:60] if cat["list"] else "-")
    search = spider.searchContent("abf", False, 1)
    print("search abf:", len(search["list"]),
          search["list"][0]["vod_name"][:60] if search["list"] else "-")
    target = (home.get("list") or cat["list"] or [{}])[0].get("vod_id", "")
    if target:
        detail = spider.detailContent([target])
        if detail["list"]:
            vod = detail["list"][0]
            print("detail:", vod["vod_id"][:60], vod["vod_name"][:60])
            eps = vod["vod_play_url"].split("#")
            print("episodes:", [e.split("$")[0] for e in eps])
            first = eps[0].split("$", 1)[-1]
            p = urllib.parse.urlparse(first)
            print("play host:", p.netloc, "suffix:",
                  ".m3u8" if ".m3u8" in first else
                  ".mp4" if ".mp4" in first else p.path[-10:])
            play = spider.playerContent("Jable", first)
            print("player parse:", play["parse"],
                  "header referer:", play["header"].get("Referer"))
        else:
            print("detail: empty for", target)
    sys.exit(0)
