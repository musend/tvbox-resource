# -*- coding: utf-8 -*-
"""
CableAV TVBox (OK影视 / CatVod) Python 视频源

- 站点: https://cableav.video (www 子域跳回主域, 作为第二镜像)。
  历史域名 cableav.tv 已不可达; cableav.info 为仿站/钓鱼警告, 不要用;
  cableav.cc 跳广告停放页, cableav.com 403 且无法确认归属, 均不纳入。
  某个镜像返回 403/断开/无列表时自动试下一个, 不硬抗被封线路。
- 页面结构 (2026-12-20 实测):
  列表   /t/<分类>?page=N   (每页 36 条, article.post-item 卡片)
  搜索   /search?q=<词>&page=N
  详情   /v/<数字id>, 播放器 iframe /player?video=<url编码的 /play/...m3u8>
  播放   /play/<源>/<id>.m3u8 直链; 部分源 (如 jav) 是 master m3u8,
         含 720P/1080P 子清单 (.../sub?r=1080p%2Fvideo.m3u8),
         部分源是单档 media m3u8 (分片在 CDN, 带 auth_key)。
- 支持: 首页推荐 / 分类 / 翻页 / 搜索 / 详情 / 多清晰度
  (解析 master m3u8 的真实 RESOLUTION, 按清晰度从高到低标注, 末尾附"自动";
   单档源用详情页"片源支持的最大清晰度"徽标标注)。
- 只用标准库 (requests 可用时优先用它), 不下载视频, 无账号/密钥。
- extend 可传自定义镜像, 逗号分隔, 例如:
  "https://cableav.video,https://www.cableav.video"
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
    "https://cableav.video",
    "https://www.cableav.video",  # 跳回主域, 主域被封时兜底
]

# tid -> (名称, 路径)  路径里的中文在请求时做 percent 编码
CATEGORIES = [
    ("latest", "最近更新", "/t/latest"),
    ("tanhua", "探花", "/t/探花"),
    ("guonei", "国内片商", "/t/国内片商"),
    ("zipai", "自拍流出", "/t/自拍流出"),
    ("wanghong", "网红直播", "/t/网红直播"),
    ("onlyfans", "OnlyFans", "/t/OnlyFans"),
    ("av", "AV大全", "/t/AV大全"),
    ("av-censored", "日本有码", "/t/AV大全/日本有码"),
    ("av-uncensored", "日本无码", "/t/AV大全/日本无码"),
    ("av-leaked", "无码破解", "/t/AV大全/无码破解"),
    ("av-sub", "中文字幕", "/t/AV大全/中文字幕"),
    ("av-pick", "AV大全精选", "/t/AV大全/AV大全精选"),
]
CAT_PATHS = {c[0]: c[2] for c in CATEGORIES}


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
_STATE_FILE = _os.path.join(_tempfile.gettempdir(), "tvbox_cableav_state.json")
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


def _quote_path(path):
    return urllib.parse.quote(path, safe="/:?&=#%")


class Spider(_BaseSpider):
    def __init__(self):
        self.mirrors = list(DEFAULT_MIRRORS)
        _load_state()
        self.host = _STATE.get("host")  # 最近一次成功镜像 (含上个进程)
        self._play_referer = {}  # 播放地址 -> CDN 校验需要的 Referer

    # ---------- TVBox 接口 ----------
    def getName(self):
        return "CableAV"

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
        videos, _ = self._list_page(CAT_PATHS["latest"], 1)
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        videos, _ = self._list_page(CAT_PATHS["latest"], 1)
        return {"list": videos}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        path = CAT_PATHS.get(str(tid))
        if not path:  # 容忍直接传分类名/路径
            t = str(tid).strip("/")
            path = t if t.startswith("t/") else "/t/" + t
            if not path.startswith("/"):
                path = "/" + path
        videos, pagecount = self._list_page(path, pg)
        return {
            "page": pg,
            "pagecount": pagecount,
            "limit": len(videos) or 36,
            "total": pagecount * (len(videos) or 36),
            "list": videos,
        }

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        path = "/search?q=" + urllib.parse.quote(str(key).strip())
        videos, pagecount = self._list_page(path, pg)
        return {
            "page": pg,
            "pagecount": pagecount,
            "limit": len(videos) or 36,
            "total": pagecount * (len(videos) or 36),
            "list": videos,
        }

    def detailContent(self, ids):
        vid = str(ids[0]).strip() if ids else ""
        m = re.search(r"(\d+)", vid)
        vid = m.group(1) if m else vid.strip("/")
        key = ("detail", tuple(self.mirrors), vid)
        cached = _cache_get(key)
        if cached is not None:
            return cached
        # 镜像并发竞速 (记住的上次成功镜像优先单独试), 只解析胜出页面
        cands = []
        for host in self.mirrors:
            def task(host=host):
                page = self._fetch(host + "/v/" + vid, referer=host + "/")
                if page and ("/player?" in page or "/play/" in page):
                    return (host, page)
                return None
            cands.append((host, False, task))
        got = self._race(cands)
        if got:
            host, page = got
            vod = self._parse_detail(host, vid, page)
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
                url, (self.host or self.mirrors[0]) + "/")
            return {"parse": 0, "playUrl": "", "url": url, "header": headers}
        # 兜底: 当作视频 id 再解析一次详情, 取第一集 (最高清晰度)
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

    # ---------- 列表 ----------
    def _list_page(self, path, pg):
        key = ("list", tuple(self.mirrors), path, pg)
        cached = _cache_get(key)
        if cached is not None:
            return tuple(cached)
        cands = []
        for host in self.mirrors:
            def task(host=host):
                url = host + _quote_path(path)
                if pg > 1:
                    url += ("&" if "?" in url else "?") + "page=%d" % pg
                page = self._fetch(url, referer=host + "/")
                if not page:
                    return None
                videos = self._parse_list(host, page)
                if videos:
                    return (videos, self._pagecount(page, pg, len(videos)))
                return None
            cands.append((host, False, task))
        got = self._race(cands)
        if got:
            _cache_set(key, list(got), _LIST_TTL)
            return got
        return [], pg

    @staticmethod
    def _pagecount(page, pg, count):
        pages = [int(x) for x in re.findall(r"[?&]page=(\d+)", page)]
        pages = [p for p in pages if p < 10000]
        # 分类页分页含末页链接; 搜索页无分页链接但 ?page=N 有效,
        # 满页 (36 条) 时至少还有下一页
        if count >= 36:
            pages.append(pg + 1)
        if pages:
            return max(max(pages), pg)
        return pg + 1 if count >= 24 else pg

    def _parse_list(self, host, page):
        videos = []
        seen = set()
        # 以 article 卡片为单位切分
        chunks = re.split(r'<article[^>]+id="post-\d+"', page)
        if len(chunks) < 3:
            chunks = [page]
        for chunk in chunks[1:] if len(chunks) > 1 else chunks:
            m = re.search(r'href="(?:https?://[^"/]+)?/v/(\d+)"', chunk)
            if not m:
                continue
            vid = m.group(1)
            if vid in seen:
                continue
            title = ""
            m = re.search(r'href="(?:https?://[^"/]+)?/v/%s"[^>]*title="([^"]+)"'
                          % vid, chunk)
            if not m:
                m = re.search(r'title="([^"]{4,})"', chunk)
            if m:
                title = _clean(m.group(1))
            if not title:
                m = re.search(r'alt="([^"]{4,})"', chunk)
                title = _clean(m.group(1)) if m else vid
            pic = ""
            m = re.search(r'<img[^>]+data-src="([^"]+)"', chunk)
            if not m:
                m = re.search(r'<img[^>]+src="((?:https?://|/uploads/)[^"]+)"',
                              chunk)
            if m:
                pic = urllib.parse.urljoin(host + "/", _html.unescape(m.group(1)))
            remarks = ""
            m = re.search(r'class="duration-text[^"]*"[^>]*>([^<]+)<', chunk)
            if m:
                remarks = _clean(m.group(1))
            # 最大清晰度徽标拼进备注, 如 "720p · 0:40:45"
            m = re.search(r'title="片源支持的最大清晰度"[^>]*>([^<]+)<', chunk)
            if m:
                q = _clean(m.group(1))
                remarks = (q + " · " + remarks) if remarks else q
            seen.add(vid)
            videos.append({
                "vod_id": vid,
                "vod_name": title,
                "vod_pic": pic,
                "vod_remarks": remarks,
            })
        return videos

    # ---------- 详情 / 播放 ----------
    def _parse_detail(self, host, vid, page):
        title = ""
        m = re.search(r"<h1[^>]*>(.*?)</h1>", page, re.S)
        if m:
            title = _clean(m.group(1))
        if not title:
            m = re.search(r'property="og:title"[^>]+content="([^"]+)"', page)
            title = _clean(m.group(1)) if m else vid
        title = re.sub(r"\s*[-—]\s*CableAV.*$", "", title).strip()

        pic = ""
        m = re.search(r'property="og:image"[^>]+content="([^"]+)"', page)
        if m and "logo" not in m.group(1) and "og-cover" not in m.group(1):
            pic = urllib.parse.urljoin(host + "/", _html.unescape(m.group(1)))

        desc = ""
        m = re.search(r'property="og:description"[^>]+content="([^"]+)"', page)
        if m:
            desc = _clean(m.group(1))

        # 分类/标签: og:description 里有 "分类：X，时长 H:MM:SS，标签：a、b"
        vod_class = ""
        remarks = ""
        m = re.search(r"分类：([^，,]+)", desc)
        if m:
            vod_class = m.group(1).strip()
        m = re.search(r"时长\s*([\d:]+)", desc)
        if m:
            remarks = m.group(1).strip()
        year = ""
        m = re.search(r'"uploadDate"\s*:\s*"(\d{4})-(\d{2})-(\d{2})', page)
        if m:
            year = m.group(1)
            if not remarks:
                remarks = "%s-%s-%s" % m.groups()

        master = self._extract_m3u8(host, page)
        if not master:
            return None
        episodes = self._episodes(host, page, master)
        if not episodes:
            return None
        return {
            "vod_id": vid,
            "vod_name": title or vid,
            "vod_pic": pic,
            "vod_remarks": remarks,
            "vod_year": year,
            "vod_class": vod_class,
            "vod_content": desc,
            "vod_play_from": "CableAV",
            "vod_play_url": "#".join(episodes),
        }

    @staticmethod
    def _extract_m3u8(host, page):
        """详情页播放器 iframe: /player?video=<编码的 /play/...m3u8>。"""
        m = re.search(r'<iframe[^>]+src="([^"]*/player\?[^"]*)"', page)
        if m:
            src = _html.unescape(m.group(1))
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(src).query)
            video = (qs.get("video") or [""])[0]
            if video and ".m3u8" in video:
                return urllib.parse.urljoin(host + "/", video)
        # 兜底: 页面里直接出现的 /play/...m3u8
        m = re.search(r'((?:https?://[^"\']+)?/play/[^"\']+?\.m3u8[^"\']*)',
                      page)
        if m:
            return urllib.parse.urljoin(host + "/",
                                        _html.unescape(m.group(1)))
        return ""

    def _episodes(self, host, page, master):
        """返回 ['1080P$url', '720P$url', '自动$master', ...] 高到低。"""
        referer = host + "/"
        variants = self._variants(master, referer)
        episodes = []
        if variants:
            for label, url in variants:
                episodes.append("%s$%s" % (label, url))
                self._play_referer[url] = referer
            episodes.append("自动$%s" % master)
            self._play_referer[master] = referer
        else:
            # 单档 media m3u8: 用详情页最大清晰度徽标标注
            label = "播放"
            m = re.search(r'class="category-item[^"]*"[^>]*>(\d{3,4}p)<', page)
            if m:
                label = m.group(1).upper()
            episodes.append("%s$%s" % (label, master))
            self._play_referer[master] = referer
        return episodes

    def _variants(self, master, referer):
        """解析 master m3u8, 返回 [(1080P, url), ...] 高到低; 非 master 返回 []。"""
        body = self._fetch(master, referer=referer, timeout=(3, 5))
        if "#EXTM3U" not in body or "#EXT-X-STREAM-INF" not in body:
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
        # 同清晰度去重, 保留第一个
        out, seen = [], set()
        for _, label, url in variants:
            if label not in seen:
                seen.add(label)
                out.append((label, url))
        return out


if __name__ == "__main__":
    spider = Spider()
    spider.init("")
    home = spider.homeContent()
    print("classes:", [c["type_name"] for c in home.get("class", [])])
    print("home list:", len(home.get("list", [])),
          home["list"][0]["vod_name"][:60] if home.get("list") else "-")
    print("host:", spider.host)
    cat = spider.categoryContent("tanhua", 2)
    print("category tanhua p2:", len(cat["list"]),
          "pagecount:", cat["pagecount"],
          cat["list"][0]["vod_name"][:40] if cat["list"] else "-")
    search = spider.searchContent("糖心", False, 1)
    print("search 糖心:", len(search["list"]),
          "pagecount:", search["pagecount"],
          search["list"][0]["vod_name"][:40] if search["list"] else "-")
    # 详情测两个: 首页第一条 (多为单档) + AV大全第一条 (多为 master 多清晰度)
    targets = []
    if home.get("list"):
        targets.append(home["list"][0]["vod_id"])
    av = spider.categoryContent("av-censored", 1)
    print("category av-censored p1:", len(av["list"]),
          "pagecount:", av["pagecount"])
    if av["list"]:
        targets.append(av["list"][0]["vod_id"])
    for target in targets:
        detail = spider.detailContent([target])
        if not detail["list"]:
            print("detail: empty for", target)
            continue
        vod = detail["list"][0]
        print("detail:", vod["vod_id"], vod["vod_name"][:60])
        for ep in vod["vod_play_url"].split("#"):
            label, _, url = ep.partition("$")
            host = urllib.parse.urlparse(url).netloc
            print("  ep:", label, host, ".m3u8" in url,
                  url.split("?")[0][-40:])
        first = vod["vod_play_url"].split("#")[0].split("$", 1)[-1]
        play = spider.playerContent("CableAV", first)
        print("  player parse:", play["parse"],
              "m3u8:", ".m3u8" in play["url"],
              "referer:", play["header"].get("Referer"))
    sys.exit(0)
