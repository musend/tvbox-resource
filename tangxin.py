# -*- coding: utf-8 -*-
"""
糖心Vlog TVBox (OK影视 / CatVod) Python 视频源

数据来源（实测 2026-12-20）:
- 免登录镜像站 tangxinvlog.app: 首页/精选/演员/标签/搜索均为公开页,
  无登录/VIP/金币/试看字样; /search-index.json 实测 10917 条
  [id, 标题, 演员, 标签[], 时长, 备注], 封面为
  https://t.5gcdn.xyz/videos/<id>/cover.jpg。
- 详情页 /v/<id>/ 内含完整 m3u8:
  https://t.5gcdn.xyz/videos/<id>/index.m3u8
  实测播放列表时长与索引时长一致 (全片, 非试看); m3u8/分片/密钥
  需带 Referer: https://tangxinvlog.app/ 否则 403, 本源 playerContent
  已自动带上。游客免登录即可播全片。
- 糖心本体 (官方发布页 tx018.tv / tangb.cc 跳转落地页) 只有 APP 下载
  (轻量版/商店版/企业签/安卓版), 无网页登录/网页播放入口, 故不做
  登录墙源; 本源不硬编码任何账号。
- ext 预留用户自填字段 (均可留空, 留空即免登录模式):
  {"cookie": "", "token": "", "base": "https://tangxinvlog.app"}
  cookie/token 仅在用户自行从浏览器登录态复制后填入时才会随请求发出,
  本源不索要密码、不伪造登录状态。
- 支持: 首页 / 分类 (最新/精选/标签) / 翻页 / 搜索 (标题/演员/标签) /
  详情 / 播放 (m3u8 直链 + Referer 头)。只用标准库, 不下载视频。
"""
import copy
import html as _html
import json
import math
import re
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

try:
    from base.spider import Spider as _BaseSpider
except Exception:  # 本地测试 / 无 TVBox 运行时
    class _BaseSpider(object):
        pass

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
DEFAULT_BASE = "https://tangxinvlog.app"
MEDIA_BASE = "https://t.5gcdn.xyz/videos"
PAGE_SIZE = 24
# 超时: 索引 JSON 较大(万余条)给 8s, 详情/精选页小文本 4-5s
# (旧版统一 25s, 死站要等满)。缓存: 索引 10 分钟, 精选/搜索 5 分钟,
# 详情(含播放址) 3 分钟防过期。
INDEX_TIMEOUT = 8
PAGE_TIMEOUT = 5
DETAIL_PAGE_TIMEOUT = 4
INDEX_TTL = 600
CACHE_TTL = 300
DETAIL_TTL = 180

# (tid, 显示名) tid: latest / featured / tag:<标签>
CATEGORIES = [
    ("latest", "最新"),
    ("featured", "精选"),
    ("tag:原创", "原创"),
    ("tag:剧情", "剧情"),
    ("tag:反差", "反差"),
    ("tag:御姐", "御姐"),
    ("tag:丝袜", "丝袜"),
    ("tag:高清无码", "高清无码"),
]


def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.base = DEFAULT_BASE
        self.cookie = ""
        self.token = ""
        self._index = None      # list of rows
        self._by_id = {}
        self._index_at = 0
        self._cache = {}
        self._cache_lock = threading.Lock()
        self._local = threading.local()

    # ---------- TVBox 接口 ----------
    def getName(self):
        return "糖心Vlog"

    def init(self, extend=""):
        if extend:
            ext = None
            if isinstance(extend, dict):
                ext = extend
            else:
                s = str(extend).strip()
                if s.startswith("{"):
                    try:
                        ext = json.loads(s)
                    except Exception:
                        ext = None
                elif s.startswith("http"):
                    self.base = s.rstrip("/")
            if isinstance(ext, dict):
                if ext.get("base"):
                    self.base = str(ext["base"]).rstrip("/")
                # 用户自填, 可留空; 不硬编码账号/密码
                self.cookie = str(ext.get("cookie") or "").strip()
                self.token = str(ext.get("token") or "").strip()
        return None

    def homeContent(self, filter=False):
        result = {"class": [{"type_id": tid, "type_name": name}
                            for tid, name in CATEGORIES]}
        videos = self._page_rows(self._load_index(), 1)
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        return {"list": self._page_rows(self._load_index(), 1)}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        tid = str(tid or "latest")
        if tid == "featured":
            videos, pagecount, total = self._featured_page(pg)
            return {"page": pg, "pagecount": pagecount,
                    "limit": len(videos) or PAGE_SIZE,
                    "total": total, "list": videos}
        rows = self._load_index()
        if tid.startswith("tag:"):
            tag = tid[4:]
            rows = [r for r in rows if tag in (r[3] or [])]
        total = len(rows)
        pagecount = max(1, int(math.ceil(total / float(PAGE_SIZE))))
        return {"page": pg, "pagecount": pagecount,
                "limit": PAGE_SIZE, "total": total,
                "list": self._page_rows(rows, pg)}

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        key = str(key or "").strip()
        if not key:
            return {"page": pg, "pagecount": 1, "limit": PAGE_SIZE,
                    "total": 0, "list": []}
        ckey = ("search", key, pg)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit
        keys = [k for k in re.split(r"\s+", key) if k]
        rows = []
        for r in self._load_index():
            hay = " ".join([str(r[1]), str(r[2])] + list(r[3] or []))
            if all(k in hay for k in keys):
                rows.append(r)
        total = len(rows)
        pagecount = max(1, int(math.ceil(total / float(PAGE_SIZE))))
        result = {"page": pg, "pagecount": pagecount,
                  "limit": PAGE_SIZE, "total": total,
                  "list": self._page_rows(rows, pg)}
        if result["list"]:
            self._cache_set(ckey, result, CACHE_TTL)
        return result

    def detailContent(self, ids):
        vid = str(ids[0]).strip() if ids else ""
        vid = vid.split(":")[-1].strip("/")
        if not vid:
            return {"list": []}
        ckey = ("detail", vid)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit
        self._load_index()
        row = self._by_id.get(vid)
        title = str(row[1]) if row else vid
        actor = str(row[2]) if row else ""
        tags = list(row[3] or []) if row else []
        duration = str(row[4]) if row else ""
        # 索引内已知条目: m3u8 规律已实测, 直接拼装不再请求详情页
        # (旧版每开详情多等一次页面请求); 未知 id 才抓详情页核对。
        play_url = "%s/%s/index.m3u8" % (MEDIA_BASE, vid)
        try:
            page = "" if row else self._get_text(
                "%s/v/%s/" % (self.base, vid), timeout=DETAIL_PAGE_TIMEOUT)
            m = re.search(r'https?://[^\s"\'<>\\]+\.m3u8[^\s"\'<>\\]*', page)
            if m:
                play_url = m.group(0)
            if not row:
                mt = re.search(r'property="og:title" content="([^"]+)"', page)
                if mt:
                    title = _clean(mt.group(1))
        except Exception:
            pass
        vod = {
            "vod_id": vid,
            "vod_name": title,
            "vod_pic": "%s/%s/cover.jpg" % (MEDIA_BASE, vid),
            "vod_remarks": duration,
            "vod_actor": actor,
            "vod_director": "",
            "vod_content": " / ".join(tags),
            "vod_play_from": "糖心Vlog",
            "vod_play_url": "全片$%s" % play_url,
        }
        result = {"list": [vod]}
        self._cache_set(ckey, result, DETAIL_TTL)
        return result

    def playerContent(self, flag, id, vipFlags=None):
        url = str(id or "").strip()
        if url and not url.startswith("http"):
            url = "%s/%s/index.m3u8" % (MEDIA_BASE, url.strip("/"))
        return {"parse": 0, "playUrl": "", "url": url,
                "header": self._headers()}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        return ".m3u8" in str(url)

    # ---------- 内部 ----------
    def _headers(self):
        h = {"User-Agent": UA, "Referer": self.base + "/"}
        if self.cookie:
            h["Cookie"] = self.cookie
        if self.token:
            h["Authorization"] = "Bearer " + self.token
        return h

    def _cache_get(self, key):
        with self._cache_lock:
            item = self._cache.get(key)
            if item and item[0] > time.time():
                return copy.deepcopy(item[1])
            self._cache.pop(key, None)
        return None

    def _cache_set(self, key, value, ttl):
        with self._cache_lock:
            if len(self._cache) > 200:
                self._cache.clear()
            self._cache[key] = (time.time() + ttl, copy.deepcopy(value))

    def _get_text(self, url, timeout=PAGE_TIMEOUT):
        try:
            sess = getattr(self._local, "session", None)
            if sess is None:
                import requests  # type: ignore
                sess = requests.Session()
                self._local.session = sess
            resp = sess.get(url, headers=self._headers(),
                            timeout=(3, timeout))
            if resp.status_code != 200:
                raise IOError("HTTP %s" % resp.status_code)
            # 不用 apparent_encoding: 对 2MB 索引 chardet 探测实测约 7s
            if not resp.encoding or resp.encoding.lower() == "iso-8859-1":
                resp.encoding = "utf-8"
            return resp.text
        except ImportError:
            pass
        req = urllib.request.Request(url, headers=self._headers())
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode("utf-8", "ignore")

    def _load_index(self):
        if (self._index is not None
                and time.time() - self._index_at < INDEX_TTL):
            return self._index
        rows = []
        try:
            data = json.loads(self._get_text(
                self.base + "/search-index.json", timeout=INDEX_TIMEOUT))
            if isinstance(data, list):
                for r in data:
                    if isinstance(r, (list, tuple)) and len(r) >= 5 and r[0]:
                        rows.append([str(r[0]), str(r[1]), str(r[2]),
                                     list(r[3] or []), str(r[4])])
        except Exception:
            rows = []
        if rows:
            self._index = rows
            self._by_id = {r[0]: r for r in rows}
            self._index_at = time.time()
        elif self._index is not None:
            return self._index  # 刷新失败先用旧索引, 不让首页变空
        else:
            self._index = rows
            self._by_id = {}
        return self._index

    def _vod(self, row):
        return {
            "vod_id": row[0],
            "vod_name": row[1],
            "vod_pic": "%s/%s/cover.jpg" % (MEDIA_BASE, row[0]),
            "vod_remarks": " ".join(
                x for x in [row[4], row[2]] if x),
        }

    def _page_rows(self, rows, pg):
        start = (pg - 1) * PAGE_SIZE
        return [self._vod(r) for r in rows[start:start + PAGE_SIZE]]

    def _featured_page(self, pg):
        ckey = ("featured", pg)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit[0], hit[1], hit[2]
        path = "/featured/" if pg <= 1 else "/featured/%d/" % pg
        try:
            # 精选页与索引并发拉取 (旧版串行)
            with ThreadPoolExecutor(max_workers=2) as pool:
                f_page = pool.submit(self._get_text, self.base + path)
                f_index = pool.submit(self._load_index)
                page = f_page.result()
                f_index.result()
        except Exception:
            return [], pg, 0
        ids = []
        for vid in re.findall(r'href="/v/([0-9a-zA-Z]+)/"', page):
            if vid not in ids:
                ids.append(vid)
        videos = []
        for vid in ids[:PAGE_SIZE]:
            row = self._by_id.get(vid)
            if row:
                videos.append(self._vod(row))
            else:
                videos.append({
                    "vod_id": vid, "vod_name": vid,
                    "vod_pic": "%s/%s/cover.jpg" % (MEDIA_BASE, vid),
                    "vod_remarks": ""})
        total = 0
        m = re.search(r"共\s*(\d+)\s*部", page)
        if m:
            total = int(m.group(1))
        pagecount = (max(1, int(math.ceil(total / float(PAGE_SIZE))))
                     if total else pg + (1 if len(ids) >= PAGE_SIZE else 0))
        result = (videos, pagecount, total or len(videos))
        if videos:
            self._cache_set(ckey, result, CACHE_TTL)
        return result
