# -*- coding: utf-8 -*-
"""
辣椒资源 TVBox (OK影视 / CatVod) Python 视频源

- 数据来源: 辣椒资源站 (apilj.com) 公开苹果CMS (MacCMS) 采集接口
  https://apilj.com/api.php/provide/vod/ (type 1 风格 JSON: ac=list/detail, t 分类, wd 搜索, ids 详情),
  无账号/密钥, 不下载视频。
- 支持: 首页推荐 / 分类 (接口 class 实时拉取) / 翻页 / 搜索 / 详情 /
  多线路多集; master m3u8 解析真实 RESOLUTION, 清晰度最高在前标注,
  单码率播放列表保留原集名不虚构清晰度。
- 镜像切换: apilj.com (暂无已验证备用镜像, 可用 extend 追加); extend 可传自定义镜像 (逗号分隔或
  {"mirrors": "https://a,https://b"}), 某个镜像失败自动试下一个。
- 只用标准库 (requests 可用时优先用它)。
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
from concurrent.futures import ThreadPoolExecutor, as_completed

try:
    from base.spider import Spider as _BaseSpider
except Exception:  # 本地测试 / 无 TVBox 运行时
    class _BaseSpider(object):
        pass

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

SITE_NAME = "辣椒资源"
DEFAULT_MIRRORS = ["https://apilj.com"]
API_PATH = "/api.php/provide/vod/"
# 分类名含这些词的不展示 (疑似未成年/非自愿指向)
BLOCKED_CLASS_WORDS = ("萝莉", "幼女", "未成年", "强奸", "迷奸")
# 超时: 接口正常约 1-2s, 5s 足够容忍慢站又不让死镜像拖满旧的 15s;
# m3u8 只是小文本, 4s。缓存: 列表/搜索 5 分钟, 详情(含播放址) 3 分钟,
# 清晰度解析 2 分钟, 防播放地址过期。
API_TIMEOUT = 5
M3U8_TIMEOUT = 4
CACHE_TTL = 300
DETAIL_TTL = 180
VARIANT_TTL = 120
# 实测封面 CDN 525 的域名: 降级为空封面, 免得 TVBox 逐张等超时/重试;
# 同路径换 apilj.com 等域名实测 404/断连, 无可换域名。CDN 恢复后删此项即可。
DEAD_PIC_HOSTS = {"fb.lj261214.top"}



def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.mirrors = list(DEFAULT_MIRRORS)
        self.host = None  # 最近一次成功的镜像
        self._classes = None
        self._variant_cache = {}  # url -> (expire, variants)
        self._cache = {}          # key -> (expire, value)
        self._cache_lock = threading.Lock()
        self._local = threading.local()

    # ---------- TVBox 接口 ----------
    def getName(self):
        return SITE_NAME

    def init(self, extend=""):
        if extend:
            try:
                ext = json.loads(extend) if str(extend).strip().startswith("{") else None
            except Exception:
                ext = None
            raw = (ext or {}).get("mirrors") if isinstance(ext, dict) else extend
            if raw:
                mirrors = [m.strip().rstrip("/") for m in str(raw).split(",")
                           if m.strip()]
                if mirrors:
                    self.mirrors = mirrors
        return None

    def homeContent(self, filter=False):
        classes, videos = self._home()
        result = {"class": classes}
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        return {"list": self._home()[1]}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        key = ("cat", str(tid), pg)
        hit = self._cache_get(key)
        if hit is not None:
            return hit
        data = self._api({"ac": "detail", "t": str(tid), "pg": pg})
        result = self._page_result(data, pg)
        if result["list"]:
            self._cache_set(key, result, CACHE_TTL)
        return result

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        word = str(key).strip()
        ckey = ("search", word, pg)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit
        data = self._api({"ac": "detail", "wd": word, "pg": pg})
        result = self._page_result(data, pg)
        if result["list"]:
            self._cache_set(ckey, result, CACHE_TTL)
        return result

    def detailContent(self, ids):
        vod_id = str(ids[0]).strip() if ids else ""
        if not vod_id:
            return {"list": []}
        ckey = ("detail", vod_id)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit
        data = self._api({"ac": "detail", "ids": vod_id})
        items = (data or {}).get("list") or []
        if not items:
            return {"list": []}
        vod = self._vod_detail(items[0])
        if not vod.get("vod_play_url"):
            return {"list": []}
        result = {"list": [vod]}
        self._cache_set(ckey, result, DETAIL_TTL)
        return result

    def playerContent(self, flag, id, vipFlags=None):
        url = str(id).strip()
        headers = {"User-Agent": UA,
                   "Referer": (self.host or self.mirrors[0]) + "/"}
        return {"parse": 0, "playUrl": "", "url": url, "header": headers}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        return ".m3u8" in str(url)

    def manualVideoCheck(self):
        return False

    def destroy(self):
        return None

    # ---------- 缓存 / 请求 / 镜像 ----------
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

    def _session(self):
        sess = getattr(self._local, "session", None)
        if sess is None:
            import requests  # type: ignore
            sess = requests.Session()
            self._local.session = sess
        return sess

    def _ordered_mirrors(self):
        if self.host and self.host in self.mirrors:
            return [self.host] + [m for m in self.mirrors if m != self.host]
        return list(self.mirrors)

    def _fetch(self, url, referer=None, timeout=API_TIMEOUT):
        headers = {
            "User-Agent": UA,
            "Accept": "application/json,text/html,*/*",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        }
        if referer:
            headers["Referer"] = referer
        try:
            # 线程内复用 Session 连接池, 省重复 TLS 握手; 连接 3s/读 timeout
            resp = self._session().get(url, headers=headers,
                                       timeout=(3, timeout))
            if resp.status_code != 200:
                return ""
            # 不用 apparent_encoding: chardet 探测大 JSON 可耗数秒;
            # 采集接口均为 utf-8, 无 charset 时直接按 utf-8 解
            if not resp.encoding or resp.encoding.lower() == "iso-8859-1":
                resp.encoding = "utf-8"
            return resp.text
        except ImportError:
            pass
        except Exception:
            return ""
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status != 200:
                    return ""
                return resp.read().decode("utf-8", "ignore")
        except Exception:
            return ""

    def _api_one(self, host, query):
        body = self._fetch(host + API_PATH + "?" + query, referer=host + "/")
        if not body:
            return None
        try:
            data = json.loads(body)
        except Exception:
            return None
        return data if isinstance(data, dict) and "list" in data else None

    def _api(self, params):
        # 多镜像并发竞速, 第一个成功即用并记住该镜像优先提交;
        # 单镜像直接请求。死镜像不再串行拖满超时。
        query = urllib.parse.urlencode(params)
        mirrors = self._ordered_mirrors()
        if len(mirrors) == 1:
            data = self._api_one(mirrors[0], query)
            if data is not None:
                self.host = mirrors[0]
            return data
        pool = ThreadPoolExecutor(max_workers=len(mirrors))
        try:
            futs = {pool.submit(self._api_one, h, query): h for h in mirrors}
            for fut in as_completed(futs):
                try:
                    data = fut.result()
                except Exception:
                    data = None
                if data is not None:
                    self.host = futs[fut]
                    return data
            return None
        finally:
            pool.shutdown(wait=False)

    # ---------- 首页 / 分类 / 列表 ----------
    def _home(self):
        # 旧版首页串行发 ac=list(取分类) + ac=detail(补封面) 两个请求,
        # 且 homeContent/homeVideoContent 各重复一遍。现: 两请求并发,
        # 分类已知时只发 detail 一个, 结果缓存 5 分钟供两入口共用。
        hit = self._cache_get(("home",))
        if hit is not None:
            return hit[0], hit[1]
        if self._classes is not None:
            classes = self._classes
            detail = self._api({"ac": "detail", "pg": 1})
            videos = [self._vod_brief(v)
                      for v in (detail or {}).get("list") or []]
        else:
            with ThreadPoolExecutor(max_workers=2) as pool:
                f_list = pool.submit(self._api, {"ac": "list", "pg": 1})
                f_detail = pool.submit(self._api, {"ac": "detail", "pg": 1})
                data, detail = f_list.result(), f_detail.result()
            classes = self._classes_from(data)
            videos = [self._vod_brief(v)
                      for v in (data or {}).get("list") or []]
            if detail and detail.get("list"):
                videos = [self._vod_brief(v) for v in detail["list"]]
        if videos:
            self._cache_set(("home",), (classes, videos), CACHE_TTL)
        return classes, videos

    def _classes_from(self, data):
        if self._classes is not None:
            return self._classes
        raw = (data or {}).get("class") or []
        parent_ids = {str(c.get("type_pid")) for c in raw
                      if str(c.get("type_pid") or "0") != "0"}
        classes = []
        seen = set()
        for c in raw:
            tid = str(c.get("type_id") or "")
            name = _clean(c.get("type_name"))
            if not tid or not name or tid in seen:
                continue
            if tid in parent_ids:
                continue  # 父分类本身无内容, 只展示子分类
            if any(w in name for w in BLOCKED_CLASS_WORDS):
                continue
            seen.add(tid)
            classes.append({"type_id": tid, "type_name": name})
        if classes:
            self._classes = classes
        return classes

    @staticmethod
    def _pic(v):
        pic = _html.unescape(str(v.get("vod_pic") or ""))
        if urllib.parse.urlparse(pic).netloc in DEAD_PIC_HOSTS:
            return ""  # 死 CDN 降级为空, TVBox 显示占位不再等 525
        return pic

    @classmethod
    def _vod_brief(cls, v):
        return {
            "vod_id": str(v.get("vod_id") or ""),
            "vod_name": _clean(v.get("vod_name")),
            "vod_pic": cls._pic(v),
            "vod_remarks": _clean(v.get("vod_remarks")
                                   or v.get("type_name") or ""),
        }

    def _page_result(self, data, pg):
        videos = [self._vod_brief(v) for v in (data or {}).get("list") or []]
        pagecount = int((data or {}).get("pagecount") or pg)
        total = int((data or {}).get("total") or len(videos))
        return {
            "page": pg,
            "pagecount": max(pagecount, pg),
            "limit": len(videos) or 20,
            "total": total,
            "list": videos,
        }

    # ---------- 详情 / 播放 ----------
    def _vod_detail(self, v):
        play_from, play_url = self._play_groups(v)
        return {
            "vod_id": str(v.get("vod_id") or ""),
            "vod_name": _clean(v.get("vod_name")),
            "vod_pic": self._pic(v),
            "vod_actor": _clean(v.get("vod_actor")),
            "vod_director": _clean(v.get("vod_director")),
            "vod_class": _clean(v.get("vod_class") or v.get("type_name")),
            "vod_year": _clean(v.get("vod_year")),
            "vod_area": _clean(v.get("vod_area")),
            "vod_lang": _clean(v.get("vod_lang")),
            "vod_remarks": _clean(v.get("vod_remarks")),
            "vod_content": _clean(v.get("vod_content") or v.get("vod_blurb")),
            "vod_play_from": play_from,
            "vod_play_url": play_url,
        }

    def _play_groups(self, v):
        # 各集 master m3u8 清晰度解析并发 (旧版逐集串行, 多集详情最慢);
        # 结果按原集序拼回, 清晰度仍最高在前。
        froms = [f.strip() for f in str(v.get("vod_play_from") or "").split("$$$")]
        groups = str(v.get("vod_play_url") or "").split("$$$")
        parsed = []
        tasks = []
        for group in groups:
            eps = []
            for ep in group.split("#"):
                ep = ep.strip()
                if not ep:
                    continue
                if "$" in ep:
                    name, url = ep.split("$", 1)
                else:
                    name, url = "播放", ep
                name, url = name.strip() or "播放", url.strip()
                if not url.startswith("http"):
                    continue
                eps.append((name, url))
                tasks.append((name, url))
            parsed.append(eps)
        expanded = {}
        if tasks:
            with ThreadPoolExecutor(max_workers=min(8, len(tasks))) as pool:
                results = list(pool.map(
                    lambda t: self._expand_episode(t[0], t[1]), tasks))
            expanded = dict(zip(tasks, results))
        out_from, out_groups = [], []
        for i, eps in enumerate(parsed):
            episodes = []
            for name, url in eps:
                episodes.extend(expanded.get((name, url)) or
                                ["%s$%s" % (name, url)])
            if episodes:
                label = froms[i] if i < len(froms) and froms[i] else SITE_NAME
                out_from.append(label)
                out_groups.append("#".join(episodes))
        return "$$$".join(out_from), "$$$".join(out_groups)

    def _expand_episode(self, name, url):
        """master m3u8 -> 多清晰度 (真实 RESOLUTION, 高到低); 否则原样。"""
        if ".m3u8" not in url:
            return ["%s$%s" % (name, url)]
        item = self._variant_cache.get(url)
        if item and item[0] > time.time():
            variants = item[1]
        else:
            variants = self._variants(url)
            with self._cache_lock:
                if len(self._variant_cache) > 200:
                    self._variant_cache.clear()
                self._variant_cache[url] = (time.time() + VARIANT_TTL,
                                            variants)
        if not variants:
            return ["%s$%s" % (name, url)]
        return ["%s %s$%s" % (name, label, u) for label, u in variants]

    def _variants(self, master):
        body = self._fetch(master, timeout=M3U8_TIMEOUT,
                           referer=(self.host or self.mirrors[0]) + "/")
        if "#EXT-X-STREAM-INF" not in body:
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
        return [(label, url) for _, label, url in variants]


if __name__ == "__main__":
    spider = Spider()
    spider.init("")
    home = spider.homeContent()
    print("classes:", [(c["type_id"], c["type_name"])
                         for c in home.get("class", [])])
    print("home list:", len(home.get("list", [])),
          home["list"][0]["vod_name"][:60] if home.get("list") else "-")
    print("host:", spider.host)
    if home.get("class"):
        tid = home["class"][0]["type_id"]
        cat = spider.categoryContent(tid, 2)
        print("category", tid, "p2:", len(cat["list"]),
              "pagecount:", cat["pagecount"], "total:", cat["total"],
              cat["list"][0]["vod_name"][:60] if cat["list"] else "-")
    search = spider.searchContent("国产", False, 1)
    print("search 国产:", len(search["list"]), "total:", search["total"],
          search["list"][0]["vod_name"][:60] if search["list"] else "-")
    target = (home.get("list") or [{}])[0].get("vod_id", "")
    if target:
        detail = spider.detailContent([target])
        if detail["list"]:
            vod = detail["list"][0]
            print("detail:", vod["vod_id"], vod["vod_name"][:60])
            print("play_from:", vod["vod_play_from"])
            print("play_url:", vod["vod_play_url"][:300])
            first = vod["vod_play_url"].split("$$$")[0].split("#")[0]
            play = spider.playerContent(vod["vod_play_from"],
                                        first.split("$", 1)[-1])
            print("player:", play["parse"], play["url"][:200],
                  "m3u8:", ".m3u8" in play["url"], "header:", play["header"])
            body = spider._fetch(play["url"], referer=play["header"]["Referer"])
            print("m3u8 fetch:", len(body), "#EXTM3U" in body,
                  body[:160].replace(chr(10), " | "))
        else:
            print("detail: empty for", target)
    sys.exit(0)
