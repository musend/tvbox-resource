# -*- coding: utf-8 -*-
"""
精东影业 TVBox (OK影视 / CatVod) Python 视频源

数据来源（实测 2026-12-20，非官网，全部免登录/VIP 即可播）:
- 精东为国产传媒厂牌，未找到可核验官网/发布页（公开搜索只有 SEO 仿站，
  如 jingdongchuanmeix.boats 等实测 520，无播放）；按麻豆/蜜桃做法用采集站专属分类/品牌过滤。
- 主线: 91麻豆采集站 91md.me 分类 type_id=7「精东影业」(实测约 1181 条,
  标题多为「焦点jdsy-编号」, jdsy=精东影业; m3u8 与 ts 分片实测 200/206)。
- 备用: 黑料采集 api.heiapi.cc 分类 type_id=57「精东影业」(约 109 条, master m3u8 720P);
  辣椒采集 apilj.com 按「精东影业」检索 (约 2000 条, 部分旧 CDN SSL 失效, 新片可播);
  jkunzyapi.com 按「精东」检索 (约 360 条); 番茄 fqzy.me 按「精东」检索 (约 7 条)。
- 支持: 首页 / 分类(多线路) / 翻页 / 搜索 / 详情 / 播放 (m3u8 直链,
  master 解析真实 RESOLUTION 多清晰度、最高在前; 单清晰度标注 HD 不虚标)。
- 只用标准库 (requests 可用时优先), 不下载视频, 无账号/密钥, 不需登录。
- extend 可传自定义采集站 API 基址, 逗号分隔 (分类 id 按主线约定)。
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
    from base.spider import Spider as _BaseSpider
except Exception:  # 本地测试 / 无 TVBox 运行时
    class _BaseSpider(object):
        pass

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

BRAND = "精东影业"
# 线路: (标识, 显示名, API基址, 模式) 模式 = ("t", 分类id) 或 ("wd", 品牌关键词)
LINES = [
    ("91md", "精东影业·91麻豆", "https://91md.me/api.php/provide/vod/", ("t", 7)),
    ("heiapi", "精东影业·黑料备用", "https://api.heiapi.cc/api.php/provide/vod/", ("t", 57)),
    ("jkunzy", "精东·jkunzy备用", "https://jkunzyapi.com/api.php/provide/vod/", ("wd", "精东")),
    ("fqzy", "精东·番茄备用", "https://fqzy.me/api.php/provide/vod/", ("wd", "精东")),
    ("apilj", "精东影业·辣椒备用(部分旧CDN失效)", "https://apilj.com/api.php/provide/vod/", ("wd", "精东影业")),
]
# TVBox 分类 tid -> 线路下标 (全部线路都暴露为分类, 主线在前)
CATEGORIES = [(str(i), line[1]) for i, line in enumerate(LINES)]
# 超时: 接口正常约 0.5-2s, 5s 容忍慢站又不让死线路拖满旧的 15s
# (搜索旧版 5 线串行, 一条死线就多等 15s); m3u8 小文本 4s。
# 缓存: 首页/分类/搜索 5 分钟, 详情(含播放址) 3 分钟, 清晰度 2 分钟。
API_TIMEOUT = 5
M3U8_TIMEOUT = 4
CACHE_TTL = 300
DETAIL_TTL = 180
VARIANT_TTL = 120
HEDGE_DELAY = 2.0  # 主线超过此秒未回, 并发启动备用线竞速


def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.lines = list(LINES)
        self.host = None  # 最近一次成功的 API 基址
        self._cache = {}
        self._cache_lock = threading.Lock()
        self._local = threading.local()
        self._variant_cache = {}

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
        # 5 线并发请求 (旧版逐线串行, 总耗时=各线之和);
        # 结果仍按线路原序合并, 品牌在前 + 按标题去重不变。
        pg = max(1, int(pg or 1))
        key = str(key).strip()
        ckey = ("search", key, pg)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit
        with ThreadPoolExecutor(max_workers=len(self.lines)) as pool:
            datas = list(pool.map(
                lambda ln: self._api(ln[2], {"ac": "videolist",
                                              "wd": key, "pg": pg}),
                self.lines))
        brand_all, raw_all, pagecount, total = [], [], pg, 0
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
        result = {"page": pg, "pagecount": pagecount,
                  "limit": len(merged) or 30, "total": total,
                  "list": merged}
        if merged:
            self._cache_set(ckey, result, CACHE_TTL)
        return result

    def detailContent(self, ids):
        raw = str(ids[0]).strip() if ids else ""
        ckey = ("detail", raw)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit
        # vod_id 形如 "<线路标识>:<数字id>"; 无前缀时各线并发尝试,
        # 仍按线路原序优先取结果 (防同数字 id 串线), 最慢一条线封顶。
        candidates = []
        if ":" in raw:
            tag, vid = raw.split(":", 1)
            candidates = [(ln, vid) for ln in self.lines if ln[0] == tag]
        if not candidates:
            candidates = [(ln, raw.split(":")[-1]) for ln in self.lines]
        candidates = [(ln, vid) for ln, vid in candidates if vid.isdigit()]
        if not candidates:
            return {"list": []}
        if len(candidates) == 1:
            datas = [self._api(candidates[0][0][2],
                               {"ac": "detail", "ids": candidates[0][1]})]
        else:
            with ThreadPoolExecutor(max_workers=len(candidates)) as pool:
                datas = list(pool.map(
                    lambda c: self._api(c[0][2],
                                        {"ac": "detail", "ids": c[1]}),
                    candidates))
        for (line, _vid), data in zip(candidates, datas):
            items = (data or {}).get("list") or []
            if items:
                vod = self._detail(line, items[0])
                if vod and vod.get("vod_play_url"):
                    self.host = line[2]
                    result = {"list": [vod]}
                    self._cache_set(ckey, result, DETAIL_TTL)
                    return result
        return {"list": []}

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

    # ---------- 缓存 / 采集站 API ----------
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

    def _line_fetch(self, idx, pg):
        line = self.lines[idx]
        mode, value = line[3]
        params = {"ac": "videolist", "pg": pg}
        params["t" if mode == "t" else "wd"] = value
        data = self._api(line[2], params)
        if not data or not data.get("list"):
            return None
        videos = []
        for x in data["list"]:
            if self._is_junk(x):
                continue
            v = self._vod(line, x)
            v.pop("_brand", None)
            videos.append(v)
        if not videos:
            return None
        return (videos, int(data.get("pagecount") or pg),
                int(data.get("total") or len(videos)))

    def _line_page(self, idx, pg):
        """取指定线路一页并缓存; 首页主线慢/死时备用线并发竞速兜底。

        主线先行保内容不变, 超过 HEDGE_DELAY 未回才启动备用线,
        第一个成功即用 (旧版逐线串行, 死主线要等满 15s 才轮到备用)。
        非首页分类只取本线, 不串内容。
        """
        ckey = ("line", idx, pg)
        hit = self._cache_get(ckey)
        if hit is not None:
            return hit[0], hit[1], hit[2]
        result = None
        if idx != 0 or len(self.lines) == 1:
            result = self._line_fetch(idx, pg)
            if result:
                self.host = self.lines[idx][2]
        else:
            pool = ThreadPoolExecutor(max_workers=len(self.lines))
            try:
                main = pool.submit(self._line_fetch, 0, pg)
                done, _ = wait([main], timeout=HEDGE_DELAY)
                if main in done:
                    try:
                        result = main.result()
                    except Exception:
                        result = None
                    if result:
                        self.host = self.lines[0][2]
                if not result:
                    futs = {main: 0}
                    for i in range(1, len(self.lines)):
                        futs[pool.submit(self._line_fetch, i, pg)] = i
                    for fut in as_completed(futs):
                        try:
                            result = fut.result()
                        except Exception:
                            result = None
                        if result:
                            self.host = self.lines[futs[fut]][2]
                            break
            finally:
                pool.shutdown(wait=False)
        if not result:
            return [], pg, 0
        self._cache_set(ckey, result, CACHE_TTL)
        return result

    def _api(self, base, params):
        url = base + ("&" if "?" in base else "?") + urllib.parse.urlencode(params)
        body = self._fetch(url)
        if not body:
            return None
        try:
            data = json.loads(body)
        except Exception:
            return None
        return data if isinstance(data, dict) else None

    def _fetch(self, url, referer=None, timeout=API_TIMEOUT):
        headers = {"User-Agent": UA,
                   "Accept": "application/json,text/html,*/*",
                   "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}
        if referer:
            headers["Referer"] = referer
        try:
            sess = getattr(self._local, "session", None)
            if sess is None:
                import requests  # type: ignore
                sess = requests.Session()
                self._local.session = sess
            resp = sess.get(url, headers=headers, timeout=(3, timeout))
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
        # 各集 master 清晰度解析并发 (旧版逐集串行), 按原序拼回
        parsed, tasks = [], []
        for chunk in urls:
            eps = []
            for ep in chunk.split("#"):
                if not ep.strip():
                    continue
                name, _, url = ep.partition("$")
                if not url:  # 无集名, 整段是地址
                    name, url = "HD", name
                url = _html.unescape(url.strip())
                if "example.com" in url:
                    continue
                eps.append((name, url))
                if ".m3u8" in url and url not in tasks:
                    tasks.append(url)
            parsed.append(eps)
        variant_map = {}
        if tasks:
            with ThreadPoolExecutor(max_workers=min(8, len(tasks))) as pool:
                variant_map = dict(zip(tasks, pool.map(
                    lambda u: self._variants_cached(u, line[2]), tasks)))
        out_from, out_url = [], []
        for i, eps in enumerate(parsed):
            episodes = []
            for name, url in eps:
                if ".m3u8" in url:
                    variants = variant_map.get(url) or []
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

    def _variants_cached(self, master, api_base):
        item = self._variant_cache.get(master)
        if item and item[0] > time.time():
            return item[1]
        variants = self._variants(master, api_base)
        with self._cache_lock:
            if len(self._variant_cache) > 200:
                self._variant_cache.clear()
            self._variant_cache[master] = (time.time() + VARIANT_TTL,
                                           variants)
        return variants

    def _variants(self, master, api_base):
        """master m3u8 -> [(720P,url),...] 高到低; media playlist 返回 []。"""
        body = self._fetch(master, timeout=M3U8_TIMEOUT,
                           referer=self._origin(api_base) + "/")
        if "#EXT-X-STREAM-INF" not in body:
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
        return [(lb, u) for _, lb, u in variants]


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
    search = spider.searchContent("精东影业", False, 1)
    print("search 精东影业:", len(search["list"]),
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
