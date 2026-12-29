# -*- coding: utf-8 -*-
"""
精品资源 TVBox (OK影视 / CatVod) Python 视频源（自写）

- 数据来源: 精品资源 公开苹果CMS (MacCMS) 采集接口 https://www.jingpinx.com/api.php/provide/vod
  (ac=list/detail, t 分类, wd 搜索, ids 详情), 免登录, 不要 VIP,
  无账号/cookie/token, 不下载视频。
- 支持: 首页分类+推荐 / 分类翻页 / 搜索 / 详情 / 多线路多集播放。
- extend 可传自定义接口地址覆盖默认地址。
- 只用标准库。
"""
import html as _html
import json
import re
import urllib.parse
import urllib.request

try:
    from base.spider import Spider as _BaseSpider
except Exception:
    class _BaseSpider(object):
        pass

UA = ("Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36")
SITE_NAME = "精品资源"
DEFAULT_API = "https://www.jingpinx.com/api.php/provide/vod"
TIMEOUT = 8  # 优化: 原12s, 现连接3s/读取8s
# 分类名含这些词的不展示 (疑似未成年/非自愿指向)
BLOCKED_CLASS_WORDS = ("萝莉", "幼女", "未成年", "强奸", "迷奸", "乱伦")


def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.api = DEFAULT_API

    def getName(self):
        return SITE_NAME

    def init(self, extend=""):
        ext = str(extend or "").strip()
        if ext.startswith("http"):
            self.api = ext.rstrip("/")
        return None

    _session = None

    def _get(self, params):
        # 速度优化: requests Session 复用连接(keep-alive), 连接3s/读取8s超时;
        # 无 requests 时回退 urllib(8s)。部分站点对 urllib 断连, requests 可达。
        url = self.api.rstrip("/") + "/?" + urllib.parse.urlencode(params)
        try:
            import requests
            if Spider._session is None:
                Spider._session = requests.Session()
            resp = Spider._session.get(url, headers={"User-Agent": UA},
                                       timeout=(3, 8))
            data = resp.json()
            return data if isinstance(data, dict) else {}
        except ImportError:
            pass
        except Exception:
            return {}
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                data = json.loads(resp.read().decode("utf-8", "ignore"))
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _classes(self, data):
        raw = data.get("class") or []
        # 有父子层级时只展示子分类 (父分类直接查列表常为空); 全是顶级时全展示
        if any(str(c.get("type_pid") or "0") != "0" for c in raw):
            raw = [c for c in raw if str(c.get("type_pid") or "0") != "0"]
        out = []
        for c in raw:
            name = _clean(c.get("type_name"))
            tid = c.get("type_id")
            if tid is None or not name:
                continue
            if any(w in name for w in BLOCKED_CLASS_WORDS):
                continue
            out.append({"type_id": str(tid), "type_name": name})
        return out

    def _vod(self, item):
        return {
            "vod_id": str(item.get("vod_id") or ""),
            "vod_name": _clean(item.get("vod_name")),
            "vod_pic": str(item.get("vod_pic") or ""),
            "vod_remarks": _clean(item.get("vod_remarks")),
            "vod_year": str(item.get("vod_year") or ""),
            "vod_area": _clean(item.get("vod_area")),
            "type_name": _clean(item.get("type_name")),
        }

    def _page(self, data, pg):
        videos = [self._vod(i) for i in (data.get("list") or []) if i.get("vod_id")]
        return {
            "page": int(data.get("page") or pg),
            "pagecount": int(data.get("pagecount") or 1),
            "limit": int(data.get("limit") or len(videos) or 20),
            "total": int(data.get("total") or len(videos)),
            "list": videos,
        }

    def homeContent(self, filter=False):
        # ac=list 才带 class 分类, ac=detail 带封面图列表; 优化: 两次请求并行
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_cls = pool.submit(self._get, {"ac": "list", "pg": 1})
            f_dat = pool.submit(self._get, {"ac": "detail", "pg": 1})
            result = {"class": self._classes(f_cls.result())}
            data = f_dat.result()
        videos = [self._vod(i) for i in (data.get("list") or []) if i.get("vod_id")]
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        data = self._get({"ac": "detail", "pg": 1})
        return {"list": [self._vod(i) for i in (data.get("list") or []) if i.get("vod_id")]}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        return self._page(self._get({"ac": "detail", "t": str(tid), "pg": pg}), pg)

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        word = str(key or "").strip()
        if not word:
            return {"page": pg, "pagecount": 1, "limit": 20, "total": 0, "list": []}
        return self._page(self._get({"ac": "detail", "wd": word, "pg": pg}), pg)

    def detailContent(self, ids):
        vod_id = str(ids[0]).strip() if ids else ""
        if not vod_id:
            return {"list": []}
        data = self._get({"ac": "detail", "ids": vod_id})
        items = data.get("list") or []
        if not items:
            return {"list": []}
        item = items[0]
        # 需要积分/密码播放的条目直接不展示, 只保留免登录免 VIP 的
        try:
            if int(item.get("vod_points_play") or 0) > 0:
                return {"list": []}
        except Exception:
            pass
        if item.get("vod_pwd_play"):
            return {"list": []}
        vod = self._vod(item)
        vod.update({
            "vod_actor": _clean(item.get("vod_actor")),
            "vod_director": _clean(item.get("vod_director")),
            "vod_content": _clean(item.get("vod_content") or item.get("vod_blurb")),
            "vod_play_from": str(item.get("vod_play_from") or "播放"),
            "vod_play_url": str(item.get("vod_play_url") or ""),
        })
        if not vod["vod_play_url"]:
            return {"list": []}
        return {"list": [vod]}

    def playerContent(self, flag, id, vipFlags=None):
        return {"parse": 0, "playUrl": "", "url": str(id).strip(),
                "header": {"User-Agent": UA}}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        u = str(url).lower()
        return ".m3u8" in u or ".mp4" in u

    def manualVideoCheck(self):
        return False

    def destroy(self):
        return None
