# -*- coding: utf-8 -*-
# AVDB资源 - MacCMS provide/vod type3 spider (self-written)
import json, ssl, urllib.parse, urllib.request
import sys
sys.path.append("..")
try:
    from base.spider import Spider as BaseSpider
except Exception:
    class BaseSpider(object):
        pass

API = "https://avdbapi.com/api.php/provide1/vod"
DETAIL_AC = "videolist"
BLOCK_WORDS = ["\u841d\u8389", "\u5e7c\u5973", "\u672a\u6210\u5e74", "\u5077\u62cd", "\u6cc4\u9732", "\u5f3a\u5978", "\u4e71\u4f26", "\u8ff7\u5978", "\u66f4\u8863\u5ba4", "\u5395\u6240"]
PAY_WORDS = ["\u9700\u79ef\u5206", "\u79ef\u5206\u89c2\u770b", "\u5bc6\u7801\u89c2\u770b", "\u4f1a\u5458\u4e13\u4eab", "VIP\u4e13\u4eab", "\u4ed8\u8d39\u89c2\u770b"]

_SES = None
def _session():
    # 速度优化: 复用 Session 连接
    global _SES
    import requests
    if _SES is None:
        _SES = requests.Session()
    return _SES

class Spider(BaseSpider):
    def getName(self):
        return "AVDB资源"
    def init(self, extend=""):
        self._classes = None
        self._blocked_ids = set()
    def _get(self, params):
        url = API + "?" + urllib.parse.urlencode(params)
        headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
        try:
            import requests
            resp = _session().get(url, headers=headers, timeout=(3, 10), verify=False)
            return resp.json()
        except ImportError:
            pass
        req = urllib.request.Request(url, headers=dict(headers, **{"Accept-Encoding": "identity", "Connection": "close"}))
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        with urllib.request.urlopen(req, timeout=10, context=ctx) as resp:
            return json.loads(resp.read().decode("utf-8", "ignore"))
    def _load_classes(self):
        if self._classes is not None:
            return self._classes
        classes = []
        try:
            data = self._get({"ac": "list"})
            raw = data.get("class") or []
        except Exception:
            raw = []
        parent_ids = set(str(c.get("type_pid")) for c in raw if str(c.get("type_pid") or "0") != "0")
        for c in raw:
            tid = str(c.get("type_id") or "")
            tname = str(c.get("type_name") or "")
            if not tid or not tname:
                continue
            if any(w in tname for w in BLOCK_WORDS):
                self._blocked_ids.add(tid)
                continue
            if tid in parent_ids:
                continue
            classes.append({"type_id": tid, "type_name": tname})
        if not classes:
            classes = [{"type_id": "0", "type_name": "\u6700\u65b0"}]
        self._classes = classes
        return classes
    def _ok_item(self, it):
        if str(it.get("type_id") or "") in self._blocked_ids:
            return False
        for k in ("vod_points", "vod_points_play", "vod_points_down"):
            try:
                if int(it.get(k) or 0) > 0:
                    return False
            except Exception:
                pass
        text = str(it.get("vod_name") or "") + " " + str(it.get("vod_remarks") or "")
        if any(w in text for w in BLOCK_WORDS + PAY_WORDS):
            return False
        return True
    def _vod(self, it):
        return {
            "vod_id": str(it.get("vod_id") or ""),
            "vod_name": str(it.get("vod_name") or ""),
            "vod_pic": str(it.get("vod_pic") or ""),
            "vod_remarks": str(it.get("vod_remarks") or ""),
            "vod_year": str(it.get("vod_year") or ""),
            "vod_area": str(it.get("vod_area") or ""),
            "type_id": str(it.get("type_id") or ""),
            "type_name": str(it.get("type_name") or ""),
        }
    def _list_result(self, data, pg):
        self._load_classes()
        items = [self._vod(it) for it in (data.get("list") or []) if isinstance(it, dict) and self._ok_item(it)]
        try:
            pagecount = int(data.get("pagecount") or 1)
        except Exception:
            pagecount = 1
        try:
            total = int(data.get("total") or len(items))
        except Exception:
            total = len(items)
        return {"list": items, "page": int(pg), "pagecount": pagecount, "limit": len(items), "total": total}
    def homeContent(self, filter):
        return {"class": self._load_classes(), "filters": {}}
    def homeVideoContent(self):
        try:
            data = self._get({"ac": DETAIL_AC, "pg": 1})
            return {"list": self._list_result(data, 1)["list"]}
        except Exception:
            return {"list": []}
    def categoryContent(self, tid, pg, filter, extend):
        params = {"ac": DETAIL_AC, "pg": pg}
        if str(tid) not in ("0", "", "None"):
            params["t"] = tid
        return self._list_result(self._get(params), pg)
    def detailContent(self, ids):
        self._load_classes()
        vid = ids[0] if isinstance(ids, (list, tuple)) else ids
        data = self._get({"ac": DETAIL_AC, "ids": vid})
        out = []
        for it in data.get("list") or []:
            if not isinstance(it, dict) or not self._ok_item(it):
                continue
            vod = self._vod(it)
            play_from = str(it.get("vod_play_from") or "play")
            play_url = str(it.get("vod_play_url") or "")
            groups = []
            for group in play_url.split("$$$"):
                eps = []
                for ep in group.split("#"):
                    ep = ep.strip()
                    if not ep:
                        continue
                    if "$" in ep:
                        eps.append(ep)
                    elif ep.startswith("http"):
                        eps.append("\u64ad\u653e$" + ep)
                groups.append("#".join(eps))
            vod.update({
                "vod_actor": str(it.get("vod_actor") or ""),
                "vod_director": str(it.get("vod_director") or ""),
                "vod_content": str(it.get("vod_content") or it.get("vod_blurb") or ""),
                "vod_play_from": play_from,
                "vod_play_url": "$$$".join(groups),
            })
            out.append(vod)
        return {"list": out}
    def searchContent(self, key, quick, pg="1"):
        data = self._get({"ac": DETAIL_AC, "wd": key, "pg": pg})
        return self._list_result(data, pg)
    def playerContent(self, flag, id, vipFlags):
        return {"parse": 0, "playUrl": "", "url": id, "header": {"User-Agent": "Mozilla/5.0"}}
    def localProxy(self, param):
        return None
    def isVideoFormat(self, url):
        return ".m3u8" in str(url) or ".mp4" in str(url)
    def manualVideoCheck(self):
        return False
    def destroy(self):
        pass
