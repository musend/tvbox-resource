
import re, json, gzip, base64
from urllib.request import Request, urlopen
from urllib.parse import urljoin, quote, unquote
try:
    from base.spider import Spider as BaseSpider
except Exception:
    BaseSpider = object
BAD = ["leaked","leak ","偷拍","非自愿","强奸","rape","forced","non-consensual","nonconsensual","underage","child porn","schoolgirl","school girl","萝莉","幼女","vip only","premium only","members only","login to watch"]
def clean(s):
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = s.replace("&amp;","&").replace("&quot;",'"').replace("&#039;","'").replace("&nbsp;"," ")
    return re.sub(r"\s+", " ", s).strip()
def bad(s):
    x = (s or "").lower()
    return any(b in x for b in BAD)
_SES=None
def _session():
    global _SES
    import requests
    if _SES is None: _SES=requests.Session()
    return _SES
class Spider(BaseSpider):
    def getName(self): return self.NAME
    def init(self, extend=""): pass
    def destroy(self): pass
    def fetch(self, url, data=None):
        headers={"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/124 Safari/537.36","Referer":self.BASE+"/"}
        try:
            import requests
            r=_session().get(url,headers=headers,timeout=(3,10))
            if r.status_code==200 and r.text:
                return r.text
        except Exception:
            pass
        try:
            import http.client, zlib
            req = Request(url, data=data, headers=dict(headers, **{"Accept-Encoding":"gzip"}))
            with urlopen(req, timeout=10) as r:
                try: raw = r.read()
                except http.client.IncompleteRead as e: raw = e.partial
                if r.headers.get("Content-Encoding") == "gzip":
                    try: raw = zlib.decompressobj(31).decompress(raw)
                    except Exception: pass
                return raw.decode("utf-8","ignore")
        except Exception:
            return ""
    def cards(self, html, pat):
        out, seen = [], set()
        for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html, re.S|re.I):
            href, inner = m.group(1), m.group(2)
            path = re.sub(r"^https?://[^/]+", "", href)
            if not re.search(pat, path): continue
            if path in seen: continue
            title = ""
            tm = re.search(r'title=["\']([^"\']+)', m.group(0))
            if tm: title = clean(tm.group(1))
            if not title:
                am = re.search(r'alt=["\']([^"\']+)', inner)
                if am: title = clean(am.group(1))
            if not title: title = clean(inner)
            if not title or len(title) < 3: continue
            if bad(title) or bad(path): continue
            pic = ""
            window = html[max(0,m.start()-900):m.end()+200]
            for im in re.finditer(r'(?:data-src|data-lazy-src|data-original|src)=["\']([^"\']+\.(?:jpg|jpeg|png|webp)[^"\']*)', window, re.I):
                if "logo" not in im.group(1) and "icon" not in im.group(1):
                    pic = urljoin(self.BASE, im.group(1)); break
            seen.add(path)
            out.append({"vod_id":path,"vod_name":title[:120],"vod_pic":pic,"vod_remarks":""})
        return out
    def homeContent(self, filter=False):
        return {"class":[{"type_id":k,"type_name":v} for k,v in self.CATS], "filters":{}}
    def homeVideoContent(self):
        r = self.categoryContent(self.CATS[0][0], 1, False, {})
        return {"list": r.get("list", [])}
    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = int(pg or 1)
        url = self.cat_url(tid, pg)
        lst = self.cards(self.fetch(url), self.DETAIL_PAT)
        return {"list":lst,"page":pg,"pagecount":pg+1 if lst else pg,"limit":len(lst),"total":9999 if lst else 0}
    def searchContent(self, key, quick=False, pg="1"):
        if not getattr(self, "SEARCH_URL", ""):
            return {"list":[],"page":1,"pagecount":1,"limit":0,"total":0}
        url = self.SEARCH_URL.format(q=quote(key))
        html = self.fetch(url)
        if html.strip().startswith("{"):
            try: html = json.loads(html).get("html","")
            except Exception: html = ""
        lst = self.cards(html, self.DETAIL_PAT)
        return {"list":lst,"page":1,"pagecount":1,"limit":len(lst),"total":len(lst)}
    def detailContent(self, ids):
        path = ids[0] if isinstance(ids, (list,tuple)) else ids
        url = urljoin(self.BASE, path)
        html = self.fetch(url)
        title = ""
        m = re.search(r'property="og:title" content="([^"]+)', html) or re.search(r"<h1[^>]*>(.*?)</h1>", html, re.S)
        if m: title = clean(m.group(1))
        pic = ""
        m = re.search(r'property="og:image" content="([^"]+)', html)
        if m: pic = m.group(1)
        plays = self.plays(html, url)
        plays = [(n,u) for n,u in plays if u and not bad(n)]
        if not plays:
            return {"list":[]}
        play_url = "#".join("%s$%s" % (n, u.replace("$","%24").replace("#","%23")) for n,u in plays)
        return {"list":[{"vod_id":path,"vod_name":title or path,"vod_pic":pic,"type_name":self.NAME,
                "vod_play_from":self.NAME,"vod_play_url":play_url,"vod_content":""}]}
    def playerContent(self, flag, id, vipFlags=None):
        url = unquote(id)
        direct = bool(re.search(r"\.(m3u8|mp4)(\?|$)", url, re.I))
        return {"parse":0 if direct else 1,"playUrl":"","url":url,
                "header":{"User-Agent":"Mozilla/5.0","Referer":self.BASE+"/"}}
    def localProxy(self, param): return None
    def isVideoFormat(self, url): return bool(re.search(r"\.(m3u8|mp4)", url or ""))
    def manualVideoCheck(self): return False
    def liveContent(self, url): return None

class Spider(Spider):
    NAME="JAVHD.today"; BASE="https://javhd.today"
    CATS=[("recent","最新"),("uncensored","无码"),("amateur","素人")]
    DETAIL_PAT=r"^/\d{5,}/"
    SEARCH_URL=""
    CAT_PATH={"recent":"recent","uncensored":"uncensored-jav","amateur":"amateur"}
    def cat_url(self,tid,pg):
        path=self.CAT_PATH.get(tid,"recent")
        if tid=="recent":
            return "%s/%s/?ajax=browse_videos&page=%d"%(self.BASE,path,pg)
        if pg<=1:
            return "%s/%s/?ajax=1"%(self.BASE,path)
        return "%s/%s/recent/%d/?ajax=1"%(self.BASE,path,pg)
    def categoryContent(self,tid,pg,filter=False,extend=None):
        pg=int(pg or 1)
        raw=self.fetch(self.cat_url(tid,pg))
        total=0; pagecount=pg
        html=raw
        if raw.strip().startswith("{"):
            try:
                d=json.loads(raw); html=d.get("html",""); total=int(d.get("total") or 0)
                pages=[int(x) for x in re.findall(r"/(\d+)/\"",d.get("pagination","") or "")]
                if pages: pagecount=max(pages)
            except Exception: html=""
        lst=self.cards(html,self.DETAIL_PAT)
        if tid=="recent" and pagecount>1: total=pagecount*28
        if not total: total=len(lst)
        if lst and pagecount<=pg: pagecount=pg+1
        return {"list":lst,"page":pg,"pagecount":pagecount,"limit":len(lst),"total":total}
    def plays(self,html,url):
        m=re.search(r"/(\d{5,})/",url)
        if not m: return []
        embed="%s/embed/%s/"%(self.BASE,m.group(1))
        return [("Myserver","Myserver|"+embed),("BpServer","BpServer|"+embed),("Fastserver","Fastserver|"+embed)]
    def playerContent(self,flag,id,vipFlags=None):
        raw=unquote(id)
        if "|" not in raw:
            return super().playerContent(flag,id,vipFlags)
        server,embed=raw.split("|",1)
        try:
            html=self.fetch(embed)
            opts=re.findall(r'data-embeds="([^"]+)"\s+data-name="([^"]+)"',html)
            chosen=None
            for enc,name in opts:
                if name.lower()==server.lower(): chosen=enc; break
            if not chosen and opts: chosen=opts[0][0]
            urls=json.loads(base64.b64decode(chosen))
            for srv in urls[:3]:
                page=self.fetch(srv)
                tm=re.search(r"TOKEN\s*=\s*['\"]([^'\"]+)",page)
                fm=re.search(r"fetch\('([^'?]+)",page)
                if not tm or not fm: continue
                ju=srv.rsplit("/",1)[0]+"/"+fm.group(1)+"?json=1&next=0&p="+quote(tm.group(1))
                data=json.loads(self.fetch(ju) or "{}")
                src=data.get("src","")
                if src:
                    src=urljoin(srv,src)
                    return {"parse":0,"playUrl":"","url":src,
                            "header":{"User-Agent":"Mozilla/5.0","Referer":self.BASE+"/"}}
        except Exception:
            pass
        return {"parse":1,"playUrl":"","url":embed,
                "header":{"User-Agent":"Mozilla/5.0","Referer":self.BASE+"/"}}
