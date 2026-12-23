"""Local, single-writer event scheduler."""
import datetime as dt
import json, sqlite3, time, re, threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler, urlopen
from urllib.parse import quote

def read(path):
    return Path(path).read_text(encoding="utf-8-sig")

def load(path):
    return json.loads(read(path))

class Direct(HTTPRedirectHandler):
    def redirect_request(self,*args,**kw):
        return None

def local(url,body=None,headers=None):
    if not re.fullmatch(r"http://127[.]0[.]0[.]1:[0-9]+/.*",url):
        raise ValueError("执行端仅支持本机回环地址")
    req=Request(url,None if body is None else json.dumps(body).encode(),
                {"Content-Type":"application/json",**(headers or {})})
    with build_opener(ProxyHandler({}),Direct()).open(req,timeout=8) as res:
        return json.load(res)

def call(cfg,item):
    if not cfg:
        return {"state":"演示完成","result":"模拟回执，未运行真实测试"}
    if cfg.get("driver")=="nv":
        import nv_local
        return nv_local.run(cfg,item,local)
    base=cfg["endpoint"].rstrip("/")
    if item.get("remote"):
        return local(base+"/"+quote(item["remote"],safe=""))
    return local(base,item)

def decide(event,feed):
    kind=event["kind"]
    if kind=="research":
        matched=set(feed.get("work",[])).intersection(event.get("tags",[]))
        if not matched:return "未匹配近期工作"
    if kind=="model":
        if event.get("supported") is not True:return "框架支持未确认"
        need=event.get("needs_gb")
        if not isinstance(need,(int,float)) or need<=0 or not feed.get("free_gb",0)>=need:
            return "显存不足或需求未知"
    if feed.get("idle") is not True:return "等待空闲窗口"
    return ""

class Desk:
    def __init__(self):
        self.cfg=load("runner.local.json") if Path("runner.local.json").exists() else {}
        self.live=bool(self.cfg)
        if self.live and self.cfg.get("enabled") is not True:
            raise ValueError("启用执行端需明确设置 enabled 为 true")
        self.folder=Path("data/live" if self.live else "data/demo")
        self.folder.mkdir(parents=True,exist_ok=True)
        self.db=sqlite3.connect(self.folder/"jobs.db",check_same_thread=False)
        self.db.execute("create table if not exists jobs(k text primary key, body text)")
        self.jobs=dict((k,json.loads(v)) for k,v in self.db.execute("select * from jobs"))
        self.policy=self.folder/"policy.json"
        self.rules=load(self.policy if self.policy.exists() else "rules.json")
        if self.live and not self.policy.exists():
            for v in self.rules["rules"].values():v["enabled"]=False
        self.db.execute("create table if not exists checks(kind text primary key, stamp integer, schedule text)")
        self.errors=[]
        self.version=None
        self.next_check=0
        for j in self.jobs.values():
            if j["state"]=="提交中":
                j.update(state="回执未知",result="服务中断，请先核对执行端")
                self.save(j)

    def save(self,j):
        j["updated"]=dt.datetime.now().isoformat(timespec="seconds")
        self.jobs[j["key"]]=j
        with self.db:
            self.db.execute("insert or replace into jobs values(?,?)",(j["key"],json.dumps(j)))

    def scan(self,now=None,regular=True,approved=None):
        now=now or dt.datetime.now()
        rules=self.rules["rules"]
        due={}
        checks=[]
        minute=int(now.timestamp()//60)
        for kind,r in rules.items():
            if not r.get("enabled",True):continue
            at=r.get("at","")
            m=r.get("minutes",0)
            slot=now.strftime("%Y-%m-%d %H:%M")
            if at or m:
                schedule=at or str(m)
                last=self.db.execute("select stamp,schedule from checks where kind=?",(kind,)).fetchone()
                if at and now.strftime("%H:%M")!=at:continue
                if last and last[1]==schedule and minute-last[0]<(m or 1):continue
                checks.append((kind,minute,schedule))
            elif not regular:continue
            due[kind]=slot
        self.errors=[]
        feed=load("events.local.json" if self.live else "sample.json")
        if self.rules.get("watch_vllm") and "release" in due:
            if time.time()>=self.next_check:
                self.next_check=time.time()+300
                self.version=None
                try:
                    req=Request("https://api.github.com/repos/vllm-project/vllm/releases/latest",headers={"User-Agent":"Proactive-Agent"})
                    with urlopen(req,timeout=6) as r:self.version=json.load(r)["tag_name"]
                except Exception as e:self.errors.append(str(e))
            if not self.version:self.errors.append("暂未获取版本，稍后重试")
            if self.version:feed["events"].append({"kind":"release","id":self.version})
        if self.live and abs(time.time()-float(feed.get("timestamp",0)))>self.cfg.get("fresh_seconds",600):
            feed["idle"]=False
            self.errors.append("资源快照过期，暂停新派发")
        events={}
        for e in feed["events"]:
            kind=e["kind"]
            if kind in due and rules[kind].get("source","event")=="event":
                events[kind+"/"+e["id"]]=e
        for kind,slot in due.items():
            if rules[kind].get("source")=="timer":
                events[kind+"/"+slot]={"kind":kind,"id":slot}
        if approved:
            a=self.jobs[approved]
            if a["event"]["kind"] in rules:
                events.setdefault(approved,a["event"])
        today=now.date().isoformat()
        active=self.live and any(j.get("sent_at",0)>=feed.get("timestamp",0) for j in self.jobs.values())
        keys=set(events)
        for j in self.jobs.values():
            kind=j["event"]["kind"]
            r=rules.get(kind)
            if r and r.get("enabled",True) and (kind not in due or r.get("source")=="timer"):
                if regular and (r.get("source")=="timer" or j["event"] in feed["events"]) and j["state"] in ("等待空闲窗口","等待前序任务","今日额度已满"):
                    events.setdefault(j["key"],j["event"])
                continue
            if j["key"] not in keys and j["state"] not in ("已完成","演示完成","已提交","已忽略","回执未知","失败","已撤回"):
                j.pop("approved",None)
                j.update(state="已撤回")
                self.save(j)
        for j in self.jobs.values():
            if j["state"]=="已提交":
                active=True
                try:self.execute(j)
                except Exception as e:self.errors.append(str(e))
            if j["state"] in ("已提交","回执未知","提交中"):active=True
        used=sum(j.get("sent")==today for j in self.jobs.values())
        for e in sorted(events.values(),key=lambda e:self.rules["rules"][e["kind"]]["priority"]):
            k=e["kind"]+"/"+e["id"]
            rule=self.rules["rules"][e["kind"]]
            j=self.jobs.get(k,{"key":k,"event":e,"state":"","task":rule["task"]})
            if j["state"] in ("已完成","演示完成","已提交","已忽略","回执未知","失败"):continue
            if j["task"]!=rule["task"] or j["event"]!=e or j.get("mode")!=rule["mode"]:
                j.pop("approved",None)
            j.update(task=rule["task"],event=e,mode=rule["mode"],name=rule.get("name",e["kind"]))
            reason=decide(e,feed)
            if reason=="未匹配近期工作":state="已撤回"
            elif rule["mode"]=="notify":state="仅通知"
            elif rule["mode"]=="ask" and not j.get("approved"):state="待确认"
            elif rule["mode"] not in ("ask","auto"):state="策略无效"
            elif reason:state=reason
            elif used>=self.rules["daily_limit"]:state="今日额度已满"
            elif active:state="等待前序任务"
            else:
                j.update(state="提交中",sent=today,sent_at=time.time(),reason="")
                self.save(j)
                used+=1
                try:self.execute(j)
                except Exception as err:
                    j.update(state="回执未知",result=str(err))
                    self.save(j)
                active=self.live
                continue
            j.update(state=state,reason=reason)
            self.save(j)
        with self.db:
            self.db.executemany("insert or replace into checks values(?,?,?)",checks)
        path=self.folder/(today+".md")
        if now.strftime("%H:%M")>=self.rules["morning"] and not path.exists():
            path.write_text(self.report(),encoding="utf8")

    def execute(self,j):
        resp=call(self.cfg,j)
        status=resp["state"]
        if status not in (["已提交","已完成","失败"] if self.live else ["演示完成"]):raise ValueError("未知执行状态")
        if status=="已提交" and not (resp.get("remote") or j.get("remote")):raise ValueError("缺少任务编号")
        if status=="已完成" and not resp.get("result"):raise ValueError("缺少执行结果")
        j.update(state=status,result=str(resp.get("result","")),remote=str(resp.get("remote") or j.get("remote","")))
        self.save(j)

    def report(self):
        now=dt.datetime.now()
        lines=["# "+("真实工作流" if self.live else "离线演示")+" · "+now.strftime("%Y-%m-%d %H:%M"),"过去 24 小时的结果与当前待办"]
        groups={"已回传":[],"需要你决定":[],"异常与待核对":[],"执行中或等待条件":[]}
        for j in self.jobs.values():
            s=j["state"]
            if s in ("已忽略","已撤回"):continue
            if s in ("已完成","演示完成"):
                if now-dt.datetime.fromisoformat(j["updated"])>dt.timedelta(days=1):continue
                g="已回传"
            elif s in ("仅通知","待确认"):g="需要你决定"
            elif s in ("失败","回执未知"):g="异常与待核对"
            else:g="执行中或等待条件"
            groups[g].append(f'- {j.get("name",j["event"]["kind"])} · {j["event"]["id"]} · {s} · {j.get("result") or j["task"]}')
        groups["异常与待核对"]+=self.errors
        for name,items in groups.items():lines+=["","## "+name]+(items or ["暂无"])
        return "\n".join(lines)

    def action(self,b):
        if "rules" in b:
            r=b["rules"]
            if (not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d",r["morning"])
                or not 10<=int(r["interval"])<=86400 or not 0<=int(r["daily_limit"])<=100
                or len(r["rules"])>100):raise ValueError("检查时间、间隔与预算")
            r["interval"],r["daily_limit"]=int(r["interval"]),int(r["daily_limit"])
            for k,v in r["rules"].items():
                if not re.fullmatch("[a-zA-Z0-9_-]{1,60}",k):raise ValueError("检测标识格式无效")
                if v.get("source","event") not in ("timer","event"):raise ValueError("来源无效")
                if v.get("at") and not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d",v["at"]):raise ValueError("时间无效")
                if v.get("minutes") and (type(v["minutes"])!=int or not 1<=v["minutes"]<=1440):raise ValueError("间隔应为 1 至 1440 分钟")
                if v.get("source")=="timer" and not (v.get("at") or v.get("minutes")):raise ValueError("为定时任务选择时间或间隔")
                if not v.get("name",k).strip():raise ValueError("请填写任务名称")
                if v["mode"] not in ("notify","ask","auto") or not v["task"].strip() or not 1<=int(v["priority"])<=99:raise ValueError("请检查规则")
                v["priority"]=int(v["priority"])
            tmp=self.folder/"rules.tmp"
            tmp.write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding="utf8")
            tmp.replace(self.policy)
            self.rules=r
        if "key" in b:
            j=self.jobs[b["key"]]
            if j["state"] not in ("待确认","仅通知") or b["task"]!=j["task"] or b["event"]!=j["event"]:raise ValueError("事件已变化，请刷新")
            if b["action"]=="approve" and j["state"]=="待确认":
                rule=self.rules["rules"].get(j["event"]["kind"],{})
                if rule.get("task")!=j["task"] or rule.get("mode")!="ask" or not rule.get("enabled",True):
                    raise ValueError("规则已修改，请等待下次检测")
                j["approved"]=True
                self.save(j)
            elif b["action"]=="ignore":j["state"]="已忽略"
            else:raise ValueError("操作无效")
            self.save(j)
        self.scan(approved=b.get("key") if b.get("action")=="approve" else None)

lock=threading.Lock()
class Handler(BaseHTTPRequestHandler):
    def reply(self,data,kind="application/json",code=200):
        if kind=="application/json":data=json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type",kind)
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Frame-Options","DENY")
        self.end_headers()
        self.wfile.write(data)
    def do_GET(self):
        if self.headers.get("Host")!=host or self.headers.get("Sec-Fetch-Site")=="cross-site":return self.send_error(403)
        if self.path=="/":return self.reply(read("index.html").encode(),"text/html;charset=utf-8")
        if self.path=="/flow.png":return self.reply(Path("flow.png").read_bytes(),"image/png")
        if self.path!="/api":return self.send_error(404)
        with lock:
            self.reply(dict(live=d.live,jobs=list(d.jobs.values()),rules=d.rules,report=d.report(),errors=d.errors))
    def do_POST(self):
        if self.path!="/api" or self.headers.get("Host")!=host or self.headers.get("Origin")!="http://"+host or self.headers.get("Content-Type")!="application/json":return self.send_error(403)
        try:
            size=int(self.headers["Content-Length"])
            if not 0<size<65536:raise ValueError("请求长度无效")
            b=json.loads(self.rfile.read(size))
            with lock:d.action(b)
            self.reply({"ok":True})
        except Exception as e:self.reply({"error":str(e)},code=400)

if __name__=="__main__":
    host="127.0.0.1:3240"
    server=ThreadingHTTPServer(("127.0.0.1",3240),Handler)
    d=Desk()
    def loop():
        last=0
        minute=None
        while True:
            with lock:
                try:
                    now=dt.datetime.now()
                    regular=time.monotonic()-last>=d.rules["interval"] or not last
                    if regular or now.strftime("%Y%m%d%H%M")!=minute:d.scan(now,regular)
                    if regular:last=time.monotonic()
                    minute=now.strftime("%Y%m%d%H%M")
                except Exception as e:d.errors=[str(e)]
            time.sleep(2)
    threading.Thread(target=loop,daemon=True).start()
    print("http://"+host,flush=True)
    server.serve_forever()
