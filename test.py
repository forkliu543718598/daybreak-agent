import json, os, shutil, time, tempfile, threading, unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from app import Desk,decide,load,local

class Runner(BaseHTTPRequestHandler):
    calls=[]
    def do_POST(self):
        j=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.calls.append(j["key"])
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(dict(state="已提交",remote="job1")).encode())
    def do_GET(self):
        assert self.path=="/jobs/job1"
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(dict(state="已完成",result="record-1")).encode())

class Test(unittest.TestCase):
    def setUp(self):
        before=Path.cwd()
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir,before)
        os.chdir(tmp.name)
        for f in ("sample.json","rules.json"):shutil.copy(before/f,f)
    def desk(self):
        d=Desk()
        self.addCleanup(d.db.close)
        return d
    def test_demo(self):
        d=self.desk()
        d.rules["morning"]="00:00"
        d.scan()
        self.assertEqual(sorted(j["state"] for j in d.jobs.values()),sorted(["待确认","仅通知","演示完成","演示完成"]))
        self.assertTrue(list(d.folder.glob("*.md")))
        j=next(j for j in d.jobs.values() if j["state"]=="待确认")
        d.action(dict(j,action="approve"))
        self.assertEqual(j["state"],"演示完成")
        d=self.desk()
        d.scan()
        self.assertEqual(len(d.jobs),4)
        self.assertEqual(d.jobs[j["key"]]["state"],"演示完成")
    def test_guard(self):
        e=load("sample.json")["events"][2]
        self.assertTrue(decide(e,{"idle":True,"free_gb":12}))
        self.assertTrue(decide(dict(e,supported=False),{"idle":True,"free_gb":90}))
        self.assertTrue(decide({"kind":"gap"},{"idle":False}))
        self.assertTrue(decide({"kind":"research","tags":["x"]},{"idle":True,"work":["y"]}))
        with self.assertRaises(ValueError):local("https://example.org/")
        d=self.desk()
        d.rules["daily_limit"]=1
        d.scan()
        self.assertEqual(sum(j["state"]=="演示完成" for j in d.jobs.values()),1)
    def test_live(self):
        server=HTTPServer(("127.0.0.1",0),Runner)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        Path("runner.local.json").write_text(json.dumps(dict(enabled=True,endpoint="http://127.0.0.1:%d/jobs"%server.server_port)))
        feed=load("sample.json")
        def update():Path("events.local.json").write_text(json.dumps(feed))
        update()
        d=self.desk()
        d.scan()
        self.assertFalse(Runner.calls)
        feed["timestamp"]=int(time.time())
        update()
        d.scan()
        self.assertEqual(d.jobs[Runner.calls[0]]["state"],"已提交")
        d.scan()
        d.scan()
        self.assertEqual(len(Runner.calls),1)
        self.assertIn("record-1",d.report())

if __name__=="__main__":unittest.main()
