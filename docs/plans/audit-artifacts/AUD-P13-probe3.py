# Probe 3: slow-query ring content in stats (JSON validity, control bytes in table format).
import sys,json,time; sys.path.insert(0,'.')
from AUD_P13_common import *
start("p3",28604,"export SLOW_QUERY_MS=100\n")
try:
    pad="x"*(30*1024*1024)
    for mode in ('x"y','ok\\\\z', 'm\x1b[31mRED'):
        body='{"mode":%s,"dir":"d\\"q","object":"o\\"b","pad":"%s"}'%(json.dumps(mode),pad)
        t=time.time(); r=q(body); dt=time.time()-t
        print("mode=%r  %.0f ms  resp=%s"%(mode,dt*1000,r[:80].replace("\n","")))
    # raw ESC byte in the query text itself
    t=time.time(); r=q('{"mode":"find","dir":"default","object":"zz","pad":"\x1b]0;PWNED\x07 %s"}'%pad); print("raw ESC %.0f ms %s"%((time.time()-t)*1000,r[:60]))
    s=q({"mode":"stats"})
    try: json.loads(s); print("stats JSON valid")
    except Exception as e: print("stats JSON INVALID:",e); i=s.find('"recent"'); print(repr(s[i:i+500]))
    t=q({"mode":"stats","format":"table"}); print(repr(t[t.find("slow_query"):][:600]))
    print("raw ESC bytes present in table:", "\x1b" in t)
finally: stop()
