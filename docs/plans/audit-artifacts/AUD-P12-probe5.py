# AUD-P12 probe5: join auth / tenant isolation (DISABLE_LOCALHOST_TRUST=1)
import sys,os,json
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib.util
spec=importlib.util.spec_from_file_location("c",os.path.join(os.path.dirname(os.path.abspath(__file__)),"AUD-P12-common.py"))
c=importlib.util.module_from_spec(spec); spec.loader.exec_module(c)

def show(label,o):
    r=c.q(o); print(f"[{label}] {r[:300]}"); return r

c.start("p5",28541)
q=c.q
# setup while localhost trusted
for d,o,flds,idx in [("default","orders",["amount:int","user_id:varchar:16","sec_id:varchar:16"],[]),
                    ("default","users",["email:varchar:32","name:varchar:16"],["email"]),
                    ("default","secrets",["ssn:varchar:16","owner:varchar:16"],["owner"]),
                    ("acme","users",["email:varchar:32","name:varchar:16"],["email"])]:
    print(o,d,q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":flds,"indexes":idx}))
print(q({"mode":"bulk-insert","dir":"default","object":"orders","records":[
    {"key":"o1","value":{"amount":10,"user_id":"u1","sec_id":"s1"}},
    {"key":"o2","value":{"amount":20,"user_id":"u2","sec_id":"s2"}}]}))
print(q({"mode":"bulk-insert","dir":"default","object":"users","records":[
    {"key":"u1","value":{"email":"alice@default","name":"Alice"}},
    {"key":"u2","value":{"email":"bob@default","name":"Bob"}}]}))
print(q({"mode":"bulk-insert","dir":"default","object":"secrets","records":[
    {"key":"s1","value":{"ssn":"111-11-1111","owner":"u1"}},
    {"key":"s2","value":{"ssn":"222-22-2222","owner":"u2"}}]}))
print(q({"mode":"bulk-insert","dir":"acme","object":"users","records":[
    {"key":"u1","value":{"email":"ceo@acme","name":"AcmeCEO"}}]}))
toks={"G":dict(perm="rwx"),
      "OBJ_ORD_RW":dict(dir="default",object="orders",perm="rw"),
      "OBJ_ORD_R":dict(dir="default",object="orders",perm="r"),
      "TEN_DEF_R":dict(dir="default",perm="r"),
      "OBJ_SEC":dict(dir="default",object="secrets",perm="rw"),
      "TEN_ACME":dict(dir="acme",perm="rw")}
for t,a in toks.items():
    print(t,q(dict(mode="add-token",token="tok"+t,**a)))
c.restart("export DISABLE_LOCALHOST_TRUST=1\n")

def F(tok,obj,join,dir_="default",**kw):
    o={"mode":"find","dir":dir_,"object":obj,"auth":"tok"+tok,"join":join}; o.update(kw); return o

print("\n== sanity: trust disabled ==")
show("no-token get users",{"mode":"get","dir":"default","object":"users","key":"u1"})
show("OBJ_ORD_RW get users (expect auth failed)",{"mode":"get","dir":"default","object":"users","key":"u1","auth":"tokOBJ_ORD_RW"})
show("OBJ_ORD_RW find secrets (expect auth failed)",{"mode":"find","dir":"default","object":"secrets","auth":"tokOBJ_ORD_RW"})
show("OBJ_ORD_RW find orders (ok)",{"mode":"find","dir":"default","object":"orders","auth":"tokOBJ_ORD_RW"})

print("\n== Q1: object-scoped driver token reads remote objects via join ==")
show("OBJ_ORD_RW join users by key",F("OBJ_ORD_RW","orders",[{"object":"users","local":"user_id","remote":"key","as":"u","fields":["email","name"]}]))
show("OBJ_ORD_R join secrets by key",F("OBJ_ORD_R","orders",[{"object":"secrets","local":"sec_id","remote":"key","as":"s"}]))
show("OBJ_ORD_R join secrets by indexed owner",F("OBJ_ORD_R","orders",[{"object":"secrets","local":"user_id","remote":"owner","as":"s","fields":["ssn","key"]}]))
show("OBJ_ORD_R join secrets csv",F("OBJ_ORD_R","orders",[{"object":"secrets","local":"sec_id","remote":"key","as":"s"}],format="csv"))
print("-- a token scoped to SECRETS (secrets has its own tokens.conf) cannot read orders directly, but secrets->orders join? --")
show("OBJ_SEC join orders (driver secrets)",F("OBJ_SEC","secrets",[{"object":"orders","local":"key","remote":"key","as":"o"}]))
print("-- secrets/tokens.conf on disk:", open(c.DB+"/default/secrets/tokens.conf").read().strip().replace("\n"," | ") if os.path.exists(c.DB+"/default/secrets/tokens.conf") else "missing")

print("\n== Q2: cross-tenant object naming in join.object (tenant token for default) ==")
names=["acme/users","../acme/users","./users","users/","users/../users","/"+c.DB.lstrip("/")+"/acme/users",
       ".","..","","USERS","Users","users\u0000x","usérs","users:8","acme:users","default:users","users ","%2e%2e/acme/users"]
for n in names:
    show("TEN_DEF_R join "+repr(n),F("TEN_DEF_R","orders",[{"object":n,"local":"user_id","remote":"key","as":"x","fields":["email"]}]))
print("-- tenant acme token driving default (expect auth failed) --")
show("TEN_ACME dir=default",F("TEN_ACME","orders",[{"object":"users","local":"user_id","remote":"key","as":"u"}]))
print("-- TEN_ACME on acme/users joining ../default/secrets --")
show("TEN_ACME join ../default/secrets",F("TEN_ACME","users",[{"object":"../default/secrets","local":"key","remote":"key","as":"s"}],dir_="acme"))

print("\n== Q3: existence / schema oracle for unauthorized remote objects ==")
show("OBJ_ORD_R join nonexistent",F("OBJ_ORD_R","orders",[{"object":"nope","local":"user_id","remote":"key","as":"x"}]))
show("OBJ_ORD_R join secrets bad field",F("OBJ_ORD_R","orders",[{"object":"secrets","local":"user_id","remote":"key","as":"x","fields":["guess"]}]))
show("OBJ_ORD_R join secrets unindexed remote",F("OBJ_ORD_R","orders",[{"object":"secrets","local":"user_id","remote":"ssn","as":"x"}]))
show("OBJ_ORD_R join secrets indexed remote ok",F("OBJ_ORD_R","orders",[{"object":"secrets","local":"user_id","remote":"owner","as":"x","fields":["owner"]}]))

print("\n== Q4: duplicate top-level keys (auth vs dispatch parse) ==")
show("dup object (auth=orders, 2nd=secrets)",'{"mode":"find","dir":"default","object":"orders","object":"secrets","auth":"tokOBJ_ORD_R"}')
show("dup dir (acme token)",'{"mode":"find","dir":"acme","dir":"default","object":"users","auth":"tokTEN_ACME"}')
show("dup join keys",'{"mode":"find","dir":"default","object":"orders","auth":"tokOBJ_ORD_R","join":[{"object":"users","object":"secrets","local":"sec_id","remote":"key","as":"z"}]}')

print("\n== Q5: no token / bad token / r token write ==")
show("no auth join",{"mode":"find","dir":"default","object":"orders","join":[{"object":"users","local":"user_id","remote":"key"}]})
show("bad token join",F("XXX","orders",[{"object":"users","local":"user_id","remote":"key"}]))
print("log AUTH lines:")
os.system(f"grep -h 'AUTH' {c.RUN}/logs/* 2>/dev/null | tail -5")
c.stop()
import shutil; shutil.rmtree(c.RUN,ignore_errors=True)

# ---- Q4b: duplicate top-level keys with criteria present (re-run on a fresh daemon) ----
print("\n== Q4b: duplicate keys, criteria present ==")
c.start("p5b",28542)
for d,o in [("default","orders"),("default","secrets"),("acme","users")]:
    c.q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":["v:varchar:16"]})
    c.q({"mode":"insert","dir":d,"object":o,"key":"k1","value":{"v":d+"/"+o}})
c.q({"mode":"add-token","token":"tokR","dir":"default","object":"orders","perm":"r"})
c.q({"mode":"add-token","token":"tokA","dir":"acme","perm":"r"})
c.restart("export DISABLE_LOCALHOST_TRUST=1\n")
show("dup object",'{"mode":"find","dir":"default","object":"orders","object":"secrets","criteria":[],"auth":"tokR"}')
show("dup dir",'{"mode":"find","dir":"acme","dir":"default","object":"secrets","criteria":[],"auth":"tokA"}')
show("dup auth",'{"mode":"find","dir":"default","object":"secrets","criteria":[],"auth":"bogus","auth":"tokR"}')
show("empty join object -> silently dropped?",{"mode":"find","dir":"default","object":"orders","criteria":[],"auth":"tokR","join":[{"object":"","local":"v","remote":"key"}]})
show("join missing local -> silently dropped?",{"mode":"find","dir":"default","object":"orders","criteria":[],"auth":"tokR","join":[{"object":"secrets","remote":"key"}]})
show("join not array",{"mode":"find","dir":"default","object":"orders","criteria":[],"auth":"tokR","join":{"object":"secrets","local":"v","remote":"key"}})
c.stop(); shutil.rmtree(c.RUN,ignore_errors=True)
