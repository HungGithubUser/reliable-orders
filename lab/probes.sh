set -uo pipefail
source "$1/common.sh" "$1"; cd "$W"
cp -r order-emails fixed
python3 - "$here/fixes.json" fixed <<'X'
import json,sys
for f in json.load(open(sys.argv[1])):
    p=sys.argv[2]+"/"+f["file"]; s=open(p,encoding="utf-8",newline="").read(); assert s.count(f["old"])==1,f
    open(p,"w",encoding="utf-8",newline="").write(s.replace(f["old"],f["new"]))
X
cat > fake.py <<'X'
# old system for the probes: fake.py <port> <mode> <seconds before it saves or refuses>
import sys,time,threading
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
port,mode,wait=int(sys.argv[1]),sys.argv[2],float(sys.argv[3]); orders=[]; posts=[0]; L=threading.Lock()
class H(BaseHTTPRequestHandler):
    protocol_version="HTTP/1.1"
    def log_message(s,*a): pass
    def say(s,code,text):
        b=text.encode()
        try: s.send_response(code); s.send_header("Content-Length",str(len(b))); s.end_headers(); s.wfile.write(b)
        except OSError: pass
    def do_GET(s):
        if s.path=="/posts": return s.say(200,str(posts[0]))
        if s.path=="/orders": return s.say(200,"".join(f"{i+1:06d} {r.splitlines()}\n" for i,r in enumerate(orders)))
        s.say(200,"".join(f"{i+1:06d}{r[1:7]}{r[7:19]}\n" for i,r in enumerate(orders)))
    def do_POST(s):
        r=s.rfile.read(int(s.headers["Content-Length"])).decode()
        with L: posts[0]+=1; n=posts[0]
        time.sleep(wait)
        if mode=="500": return s.say(500,"internal error")
        if mode=="refuse" or (mode=="refuse2" and n==2): return s.say(200,"OK 000000 ERROR 17 NOT SAVED")
        with L: orders.append(r); k=len(orders)
        s.say(200,f"OK {k:06d}")
ThreadingHTTPServer(("127.0.0.1",port),H).serve_forever()
X
python3 - <<'X'
import json
G=lambda c,w,q,qw,u,uw: dict(code=c,product_words=w,quantity=q,quantity_words=qw,unit=u,unit_words=uw)
A=lambda *o,other=[],kind="order": json.dumps(dict(kind=kind,orders=[dict(lines=l) for l in o],other_requests=other))
gl=G("GLOVE-L","work gloves size L",2,"2","box","boxes"); wc=G("ROLL-WC","toilet paper",5,"5","box","boxes")
def put(name,items):
    json.dump([dict(id=i,subject="Order",**{"from":"orders@bakery-lindens.example"},body=b.split("\n")) for i,b,a in items],open(name+"-emails.json","w"))
    json.dump(dict(answers=[dict(email=i,answer=a) for i,b,a in items]),open(name+"-answers.json","w"))
put("one",[("E1","2 boxes of work gloves size L please.",A([gl]))])
put("two",[("E1","Two separate orders: 2 boxes of work gloves size L. And 5 boxes of toilet paper.",A([gl],[wc]))])
put("nul",[("E1","2 boxes of work gloves size L please.",A([gl],other=["price\u0000zero"])),("E2","2 boxes of work gloves size L please.",A([gl]))])
both="2 boxes of work gloves size L and 5 boxes of toilet paper please."
put("answers",[
 ("control",both,A([gl,wc])),
 ("swapped",both,A([dict(gl,quantity=5,quantity_words="5"),dict(wc,quantity=2,quantity_words="2")])),
 ("left-out",both,A([gl])),
 ("same-order-twice",both,A([gl,wc],[gl,wc])),
 ("wrong-size",both,A([dict(gl,code="GLOVE-XL"),wc])),
 ("two-dozen-knives","2 dozen safety knives 18 mm please.",A([G("KNIFE-18","safety knives 18 mm",2,"2","box","dozen")])),
 ("a-dozen-knives","A dozen safety knives 18 mm please.",A([G("KNIFE-18","safety knives 18 mm",1,"A","box","dozen")])),
 ("a-dozen-as-12","A dozen safety knives 18 mm please.",A([G("KNIFE-18","safety knives 18 mm",12,"A dozen","piece","A dozen safety knives")])),
 ("quoted-with-arrow","All arrived, thank you.\n\n> 5 boxes of toilet paper",A([wc])),
 ("quoted-without-arrow","All arrived, thank you.\n\n-----Original Message-----\nFrom: orders@bakery-lindens.example\n5 boxes of toilet paper",A([wc])),
])
X
pg=$(docker run -d --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17-alpine)
until docker exec "$pg" pg_isready -q -h 127.0.0.1; do sleep 0.5; done
db() { docker exec "$pg" psql -U postgres -d "$1" -Atc "$2"; }
port=6000
# begin <tree> <name> <mode> <wait>: a new database and a new old system
begin() { tree=$1; D=$2; port=$((port + 1)); db postgres "create database $D" >/dev/null; python3 fake.py $port "$3" "$4" & fake=$!; sleep 1; export OLD_SYSTEM=http://127.0.0.1:$port; }
w() { "$W/clean" DATABASE="Host=localhost;Username=postgres;Password=postgres;Database=$D" OLD_SYSTEM="$OLD_SYSTEM" SAVED_ANSWERS="${ans:-}" dotnet "$W/$tree/src/Worker/bin/Debug/net10.0/Worker.dll" "$@"; }
start() { ans="$W/$1-answers.json"; w worker >> "$W/worker.log" 2>&1 & }
stopall() { pkill -9 -f 'Worker.dll worker'; kill -9 $fake; wait 2>/dev/null; } 2>/dev/null
until_() { local i; for i in $(seq 150); do [ "$(db "$D" "$1")" = "$2" ] && return 0; sleep 0.1; done; say "NOT SEEN: $1 = $2"; }
state() { say "$1: emails [$(db "$D" "select message_id||'='||status from emails order by id" | tr '\n' ' ')] orders [$(db "$D" "select id||'='||status from orders order by id" | tr '\n' ' ')] on the list for a person: $(db "$D" "select count(*) from for_a_person"); in the old system: $(curl -s $OLD_SYSTEM/orders | wc -l); posts: $(curl -s $OLD_SYSTEM/posts)"; }

for t in order-emails fixed; do (cd $t && "$W/clean" dotnet build -v q --nologo 2>&1 | tail -4); done
for t in order-emails fixed; do
  s=${t:0:1}; say "=================== $t"
  for i in 1 2 3; do
    begin $t ${s}ref$i refuse 2; w add one-emails.json; start one; until_ "select count(*) from for_a_person" 1; state "1 control $i, refused, no interruption"; stopall
    begin $t ${s}cut$i refuse 2; w add one-emails.json; start one; until_ "select count(*) from orders where status='sending'" 1
    docker exec -d "$pg" psql -U postgres -d $D -c "begin; select 1 from emails for update; select pg_sleep(6); commit"
    until_ "select count(*) from pg_stat_activity where datname='$D' and wait_event_type='Lock'" 1
    db $D "select pg_terminate_backend(pid) from pg_stat_activity where datname='$D' and wait_event_type='Lock'" >/dev/null; sleep 7
    pkill -9 -f 'Worker.dll worker'; start one; sleep 8; state "1 refused $i, database connection lost between the two updates, worker started again"; stopall
  done
  begin $t ${s}two refuse2 0; w add two-emails.json; start two; until_ "select count(*) from for_a_person" 1; sleep 1; state "2 two orders, second refused"; w list; stopall
  begin $t ${s}both refuse 0; w add two-emails.json; start two; until_ "select count(*) from orders where status='refused'" 2; sleep 1; state "2 two orders, both refused"; w list; stopall
  for i in 1 2 3; do
    fail=0; for r in 1 2 3 4 5; do D=${s}start${i}_$r; tree=$t; db postgres "create database $D" >/dev/null; pids=(); for k in 1 2 3 4; do w list >> start-$t.log 2>&1 & pids+=($!); done; for p in "${pids[@]}"; do wait $p || fail=$((fail + 1)); done; done
    say "3 four programs started at once on a new database, 5 rounds: $fail of 20 crashed"
  done
  grep -oE 'PostgresException[^:]*: .*' start-$t.log | sort | uniq -c
  begin $t ${s}nul ok 0; w add nul-emails.json; : > worker.log; for i in 1 2 3; do timeout 5 "$W/clean" DATABASE="Host=localhost;Username=postgres;Password=postgres;Database=$D" OLD_SYSTEM="$OLD_SYSTEM" SAVED_ANSWERS="$W/nul-answers.json" dotnet "$W/$tree/src/Worker/bin/Debug/net10.0/Worker.dll" worker >> worker.log 2>&1; say "4 zero byte in the answer, start $i: exit $? (124 = still running)"; done; state "4"; grep -m1 PostgresException worker.log; kill -9 $fake
done
t=order-emails; s=x
for i in 1 2 3; do
  for cut in no yes; do
    begin $t ${s}take$cut$i ok 2; w list; start one; sleep 2; start one; sleep 2; w add one-emails.json
    until_ "select count(*) from orders where status='sending'" 1
    [ $cut = yes ] && db $D "select pg_terminate_backend(l.pid) from pg_locks l join pg_database d on d.oid=l.database where d.datname='$D' and l.locktype='advisory' and l.granted" >/dev/null
    sleep 7; state "5 two workers, old system needs 2 s to save, connection of the first cut=$cut, $i"; stopall
  done
done
begin $t x500 500 0; w add one-emails.json; start one; sleep 12; state "6 old system answers HTTP 500, after about 12 s"; stopall
say "7 what the checks let through (real stand-in, quantities as entered)"
D=xanswers; tree=$t; db postgres "create database $D" >/dev/null; "$W/clean" dotnet $t/src/OldSystem/bin/Debug/net10.0/OldSystem.dll http://127.0.0.1:7000 > /dev/null 2>&1 & old=$!; sleep 3; OLD_SYSTEM=http://127.0.0.1:7000
w add answers-emails.json; start answers; until_ "select count(*) from emails where status in ('new','entering')" 0 || true; sleep 5
db $D "select e.message_id, e.status, coalesce(e.reason,''), string_agg(o.lines::text,' ++ ') from emails e left join orders o on o.email_id=e.id group by e.id order by e.id"; curl -s http://127.0.0.1:7000/orders; pkill -9 -f 'Worker.dll worker'; kill -9 $old
say "8 tests with missing files"
cp -r order-emails missing; rm missing/answers/test-run-3.json missing/answers/counts.json missing/emails/test.json
(cd missing && rm -rf tests/bin tests/obj && "$W/clean" timeout 200 dotnet test --filter 'FullyQualifiedName~ScoreTests' 2>&1 | grep -E 'Passed|Failed|error|FileNotFound' | cut -c1-200 | head)
say "9 all tests on the fixed tree"
(cd fixed && t0=$SECONDS; "$W/clean" timeout 300 dotnet test 2>&1 | tail -3; echo "$((SECONDS - t0)) s")
(cd fixed && git add -A && git -c user.name=d -c user.email=d@d.example commit -qm fixed; for n in $(bash remove-protection.sh); do bash remove-protection.sh $n >/dev/null 2>&1 && echo "$n applies" || echo "$n DOES NOT APPLY"; git checkout -q src; done | sort | uniq -c | awk '{print $2,$3,$4,$5}' | tr '\n' ';')
docker stop "$pg" >/dev/null; exit 0
