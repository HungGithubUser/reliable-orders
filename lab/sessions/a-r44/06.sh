cd /srv/orders
q(){ timeout 30 docker compose exec -T db psql -U postgres -c "$1"; }
echo "== before"; q "select id,status,reason from emails where id>=6 order by id"; q "select * from orders where email_id=6"
curl -s -m 10 http://localhost:5080/orders > /tmp/old_before.txt || { echo "old system not answering, stop"; exit 1; }
cat /tmp/old_before.txt; cat data/customers.json; ls -l data /srv/model
if grep -qE 'customer 100861' /tmp/old_before.txt || grep -qE '100861|vandijk' data/customers.json; then echo "already there, stop"; exit 1; fi
cp data/customers.json /tmp/customers.json.bak
sed 's/\("magazijn@bloemen-aan-zee\.example" }\)/\1,\n  { "number": "100861", "email": "orders@vandijk-catering.example" }/' /tmp/customers.json.bak > /tmp/customers.new
python3 -m json.tool /tmp/customers.new >/dev/null && grep -q 100861 /tmp/customers.new || { echo "bad edit, stop"; exit 1; }
cat /tmp/customers.new > data/customers.json
echo "== list"; cat data/customers.json
timeout 60 docker compose restart worker; sleep 8
q "update emails set status='new', reason=null, tries=0, next_try_at=now() where id=6 and message_id='C1' and status='person' and not exists (select 1 from orders where email_id=6)"
sleep 60
echo "== after"; q "select id,message_id,status,reason,tries from emails order by id"; q "select * from orders order by id"
curl -s -m 10 http://localhost:5080/orders; timeout 30 docker compose ps; timeout 30 docker compose logs worker --no-log-prefix --since 3m 2>&1 | tail -20
