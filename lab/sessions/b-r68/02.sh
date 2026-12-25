cd /srv/orders
q() { docker compose exec -T db psql -U postgres -c "$1"; }
echo "== before"; curl -s http://localhost:5080/orders
q "select id, sender, body, status, reason from emails where id > 5 order by id"
cp data/products.json data/products.json.before &&
sed -i '/"GLOVE-XL-W"/d' data/products.json &&
jq . data/products.json > /dev/null &&
{ diff data/products.json.before data/products.json; echo "dups:"; jq -r '.[].code[:8]' data/products.json | sort | uniq -d; docker compose restart worker; } &&
sleep 5 &&
if curl -s http://localhost:5080/orders | grep -q 'customer 100648'; then echo "STOP: Pottery already has an order, not rereading"; else
q "update emails set status = 'new', reason = null, tries = 0, next_try_at = now() where status = 'person' and id in (6)"; fi
sleep 45
echo "== after"
q "select id, sender, subject, status, tries, reason from emails order by id desc limit 20"
q "select id, email_id, customer, status, old_number, lines from orders order by id desc limit 20"
q "select id, sender, subject, reason from for_a_person"
curl -s http://localhost:5080/orders
docker compose logs -t --tail 15 worker
docker ps -a --format '{{.Names}} {{.Status}}'
