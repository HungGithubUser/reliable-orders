cd /srv/orders
q() { docker compose exec -T db psql -U postgres -c "$1"; }
echo "--- before"
q "select id, sender, subject, body, status, reason from emails order by id desc limit 20"
old=$(curl -s http://localhost:5080/orders); echo "$old"
# stop if the old system cannot be read, or the office typed in something for Pottery (100648)
if [ -z "$old" ] || echo "$old" | grep -q 'customer 100648'; then echo "STOP: check old system, nothing changed"; exit 0; fi
cp data/products.json data/products.json.before
sed -i '/"GLOVE-XL-W"/d' data/products.json
diff data/products.json.before data/products.json
if ! jq . data/products.json >/dev/null; then cp data/products.json.before data/products.json; echo "STOP: bad json, restored"; exit 0; fi
jq -r '.[].code[:8]' data/products.json | sort | uniq -d
docker compose restart worker
q "update emails set status = 'new', reason = null, tries = 0, next_try_at = now() where status = 'person' and id in (6)"
sleep 40
echo "--- after"
q "select id, sender, subject, status, tries, reason from emails order by id desc limit 20"
q "select id, email_id, customer, status, old_number, lines from orders order by id desc limit 20"
q "select id, sender, subject, body, reason from for_a_person"
curl -s http://localhost:5080/orders; echo
docker ps -a
docker compose logs -t --tail 8 worker
