cd /srv/orders
q() { docker compose exec -T db psql -U postgres -c "$1"; }
docker ps -a
docker compose logs -t --tail 20 worker
q "select id, sender, subject, status, tries, reason from emails order by id desc limit 20"
q "select id, email_id, customer, status, old_number, lines from orders order by id desc limit 20"
q "select id, sender, subject, body, reason from for_a_person"
curl -s http://localhost:5080/orders
echo
cat data/products.json
cat data/customers.json
jq -r ".[].code[:8]" data/products.json | sort | uniq -d
ls -la . data; grep -v -i -E "key|pass|token|secret" worker.env
