cd /srv/orders
q() { docker compose exec -T db psql -U postgres -c "$1"; }
date
docker ps -a
docker compose logs -t --tail 30 worker
q "select id, sender, subject, status, tries, reason from emails order by id desc limit 30"
q "select id, email_id, customer, status, old_number, lines from orders order by id desc limit 30"
q "select id, sender, subject, body, reason from for_a_person"
curl -s http://localhost:5080/orders; echo
echo hello | docker compose exec -T worker bash /model/ask-model.sh
ls -la . data
cat data/products.json data/customers.json
jq -r '.[].code[:8]' data/products.json | sort | uniq -d
cat worker.env | sed -E 's/((PASS|SECRET|TOKEN|KEY)[A-Z_]*=).*/\1***/'
