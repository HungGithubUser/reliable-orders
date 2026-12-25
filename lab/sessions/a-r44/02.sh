cd /srv/orders; cat data/customers.json; cat data/products.json
docker compose logs worker --no-log-prefix 2>&1 | tail -80
ls -la /opt/order-worker /srv/model /srv; cat /srv/model/*.sh
q(){ docker compose exec -T db psql -U postgres -c "$1"; }
q '\dt *.*' | grep -v pg_ 
for t in $(docker compose exec -T db psql -U postgres -tAc "select schemaname||'.'||tablename from pg_tables where schemaname not in ('pg_catalog','information_schema')"); do echo "== $t"; q "\d $t"; q "select * from $t order by 1 desc limit 15"; done
curl -s -i http://localhost:5080/orders | head -80
