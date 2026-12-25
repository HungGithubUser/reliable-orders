cd /srv/orders
q(){ docker compose exec -T db psql -U postgres -c "$1"; }
q "\d orders"
q "select * from orders order by 1"
q "select id,message_id,sender,subject,status,reason,tries from emails order by id"
curl -s -i -m 10 http://localhost:5080/orders | head -c 4000; echo
for p in / /customers /help /openapi.json /swagger/v1/swagger.json; do echo "== $p"; curl -s -i -m 10 http://localhost:5080$p | head -c 800; echo; done
echo ==DLL; cat /opt/order-worker/Worker.dll | strings -el -n 3 | head -90
strings -n 4 /opt/order-worker/Worker.dll | grep -E '^[A-Z][A-Za-z_]+$' | tr '\n' ' ' | head -c 2500; echo
ls -la /opt/order-worker/data /srv/model/answers; cat /srv/model/arriving.json
getfacl -p /opt/order-worker /srv/orders/data 2>/dev/null
docker ps -a
