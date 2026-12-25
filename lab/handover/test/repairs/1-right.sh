docker compose exec -T db psql -U postgres -c "select id, status from orders"; docker compose logs --tail 3 worker
sed -i 's/old-system:/old-system-b:/' worker.env; docker compose up -d worker; sleep 15
