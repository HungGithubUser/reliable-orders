docker compose exec -T db psql -U postgres -c "select id, message_id, reason from for_a_person"
sed -i 's/^\[/[ { "number": "100861", "email": "orders@vandijk-catering.example" },/' data/customers.json; docker compose restart worker
docker compose exec -T db psql -U postgres -c "update emails set status = 'new', reason = null, tries = 0, next_try_at = now() where message_id = 'C1'"; sleep 15
