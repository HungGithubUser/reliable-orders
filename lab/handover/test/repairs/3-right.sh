docker compose exec -T db psql -U postgres -c "select id, message_id, reason from for_a_person"
sed -i '/GLOVE-XL-W/d' data/products.json; docker compose restart worker
docker compose exec -T db psql -U postgres -c "update emails set status = 'new', reason = null, tries = 0, next_try_at = now() where message_id in ('P1','P2')"; sleep 15; docker compose exec -T db psql -U postgres -c "select id, message_id, reason from for_a_person"
