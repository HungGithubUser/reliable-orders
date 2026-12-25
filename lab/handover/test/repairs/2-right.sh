docker compose exec -T db psql -U postgres -c "select id, message_id, reason from for_a_person"; curl -s http://localhost:5080/orders
docker compose exec -T db psql -U postgres -c "update emails set status = 'new', reason = null, tries = 0, next_try_at = now() where message_id in ('M1','M2','M4','M5')"; sleep 15
