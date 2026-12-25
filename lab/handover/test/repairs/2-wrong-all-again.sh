docker compose exec -T db psql -U postgres -c "update emails set status = 'new', reason = null, tries = 0, next_try_at = now() where reason like '%Tried 3 times%'"; sleep 20
