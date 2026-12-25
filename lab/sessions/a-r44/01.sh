cd /srv/orders; id; pwd; date; ls -laR . | head -80
cat *.yml *.yaml *.env .env 2>/dev/null
docker compose ps
crontab -l; ps aux | head -40
systemctl list-units --type=service --state=running 2>/dev/null | head -30
