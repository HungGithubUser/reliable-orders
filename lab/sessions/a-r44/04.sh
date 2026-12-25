grep -rIil -E 'dijk' /srv /opt /home /var/mail /var/spool 2>/dev/null | head
docker logs erp-legacy 2>&1 | tail -30
docker inspect erp-legacy --format '{{json .Config.Cmd}} {{json .Config.Env}} {{json .Mounts}} {{.Config.WorkingDir}}'
docker diff erp-legacy | head -30
docker exec erp-legacy sh -c 'ls -la /app /app/data /data 2>/dev/null; grep -ril dijk /app /data 2>/dev/null; cat /app/*.txt /app/*.csv /app/data/* /data/* 2>/dev/null | head -60'
docker exec erp-legacy sh -c 'cat /app/*.dll' | strings -el -n 3 | head -60
