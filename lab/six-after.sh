psql -At -c "$q" > after.txt
diff before.txt after.txt
