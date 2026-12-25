#!/usr/bin/env bash
# The commands of the first-week list, run exactly as printed, on a fresh nopCommerce 5.00.2 (sample data) with PostgreSQL. Everything runs on this throw-away machine.
exec 2>&1
SHA=733689f62f43d743f73774bcc804962c2535d835
H=$PWD; W=/tmp/fw; mkdir -p $W; cd $W
say() { echo; echo "##### $*"; }
export PGPASSWORD=local PGHOST=localhost PGUSER=postgres PGDATABASE=nop
q() { psql -X -P pager=off -v ON_ERROR_STOP=0 "$@"; }
# no mail and no install report leaves this machine
echo "127.0.0.1 smtp.mail.com www.nopcommerce.com nopcommerce.com" | sudo tee -a /etc/hosts > /dev/null

docker run -d --name pg -e POSTGRES_PASSWORD=local -p 5432:5432 postgres:17 > /dev/null
git clone -q --filter=blob:none https://github.com/nopSolutions/nopCommerce.git src && cd src && git checkout -q $SHA || exit 1

say "code: size"
git rev-parse HEAD; git ls-files | wc -l; git ls-files '*.cs' | wc -l
say "printed code searches"; bash -v $H/printed.sh

say "build"
timeout 900 dotnet build src/NopCommerce.sln -c Release -v q --nologo -p:WarningLevel=0 -p:TreatWarningsAsErrors=false > $W/build.log || { tail -30 $W/build.log; exit 1; }
timeout 600 dotnet publish src/Presentation/Nop.Web/Nop.Web.csproj -c Release -v q --nologo -o $W/app > $W/publish.log || { tail -30 $W/publish.log; exit 1; }
cd $W/app; mkdir -p logs bin; ls Plugins | wc -l

export ASPNETCORE_URLS=http://localhost:5000 InstallationConfig__InstallRegionalResources=false
cat > $W/loop.sh <<'L'
while [ ! -f /tmp/fw/stop ]; do dotnet Nop.Web.dll >> /tmp/fw/web.log 2>&1; sleep 2; done
L
bash $W/loop.sh &
U=http://localhost:5000
A="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36"
up() { for _ in $(seq 90); do c=$(curl -s -o /dev/null -m 30 -A "$A" -w '%{http_code}' $U/$1); [ "$c" = 200 ] && return 0; sleep 2; done; echo "not up: $c"; tail -40 $W/web.log; exit 1; }
token() { grep -o '__RequestVerificationToken"[^>]*value="[^"]*"' | head -1 | sed 's/.*value="//; s/"$//'; }

say "install"
up install
T=$(curl -s -A "$A" -c i.jar $U/install | token)
curl -s -A "$A" -b i.jar -c i.jar -m 900 -o i.html -w 'install %{http_code} %{time_total}s\n' $U/install \
  --data-urlencode "__RequestVerificationToken=$T" --data-urlencode "AdminEmail=admin@example.com" --data-urlencode "AdminPassword=Local-only-1" --data-urlencode "ConfirmPassword=Local-only-1" \
  -d InstallSampleData=true -d SubscribeNewsletters=false -d DataProvider=PostgreSQL -d CreateDatabaseIfNotExists=true -d ConnectionStringRaw=true \
  --data-urlencode "ConnectionString=Host=localhost;Port=5432;Database=nop;Username=postgres;Password=local"
grep -A6 -i 'validation-summary-errors' i.html | head -20
pkill -f Nop.Web.dll; sleep 4; up ""; pkill -f Nop.Web.dll; sleep 4; up ""
sleep 60
q -Atc 'select count(*) from "Order"' || { tail -40 $W/web.log; exit 1; }


snap() { q -AtF' ' -c "select relname, n_tup_ins, n_tup_upd, n_tup_del from pg_stat_user_tables order by 1" > $1; }
changed() { join $1 $2 | awk '{i=$5-$2;u=$6-$3;d=$7-$4; if(i||u||d) printf "%-32s +%d ~%d -%d\n",$1,i,u,d}'; }
export LC_ALL=C

say "quiet window of 20 s, nobody orders"
for n in 1 2 3; do snap q1; sleep 20; snap q2; echo "window $n"; changed q1 q2; done

P=$(q -Atc "select p.\"Id\" from \"Product\" p where p.\"ProductTypeId\"=5 and p.\"Published\" and not p.\"Deleted\" and p.\"ManageInventoryMethodId\"=1 and p.\"StockQuantity\">100 and p.\"IsShipEnabled\" and not p.\"IsRental\" and not p.\"IsGiftCard\" and not p.\"CustomerEntersPrice\" and not p.\"CallForPrice\" and not p.\"DisableBuyButton\" and p.\"OrderMinimumQuantity\"=1 and coalesce(p.\"AllowedQuantities\",'')='' and p.\"Price\">0 and not exists (select 1 from \"Product_ProductAttribute_Mapping\" m where m.\"ProductId\"=p.\"Id\") order by 1 limit 1")
C=$(q -Atc "select \"Id\" from \"Country\" where \"TwoLetterIsoCode\"='US'"); S=$(q -Atc "select \"Id\" from \"StateProvince\" where \"CountryId\"=$C and \"Abbreviation\"='NY' limit 1")
say "one order through the shop (product $P, country $C, state $S)"
post() { p=$1; shift; curl -s -m 120 -A "$A" -b $J -c $J $U/$p --data-urlencode "__RequestVerificationToken=$T" "$@"; }
CA=$(q -Atc 'select "Id" from "CheckoutAttribute" where "IsRequired" order by 1 limit 1'); CV=$(q -Atc "select \"Id\" from \"CheckoutAttributeValue\" where \"CheckoutAttributeId\"=$CA order by 1 limit 1")
for n in 1 2 3 4; do
  J=o$n.jar; T=$(curl -s -A "$A" -c $J $U/login | token)
  post addproducttocart/catalog/$P/1/2 | cut -c1-160; echo
  if [ $n -gt 1 ]; then post "shoppingcart/checkoutattributechange/%7BisEditable%7D?isEditable=true" -d "checkout_attribute_$CA=$CV" | jq -r '.selectedcheckoutattributesssectionhtml' | tr -d '\n' | cut -c1-200; echo; fi
  B=BillingNewAddress
  post checkout/OpcSaveBilling/ -d ShipToSameAddress=true -d billing_address_id=0 -d $B.FirstName=Test -d $B.LastName=Buyer$n --data-urlencode "$B.Email=buyer$n@example.com" -d $B.CountryId=$C -d $B.StateProvinceId=$S --data-urlencode "$B.City=New York" --data-urlencode "$B.Address1=1 Test Street" -d $B.ZipPostalCode=10001 -d $B.PhoneNumber=5550100 > s1.json
  jq -r '[.goto_section,.error,.message]|@csv' s1.json || head -c 600 s1.json
  M=$(jq -r '.update_section.html // empty' s1.json | grep -o 'name="shippingoption"[^>]*value="[^"]*"' | head -1 | sed 's/.*value="//; s/"$//')
  post checkout/OpcSaveShippingMethod/ --data-urlencode "shippingoption=$M" > s2.json; echo "shipping $M"; jq -r '[.goto_section,.error,.message]|@csv' s2.json
  post checkout/OpcSavePaymentMethod/ -d paymentmethod=Payments.CheckMoneyOrder > s3.json; jq -r '[.goto_section,.error,.message]|@csv' s3.json
  post checkout/OpcSavePaymentInfo/ > s4.json; jq -r '[.goto_section,.error,.message]|@csv' s4.json
  sleep 15; snap b; . $H/six-before.sh
  post checkout/OpcConfirmOrder/ | cut -c1-300; echo; sleep 20; snap a; echo "printed item 6, order $n: diff"; . $H/six-after.sh
  echo "changed by order $n (+ inserted ~ updated - deleted)"; changed b a
done
q -c 'select "Id","OrderStatusId","PaymentStatusId","ShippingStatusId","OrderTotal","CustomOrderNumber" from "Order" order by "Id" desc limit 3'

say "printed sql, superuser"; psql -X -P pager=off -f $H/printed.sql
say "a delete in a read-only session"; psql -X -c "set default_transaction_read_only = on" -c 'delete from "Order"'; q -Atc 'select count(*) from "Order"'
q -c "create role reader login password 'local'" -c "grant pg_read_all_data to reader" -c "create role nothing login password 'local'"
say "printed sql, a user that may read every table and write to none"; PGUSER=reader psql -X -P pager=off -f $H/printed.sql
PGUSER=reader psql -X -c 'delete from "Order"'
say "printed item 6 as that user"; (export PGUSER=reader; . $H/six-before.sh; . $H/six-after.sh; wc -l before.txt)
say "printed sql, a user without rights on the tables"; PGUSER=nothing psql -X -P pager=off -f $H/printed.sql
say "printed sql while another session holds four tables locked (as during a migration)"
psql -X -c 'begin; lock table "Order", "OrderItem", "Customer", "QueuedEmail" in access exclusive mode; select pg_sleep(120); commit;' > /dev/null &
LK=$!; sleep 3; date +%T; psql -X -P pager=off -f $H/printed.sql; date +%T; . $H/six-before.sh; wc -l before.txt; date +%T; wait $LK; date +%T
say "a read that stays open holds up a change of the table, and the change holds up everybody"
psql -X -c 'begin; select count(*) from "Order"; select pg_sleep(6); commit;' > /dev/null &
RD=$!; sleep 1; (psql -X -c '\timing on' -c 'alter table "Order" add column lab_x int' 2>&1 | grep -E 'ALTER|Time|ERROR') &
AL=$!; sleep 1; psql -X -c '\timing on' -c 'select count(*) from "Order"' | grep -E 'Time'; wait $RD $AL
touch $W/stop; pkill -f Nop.Web.dll
exit 0
