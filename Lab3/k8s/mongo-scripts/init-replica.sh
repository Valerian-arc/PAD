#!/bin/bash
# Pornește replica set-ul unui warehouse (1 PRIMARY + 2 SECONDARY) și populează baza.
# Rulează o singură dată la fiecare `docker compose up`, în containerul whN-init.
#   RS      numele replica set-ului (ex. rs-wh1)
#   MEMBERS cei 3 membri, separați prin virgulă (ex. wh1-db-1:27017,wh1-db-2:27017,wh1-db-3:27017)
set -e
IFS=',' read -r M1 M2 M3 <<< "$MEMBERS"

echo "[$RS] aștept să pornească cei 3 membri..."
for m in $M1 $M2 $M3; do
  until mongosh --quiet --host "$m" --eval 'db.adminCommand("ping").ok' >/dev/null 2>&1; do sleep 1; done
done

echo "[$RS] inițializez replica set-ul (dacă nu e deja)"
mongosh --quiet --host "$M1" --eval "
try { rs.status(); print('replica set deja inițializat'); }
catch (e) {
  rs.initiate({ _id: '$RS', members: [
    { _id: 0, host: '$M1', priority: 2 },
    { _id: 1, host: '$M2', priority: 1 },
    { _id: 2, host: '$M3', priority: 1 } ] });
  print('replica set creat');
}"

URI="mongodb://$MEMBERS/PadLab3?replicaSet=$RS"
echo "[$RS] aștept alegerea unui PRIMARY..."
until mongosh --quiet "$URI" --eval 'db.hello().isWritablePrimary' 2>/dev/null | grep -q true; do sleep 1; done
mongosh --quiet "$URI" --eval 'print("PRIMARY: " + db.hello().primary)'

echo "[$RS] populez baza de date"
mongosh --quiet "$URI" /scripts/seed.js
