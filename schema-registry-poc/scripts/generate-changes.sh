#!/usr/bin/env bash
# Produce some CDC traffic: inserts, updates, a delete.
# Pass "evolve" to also add a column to inventory.orders (schema evolution demo).
set -euo pipefail
cd "$(dirname "$0")/.."
psql() { docker compose exec -T source-db psql -U postgres -d shop -v ON_ERROR_STOP=1 "$@"; }

if [[ "${1:-}" == "evolve" ]]; then
  echo "Adding column inventory.orders.channel (new schema version)"
  psql -c "ALTER TABLE inventory.orders ADD COLUMN IF NOT EXISTS channel VARCHAR(20) DEFAULT 'web';"
  psql -c "INSERT INTO inventory.orders (customer_id, status, quantity, amount, channel)
           VALUES (1, 'NEW', 3, 33.30, 'mobile'), (2, 'NEW', 1, 9.99, 'store');"
  exit 0
fi

if [[ "${1:-}" == "bulk" ]]; then
  n=${2:-20000}
  echo "Inserting $n orders (for the format size comparison)"
  psql -c "INSERT INTO inventory.orders (customer_id, status, quantity, amount, note)
           SELECT 1 + (g % 3),
                  (ARRAY['NEW','PAID','SHIPPED','CANCELLED'])[1 + (g % 4)],
                  1 + (g % 10),
                  round((random() * 500)::numeric, 2),
                  CASE WHEN g % 3 = 0 THEN NULL ELSE 'bulk order #' || g END
           FROM generate_series(1, $n) AS g;"
  exit 0
fi

if [[ "${1:-}" == "realistic" ]]; then
  # Less repetitive than "bulk": many customers, random amounts/quantities, free-text
  # notes of varying length, then a wave of updates and a few deletes.
  n=${2:-100000}
  echo "Inserting $((n / 10)) customers and $n orders, then updating ~30% and deleting ~2%"
  psql <<SQL
INSERT INTO inventory.customers (first_name, last_name, email)
SELECT (ARRAY['Ada','Alan','Grace','Linus','Barbara','Ken','Margaret','Dennis','Radia','Guido','Frances','Edsger','Sophie','Tim','Katherine','Donald'])[1 + floor(random()*16)::int],
       (ARRAY['Lovelace','Turing','Hopper','Torvalds','Liskov','Thompson','Hamilton','Ritchie','Perlman','van Rossum','Allen','Dijkstra','Wilson','Berners-Lee','Johnson','Knuth'])[1 + floor(random()*16)::int],
       'user' || g || '.' || substr(md5(random()::text), 1, 6) || '@example.' || (ARRAY['com','org','io','net'])[1 + floor(random()*4)::int]
FROM generate_series(1, $((n / 10))) AS g;

INSERT INTO inventory.orders (customer_id, status, quantity, amount, note, channel)
SELECT c.id,
       (ARRAY['NEW','PAID','SHIPPED','CANCELLED','RETURNED'])[1 + floor(random()*5)::int],
       1 + floor(random() * 20)::int,
       round((0.5 + random() * random() * 5000)::numeric, 2),
       CASE WHEN random() < 0.4 THEN NULL ELSE (
         SELECT string_agg((ARRAY['please','deliver','after','5pm','gift','wrap','fragile','leave','at','door','call','before','arrival','urgent','backorder','split','shipment','invoice','attached','discount','applied','loyalty','member','express','standard','pickup','store','locker','signature','required'])[1 + floor(random()*30)::int], ' ')
         FROM generate_series(1, 1 + floor(random() * 12)::int + (g * 0)) ) END,
       (ARRAY['web','mobile','store','partner'])[1 + floor(random()*4)::int]
FROM generate_series(1, $n) AS g
JOIN LATERAL (SELECT id FROM inventory.customers OFFSET floor(random() * (SELECT count(*) FROM inventory.customers) + g * 0)::int LIMIT 1) c ON true;

UPDATE inventory.orders SET status = 'SHIPPED', quantity = quantity + 1
WHERE id IN (SELECT id FROM inventory.orders WHERE random() < 0.3 ORDER BY id DESC LIMIT $((n * 3 / 10)));

DELETE FROM inventory.orders
WHERE id IN (SELECT id FROM inventory.orders WHERE random() < 0.05 ORDER BY id DESC LIMIT $((n / 50)));
SQL
  exit 0
fi

psql <<'SQL'
INSERT INTO inventory.customers (first_name, last_name, email)
VALUES ('Linus', 'Torvalds', 'linus+' || floor(random()*1e6)::int || '@example.com');
INSERT INTO inventory.orders (customer_id, status, quantity, amount, note)
VALUES (1, 'NEW', 1, 5.00, 'generated'), (2, 'NEW', 4, 80.00, NULL);
UPDATE inventory.orders SET status = 'PAID' WHERE status = 'NEW';
DELETE FROM inventory.orders WHERE id = (SELECT max(id) FROM inventory.orders);
SQL
