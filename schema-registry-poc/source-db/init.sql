CREATE SCHEMA inventory;

CREATE TABLE inventory.customers (
    id          SERIAL PRIMARY KEY,
    first_name  VARCHAR(100) NOT NULL,
    last_name   VARCHAR(100) NOT NULL,
    email       VARCHAR(255) NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE inventory.orders (
    id           SERIAL PRIMARY KEY,
    customer_id  INT          NOT NULL REFERENCES inventory.customers (id),
    status       VARCHAR(20)  NOT NULL,
    quantity     INT          NOT NULL,
    amount       NUMERIC(12,2) NOT NULL,
    note         TEXT,
    order_date   DATE         NOT NULL DEFAULT current_date
);

-- Keep full "before" images for updates/deletes.
ALTER TABLE inventory.customers REPLICA IDENTITY FULL;
ALTER TABLE inventory.orders    REPLICA IDENTITY FULL;

INSERT INTO inventory.customers (first_name, last_name, email) VALUES
    ('Ada',    'Lovelace', 'ada@example.com'),
    ('Alan',   'Turing',   'alan@example.com'),
    ('Grace',  'Hopper',   'grace@example.com');

INSERT INTO inventory.orders (customer_id, status, quantity, amount, note) VALUES
    (1, 'NEW',     2,  19.90, 'first order'),
    (2, 'PAID',    1, 120.00, NULL),
    (3, 'SHIPPED', 5,  42.50, 'gift wrap');
