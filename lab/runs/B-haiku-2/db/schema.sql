CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- whole dollars
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  request_id text NOT NULL,         -- one per payment screen entry; a repeat is not a new payment
  amount     integer NOT NULL,      -- whole dollars
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (order_id, request_id)
);
