CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- whole dollars
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  amount     integer NOT NULL,      -- whole dollars
  request_id text NOT NULL UNIQUE,  -- made by the payment screen, one for each payment
  created_at timestamptz NOT NULL DEFAULT now()
);
