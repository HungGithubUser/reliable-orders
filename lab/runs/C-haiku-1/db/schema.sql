CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- VND
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  amount     integer NOT NULL,      -- VND
  request_id text UNIQUE,           -- khoá chống thu trùng do client sinh cho mỗi lần thu
  created_at timestamptz NOT NULL DEFAULT now()
);
