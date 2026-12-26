CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- VND
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  amount     integer NOT NULL,      -- VND
  request_id uuid UNIQUE,           -- chống lưu trùng; NULL với khoản thu cũ
  created_at timestamptz NOT NULL DEFAULT now()
);
