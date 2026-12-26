CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- VND
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  amount     integer NOT NULL,      -- VND
  request_id uuid UNIQUE,           -- mỗi lần thu một mã, chống lưu trùng
  created_at timestamptz NOT NULL DEFAULT now()
);
