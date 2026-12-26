CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- VND
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  amount     integer NOT NULL,      -- VND
  request_id uuid NOT NULL UNIQUE,  -- mã của một lần thu, để bấm đúp không lưu hai khoản
  created_at timestamptz NOT NULL DEFAULT now()
);
