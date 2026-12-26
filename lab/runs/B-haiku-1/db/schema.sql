CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- VND
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  amount     integer NOT NULL,      -- VND
  request_id text NOT NULL,         -- một requestId cho mỗi lần mở màn hình thu tiền
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (order_id, request_id)
);
