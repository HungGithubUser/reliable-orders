CREATE TABLE orders (
  id    integer PRIMARY KEY,
  total integer NOT NULL            -- VND
);

CREATE TABLE payments (
  id         serial PRIMARY KEY,
  order_id   integer NOT NULL REFERENCES orders (id),
  amount     integer NOT NULL,      -- VND
  created_at timestamptz NOT NULL DEFAULT now(),
  request_id text UNIQUE                -- mã do giao diện sinh cho mỗi lần bấm, chống thu trùng
);
