-- Chạy một lần trên database đang dùng, trước khi triển khai code mới.
ALTER TABLE payments ADD COLUMN request_id uuid UNIQUE;
