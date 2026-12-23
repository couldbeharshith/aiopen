-- migrate:up
CREATE TABLE notifications (
    event_id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    type text NOT NULL,
    reservation_id uuid NOT NULL,
    order_id uuid,
    occurred_at timestamptz NOT NULL
);
CREATE INDEX notifications_recent ON notifications(user_id, occurred_at DESC, event_id DESC);

-- migrate:down
DROP TABLE notifications;
