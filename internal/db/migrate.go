package db

import (
	"context"
	"github.com/jackc/pgx/v5"
)

const schema = `
create table if not exists orders (
  order_uid text primary key,
  track_number text not null,
  entry text not null,
  locale text not null,
  internal_signature text not null,
  customer_id text not null,
  delivery_service text not null,
  shardkey text not null,
  sm_id int not null,
  date_created timestamptz not null,
  oof_shard text not null
);

create table if not exists deliveries (
  order_uid text primary key references orders(order_uid) on delete cascade,
  name text, phone text, zip text, city text, address text, region text, email text
);

create table if not exists payments (
  order_uid text primary key references orders(order_uid) on delete cascade,
  transaction text, request_id text, currency text, provider text,
  amount int, payment_dt bigint, bank text, delivery_cost int, goods_total int, custom_fee int
);

create table if not exists items (
  id bigserial primary key,
  order_uid text references orders(order_uid) on delete cascade,
  chrt_id int, track_number text, price int, rid text, name text,
  sale int, size text, total_price int, nm_id int, brand text, status int
);

create index if not exists idx_items_order_uid on items(order_uid);
`

func Migrate(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, schema)
	return err
}
