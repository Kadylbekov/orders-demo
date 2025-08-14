package db

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"orders-demo/internal/model"
)

type Repo struct{ Pool *pgxpool.Pool }

func (r *Repo) UpsertOrder(ctx context.Context, o model.Order) error {
	if o.OrderUID == "" || o.Payment.Transaction == "" || len(o.Items) == 0 {
		return errors.New("invalid order payload")
	}

	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if err := Migrate(ctx, tx); err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `
insert into orders(order_uid,track_number,entry,locale,internal_signature,customer_id,delivery_service,shardkey,sm_id,date_created,oof_shard)
values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
on conflict (order_uid) do update set
  track_number=excluded.track_number, entry=excluded.entry, locale=excluded.locale,
  internal_signature=excluded.internal_signature, customer_id=excluded.customer_id,
  delivery_service=excluded.delivery_service, shardkey=excluded.shardkey, sm_id=excluded.sm_id,
  date_created=excluded.date_created, oof_shard=excluded.oof_shard
`, o.OrderUID, o.TrackNumber, o.Entry, o.Locale, o.InternalSignature, o.CustomerID, o.DeliveryService, o.ShardKey, o.SMID, o.DateCreated, o.OOFShard)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `
insert into deliveries(order_uid,name,phone,zip,city,address,region,email)
values ($1,$2,$3,$4,$5,$6,$7,$8)
on conflict (order_uid) do update set
 name=excluded.name, phone=excluded.phone, zip=excluded.zip, city=excluded.city,
 address=excluded.address, region=excluded.region, email=excluded.email
`, o.OrderUID, o.Delivery.Name, o.Delivery.Phone, o.Delivery.Zip, o.Delivery.City, o.Delivery.Address, o.Delivery.Region, o.Delivery.Email)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `
insert into payments(order_uid,transaction,request_id,currency,provider,amount,payment_dt,bank,delivery_cost,goods_total,custom_fee)
values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
on conflict (order_uid) do update set
 transaction=excluded.transaction, request_id=excluded.request_id, currency=excluded.currency, provider=excluded.provider,
 amount=excluded.amount, payment_dt=excluded.payment_dt, bank=excluded.bank, delivery_cost=excluded.delivery_cost,
 goods_total=excluded.goods_total, custom_fee=excluded.custom_fee
`, o.OrderUID, o.Payment.Transaction, o.Payment.RequestID, o.Payment.Currency, o.Payment.Provider, o.Payment.Amount, o.Payment.PaymentDT, o.Payment.Bank, o.Payment.DeliveryCost, o.Payment.GoodsTotal, o.Payment.CustomFee)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `delete from items where order_uid=$1`, o.OrderUID)
	if err != nil {
		return err
	}

	batch := &pgx.Batch{}
	for _, it := range o.Items {
		batch.Queue(`
insert into items(order_uid,chrt_id,track_number,price,rid,name,sale,size,total_price,nm_id,brand,status)
values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
`, o.OrderUID, it.ChrtID, it.TrackNumber, it.Price, it.RID, it.Name, it.Sale, it.Size, it.TotalPrice, it.NMID, it.Brand, it.Status)
	}
	br := tx.SendBatch(ctx, batch)
	if err = br.Close(); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (r *Repo) GetOrder(ctx context.Context, id string) (model.Order, bool, error) {
	var o model.Order

	row := r.Pool.QueryRow(ctx, `
select order_uid,track_number,entry,locale,internal_signature,customer_id,delivery_service,shardkey,sm_id,date_created,oof_shard
from orders where order_uid=$1`, id)
	if err := row.Scan(&o.OrderUID, &o.TrackNumber, &o.Entry, &o.Locale, &o.InternalSignature, &o.CustomerID, &o.DeliveryService, &o.ShardKey, &o.SMID, &o.DateCreated, &o.OOFShard); err != nil {
		if err == pgx.ErrNoRows {
			return o, false, nil
		}
		return o, false, err
	}

	row = r.Pool.QueryRow(ctx, `select name,phone,zip,city,address,region,email from deliveries where order_uid=$1`, id)
	_ = row.Scan(&o.Delivery.Name, &o.Delivery.Phone, &o.Delivery.Zip, &o.Delivery.City, &o.Delivery.Address, &o.Delivery.Region, &o.Delivery.Email)

	row = r.Pool.QueryRow(ctx, `select transaction,request_id,currency,provider,amount,payment_dt,bank,delivery_cost,goods_total,custom_fee from payments where order_uid=$1`, id)
	_ = row.Scan(&o.Payment.Transaction, &o.Payment.RequestID, &o.Payment.Currency, &o.Payment.Provider, &o.Payment.Amount, &o.Payment.PaymentDT, &o.Payment.Bank, &o.Payment.DeliveryCost, &o.Payment.GoodsTotal, &o.Payment.CustomFee)

	rows, _ := r.Pool.Query(ctx, `select chrt_id,track_number,price,rid,name,sale,size,total_price,nm_id,brand,status from items where order_uid=$1`, id)
	defer rows.Close()
	for rows.Next() {
		var it model.Item
		_ = rows.Scan(&it.ChrtID, &it.TrackNumber, &it.Price, &it.RID, &it.Name, &it.Sale, &it.Size, &it.TotalPrice, &it.NMID, &it.Brand, &it.Status)
		o.Items = append(o.Items, it)
	}
	return o, true, nil
}

func (r *Repo) LoadRecent(ctx context.Context, limit int) ([]model.Order, error) {
	rows, err := r.Pool.Query(ctx, `select order_uid from orders order by date_created desc limit $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var res []model.Order
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		o, ok, _ := r.GetOrder(ctx, id)
		if ok {
			res = append(res, o)
		}
	}
	return res, nil
}
