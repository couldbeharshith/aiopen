-- Synthetic Bengaluru grid. Re-running only fills missing rows.
BEGIN;
WITH added AS (
  INSERT INTO stores(store_id,name,lat,lon)
  SELECT 'BLR-'||lpad(n::text,3,'0'),'Bengaluru '||n,
         12.88+((n-1)/25)*0.01,77.47+((n-1)%25)*0.01
  FROM generate_series(1,500) n ON CONFLICT DO NOTHING RETURNING *
)
SELECT count(inventory.write_catalog_event('store.upserted','store:'||store_id,
       version,to_jsonb(added)-'version'-'updated_at')) AS new_stores FROM added;

WITH added AS (
  INSERT INTO products(product_id,name,price_paise) VALUES
    ('F01','Kaju Katli',34900),('F02','Motichoor Ladoo',22900),
    ('F03','Mysore Pak',26900),('F04','Rose Peda',18900),
    ('F05','Pista Barfi',29900),('F06','Soan Papdi',12900),
    ('F07','Badam Halwa',31900),('F08','Gulab Jamun',19900),
    ('F09','Coconut Ladoo',15900),('F10','Kesar Peda',21900),
    ('F11','Masala Cashews',29900),('F12','Salted Pista',33900),
    ('F13','Pepper Almonds',27900),('F14','Honey Walnuts',39900),
    ('F15','Golden Raisins',14900),('F16','Banana Chips',8900),
    ('F17','Ribbon Pakoda',11900),('F18','Butter Murukku',9900),
    ('F19','Spiced Mixture',10900),('F20','Masala Peanuts',7900)
  ON CONFLICT DO NOTHING RETURNING *
)
SELECT count(inventory.write_catalog_event('product.upserted','product:'||product_id,
       version,to_jsonb(added)-'version'-'updated_at')) AS new_products FROM added;

WITH grid AS (
  SELECT store_id,product_id,price_paise,
      CASE WHEN store_id='BLR-001' AND product_id='F06' THEN 0
           WHEN store_id='BLR-002' AND product_id='F06' THEN 10 ELSE 5 END AS qty
  FROM stores CROSS JOIN products
  WHERE store_id ~ '^BLR-[0-9]{3}$' AND substring(store_id,5) BETWEEN '001' AND '500'
    AND product_id ~ '^F(0[1-9]|1[0-9]|20)$'
), added AS (
  INSERT INTO inventory(store_id,product_id,total,available,unit_price_paise,is_flash)
  SELECT store_id,product_id,qty,qty,price_paise,true FROM grid
  ON CONFLICT DO NOTHING RETURNING *
)
SELECT sum(total) AS new_units,count(inventory.write_event('stock.adjusted',added::inventory,
       jsonb_build_object('reason','seed','is_flash',true),NULL,NULL,NULL)) AS new_skus FROM added;
COMMIT;
