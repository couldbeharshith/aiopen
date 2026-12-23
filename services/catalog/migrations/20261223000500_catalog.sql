-- migrate:up
CREATE TABLE products (
    product_id text PRIMARY KEY,
    name text NOT NULL,
    price_paise bigint NOT NULL,
    version bigint NOT NULL
);
CREATE TABLE stock (
    store_id text NOT NULL,
    product_id text NOT NULL,
    available int NOT NULL CHECK (available >= 0),
    version bigint NOT NULL,
    is_flash boolean NOT NULL DEFAULT false,
    PRIMARY KEY(store_id, product_id)
);

CREATE FUNCTION invalidate_listing() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'stock' THEN
        PERFORM pg_notify('listing_changed', NEW.store_id);
    ELSE
        PERFORM pg_notify('listing_changed', '');
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER stock_changed AFTER INSERT OR UPDATE ON stock
    FOR EACH ROW EXECUTE FUNCTION invalidate_listing();
CREATE TRIGGER product_changed AFTER INSERT OR UPDATE ON products
    FOR EACH ROW EXECUTE FUNCTION invalidate_listing();

-- migrate:down
DROP TABLE stock, products;
DROP FUNCTION invalidate_listing();
