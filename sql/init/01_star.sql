CREATE SCHEMA IF NOT EXISTS dwh;
CREATE TABLE IF NOT EXISTS dwh.dim_customer (
 customer_id bigint PRIMARY KEY, customer_first_name text, customer_last_name text,
 customer_age smallint, customer_email text, customer_country text, customer_postal_code text,
 customer_pet_type text, customer_pet_name text, customer_pet_breed text);
CREATE TABLE IF NOT EXISTS dwh.dim_seller (
 seller_id bigint PRIMARY KEY, seller_first_name text, seller_last_name text,
 seller_email text, seller_country text, seller_postal_code text);
CREATE TABLE IF NOT EXISTS dwh.dim_product (
 product_id bigint PRIMARY KEY, product_name text, product_category text,
 product_price numeric(10,2), product_quantity integer, pet_category text,
 product_weight numeric(8,2), product_color text, product_size text, product_brand text,
 product_material text, product_description text, product_rating numeric(2,1),
 product_reviews integer, product_release_date date, product_expiry_date date);
CREATE TABLE IF NOT EXISTS dwh.dim_store (
 store_id bigint PRIMARY KEY, store_name text, store_location text, store_city text,
 store_state text, store_country text, store_phone text, store_email text);
CREATE TABLE IF NOT EXISTS dwh.dim_supplier (
 supplier_id bigint PRIMARY KEY, supplier_name text, supplier_contact text,
 supplier_email text, supplier_phone text, supplier_address text, supplier_city text,
 supplier_country text);
CREATE TABLE IF NOT EXISTS dwh.dim_date (
 date_key integer PRIMARY KEY, sale_date date UNIQUE, year integer, month integer, quarter integer);
CREATE TABLE IF NOT EXISTS dwh.fact_sales (
 sale_id bigint PRIMARY KEY, customer_id bigint NOT NULL REFERENCES dwh.dim_customer,
 seller_id bigint NOT NULL REFERENCES dwh.dim_seller,
 product_id bigint NOT NULL REFERENCES dwh.dim_product,
 store_id bigint NOT NULL REFERENCES dwh.dim_store,
 supplier_id bigint NOT NULL REFERENCES dwh.dim_supplier,
 date_key integer NOT NULL REFERENCES dwh.dim_date,
 sale_quantity integer NOT NULL, sale_total_price numeric(12,2) NOT NULL);
CREATE OR REPLACE VIEW dwh.sales_enriched AS
 SELECT f.*, d.sale_date, c.customer_first_name, c.customer_last_name,
 c.customer_email, c.customer_country, p.product_name, p.product_category,
 p.product_price, p.product_rating, p.product_reviews,
 s.store_name, s.store_city, s.store_country,
 u.supplier_name, u.supplier_country, s.store_email
 FROM dwh.fact_sales f
 JOIN dwh.dim_date d USING(date_key)
 JOIN dwh.dim_customer c USING(customer_id)
 JOIN dwh.dim_product p USING(product_id)
 JOIN dwh.dim_store s USING(store_id)
 JOIN dwh.dim_supplier u USING(supplier_id);

CREATE TABLE dwh.ingest_progress (subtask integer PRIMARY KEY, processed bigint NOT NULL);
