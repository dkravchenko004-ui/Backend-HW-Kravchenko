ALTER TABLE items RENAME TO advertisements;
ALTER SEQUENCE items_id_seq RENAME TO advertisements_id_seq;
ALTER INDEX items_seller_id_idx RENAME TO advertisements_seller_id_idx;
ALTER TABLE advertisements RENAME CONSTRAINT items_pkey TO advertisements_pkey;
ALTER TABLE advertisements RENAME CONSTRAINT items_seller_id_fkey TO advertisements_seller_id_fkey;
ALTER TABLE advertisements RENAME CONSTRAINT items_name_check TO advertisements_name_check;
ALTER TABLE advertisements RENAME CONSTRAINT items_images_qty_check TO advertisements_images_qty_check;
