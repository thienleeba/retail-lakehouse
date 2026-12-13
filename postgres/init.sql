-- Web store OLTP database: the "source of truth" for online orders.
CREATE TABLE products (
    sku         TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    category    TEXT NOT NULL,
    list_price  NUMERIC(12, 0) NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO products (sku, name, category, list_price) VALUES
    ('CF-ARA-250',  'Arabica Beans 250g',      'coffee',     145000),
    ('CF-ROB-500',  'Robusta Beans 500g',      'coffee',     165000),
    ('CF-BLD-1KG',  'House Blend 1kg',         'coffee',     320000),
    ('CF-DRIP-10',  'Drip Bags x10',           'coffee',      89000),
    ('CF-COLD-6',   'Cold Brew x6',            'coffee',     135000),
    ('TEA-OOL-100', 'Oolong Tea 100g',         'tea',        120000),
    ('TEA-JAS-100', 'Jasmine Tea 100g',        'tea',         95000),
    ('EQ-PHIN-AL',  'Aluminium Phin Filter',   'equipment',   45000),
    ('EQ-PHIN-SS',  'Steel Phin Filter',       'equipment',  120000),
    ('EQ-GRD-HND',  'Hand Grinder',            'equipment',  690000),
    ('EQ-KTL-GOO',  'Gooseneck Kettle',        'equipment',  850000),
    ('MG-CER-350',  'Ceramic Mug 350ml',       'drinkware',  150000),
    ('MG-TMB-500',  'Steel Tumbler 500ml',     'drinkware',  290000),
    ('MG-GLS-2',    'Glass Cup x2',            'drinkware',  180000),
    ('AP-TEE-BLK',  'Logo Tee Black',          'apparel',    250000),
    ('AP-TEE-WHT',  'Logo Tee White',          'apparel',    250000),
    ('AP-CAP-01',   'Logo Cap',                'apparel',    190000),
    ('AP-TOTE-01',  'Canvas Tote',             'apparel',    160000);

CREATE TABLE web_orders (
    order_id        BIGSERIAL PRIMARY KEY,
    customer_email  TEXT NOT NULL,
    customer_phone  TEXT NOT NULL,
    product_sku     TEXT NOT NULL REFERENCES products (sku),
    quantity        INT NOT NULL,
    unit_price      NUMERIC(12, 0) NOT NULL,
    status          TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

-- The pipeline reads incrementally by updated_at (watermark), so index it.
CREATE INDEX web_orders_updated_at_idx ON web_orders (updated_at);
