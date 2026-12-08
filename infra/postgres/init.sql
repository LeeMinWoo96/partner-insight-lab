-- 원천 DB(shop)와 인사이트 결과 DB(insights)를 한 인스턴스에 분리해 만든다.
CREATE DATABASE shop;
CREATE DATABASE insights;

\connect shop

-- 주문 원장. 주문 1건 = 1행, 품목은 items(jsonb)에 담는다.
-- 상태 전이: PAID -> CANCELLED | REFUNDED (한 번만)
CREATE TABLE orders (
  order_id     uuid        PRIMARY KEY,
  user_id      bigint      NOT NULL,
  status       text        NOT NULL,
  items        jsonb       NOT NULL,   -- [{brand_id, product_id, qty, unit_price, amount}]
  total_amount bigint      NOT NULL,
  created_at   timestamptz NOT NULL,   -- 결제(생성) 시각
  event_id     uuid        NOT NULL,   -- 마지막 변경 이벤트 ID
  event_time   timestamptz NOT NULL    -- 마지막 변경 발생 시각
);
CREATE INDEX orders_created_at_idx ON orders (created_at);

-- 매장별 상품 재고. 변동이 생긴 (상품, 매장)만 행이 생긴다.
CREATE TABLE inventory (
  product_id int         NOT NULL,
  store_id   int         NOT NULL,
  qty        int         NOT NULL,
  event_id   uuid        NOT NULL,
  event_time timestamptz NOT NULL,
  PRIMARY KEY (product_id, store_id)
);

-- POS 발행 기록: 부하 생성기가 Kafka에서 ack 받은 POS 판매를 브랜드·분 단위로 적는다.
-- 정합성 검사의 원천 합계로 쓴다.
CREATE TABLE pos_publish_log (
  brand_id int         NOT NULL,
  minute   timestamptz NOT NULL,
  events   bigint      NOT NULL,
  qty      bigint      NOT NULL,
  amount   bigint      NOT NULL,
  PRIMARY KEY (brand_id, minute)
);

\connect insights

-- 데이터 상품 1: 브랜드 실시간 판매 현황 (브랜드·상품·분·채널)
CREATE TABLE brand_sales_minute (
  brand_id   int         NOT NULL,
  product_id int         NOT NULL,
  minute     timestamptz NOT NULL,
  channel    text        NOT NULL,   -- online | pos
  qty        bigint      NOT NULL,
  amount     bigint      NOT NULL,
  updated_at timestamptz NOT NULL,
  PRIMARY KEY (brand_id, product_id, minute, channel)
);
