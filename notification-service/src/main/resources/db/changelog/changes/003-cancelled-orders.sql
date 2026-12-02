--liquibase formatted sql

--changeset dev:003-cancelled-orders
CREATE TABLE cancelled_orders (
    order_id     BIGINT PRIMARY KEY,
    cancelled_at TIMESTAMPTZ NOT NULL
);
