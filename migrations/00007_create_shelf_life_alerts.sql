-- Shelf-life alerts (data-model.md §4; cold-chain-monitoring.md §8.4). One row per cold_chain.shelf_life_reduced,
-- recorded in the transaction that raises the shipment's shelf-life status, so that alerts can be listed after they
-- were notified.

-- +goose Up
CREATE TABLE telemetry.shelf_life_alerts (
    -- Time-ordered by assessment, for lists newest first.
    id uuid PRIMARY KEY,
    -- The ID of the cold_chain.shelf_life_reduced event, as notifications carry it.
    event_id uuid NOT NULL,
    sscc char(18) NOT NULL,
    shipment_id uuid NOT NULL,
    status text NOT NULL,
    assessed_at timestamptz NOT NULL,
    shelf_life_q10 numeric(4, 2) NOT NULL,
    label_expiration_date date NOT NULL,
    estimated_expiration_date date NOT NULL,
    shelf_life_loss_hours numeric(12, 2) NOT NULL,
    -- Unbounded: goods far above their maximum can lose many times their label shelf life.
    shelf_life_loss_percent numeric(12, 2) NOT NULL,
    -- Negative once the goods are past their estimated expiry.
    remaining_shelf_life_hours numeric(12, 2) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT shelf_life_alerts_event_id_key UNIQUE (event_id),
    -- The status of a shipment only gets worse, so it reaches each one at most once.
    CONSTRAINT shelf_life_alerts_sscc_status_key UNIQUE (sscc, status),
    CONSTRAINT shelf_life_alerts_sscc_check CHECK (sscc ~ '^[0-9]{18}$'),
    CONSTRAINT shelf_life_alerts_status_check CHECK (status IN ('REDUCED', 'EXPIRED')),
    CONSTRAINT shelf_life_alerts_shelf_life_q10_check CHECK (shelf_life_q10 BETWEEN 1 AND 10)
);

-- Alerts are listed newest first across the shipments a tenant takes part in.
CREATE INDEX shelf_life_alerts_sscc_idx ON telemetry.shelf_life_alerts (sscc);

-- An alert records what was notified, so the runtime role only inserts.
REVOKE UPDATE, DELETE ON telemetry.shelf_life_alerts FROM veritrace_telemetry_app;

-- +goose Down
DROP TABLE telemetry.shelf_life_alerts;
