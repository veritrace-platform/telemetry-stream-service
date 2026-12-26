-- Door state (data-model.md §4; cold-chain-monitoring.md §7.2; ADR-0025). Devices with a door sensor report whether the
-- load space is open, and a warning records whether an open door explains it.

-- +goose Up
-- NULL: the device has no door sensor. Readings stored before this migration have none either.
ALTER TABLE telemetry.sensor_readings ADD COLUMN door_open boolean;
ALTER TABLE telemetry.excursion_warnings ADD COLUMN door_open boolean NOT NULL DEFAULT false;

-- An open door warms a load, so it explains only a rise toward the maximum.
ALTER TABLE telemetry.excursion_warnings
    ADD CONSTRAINT excursion_warnings_door_open_check CHECK (NOT door_open OR bound = 'MAX');

-- +goose Down
ALTER TABLE telemetry.excursion_warnings DROP COLUMN door_open;
ALTER TABLE telemetry.sensor_readings DROP COLUMN door_open;
