package exposure

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/veritrace-platform/telemetry-stream-service/internal/exposure/queries"
)

// Listed is a recorded shelf-life alert with the shipment fields that lists show.
type Listed struct {
	ID                      uuid.UUID
	EventID                 uuid.UUID
	ShipmentID              uuid.UUID
	SSCC                    string
	Status                  Status
	AssessedAt              time.Time
	ShelfLifeQ10            float64
	LabelExpirationDate     time.Time
	EstimatedExpirationDate time.Time
	ShelfLifeLossHours      float64
	ShelfLifeLossPercent    float64
	RemainingShelfLifeHours float64
	ProductName             string
	GTIN                    string
	LotNumber               string
}

// Scope is the shipments whose alerts a caller sees: those its tenant takes part in, and for a driver only those
// assigned to it.
type Scope struct {
	TenantID uuid.UUID
	DriverID *uuid.UUID
}

// Page selects a page of alerts, newest first.
type Page struct {
	// After is the last alert of the previous page; nil starts at the newest.
	After *uuid.UUID
	Limit int
}

// VisibleAlerts returns a page of the shelf-life alerts in scope, optionally only those of one status.
func VisibleAlerts(ctx context.Context, db queries.DBTX, scope Scope, status Status, page Page) ([]Listed, error) {
	var filter *string
	if status != "" {
		s := string(status)
		filter = &s
	}
	rows, err := queries.New(db).VisibleShelfLifeAlerts(ctx, queries.VisibleShelfLifeAlertsParams{
		TenantID: scope.TenantID, DriverID: scope.DriverID, Status: filter, After: page.After,
		PageLimit: int32(page.Limit), //nolint:gosec // limits are at most 101
	})
	if err != nil {
		return nil, fmt.Errorf("list shelf-life alerts: %w", err)
	}
	listed := make([]Listed, len(rows))
	for i, r := range rows {
		a := r.TelemetryShelfLifeAlert
		listed[i] = Listed{
			ID: a.ID, EventID: a.EventID, ShipmentID: a.ShipmentID, SSCC: a.Sscc, Status: Status(a.Status),
			AssessedAt: a.AssessedAt, ShelfLifeQ10: a.ShelfLifeQ10, LabelExpirationDate: a.LabelExpirationDate,
			EstimatedExpirationDate: a.EstimatedExpirationDate, ShelfLifeLossHours: a.ShelfLifeLossHours,
			ShelfLifeLossPercent: a.ShelfLifeLossPercent, RemainingShelfLifeHours: a.RemainingShelfLifeHours,
			ProductName: r.ProductName, GTIN: r.Gtin, LotNumber: r.LotNumber,
		}
	}
	return listed, nil
}
