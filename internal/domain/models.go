package domain

import (
	"context"
	"time"
)

type correlationIDContextKey struct{}

func WithCorrelationID(ctx context.Context, correlationID string) context.Context {
	return context.WithValue(ctx, correlationIDContextKey{}, correlationID)
}

func CorrelationIDFromContext(ctx context.Context) string {
	correlationID, _ := ctx.Value(correlationIDContextKey{}).(string)
	return correlationID
}

const (
	BusStatusActive      = "ACTIVO"
	BusStatusInactive    = "INACTIVO"
	BusStatusMaintenance = "EN_MANTENCION"

	BusValidationReasonNotFound = "BUS_NOT_FOUND"
	BusValidationReasonInactive = "BUS_NOT_ACTIVE"
)

type Bus struct {
	ID        string    `json:"id"`
	DriverID  string    `json:"driverId"`
	Driver    *Driver   `json:"driver,omitempty"`
	Patente   string    `json:"patente"`
	Empresa   string    `json:"empresa"`
	Estado    string    `json:"estado"`
	UpdatedAt time.Time `json:"updatedAt"`
	CreatedAt time.Time `json:"createdAt"`
}

type BusInput struct {
	DriverID string `json:"driverId"`
	Patente  string `json:"patente"`
	Empresa  string `json:"empresa"`
	Estado   string `json:"estado"`
}

type Driver struct {
	ID       string `json:"id"`
	Nombre   string `json:"nombre"`
	Telefono string `json:"telefono"`
	RUT      string `json:"rut"`
	Activo   bool   `json:"activo"`
}

type DriverInput struct {
	Nombre   string `json:"nombre"`
	Telefono string `json:"telefono"`
	RUT      string `json:"rut"`
}

type DriverUpdateInput struct {
	Nombre   string `json:"nombre"`
	Telefono string `json:"telefono"`
	RUT      string `json:"rut"`
	Activo   bool   `json:"activo"`
}

type BusValidation struct {
	BusID     string  `json:"busId"`
	Valid     bool    `json:"valid"`
	Exists    bool    `json:"exists"`
	Available bool    `json:"available"`
	Estado    *string `json:"estado"`
	Reason    *string `json:"reason"`
}
