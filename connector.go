package goclickzetta

import (
	"context"
	"database/sql/driver"
)

// InternalClickzettaDriver is the interface for an internal Clickzetta driver
type InternalClickzettaDriver interface {
	Open(dsn string) (driver.Conn, error)
	OpenWithConfig(ctx context.Context, config Config) (driver.Conn, error)
}

// Connector creates Driver with the specified Config
type Connector struct {
	driver        InternalClickzettaDriver
	cfg           Config
	arrowMetadata *arrowColumnMetadataCache
}

// NewConnector creates a new connector with the given ClickzettaDriver and Config.
func NewConnector(driver InternalClickzettaDriver, config Config) Connector {
	return Connector{driver: driver, cfg: config, arrowMetadata: &arrowColumnMetadataCache{}}
}

// Connect creates a new connection.
func (t Connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := t.driver.OpenWithConfig(ctx, t.cfg)
	if conn, ok := conn.(*ClickzettaConn); ok && conn != nil && t.arrowMetadata != nil {
		conn.arrowMetadata = t.arrowMetadata
	}
	return conn, err
}

// Driver creates a new driver.
func (t Connector) Driver() driver.Driver {
	return t.driver
}
