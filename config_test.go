/*
 * Copyright (c) 2025-2027 Holger de Carne
 * SPDX-License-Identifier: MIT
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package database_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	tomlconfig "github.com/tdrn-org/go-config-toml"
	"github.com/tdrn-org/go-database"
	"github.com/tdrn-org/go-database/config"
	"github.com/tdrn-org/go-database/memory"
	"github.com/tdrn-org/go-database/postgres"
	"github.com/tdrn-org/go-database/sqlite"
)

var configDriverOptions *config.DriverOptions = &config.DriverOptions{
	Memory:   []sqlite.ConfigSetter{sqlite.WithSchemaScripts(schema1Script)},
	SQLite:   []sqlite.ConfigSetter{sqlite.WithSchemaScripts(schema1Script)},
	Postgres: []postgres.ConfigSetter{postgres.WithSchemaScripts(schema1Script)},
}

func TestMemoryConfigFile(t *testing.T) {
	options := *configDriverOptions
	options.Drivers = []database.Type{memory.Type}
	cfg := loadConfig(t)
	cfg.DatabaseType = config.DatabaseType(options.Drivers[0])
	driver, _, err := options.NewDriver(t.Context(), cfg)
	require.NoError(t, err)
	require.NoError(t, driver.Close())
}

func TestSQLiteConfigFile(t *testing.T) {
	options := *configDriverOptions
	options.Drivers = []database.Type{sqlite.Type}
	cfg := loadConfig(t)
	cfg.DatabaseType = config.DatabaseType(options.Drivers[0])
	cfg.SQLiteConfig.File = filepath.Join(t.TempDir(), "test.db")
	driver, _, err := options.NewDriver(t.Context(), cfg)
	require.NoError(t, err)
	require.NoError(t, driver.Close())
}

func TestPostgresConfigFile(t *testing.T) {
	host := os.Getenv("POSTGRES_HOST")
	port := os.Getenv("POSTGRES_PORT")
	if host == "" || port == "" {
		t.Skip("PostgreSQL not available")
	}

	options := *configDriverOptions
	options.Drivers = []database.Type{postgres.Type}
	options.SkipUpdateSchema = true
	cfg := loadConfig(t)
	cfg.DatabaseType = config.DatabaseType(options.Drivers[0])
	cfg.PostgresConfig.Address = fmt.Sprintf("%s:%s", host, port)
	driver, _, err := options.NewDriver(t.Context(), cfg)
	require.NoError(t, err)
	require.NoError(t, driver.Close())
}

func loadConfig(t *testing.T) *config.DriverConfig {
	cfg, err := tomlconfig.Load(&config.DriverConfig{}, "testdata/config.toml", []byte{}, true)
	require.NoError(t, err)
	return cfg
}
