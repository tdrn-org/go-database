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

// Package config provides types and functions for a fast and easy
// setup of a database driver.
package config

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/tdrn-org/go-config-toml"
	"github.com/tdrn-org/go-database"
	"github.com/tdrn-org/go-database/memory"
	"github.com/tdrn-org/go-database/postgres"
	"github.com/tdrn-org/go-database/sqlite"
)

// DriverConfig defines the basic database driver configuration and
// can directly be embeeded in your TOML configuration file structure.
type DriverConfig struct {
	// DatabaseType defines the driver type to use.
	DatabaseType DatabaseType `toml:"type"`
	// MemoryConfig defines the driver options for the memory driver.
	MemoryConfig struct {
		/* no parameters */
	} `toml:"memory"`
	// SQLiteConfig defines the driver options for the SQLite driver.
	SQLiteConfig struct {
		// File defines the datbase file name to use.
		File string `toml:"file"`
		// Mode defines the SQLite access mode ('RO', 'RW', 'RWC').
		Mode SQLiteMode `toml:"mode"`
	} `toml:"sqlite"`
	// PostgresConfig defines the driver options for the Postgres driver.
	PostgresConfig struct {
		// Address defines the server address to use. Defaults to localhost:5432
		// if not set.
		Address string `toml:"address"`
		// DB defines the name of the datbase to access.
		DB string `toml:"db"`
		// User defines the user to use for authentication.
		User string `toml:"user"`
		// Password defines the password to use for authentication.
		Password string `toml:"password"`
	} `toml:"postgres"`
}

// DriverOptions defines the application specific database driver options
// of the calling application.
type DriverOptions struct {
	// Drivers defines the available database drivers. If empty or nil, any
	// driver is allowed.
	Drivers []database.Type
	// SkipUpdateSchema determines whether to skip the [database.Driver.UpdateSchema]
	// after opening the database.
	SkipUpdateSchema bool
	// Memory defines Memory DB specific config options.
	Memory []sqlite.ConfigSetter
	// SQLite defines SQLite DB specific config options.
	SQLite []sqlite.ConfigSetter
	// Postgres defines Postgres DB specific config options.
	Postgres []postgres.ConfigSetter
}

// NewDriver create a database driver based on the [DriverOptions]
// as well as the given [DriverConfig].
func (options *DriverOptions) NewDriver(ctx context.Context, cfg *DriverConfig) (*database.Driver, database.Config, error) {
	var databaseConfig database.Config
	var err error
	switch cfg.DatabaseType {
	case DatabaseType(memory.Type):
		databaseConfig, err = options.memoryConfig(cfg)
	case DatabaseType(sqlite.Type):
		databaseConfig, err = options.sqliteConfig(cfg)
	case DatabaseType(postgres.Type):
		databaseConfig, err = options.postgresConfig(cfg)
	default:
		databaseConfig, err = nil, fmt.Errorf("unsupported database type: %q", cfg.DatabaseType)
	}
	if err != nil {
		return nil, nil, err
	}
	driver, err := database.Open(databaseConfig)
	if err != nil {
		return nil, nil, err
	}
	if !options.SkipUpdateSchema {
		_, _, err = driver.UpdateSchema(ctx)
		if err != nil {
			return nil, nil, errors.Join(err, driver.Close())
		}
	}
	return driver, databaseConfig, nil
}

func (options *DriverOptions) checkDriver(t database.Type) error {
	if len(options.Drivers) != 0 && !slices.Contains(options.Drivers, t) {
		return fmt.Errorf("database driver %s not enabled", t)
	}
	return nil
}

func (options *DriverOptions) memoryConfig(_ *DriverConfig) (database.Config, error) {
	err := options.checkDriver(memory.Type)
	if err != nil {
		return nil, err
	}
	return memory.NewConfig(options.Memory...), nil
}

func (options *DriverOptions) sqliteConfig(cfg *DriverConfig) (database.Config, error) {
	err := options.checkDriver(sqlite.Type)
	if err != nil {
		return nil, err
	}
	return sqlite.NewConfig(cfg.SQLiteConfig.File, sqlite.Mode(cfg.SQLiteConfig.Mode), options.SQLite...), nil
}

func (options *DriverOptions) postgresConfig(cfg *DriverConfig) (database.Config, error) {
	err := options.checkDriver(postgres.Type)
	if err != nil {
		return nil, err
	}
	postgresOptions := make([]postgres.ConfigSetter, 0, 1+len(options.Postgres))
	if cfg.PostgresConfig.Address != "" {
		postgresOptions = append(postgresOptions, postgres.WithAddress(cfg.PostgresConfig.Address))
	}
	postgresOptions = append(postgresOptions, options.Postgres...)
	return postgres.NewConfig(cfg.PostgresConfig.DB, cfg.PostgresConfig.User, cfg.PostgresConfig.Password, postgresOptions...)
}

// DatabaseType defines the configurable database types.
type DatabaseType database.Type

var databaseTypeMarshalMap map[DatabaseType]string = map[DatabaseType]string{
	DatabaseType(memory.Type):   string(memory.Type),
	DatabaseType(sqlite.Type):   string(sqlite.Type),
	DatabaseType(postgres.Type): string(postgres.Type),
}

var databaseTypeUnmarshalMap map[string]DatabaseType = map[string]DatabaseType{
	string(memory.Type):   DatabaseType(memory.Type),
	string(sqlite.Type):   DatabaseType(sqlite.Type),
	string(postgres.Type): DatabaseType(postgres.Type),
}

func (t DatabaseType) MarshalText() ([]byte, error) {
	return config.MarshalEnum(t, databaseTypeMarshalMap)
}

func (t *DatabaseType) UnmarshalText(text []byte) error {
	databaseType, err := config.UnmarshalEnum(databaseTypeUnmarshalMap, text)
	if err != nil {
		return nil
	}
	*t = databaseType
	return nil
}

type SQLiteMode sqlite.Mode

var sqliteModeMarshalMap map[SQLiteMode]string = map[SQLiteMode]string{
	SQLiteMode(sqlite.ModeRO):  string(sqlite.ModeRO),
	SQLiteMode(sqlite.ModeRW):  string(sqlite.ModeRW),
	SQLiteMode(sqlite.ModeRWC): string(sqlite.ModeRWC),
}

var sqliteModeUnmarshalMap map[string]SQLiteMode = map[string]SQLiteMode{
	string(sqlite.ModeRO):  SQLiteMode(sqlite.ModeRO),
	string(sqlite.ModeRW):  SQLiteMode(sqlite.ModeRW),
	string(sqlite.ModeRWC): SQLiteMode(sqlite.ModeRWC),
}

func (m SQLiteMode) MarshalText() ([]byte, error) {
	return config.MarshalEnum(m, sqliteModeMarshalMap)
}

func (m *SQLiteMode) UnmarshalText(text []byte) error {
	sqliteMode, err := config.UnmarshalEnum(sqliteModeUnmarshalMap, text)
	if err != nil {
		return nil
	}
	*m = sqliteMode
	return nil
}
