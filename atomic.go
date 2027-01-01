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

package database

import "context"

// AtomicFunc defines functions to be invoked via [Atomic].
type AtomicFunc func(ctx context.Context, tx *Tx) error

// Atomic opens a database transaction and invokes all given
// functions within this transaction.
func Atomic(ctx context.Context, driver *Driver, atomics ...AtomicFunc) error {
	txCtx, tx, err := driver.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.RollbackUncommitedTx(txCtx)

	for _, atomic := range atomics {
		err = atomic(txCtx, tx)
		if err != nil {
			return err
		}
	}

	return tx.CommitTx(txCtx)
}
