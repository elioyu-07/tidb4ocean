// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package iceberg

// PruneTasks removes manifest/file tasks that cannot contribute to a query.
// The predicate is evaluated from Iceberg partition/file metadata before any
// Parquet object is opened; residual SQL predicates remain TiDB's work.
func PruneTasks(tasks []ScanTask, keep func(ScanTask) bool) []ScanTask {
	if keep == nil {
		return append([]ScanTask(nil), tasks...)
	}
	pruned := make([]ScanTask, 0, len(tasks))
	for _, task := range tasks {
		if keep(task) {
			pruned = append(pruned, task)
		}
	}
	return pruned
}
