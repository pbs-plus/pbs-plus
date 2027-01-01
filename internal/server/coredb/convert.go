//go:build linux

package coredb

import (
	"database/sql"
	"fmt"
	"strconv"
)

func GetAgentTargetName(hostname string, volumeID string, os string) string {
	if os == "windows" || os == "kubernetes" {
		return hostname + " - " + volumeID
	}
	return hostname + " - Root"
}

func intToNullString(i int) sql.NullString {
	s := fmt.Sprintf("%d", i)
	return sql.NullString{String: s, Valid: s != ""}
}

func fromNullStringToInt(ns sql.NullString) int {
	if ns.Valid {
		num, err := strconv.Atoi(ns.String)
		if err == nil {
			return num
		}
	}
	return 0
}

func interfaceToString(i any) string {
	if i == nil {
		return ""
	}
	if s, ok := i.(string); ok {
		return s
	}
	return ""
}
