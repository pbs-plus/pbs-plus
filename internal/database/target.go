//go:build linux

package database

// Target describes connection, TLS, and client preferences for a logical database server.
type Target struct {
	Engine           string // EnginePostgreSQL | EngineMySQL | EngineLDAP
	Host             string
	Port             int
	Username         string
	TLSMode          string
	CACertificate    string
	DefaultClientDir string
	ClientFamily     string // FamilyPostgreSQL | FamilyMySQL | FamilyMariaDB | FamilyLDAP
	LdapBaseDN       string
}

func (t Target) IsDatabase() bool {
	return t.Engine == EnginePostgreSQL || t.Engine == EngineMySQL || t.Engine == EngineLDAP
}
