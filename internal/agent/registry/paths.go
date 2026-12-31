package registry

import "errors"

const CONFIG = "Software\\PBSPlus\\Config"
const AUTH = "Software\\PBSPlus\\Auth"

var ErrNotFound = errors.New("not found")
