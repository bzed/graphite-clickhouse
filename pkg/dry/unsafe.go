package dry

import (
	"unsafe"
)

// UnsafeString returns string object from byte slice without copying
func UnsafeString(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}

// UnsafeStringBytes returns the string bytes
func UnsafeStringBytes(s *string) []byte {
	return unsafe.Slice(unsafe.StringData(*s), len(*s))
}
