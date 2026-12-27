package attos

import "encoding/json"

// Optional represents a tri-state JSON field:
// nil *Optional[T] omits the field; Null[T]() encodes JSON null; Some(v) encodes v.
type Optional[T any] struct {
	Value *T
}

// Some creates a present, non-null tri-state field.
func Some[T any](v T) *Optional[T] {
	return &Optional[T]{Value: &v}
}

// Null creates a present JSON null tri-state field.
func Null[T any]() *Optional[T] {
	return &Optional[T]{Value: nil}
}

func (o Optional[T]) MarshalJSON() ([]byte, error) {
	if o.Value == nil {
		return []byte("null"), nil
	}
	return json.Marshal(o.Value)
}

func (o *Optional[T]) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		o.Value = nil
		return nil
	}
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	o.Value = &v
	return nil
}
