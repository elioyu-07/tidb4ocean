package iceberg

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// projectPartitionPredicate converts a source-column predicate into an
// inclusive predicate over one partition field. It returns false when the
// transform cannot prove a safe projection; callers must retain the file.
func projectPartitionPredicate(spec IcebergPartitionSpec, bindings map[int]IcebergFieldBinding, predicate PartitionPredicate) (PartitionPredicate, bool, string) {
	column := strings.Trim(strings.TrimSpace(predicate.Column), "`")
	for _, field := range spec.Fields {
		binding, ok := bindings[field.SourceID]
		if !ok || (!strings.EqualFold(binding.Name, column) && !strings.EqualFold(strconv.Itoa(binding.ID), column)) {
			continue
		}
		transform, ok := parseTransform(field.Transform)
		if !ok || transform.name == "void" {
			return PartitionPredicate{}, false, "unsupported partition transform"
		}
		if transform.name == "identity" {
			predicate.Column = field.Name
			return predicate, true, "identity transform"
		}
		if predicate.Operation != "equal" && predicate.Operation != "is_null" && predicate.Operation != "is_not_null" {
			return PartitionPredicate{}, false, "predicate is not safely projected for transform"
		}
		value := predicate.Value
		if predicate.Operation == "equal" {
			var err error
			value, err = applyTransform(transform, value)
			if err != nil {
				return PartitionPredicate{}, false, err.Error()
			}
		}
		return PartitionPredicate{Column: field.Name, Operation: predicate.Operation, Value: value}, true, "inclusive transform projection"
	}
	return PartitionPredicate{}, false, "source field is not a partition field"
}

type parsedTransform struct {
	name  string
	param int
}

func parseTransform(value string) (parsedTransform, bool) {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "identity" || value == "year" || value == "month" || value == "day" || value == "hour" || value == "void" {
		return parsedTransform{name: value}, true
	}
	for _, name := range []string{"bucket", "truncate"} {
		prefix := name + "["
		if strings.HasPrefix(value, prefix) && strings.HasSuffix(value, "]") {
			param, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(value, prefix), "]"))
			if err != nil || param <= 0 {
				return parsedTransform{}, false
			}
			return parsedTransform{name: name, param: param}, true
		}
	}
	return parsedTransform{}, false
}

func applyTransform(transform parsedTransform, value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	switch transform.name {
	case "bucket":
		return icebergBucket(transform.param, value)
	case "truncate":
		return icebergTruncate(transform.param, value)
	case "year", "month", "day", "hour":
		return icebergTemporal(transform.name, value)
	default:
		return value, nil
	}
}

func icebergBucket(numBuckets int, value any) (int64, error) {
	bytes, err := icebergHashBytes(value)
	if err != nil {
		return 0, err
	}
	hash := murmur3x8632(bytes, 0)
	return int64(uint32(hash)&0x7fffffff) % int64(numBuckets), nil
}

func icebergHashBytes(value any) ([]byte, error) {
	switch v := value.(type) {
	case []byte:
		return append([]byte(nil), v...), nil
	case string:
		return []byte(v), nil
	case int:
		buf := make([]byte, 4)
		binary.BigEndian.PutUint32(buf, uint32(int32(v)))
		return buf, nil
	case int8:
		return []byte{byte(v)}, nil
	case int16:
		buf := make([]byte, 2)
		binary.BigEndian.PutUint16(buf, uint16(v))
		return buf, nil
	case int32:
		buf := make([]byte, 4)
		binary.BigEndian.PutUint32(buf, uint32(v))
		return buf, nil
	case int64:
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, uint64(v))
		return buf, nil
	case uint:
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, uint64(v))
		return buf, nil
	case uint32:
		buf := make([]byte, 4)
		binary.BigEndian.PutUint32(buf, v)
		return buf, nil
	case uint64:
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, v)
		return buf, nil
	case float32:
		buf := make([]byte, 4)
		binary.BigEndian.PutUint32(buf, math.Float32bits(v))
		return buf, nil
	case float64:
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, math.Float64bits(v))
		return buf, nil
	default:
		return nil, fmt.Errorf("unsupported bucket source type %T", value)
	}
}

func murmur3x8632(data []byte, seed uint32) uint32 {
	const c1 uint32 = 0xcc9e2d51
	const c2 uint32 = 0x1b873593
	length := len(data)
	h := seed
	for len(data) >= 4 {
		k := binary.LittleEndian.Uint32(data[:4])
		k *= c1
		k = (k << 15) | (k >> 17)
		k *= c2
		h ^= k
		h = (h << 13) | (h >> 19)
		h = h*5 + 0xe6546b64
		data = data[4:]
	}
	var k uint32
	switch len(data) {
	case 3:
		k ^= uint32(data[2]) << 16
		fallthrough
	case 2:
		k ^= uint32(data[1]) << 8
		fallthrough
	case 1:
		k ^= uint32(data[0])
		k *= c1
		k = (k << 15) | (k >> 17)
		k *= c2
		h ^= k
	}
	h ^= uint32(length)
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}

func icebergTruncate(width int, value any) (any, error) {
	switch v := value.(type) {
	case string:
		if width <= 0 {
			return nil, fmt.Errorf("truncate width must be positive")
		}
		if utf8.RuneCountInString(v) <= width {
			return v, nil
		}
		runes := []rune(v)
		return string(runes[:width]), nil
	case []byte:
		if len(v) <= width {
			return append([]byte(nil), v...), nil
		}
		return append([]byte(nil), v[:width]...), nil
	case int, int8, int16, int32, int64, uint, uint32, uint64:
		n, ok := toInt64(value)
		if !ok {
			return nil, fmt.Errorf("unsupported truncate source type %T", value)
		}
		w := int64(width)
		r := n % w
		if r < 0 {
			r += w
		}
		return n - r, nil
	default:
		return nil, fmt.Errorf("unsupported truncate source type %T", value)
	}
}

func icebergTemporal(name string, value any) (int64, error) {
	t, ok := value.(time.Time)
	if !ok {
		if s, ok := value.(string); ok {
			var err error
			for _, layout := range []string{time.RFC3339Nano, "2006-01-02", "2006-01-02 15:04:05"} {
				t, err = time.Parse(layout, s)
				if err == nil {
					ok = true
					break
				}
			}
		}
	}
	if !ok {
		return 0, fmt.Errorf("unsupported temporal source type %T", value)
	}
	utc := t.UTC()
	switch name {
	case "year":
		return int64(utc.Year() - 1970), nil
	case "month":
		return int64((utc.Year()-1970)*12 + int(utc.Month()) - 1), nil
	case "day":
		return utc.Unix() / 86400, nil
	case "hour":
		return utc.Unix() / 3600, nil
	default:
		return 0, fmt.Errorf("unknown temporal transform %q", name)
	}
}

func toInt64(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint:
		return int64(v), uint64(v) <= math.MaxInt64
	case uint32:
		return int64(v), true
	case uint64:
		return int64(v), v <= math.MaxInt64
	default:
		return 0, false
	}
}
