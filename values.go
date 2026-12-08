package logman

import (
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"time"

	"google.golang.org/protobuf/types/known/structpb"
)

const maxDepth = 8

var placeholder = regexp.MustCompile(`\{([A-Za-z0-9_.]+)\}`)

// interpolate replaces {placeholders} in the message with context values.
func interpolate(message string, ctx Context) string {
	if len(ctx) == 0 {
		return message
	}
	return placeholder.ReplaceAllStringFunc(message, func(p string) string {
		v, ok := ctx[p[1:len(p)-1]]
		if !ok {
			return p
		}
		return placeholderValue(v)
	})
}

func placeholderValue(v any) string {
	switch v := v.(type) {
	case nil:
		return "null"
	case string:
		return v
	case time.Time:
		return v.Format(time.RFC3339Nano)
	case error:
		return v.Error()
	case fmt.Stringer:
		return v.String()
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr, float32, float64:
		return fmt.Sprint(v)
	}
	switch reflect.ValueOf(v).Kind() {
	case reflect.Slice, reflect.Array:
		return "[array]"
	default:
		return fmt.Sprintf("[%T]", v)
	}
}

// toStruct is the context as a google.protobuf.Struct; nil when there is nothing to send.
func toStruct(ctx Context) *structpb.Struct {
	if len(ctx) == 0 {
		return nil
	}
	fields := map[string]any{}
	for k, v := range ctx {
		fields[k] = normalize(v, 0)
	}
	s, err := structpb.NewStruct(fields)
	if err != nil {
		s, _ = structpb.NewStruct(map[string]any{"_logman": "context could not be encoded: " + err.Error()})
	}
	return s
}

// normalize turns any value into one google.protobuf.Value can carry (JSON).
func normalize(v any, depth int) any {
	if depth > maxDepth {
		return "[too deep]"
	}
	switch v := v.(type) {
	case nil:
		return nil
	case string, bool:
		return v
	case float64:
		return finite(v)
	case float32:
		return finite(float64(v))
	case int:
		return integer(int64(v))
	case int8:
		return integer(int64(v))
	case int16:
		return integer(int64(v))
	case int32:
		return integer(int64(v))
	case int64:
		return integer(v)
	case uint8:
		return integer(int64(v))
	case uint16:
		return integer(int64(v))
	case uint32:
		return integer(int64(v))
	case uint:
		return unsigned(uint64(v))
	case uint64:
		return unsigned(v)
	case time.Time:
		return v.Format(time.RFC3339Nano)
	case time.Duration:
		return v.String()
	case []byte:
		return fmt.Sprintf("[%d bytes]", len(v))
	case slog.Value:
		return normalizeSlog(v, depth)
	case slog.LogValuer:
		return normalizeSlog(slog.AnyValue(v), depth)
	case error:
		return normalizeError(v, depth)
	case json.Marshaler:
		return viaJSON(v, depth)
	case encoding.TextMarshaler:
		if b, err := v.MarshalText(); err == nil {
			return string(b)
		}
		return fmt.Sprintf("[%T]", v)
	case fmt.Stringer:
		return v.String()
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, x := range v {
			out[k] = normalize(x, depth+1)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, x := range v {
			out[i] = normalize(x, depth+1)
		}
		return out
	}

	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Pointer, reflect.Interface:
		if r.IsNil() {
			return nil
		}
		return normalize(r.Elem().Interface(), depth+1)
	case reflect.Slice, reflect.Array:
		if r.Kind() == reflect.Slice && r.IsNil() {
			return nil
		}
		out := make([]any, r.Len())
		for i := range out {
			out[i] = normalize(r.Index(i).Interface(), depth+1)
		}
		return out
	case reflect.Map:
		if r.IsNil() {
			return nil
		}
		out := make(map[string]any, r.Len())
		for it := r.MapRange(); it.Next(); {
			out[fmt.Sprint(it.Key().Interface())] = normalize(it.Value().Interface(), depth+1)
		}
		return out
	case reflect.Struct:
		return viaJSON(v, depth)
	case reflect.String:
		return r.String()
	case reflect.Bool:
		return r.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return integer(r.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return unsigned(r.Uint())
	case reflect.Float32, reflect.Float64:
		return finite(r.Float())
	}
	return fmt.Sprintf("[%T]", v)
}

// JSON numbers are doubles: larger integers go as strings, to arrive exactly.
const maxExact = 1 << 53

func integer(n int64) any {
	if n > maxExact || n < -maxExact {
		return strconv.FormatInt(n, 10)
	}
	return float64(n)
}

func unsigned(n uint64) any {
	if n > maxExact {
		return strconv.FormatUint(n, 10)
	}
	return float64(n)
}

func finite(f float64) any {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return strconv.FormatFloat(f, 'g', -1, 64)
	}
	return f
}

// viaJSON uses the value's JSON form (struct tags, MarshalJSON).
func viaJSON(v any, depth int) any {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("[%T]", v)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		return fmt.Sprintf("[%T]", v)
	}
	return normalize(out, depth+1)
}

// normalizeError writes an error like the other packages do: class, message and the error
// it wraps (previous), or those it joins (errors).
func normalizeError(err error, depth int) map[string]any {
	out := map[string]any{"class": fmt.Sprintf("%T", err), "message": err.Error()}
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		list := []any{}
		for _, e := range u.Unwrap() {
			if e != nil {
				list = append(list, normalize(e, depth+1))
			}
		}
		out["errors"] = list
	default:
		if prev := errors.Unwrap(err); prev != nil {
			out["previous"] = normalize(prev, depth+1)
		}
	}
	return out
}

func normalizeSlog(v slog.Value, depth int) any {
	v = v.Resolve()
	if v.Kind() != slog.KindGroup {
		return normalize(v.Any(), depth)
	}
	out := map[string]any{}
	addAttrs(out, v.Group(), depth)
	return out
}

// addAttrs puts slog attributes into a context object.
func addAttrs(into map[string]any, attrs []slog.Attr, depth int) {
	for _, a := range attrs {
		a.Value = a.Value.Resolve()
		if a.Equal(slog.Attr{}) {
			continue
		}
		if a.Value.Kind() == slog.KindGroup {
			group := a.Value.Group()
			if len(group) == 0 {
				continue
			}
			if a.Key == "" {
				addAttrs(into, group, depth)
				continue
			}
			sub, ok := into[a.Key].(map[string]any)
			if !ok {
				sub = map[string]any{}
				into[a.Key] = sub
			}
			addAttrs(sub, group, depth+1)
			continue
		}
		into[a.Key] = normalize(a.Value.Any(), depth+1)
	}
}
