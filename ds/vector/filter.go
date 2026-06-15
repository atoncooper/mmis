package vector

import (
	"encoding/json"
	"strconv"
	"strings"
)

// FilterExpr is a parsed filter expression for hybrid search.
type FilterExpr struct {
	expr string
}

// ParseFilter creates a filter expression from a string.
// Supports: .field op value, chained with && and ||, grouped with ().
// Operators: == != > >= < <= in
func ParseFilter(s string) *FilterExpr {
	return &FilterExpr{expr: strings.TrimSpace(s)}
}

// Evaluate checks whether the given JSON attributes satisfy the filter.
func (f *FilterExpr) Evaluate(attrs []byte) bool {
	if f == nil || f.expr == "" {
		return true
	}
	return evalExpr(f.expr, attrs)
}

func evalExpr(expr string, attrs []byte) bool {
	expr = strings.TrimSpace(expr)

	// Handle parentheses grouping.
	if strings.HasPrefix(expr, "(") && strings.HasSuffix(expr, ")") {
		inner := expr[1 : len(expr)-1]
		// Check if the outer parens are balanced.
		if balanced(inner) {
			return evalExpr(inner, attrs)
		}
	}

	// Handle logical operators: && and ||
	andIdx := findOp(expr, "&&")
	orIdx := findOp(expr, "||")
	if andIdx > 0 && (orIdx < 0 || andIdx < orIdx) {
		return evalExpr(expr[:andIdx], attrs) && evalExpr(expr[andIdx+2:], attrs)
	}
	if orIdx > 0 {
		return evalExpr(expr[:orIdx], attrs) || evalExpr(expr[orIdx+2:], attrs)
	}

	// Handle unary NOT.
	if strings.HasPrefix(expr, "!") {
		return !evalExpr(expr[1:], attrs)
	}

	// Handle comparisons: .field op value
	ops := []string{"!=", "==", ">=", "<=", ">", "<", " in "}
	for _, op := range ops {
		idx := strings.Index(expr, op)
		if idx <= 0 {
			continue
		}
		field := strings.TrimSpace(expr[:idx])
		value := strings.TrimSpace(expr[idx+len(op):])
		// Strip quotes from string values.
		value = strings.Trim(value, "'\"")
		return compareField(field, op, value, attrs)
	}
	return true
}

func compareField(field, op, value string, attrs []byte) bool {
	// Parse JSON attributes.
	var m map[string]any
	if err := json.Unmarshal(attrs, &m); err != nil {
		return false
	}
	// Strip leading dot from field name.
	if strings.HasPrefix(field, ".") {
		field = field[1:]
	}
	attrVal, ok := m[field]
	if !ok {
		return false
	}
	return compare(attrVal, op, value)
}

func compare(v any, op, rhs string) bool {
	switch val := v.(type) {
	case float64:
		rhsFloat, err := strconv.ParseFloat(rhs, 64)
		if err != nil {
			return false
		}
		switch op {
		case "==":
			return val == rhsFloat
		case "!=":
			return val != rhsFloat
		case ">":
			return val > rhsFloat
		case ">=":
			return val >= rhsFloat
		case "<":
			return val < rhsFloat
		case "<=":
			return val <= rhsFloat
		}
	case string:
		rhsStr := rhs
		switch op {
		case "==":
			return val == rhsStr
		case "!=":
			return val != rhsStr
		case " in ":
			// rhs is a comma-separated list: a,b,c
			for _, item := range strings.Split(rhsStr, ",") {
				if strings.TrimSpace(item) == val {
					return true
				}
			}
			return false
		}
	case bool:
		rhsBool := rhs == "true" || rhs == "1"
		switch op {
		case "==":
			return val == rhsBool
		case "!=":
			return val != rhsBool
		}
	}
	return true
}

func findOp(s, op string) int {
	// Find operator outside of quotes and parentheses.
	depth := 0
	for i := 0; i <= len(s)-len(op); i++ {
		ch := s[i]
		if ch == '(' {
			depth++
		} else if ch == ')' {
			depth--
		} else if ch == '"' || ch == '\'' {
			// Skip quoted string.
			q := ch
			i++
			for i < len(s) && s[i] != q {
				if s[i] == '\\' {
					i++
				}
				i++
			}
			continue
		}
		if depth == 0 && s[i:i+len(op)] == op {
			return i
		}
	}
	return -1
}

func balanced(s string) bool {
	depth := 0
	for _, ch := range s {
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return false
			}
		}
	}
	return depth == 0
}
