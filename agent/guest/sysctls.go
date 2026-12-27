package guest

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
)

// sysctlPath is the file of a setting of the kernel, by its name with dots.
func sysctlPath(name string) (string, error) {
	parts := strings.Split(name, ".")
	for i, part := range parts {
		parts[i] = strings.ReplaceAll(part, "/", ".")
	}
	if slices.ContainsFunc(parts, func(part string) bool { return part == "" || part == "." || part == ".." }) {
		return "", fmt.Errorf("%q is not the name of a setting", name)
	}
	return "/proc/sys/" + filepath.ToSlash(filepath.Join(parts...)), nil
}
