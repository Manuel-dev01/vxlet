//go:build !linux

package guest

// openCarefully is for Linux, where the agent runs.
const openCarefully = 0
