package cmdflags

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// Matches Cobra's unexported oneRequiredAnnotation set by MarkFlagsOneRequired.
const oneRequiredAnnotation = "cobra_annotation_one_required"

// WrapRequiredSliceFlags wraps RunE of root and all descendant commands to
// reject empty values passed to required or one-of-required slice/array flags.
func WrapRequiredSliceFlags(root *cobra.Command) {
	if root.RunE != nil {
		orig := root.RunE
		root.RunE = func(cmd *cobra.Command, args []string) error {
			if err := ValidateRequiredSliceFlags(cmd); err != nil {
				return err
			}
			return orig(cmd, args)
		}
	}
	for _, sub := range root.Commands() {
		WrapRequiredSliceFlags(sub)
	}
}

// ValidateRequiredSliceFlags returns an error if any explicitly set required
// slice/array flag contains no non-empty values, or if a one-of-required flag
// group is only set via empty slice/array flag(s).
func ValidateRequiredSliceFlags(cmd *cobra.Command) error {
	if cmd.DisableFlagParsing {
		return nil
	}

	flags := cmd.Flags()
	var err error
	flags.VisitAll(func(f *pflag.Flag) {
		if err != nil || !f.Changed || !isEmptySliceFlag(f) {
			return
		}
		if isDirectlyRequired(f) || hasUnsatisfiedOneRequiredGroup(flags, f) {
			err = fmt.Errorf("flag --%s must not be empty", f.Name)
		}
	})
	return err
}

func isDirectlyRequired(f *pflag.Flag) bool {
	vals := f.Annotations[cobra.BashCompOneRequiredFlag]
	return len(vals) > 0 && vals[0] == "true"
}

func hasUnsatisfiedOneRequiredGroup(flags *pflag.FlagSet, f *pflag.Flag) bool {
	for _, group := range f.Annotations[oneRequiredAnnotation] {
		names := strings.Fields(group)
		if !hasAllFlags(flags, names) {
			continue
		}
		if !groupHasEffectiveFlag(flags, names) {
			return true
		}
	}
	return false
}

func hasAllFlags(flags *pflag.FlagSet, names []string) bool {
	for _, name := range names {
		if flags.Lookup(name) == nil {
			return false
		}
	}
	return true
}

func groupHasEffectiveFlag(flags *pflag.FlagSet, names []string) bool {
	for _, name := range names {
		sibling := flags.Lookup(name)
		if sibling != nil && sibling.Changed && !isEmptySliceFlag(sibling) {
			return true
		}
	}
	return false
}

func isEmptySliceFlag(f *pflag.Flag) bool {
	sv, ok := f.Value.(pflag.SliceValue)
	if !ok {
		return false
	}
	for _, v := range sv.GetSlice() {
		if v != "" {
			return false
		}
	}
	return true
}
