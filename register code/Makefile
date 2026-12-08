PYTHON ?= python
ARGS := $(filter-out run help,$(MAKECMDGOALS))
RUN_ARGS := $(foreach arg,$(ARGS),'$(arg)')

.PHONY: run help

help:
	@echo "Usage: make run <regular|atomic|*> <blocking|events|*> <trace-basename>"
	@echo "Use '*' in either selector to run both matching variants; keep the star quoted."
	@echo "Example: make run regular blocking new_old"
	@echo "Example: make run '*' events new_old"

run:
	@set -eu; \
	set -- $(RUN_ARGS); \
	if test "$$#" -ne 3; then \
		echo "Error: expected exactly three parameters: register interface trace" >&2; \
		echo "Usage: make run <regular|atomic|*> <blocking|events|*> <trace-basename>" >&2; \
		exit 2; \
	fi; \
	mode_selector="$$1"; interface_selector="$$2"; \
	case "$$mode_selector" in regular|atomic) modes="$$mode_selector" ;; '*') modes="regular atomic" ;; *) echo "Error: first parameter must be regular, atomic, or *" >&2; exit 2 ;; esac; \
	case "$$interface_selector" in blocking|events) interfaces="$$interface_selector" ;; '*') interfaces="blocking events" ;; *) echo "Error: second parameter must be blocking, events, or *" >&2; exit 2 ;; esac; \
	trace="$$3"; input="$${trace}.trace"; \
	network="$${trace}.network.trace"; \
	if test ! -f "$$input"; then echo "Error: operation trace '$$input' not found" >&2; exit 2; fi; \
	if test ! -f "$$network"; then echo "Error: network trace '$$network' not found" >&2; exit 2; fi; \
	for mode in $$modes; do \
		for interface in $$interfaces; do \
			output="$${trace}_$${mode}_$${interface}_out.trace"; \
			echo "Running $$mode $$interface"; \
			"$(PYTHON)" "example_$${interface}.py" "$$input" "$$output" "$$network" "$$mode"; \
		done; \
	done

%:
	@:

clean:
	@rm -f *_out.trace