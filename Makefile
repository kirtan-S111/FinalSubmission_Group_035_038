# Convenience: build / clean every case at once.
CASES = Part1 Part2_Case1 Part2_Case2 Part2_Case2_Enhanced

all:
	@for d in $(CASES); do $(MAKE) -C $$d || exit 1; done

clean:
	@for d in $(CASES); do $(MAKE) -C $$d clean; done

.PHONY: all clean
